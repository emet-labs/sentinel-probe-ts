import {
  createServer,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from "node:http";
import { gunzipSync } from "node:zlib";
import { fromBinary } from "@bufbuild/protobuf";
import { createFilterStore, type FilterStore } from "../client/filter-store";
import {
  DecisionAction,
  DecideResponseSchema,
  EventFilterSchema,
  VerdictSchema,
  type DecideRequest,
  type DecideResponse,
  type EventFilter,
  type Verdict,
} from "../generated";
import {
  decodeProbeLogExport,
  DECIDE_RESPONSE_PAYLOAD_TYPE,
  EVENT_FILTER_PAYLOAD_TYPE,
  OtlpLogDecodeError,
  REQUEST_ID_ATTRIBUTE,
  VERDICT_PAYLOAD_TYPE,
  type DecodedLogRecord,
} from "./log-codec";

const LOOPBACK = "127.0.0.1";
const LOGS_PATH = "/v1/logs";
const MAX_BODY_BYTES = 8 * 1024 * 1024;
const MAX_TIMEOUT_MS = 2_147_483_647;

export interface VerdictLogReceiver {
  /** `http://<host>:<port>/v1/logs` (loopback for a wildcard host). */
  readonly url: string;
  readonly port: number;
  verdicts(): readonly Verdict[];
  /** Filter store an Event Filter log replaces. Stable for this receiver's life. */
  filterStore(): FilterStore;
  /**
   * Gate dependency. Resolves with the DecideResponse whose
   * `sentinel.request_id` equals `request.requestId`. A decode error,
   * including an unspecified action, rejects. When no
   * matching log arrives before `remainingTransportBudgetNanoseconds`, the
   * promise rejects with `Error("timeout")` and the gate applies its
   * existing fail mode. A remaining budget under 1 ms has elapsed and arms no
   * wait. A stored answer is kept for later asks.
   */
  decide(request: DecideRequest): Promise<DecideResponse>;
  /**
   * Stops serving. Every pending `decide` rejects with
   * `Error("log receiver closed")`, and so does a later one unless an answer
   * for its request id was already stored.
   */
  close(): Promise<void>;
}

export interface VerdictLogReceiverOptions {
  /** TCP port. `0` asks the kernel for an ephemeral port. */
  port?: number;
  /**
   * Bind address. Default `127.0.0.1`. A containerised Probe must bind
   * `0.0.0.0` (or `::`) so Sentinel, in another container, can deliver Event
   * Filters; the receiver is unauthenticated, so expose it only on a private
   * network. The reported `url` names the loopback address when the host is
   * a wildcard: advertise the service DNS name to Sentinel yourself.
   */
  host?: string;
  /**
   * Store replaced by an Event Filter log. When omitted, the receiver creates
   * one and returns it from `filterStore()`.
   */
  filterStore?: FilterStore;
  /**
   * Arms the expiry of one decision wait. The receiver calls it once per wait,
   * after the waiter is registered, with the request's remaining transport
   * budget; `expire` fails that wait with `Error("timeout")`. The returned
   * function disarms it. Defaults to a `setTimeout` for the budget in whole
   * milliseconds. A test supplies its own to run without a wall clock.
   */
  decisionTimer?: DecisionTimer;
}

/** Arms a decision-wait expiry for `budgetNs` and returns its disarm function. */
export type DecisionTimer = (
  budgetNs: bigint,
  expire: () => void,
) => () => void;

interface Waiter {
  resolve: (response: DecideResponse) => void;
  reject: (error: Error) => void;
  disarm: () => void;
}

const defaultDecisionTimer: DecisionTimer = (budgetNs, expire) => {
  const timer = setTimeout(expire, budgetMillis(budgetNs));
  return () => {
    clearTimeout(timer);
  };
};

/**
 * Serve `POST /v1/logs` on `options.host` (default `127.0.0.1`).
 * A Verdict log is retained. A DecideResponse log is retained for the
 * enforcement gate. An Event Filter log replaces the filter store.
 * An unspecified action, a `sentinel.request_id` that does not equal the
 * message, a non-bytes body, or a body that does not decode is HTTP 400.
 * `Content-Encoding: identity` and `gzip` are accepted. Any other content
 * encoding is HTTP 415. This server does not call
 * SentinelDecisionService/Decide.
 */
export function startVerdictLogReceiver(
  options: VerdictLogReceiverOptions = {},
): Promise<VerdictLogReceiver> {
  const verdicts: Verdict[] = [];
  const filterStore = options.filterStore ?? createFilterStore();
  const decisions = new Map<string, DecideResponse>();
  const decisionErrors = new Map<string, DecisionDecodeError>();
  const waiters = new Map<string, Set<Waiter>>();
  const decisionTimer = options.decisionTimer ?? defaultDecisionTimer;
  let closed = false;

  const server = createServer((request, response) => {
    void handle(request, response, {
      verdicts,
      filterStore,
      decisions,
      decisionErrors,
      waiters,
    });
  });
  const port = options.port ?? 0;
  const host = options.host ?? LOOPBACK;
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, host, () => {
      const address = server.address();
      if (address === null || typeof address === "string") {
        reject(new Error("log receiver did not bind a TCP port"));
        return;
      }
      const wildcard =
        address.address === "0.0.0.0" || address.address === "::";
      const shown = wildcard
        ? LOOPBACK
        : address.family === "IPv6"
          ? `[${address.address}]`
          : address.address;
      resolve({
        url: `http://${shown}:${String(address.port)}${LOGS_PATH}`,
        port: address.port,
        verdicts() {
          return [...verdicts];
        },
        filterStore() {
          return filterStore;
        },
        decide(request) {
          return decideFromLogs(
            request,
            decisions,
            decisionErrors,
            waiters,
            decisionTimer,
            closed,
          );
        },
        close: () => {
          closed = true;
          failWaiters(waiters, new Error("log receiver closed"));
          return closeServer(server);
        },
      });
    });
  });
}

interface ReceiverState {
  verdicts: Verdict[];
  filterStore: FilterStore;
  decisions: Map<string, DecideResponse>;
  decisionErrors: Map<string, DecisionDecodeError>;
  waiters: Map<string, Set<Waiter>>;
}

async function handle(
  request: IncomingMessage,
  response: ServerResponse,
  state: ReceiverState,
): Promise<void> {
  try {
    if (request.url !== LOGS_PATH) {
      writeStatus(response, 404);
      return;
    }
    if (request.method !== "POST") {
      writeStatus(response, 405);
      return;
    }
    const encoding = contentEncoding(request);
    if (encoding === "rejected") {
      writeStatus(response, 415);
      return;
    }
    const raw = await readBody(request);
    const bytes = encoding === "gzip" ? inflate(raw) : raw;
    const decoded = decodeAccepted(bytes);
    // The store refuses an older or epoch-less Filter (see FilterStore), so a
    // reordered or replayed push never downgrades the held one.
    for (const filter of decoded.filters) state.filterStore.set(filter);
    for (const verdict of decoded.verdicts) state.verdicts.push(verdict);
    for (const decision of decoded.decisions) storeDecision(state, decision);
    writeStatus(response, 200);
  } catch (error) {
    if (error instanceof DecisionDecodeError && error.requestId.trim() !== "") {
      rememberDecisionError(state, error);
    }
    const status = error instanceof ReceiverError ? error.status : 400;
    writeStatus(response, status);
  }
}

function decideFromLogs(
  request: DecideRequest,
  decisions: Map<string, DecideResponse>,
  decisionErrors: Map<string, DecisionDecodeError>,
  waiters: Map<string, Set<Waiter>>,
  decisionTimer: DecisionTimer,
  closed: boolean,
): Promise<DecideResponse> {
  const failed = decisionErrors.get(request.requestId);
  if (failed !== undefined) return Promise.reject(failed);
  const stored = decisions.get(request.requestId);
  if (stored !== undefined) return Promise.resolve(stored);
  // A closed receiver can never answer, so it arms nothing (#536), as in Go,
  // the JVM and .NET.
  if (closed) return Promise.reject(new Error("log receiver closed"));
  const budgetNs = request.remainingTransportBudgetNanoseconds ?? 0n;
  if (budgetMillis(budgetNs) === 0) return Promise.reject(new Error("timeout"));
  return new Promise((resolve, reject) => {
    const waiter: Waiter = { resolve, reject, disarm: () => undefined };
    // Register before arming, so an expiry or answer delivered while the
    // timer is armed finds the waiter.
    const pending = waiters.get(request.requestId) ?? new Set<Waiter>();
    pending.add(waiter);
    waiters.set(request.requestId, pending);
    const disarm = decisionTimer(budgetNs, () => {
      const current = waiters.get(request.requestId);
      if (current === undefined || !current.delete(waiter)) return;
      if (current.size === 0) waiters.delete(request.requestId);
      reject(new Error("timeout"));
    });
    // An answer delivered while arming already released the waiter.
    if (waiters.get(request.requestId)?.has(waiter) === true) {
      waiter.disarm = disarm;
    } else {
      disarm();
    }
  });
}

function storeDecision(state: ReceiverState, response: DecideResponse): void {
  state.decisionErrors.delete(response.requestId);
  state.decisions.set(response.requestId, response);
  const pending = state.waiters.get(response.requestId);
  if (pending === undefined) return;
  state.waiters.delete(response.requestId);
  for (const waiter of pending) {
    waiter.disarm();
    waiter.resolve(response);
  }
}

function rememberDecisionError(
  state: ReceiverState,
  error: DecisionDecodeError,
): void {
  state.decisionErrors.set(error.requestId, error);
  const pending = state.waiters.get(error.requestId);
  if (pending === undefined) return;
  state.waiters.delete(error.requestId);
  for (const waiter of pending) {
    waiter.disarm();
    waiter.reject(error);
  }
}

function failWaiters(waiters: Map<string, Set<Waiter>>, error: Error): void {
  for (const pending of waiters.values()) {
    for (const waiter of pending) {
      waiter.disarm();
      waiter.reject(error);
    }
  }
  waiters.clear();
}

/** A remaining budget below one millisecond cannot be waited. It has elapsed. */
function budgetMillis(budgetNs: bigint): number {
  if (budgetNs < 1_000_000n) return 0;
  const millis = budgetNs / 1_000_000n;
  if (millis > BigInt(MAX_TIMEOUT_MS)) return MAX_TIMEOUT_MS;
  return Number(millis);
}

interface AcceptedLogs {
  verdicts: Verdict[];
  filters: EventFilter[];
  decisions: DecideResponse[];
}

function decodeAccepted(bytes: Uint8Array): AcceptedLogs {
  let records;
  try {
    records = decodeProbeLogExport(bytes);
  } catch (error) {
    if (error instanceof OtlpLogDecodeError) {
      throw new ReceiverError(400);
    }
    throw error;
  }
  if (records.length === 0) {
    throw new ReceiverError(400);
  }
  const accepted: AcceptedLogs = { verdicts: [], filters: [], decisions: [] };
  for (const record of records) {
    if (record.payloadType === VERDICT_PAYLOAD_TYPE) {
      accepted.verdicts.push(decodeVerdict(record));
    } else if (record.payloadType === DECIDE_RESPONSE_PAYLOAD_TYPE) {
      accepted.decisions.push(decodeDecision(record));
    } else if (record.payloadType === EVENT_FILTER_PAYLOAD_TYPE) {
      accepted.filters.push(decodeFilter(record));
    } else {
      throw new ReceiverError(400);
    }
  }
  return accepted;
}

function decodeVerdict(record: DecodedLogRecord): Verdict {
  if (record.body.kind !== "bytes") {
    throw new ReceiverError(400);
  }
  try {
    return fromBinary(VerdictSchema, record.body.value);
  } catch {
    throw new ReceiverError(400);
  }
}

function decodeFilter(record: DecodedLogRecord): EventFilter {
  if (record.body.kind !== "bytes") {
    throw new ReceiverError(400);
  }
  try {
    return fromBinary(EventFilterSchema, record.body.value);
  } catch {
    throw new ReceiverError(400);
  }
}

function decodeDecision(record: DecodedLogRecord): DecideResponse {
  if (record.body.kind !== "bytes") {
    throw new ReceiverError(400);
  }
  const attributeId = record.attributes.find(
    (attribute) => attribute.key === REQUEST_ID_ATTRIBUTE,
  )?.value;
  let response: DecideResponse;
  try {
    response = fromBinary(DecideResponseSchema, record.body.value);
  } catch {
    throw new ReceiverError(400);
  }
  const messageId = response.requestId;
  if (
    attributeId === undefined ||
    attributeId.trim() === "" ||
    messageId.trim() === "" ||
    attributeId !== messageId
  ) {
    const requestId =
      attributeId !== undefined && attributeId.trim() !== ""
        ? attributeId
        : messageId;
    throw new DecisionDecodeError(
      requestId,
      "sentinel.request_id must equal DecideResponse.request_id",
    );
  }
  if (!specifiedAction(response.action)) {
    throw new DecisionDecodeError(messageId, "unspecified-action");
  }
  for (const specification of response.specifications) {
    if (!specifiedAction(specification.action)) {
      throw new DecisionDecodeError(messageId, "unspecified-action");
    }
  }
  return response;
}

function specifiedAction(action: DecisionAction): boolean {
  return (
    action === DecisionAction.PERMIT ||
    action === DecisionAction.DENY ||
    action === DecisionAction.DEFER
  );
}

function contentEncoding(
  request: IncomingMessage,
): "identity" | "gzip" | "rejected" {
  const header = request.headers["content-encoding"];
  if (header === undefined) return "identity";
  if (Array.isArray(header)) return "rejected";
  const value = header.trim().toLowerCase();
  if (value === "" || value === "identity") return "identity";
  if (value === "gzip") return "gzip";
  return "rejected";
}

function inflate(bytes: Uint8Array): Uint8Array {
  try {
    const inflated = gunzipSync(bytes);
    if (inflated.byteLength > MAX_BODY_BYTES) {
      throw new ReceiverError(400);
    }
    return inflated;
  } catch (error) {
    if (error instanceof ReceiverError) throw error;
    throw new ReceiverError(400);
  }
}

async function readBody(request: IncomingMessage): Promise<Uint8Array> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of request) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += buf.byteLength;
    if (total > MAX_BODY_BYTES) {
      throw new ReceiverError(400);
    }
    chunks.push(buf);
  }
  return Buffer.concat(chunks);
}

function writeStatus(response: ServerResponse, status: number): void {
  response.writeHead(status, {
    "content-type": "application/x-protobuf",
    "content-length": "0",
    connection: "close",
  });
  response.end();
}

function closeServer(server: Server): Promise<void> {
  return new Promise((resolve, reject) => {
    server.close((error) => {
      if (error !== undefined) reject(error);
      else resolve();
    });
  });
}

class ReceiverError extends Error {
  constructor(
    readonly status: number,
    message?: string,
  ) {
    super(
      message ?? `probe log receiver refused the request (${String(status)})`,
    );
    this.name = "ReceiverError";
  }
}

class DecisionDecodeError extends ReceiverError {
  constructor(
    readonly requestId: string,
    message: string,
  ) {
    super(400, message);
    this.name = "DecisionDecodeError";
  }
}

export { VERDICT_PAYLOAD_TYPE };
