import {
  createServer,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from "node:http";
import { gunzipSync } from "node:zlib";
import { fromBinary } from "@bufbuild/protobuf";
import { VerdictSchema, type Verdict } from "../generated";
import {
  decodeProbeLogExport,
  OtlpLogDecodeError,
  VERDICT_PAYLOAD_TYPE,
} from "./log-codec";

const LOOPBACK = "127.0.0.1";
const LOGS_PATH = "/v1/logs";
const MAX_BODY_BYTES = 8 * 1024 * 1024;

export interface VerdictLogReceiver {
  /** `http://127.0.0.1:<port>/v1/logs`, the URL Sentinel should POST to. */
  readonly url: string;
  readonly port: number;
  verdicts(): readonly Verdict[];
  close(): Promise<void>;
}

export interface VerdictLogReceiverOptions {
  /** TCP port. `0` asks the kernel for an ephemeral loopback port. */
  port?: number;
}

/**
 * Serve `POST /v1/logs` on `127.0.0.1` and decode Verdict logs.
 * A non-bytes body, a wrong `sentinel.payload.type` (including EventFilter
 * and DecideResponse), or a body that is not a Verdict is refused.
 * `Content-Encoding: identity` and `gzip` are accepted. Anything else is not.
 */
export function startVerdictLogReceiver(
  options: VerdictLogReceiverOptions = {},
): Promise<VerdictLogReceiver> {
  const verdicts: Verdict[] = [];
  const server = createServer((request, response) => {
    void handle(request, response, verdicts);
  });
  const port = options.port ?? 0;
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, LOOPBACK, () => {
      const address = server.address();
      if (address === null || typeof address === "string") {
        reject(new Error("Verdict log receiver did not bind an IPv4 port"));
        return;
      }
      if (address.address !== LOOPBACK) {
        reject(new Error(`Verdict log receiver bound ${address.address}`));
        return;
      }
      resolve({
        url: `http://${LOOPBACK}:${String(address.port)}${LOGS_PATH}`,
        port: address.port,
        verdicts() {
          return [...verdicts];
        },
        close: () => closeServer(server),
      });
    });
  });
}

async function handle(
  request: IncomingMessage,
  response: ServerResponse,
  verdicts: Verdict[],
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
    verdicts.push(...decoded);
    writeStatus(response, 200);
  } catch (error) {
    const status = error instanceof ReceiverError ? error.status : 400;
    writeStatus(response, status);
  }
}

function decodeAccepted(bytes: Uint8Array): Verdict[] {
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
  const accepted: Verdict[] = [];
  for (const record of records) {
    if (record.payloadType !== VERDICT_PAYLOAD_TYPE) {
      throw new ReceiverError(400);
    }
    if (record.body.kind !== "bytes") {
      throw new ReceiverError(400);
    }
    try {
      accepted.push(fromBinary(VerdictSchema, record.body.value));
    } catch {
      throw new ReceiverError(400);
    }
  }
  return accepted;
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
  constructor(readonly status: number) {
    super(`verdict log receiver refused the request (${String(status)})`);
    this.name = "ReceiverError";
  }
}

export { VERDICT_PAYLOAD_TYPE };
