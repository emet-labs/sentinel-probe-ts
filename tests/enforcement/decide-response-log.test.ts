import { createServer, type Server } from "node:http";
import { readFileSync } from "node:fs";
import { gzipSync } from "node:zlib";
import { fileURLToPath } from "node:url";
import { describe, it, expect, afterEach, vi } from "vitest";
import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import {
  DecisionAction,
  DecideRequestSchema,
  DecideResponseSchema,
  DeliveryMode,
  EvaluationMode,
  EventFilterSchema,
  EventMatchSchema,
  FailMode,
  ProducerEventSchema,
  Readiness,
  SpecificationFilterSchema,
  type DecideResponse,
  type EventFilter,
} from "../../src/generated";
import { enforcementGate } from "../../src/enforcement/enforcement-gate";
import { ProbeClient } from "../../src/client/probe-client";
import {
  startVerdictLogReceiver,
  type VerdictLogReceiver,
  type VerdictLogReceiverOptions,
} from "../../src/otlp/log-receiver";
import {
  decodeProbeLogExport,
  DECIDE_RESPONSE_PAYLOAD_TYPE,
  encodeProbeLogExport,
  REQUEST_ID_ATTRIBUTE,
} from "../../src/otlp/log-codec";

const receivers: VerdictLogReceiver[] = [];
const spies: Server[] = [];

afterEach(async () => {
  vi.useRealTimers();
  await Promise.all(receivers.splice(0).map((receiver) => receiver.close()));
  await Promise.all(spies.splice(0).map((server) => closeServer(server)));
});

describe("DecideResponse over OTLP logs", () => {
  it("returns permit, deny, and defer, then the timeout outcome when the budget expires", async () => {
    const receiver = await start();
    const spy = await listenSpy();
    const probe = new ProbeClient({
      sourceHandle: "gateway.tool-calls",
      sentinelBaseUrl: spy.url,
    });
    probe.setDecisions(receiver);
    const decide = probe.decideFunc();

    const permitId = "req-permit";
    const permitLog = decisionLog(permitId, DecisionAction.PERMIT);
    const permitPosted = await post(receiver, gzipSync(permitLog), {
      "content-encoding": "gzip",
    });
    expect(permitPosted.status).toBe(200);
    const permit = await enforcementGate(
      event(),
      filter(10_000n),
      undefined,
      {
        decide,
        nowMonotonicNs: () => 0n,
        acceptedFailModeFor: () => FailMode.OPEN,
      },
      options(permitId),
    );
    expect(permit.kind).toBe("permit");

    const golden = readFileSync(
      fileURLToPath(
        new URL(
          "../../../../testdata/otlp/decide-response.bin",
          import.meta.url,
        ),
      ),
    );
    const goldenRecord = decodeProbeLogExport(golden)[0];
    expect(goldenRecord?.payloadType).toBe(DECIDE_RESPONSE_PAYLOAD_TYPE);
    if (goldenRecord === undefined || goldenRecord.body.kind !== "bytes") {
      throw new Error("decide-response.bin is not one bytes log");
    }
    const goldenDecision = fromGolden(goldenRecord.body.value);
    expect(goldenDecision.requestId).toBe("req-charge-1");
    expect(goldenDecision.action).toBe(DecisionAction.DENY);
    const denyPosted = await post(receiver, golden, {
      "content-encoding": "identity",
    });
    expect(denyPosted.status).toBe(200);
    const deny = await enforcementGate(
      event(),
      filter(10_000n),
      undefined,
      {
        decide,
        nowMonotonicNs: () => 0n,
        acceptedFailModeFor: () => FailMode.OPEN,
      },
      options(goldenDecision.requestId),
    );
    expect(deny.kind).toBe("deny");

    const deferId = "req-defer";
    const waiting = enforcementGate(
      event(),
      filter(2_000_000_000n),
      undefined,
      {
        decide,
        nowMonotonicNs: () => 0n,
        acceptedFailModeFor: () => FailMode.OPEN,
      },
      options(deferId),
    );
    const deferPosted = await post(
      receiver,
      decisionLog(deferId, DecisionAction.DEFER),
    );
    expect(deferPosted.status).toBe(200);
    const deferred = await waiting;
    expect(deferred.kind).toBe("defer");

    const expired = await enforcementGate(
      event(),
      filter(10_000n),
      undefined,
      {
        decide,
        nowMonotonicNs: () => 0n,
        acceptedFailModeFor: () => FailMode.OPEN,
      },
      options("req-missing"),
    );
    expect(expired.kind).toBe("fail-open-permit");
    if (expired.kind === "fail-open-permit") {
      expect(expired.reason).toBe("timeout");
    }
    expect(spy.hits).toEqual([]);
  });

  it("rejects an unspecified action as a decode error", async () => {
    const receiver = await start();
    const spy = await listenSpy();
    const probe = new ProbeClient({
      sourceHandle: "gateway.tool-calls",
      sentinelBaseUrl: spy.url,
    });
    probe.setDecisions(receiver);
    const requestId = "req-unspecified";
    const posted = await post(
      receiver,
      decisionLog(requestId, DecisionAction.UNSPECIFIED),
    );
    expect(posted.status).toBe(400);
    const result = await enforcementGate(
      event(),
      filter(10_000n),
      undefined,
      {
        decide: probe.decideFunc(),
        nowMonotonicNs: () => 0n,
        acceptedFailModeFor: () => FailMode.OPEN,
      },
      options(requestId),
    );
    expect(result.kind).toBe("fail-open-permit");
    if (result.kind === "fail-open-permit") {
      expect(result.reason).toBe("unspecified-action");
    }
    expect(spy.hits).toEqual([]);
  });

  it("rejects a log whose sentinel.request_id does not equal request_id", async () => {
    const receiver = await start();
    const body = create(DecideResponseSchema, {
      requestId: "req-body",
      action: DecisionAction.PERMIT,
    });
    const posted = await post(
      receiver,
      encodeProbeLogExport({
        payloadType: DECIDE_RESPONSE_PAYLOAD_TYPE,
        body: toBinary(DecideResponseSchema, body),
        attributes: [{ key: REQUEST_ID_ATTRIBUTE, value: "req-attribute" }],
      }),
    );
    expect(posted.status).toBe(400);
    const result = await enforcementGate(
      event(),
      filter(10_000n),
      undefined,
      {
        decide: receiver.decide.bind(receiver),
        nowMonotonicNs: () => 0n,
        acceptedFailModeFor: () => FailMode.OPEN,
      },
      options("req-attribute"),
    );
    expect(result.kind).toBe("fail-open-permit");
    if (result.kind === "fail-open-permit") {
      expect(result.reason).toBe(
        "sentinel.request_id must equal DecideResponse.request_id",
      );
    }
  });

  it("lets a multi-millisecond budget elapse before failing the ask", async () => {
    const receiver = await start();
    vi.useFakeTimers();
    const pending = receiver.decide(
      create(DecideRequestSchema, {
        requestId: "req-wait",
        remainingTransportBudgetNanoseconds: 5_000_000n,
      }),
    );
    const settled = pending.then(
      (response) => response,
      (error: unknown) => error,
    );
    await vi.advanceTimersByTimeAsync(4);
    let done = false;
    void settled.then(() => {
      done = true;
    });
    await Promise.resolve();
    expect(done).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    const error = await settled;
    expect(error).toBeInstanceOf(Error);
    if (error instanceof Error) expect(error.message).toBe("timeout");
  });

  it("arms one injected timer for the request budget and resolves an answer that arrives after the ask", async () => {
    const armed: bigint[] = [];
    let disarmed = 0;
    const receiver = await start({
      decisionTimer: (budgetNs) => {
        armed.push(budgetNs);
        return () => {
          disarmed += 1;
        };
      },
    });
    const pending = receiver.decide(
      create(DecideRequestSchema, {
        requestId: "req-late",
        remainingTransportBudgetNanoseconds: 40_000_000n,
      }),
    );
    expect(armed).toEqual([40_000_000n]);
    const posted = await post(
      receiver,
      decisionLog("req-late", DecisionAction.DENY),
    );
    expect(posted.status).toBe(200);
    const response = await pending;
    expect(response.action).toBe(DecisionAction.DENY);
    expect(disarmed).toBe(1);
  });

  it("fails the ask when the injected timer expires, even from inside the arm call", async () => {
    const receiver = await start({
      decisionTimer: (_budgetNs, expire) => {
        expire();
        return () => undefined;
      },
    });
    const error = await receiver
      .decide(
        create(DecideRequestSchema, {
          requestId: "req-expired",
          remainingTransportBudgetNanoseconds: 40_000_000n,
        }),
      )
      .then(
        () => undefined,
        (cause: unknown) => cause,
      );
    expect(error).toBeInstanceOf(Error);
    if (error instanceof Error) expect(error.message).toBe("timeout");
    // A late answer does not change the expired ask, and is kept for a new one.
    const posted = await post(
      receiver,
      decisionLog("req-expired", DecisionAction.PERMIT),
    );
    expect(posted.status).toBe(200);
  });

  it("arms no timer when the budget is absent", async () => {
    let armed = 0;
    const receiver = await start({
      decisionTimer: () => {
        armed += 1;
        return () => undefined;
      },
    });
    const error = await receiver
      .decide(create(DecideRequestSchema, { requestId: "req-no-budget" }))
      .then(
        () => undefined,
        (cause: unknown) => cause,
      );
    expect(error).toBeInstanceOf(Error);
    expect(armed).toBe(0);
  });

  it("fails an ask after close at once and arms no timer, while a stored answer still wins", async () => {
    let armed = 0;
    // Not pushed to `receivers`: this test closes it, and afterEach must not close it again.
    const receiver = await startVerdictLogReceiver({
      decisionTimer: () => {
        armed += 1;
        return () => undefined;
      },
    });
    const posted = await post(
      receiver,
      decisionLog("req-stored", DecisionAction.DENY),
    );
    expect(posted.status).toBe(200);
    await receiver.close();
    const error = await receiver
      .decide(
        create(DecideRequestSchema, {
          requestId: "req-after-close",
          remainingTransportBudgetNanoseconds: 40_000_000n,
        }),
      )
      .then(
        () => undefined,
        (cause: unknown) => cause,
      );
    expect(error).toEqual(new Error("log receiver closed"));
    expect(armed).toBe(0);
    const stored = await receiver.decide(
      create(DecideRequestSchema, { requestId: "req-stored" }),
    );
    expect(stored.action).toBe(DecisionAction.DENY);
  });
});

function fromGolden(body: Uint8Array): DecideResponse {
  return fromBinary(DecideResponseSchema, body);
}

function event() {
  return create(ProducerEventSchema, {
    id: "evt-1",
    kind: "transfer.initiated",
    schemaVersion: "sentinel.model.v1",
  });
}

function filter(budgetNs: bigint): EventFilter {
  return create(EventFilterSchema, {
    epoch: 5n,
    specifications: [
      create(SpecificationFilterSchema, {
        specificationId: "spec-1",
        specificationVersion: "1.0.0",
        eventMatch: create(EventMatchSchema, {
          eventKinds: ["transfer.initiated"],
          projectedAttributeKeys: [],
          deliveryMode: DeliveryMode.ASK_AND_BLOCK,
        }),
        failMode: FailMode.OPEN,
        evaluationMode: EvaluationMode.ENFORCE,
        readiness: Readiness.ACTIVE,
        latencyBudgetNanoseconds: budgetNs,
      }),
    ],
  });
}

function options(requestId: string) {
  return {
    sourceHandle: "gateway.tool-calls",
    requestId,
    idempotencyKey: "idem-1",
  };
}

function decisionLog(requestId: string, action: DecisionAction): Uint8Array {
  const response = create(DecideResponseSchema, { requestId, action });
  return encodeProbeLogExport({
    payloadType: DECIDE_RESPONSE_PAYLOAD_TYPE,
    body: toBinary(DecideResponseSchema, response),
    attributes: [{ key: REQUEST_ID_ATTRIBUTE, value: requestId }],
  });
}

async function start(
  receiverOptions: VerdictLogReceiverOptions = {},
): Promise<VerdictLogReceiver> {
  const receiver = await startVerdictLogReceiver(receiverOptions);
  receivers.push(receiver);
  expect(receiver.url.startsWith("http://127.0.0.1:")).toBe(true);
  expect(receiver.url.endsWith("/v1/logs")).toBe(true);
  return receiver;
}

function post(
  receiver: VerdictLogReceiver,
  body: Uint8Array,
  headers: Record<string, string> = {},
): Promise<Response> {
  return fetch(receiver.url, {
    method: "POST",
    headers: {
      "content-type": "application/x-protobuf",
      ...headers,
    },
    body: Buffer.from(body),
  });
}

interface Spy {
  url: string;
  hits: string[];
}

async function listenSpy(): Promise<Spy> {
  const hits: string[] = [];
  const server = createServer((request, response) => {
    hits.push(request.url ?? "");
    response.writeHead(200);
    response.end();
  });
  spies.push(server);
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const address = server.address();
  if (address === null || typeof address === "string") {
    throw new Error("decide spy did not bind an IPv4 port");
  }
  return { url: `http://127.0.0.1:${String(address.port)}`, hits };
}

function closeServer(server: Server): Promise<void> {
  return new Promise((resolve, reject) => {
    server.close((error) => {
      if (error !== undefined) reject(error);
      else resolve();
    });
  });
}
