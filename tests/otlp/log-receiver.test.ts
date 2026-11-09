import { gzipSync } from "node:zlib";
import { describe, it, expect, afterEach } from "vitest";
import { create, toBinary } from "@bufbuild/protobuf";
import {
  DecisionAction,
  DecideResponseSchema,
  VerdictOutcome,
  VerdictSchema,
} from "../../src/generated";
import { startVerdictLogReceiver } from "../../src/otlp/log-receiver";
import {
  DECIDE_RESPONSE_PAYLOAD_TYPE,
  encodeProbeLogExport,
  EVENT_FILTER_PAYLOAD_TYPE,
  REQUEST_ID_ATTRIBUTE,
  VERDICT_PAYLOAD_TYPE,
} from "../../src/otlp/log-codec";
import type { VerdictLogReceiver } from "../../src/otlp/log-receiver";

const receivers: VerdictLogReceiver[] = [];

afterEach(async () => {
  await Promise.all(receivers.splice(0).map((receiver) => receiver.close()));
});

describe("Verdict log receiver", () => {
  it("accepts a bytes Verdict and rejects a non-bytes body", async () => {
    const receiver = await start();
    const verdict = create(VerdictSchema, {
      id: "sagashop.p4.ship-requires-prior-charge:v1:order-1001",
      outcome: VerdictOutcome.VIOLATE,
    });
    const body = toBinary(VerdictSchema, verdict);
    const identity = await post(receiver, handVerdictLog(body), {
      "content-encoding": "identity",
    });
    expect(identity.status).toBe(200);
    expect(receiver.verdicts()).toHaveLength(1);
    expect(receiver.verdicts()[0]?.id).toBe(verdict.id);
    expect(receiver.verdicts()[0]?.outcome).toBe(VerdictOutcome.VIOLATE);

    const gzipped = await post(receiver, gzipSync(handVerdictLog(body)), {
      "content-encoding": "gzip",
    });
    expect(gzipped.status).toBe(200);
    expect(receiver.verdicts()).toHaveLength(2);

    const bare = await post(
      receiver,
      encodeProbeLogExport({
        payloadType: VERDICT_PAYLOAD_TYPE,
        body,
      }),
    );
    expect(bare.status).toBe(200);

    const textBody = await post(
      receiver,
      encodeProbeLogExport({
        payloadType: VERDICT_PAYLOAD_TYPE,
        body: "not protobuf bytes",
      }),
    );
    expect(textBody.status).toBe(400);
    expect(receiver.verdicts()).toHaveLength(3);
  });

  it("stores a DecideResponse without treating it as a Verdict, and rejects an Event Filter that does not decode", async () => {
    const receiver = await start();
    const response = create(DecideResponseSchema, {
      requestId: "req-1",
      action: DecisionAction.DENY,
    });
    const decide = await post(
      receiver,
      encodeProbeLogExport({
        payloadType: DECIDE_RESPONSE_PAYLOAD_TYPE,
        body: toBinary(DecideResponseSchema, response),
        attributes: [{ key: REQUEST_ID_ATTRIBUTE, value: "req-1" }],
      }),
    );
    const malformed = await post(
      receiver,
      encodeProbeLogExport({
        payloadType: DECIDE_RESPONSE_PAYLOAD_TYPE,
        body: new Uint8Array([1, 2, 3]),
      }),
    );
    const textFilter = await post(
      receiver,
      encodeProbeLogExport({
        payloadType: EVENT_FILTER_PAYLOAD_TYPE,
        body: "not protobuf bytes",
      }),
    );
    const truncated = await post(
      receiver,
      encodeProbeLogExport({
        payloadType: EVENT_FILTER_PAYLOAD_TYPE,
        body: Uint8Array.of(0x08, 0x80),
      }),
    );
    expect(decide.status).toBe(200);
    expect(malformed.status).toBe(400);
    expect(textFilter.status).toBe(400);
    expect(truncated.status).toBe(400);
    expect(receiver.verdicts()).toEqual([]);
    expect(receiver.filterStore().get()).toBeUndefined();
  });

  it("rejects an encoding other than identity or gzip", async () => {
    const receiver = await start();
    const response = await post(receiver, new Uint8Array([1]), {
      "content-encoding": "deflate",
    });
    expect(response.status).toBe(415);
    expect(receiver.verdicts()).toEqual([]);
  });
});

async function start(): Promise<VerdictLogReceiver> {
  const receiver = await startVerdictLogReceiver();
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

/** Explicit tags, not encodeProbeLogExport, so the decoder is not only self-checked. */
function handVerdictLog(verdict: Uint8Array): Uint8Array {
  const anyBytes = frame(7, verdict);
  const recordBody = frame(5, anyBytes);
  const payload = utf8(VERDICT_PAYLOAD_TYPE);
  const key = utf8("sentinel.payload.type");
  const anyString = frame(1, payload);
  const attribute = concat([frame(1, key), frame(2, anyString)]);
  const record = concat([recordBody, frame(6, attribute)]);
  const scope = frame(2, record);
  const resource = frame(2, scope);
  return frame(1, resource);
}

function frame(field: number, payload: Uint8Array): Uint8Array {
  if (payload.byteLength > 127) {
    throw new Error(`fixture field ${String(field)} is longer than 127 bytes`);
  }
  return concat([Uint8Array.of((field << 3) | 2, payload.byteLength), payload]);
}

function utf8(value: string): Uint8Array {
  return new TextEncoder().encode(value);
}

function concat(parts: Uint8Array[]): Uint8Array {
  const length = parts.reduce((sum, part) => sum + part.byteLength, 0);
  const out = new Uint8Array(length);
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.byteLength;
  }
  return out;
}
