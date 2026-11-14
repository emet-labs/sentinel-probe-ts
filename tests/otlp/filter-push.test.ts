import { createServer, type Server } from "node:http";
import { describe, it, expect, afterEach } from "vitest";
import { create, toBinary } from "@bufbuild/protobuf";
import {
  DeliveryMode,
  EventFilterSchema,
  EventMatchSchema,
  ProducerEventSchema,
  Sensitivity,
  SpecificationFilterSchema,
  type EventFilter,
  type ProducerEvent,
} from "../../src/generated";
import { applyFilter } from "../../src/filter/apply-filter";
import { createProbeTracer } from "../../src/emission/otel-bridge";
import {
  probeSpanAttributes,
  type ProbeSpanFields,
} from "../../src/emission/span-to-event";
import {
  startVerdictLogReceiver,
  type VerdictLogReceiver,
} from "../../src/otlp/log-receiver";
import {
  encodeProbeLogExport,
  EVENT_FILTER_PAYLOAD_TYPE,
} from "../../src/otlp/log-codec";

/** Sample CAT-1 trigger kind. A received filter that lists it keeps the span. */
const SHIP_KIND = "sagashop.order.ship.requested";
/** A kind the sample ship filter does not list, so relevance drops it. */
const OTHER_KIND = "sagashop.inventory.restock.completed";

interface Captured {
  body: Buffer;
}

const receivers: VerdictLogReceiver[] = [];
const servers: Server[] = [];

describe("Event Filter push", () => {
  afterEach(async () => {
    await Promise.all(receivers.splice(0).map((receiver) => receiver.close()));
    await Promise.all(servers.splice(0).map((server) => close(server)));
  });

  it("replaces the filter store and exports only a kept kind", async () => {
    const receiver = await start();
    const first = await postFilter(receiver, filterOf(1n, [SHIP_KIND]));
    expect(first.status).toBe(200);
    const held = requireFilter(receiver);
    expect(held.epoch).toBe(1n);
    expect(applyFilter(producer(SHIP_KIND), held)).not.toBeNull();
    expect(applyFilter(producer(OTHER_KIND), held)).toBeNull();

    const captured: Captured[] = [];
    const collector = await listen(captured);
    servers.push(collector);
    await exportPair(receiver, baseUrl(collector));
    expect(captured).toHaveLength(1);
    expect(captured[0]?.body.includes(Buffer.from(SHIP_KIND))).toBe(true);
    expect(captured[0]?.body.includes(Buffer.from(OTHER_KIND))).toBe(false);

    const refused = await post(
      receiver,
      encodeProbeLogExport({
        payloadType: EVENT_FILTER_PAYLOAD_TYPE,
        body: Uint8Array.of(0x08, 0x80),
      }),
    );
    expect(refused.status).toBe(400);
    expect(receiver.filterStore().get()?.epoch).toBe(1n);

    const second = await postFilter(receiver, filterOf(2n, [OTHER_KIND]));
    expect(second.status).toBe(200);
    const replaced = requireFilter(receiver);
    expect(replaced.epoch).toBe(2n);
    expect(replaced).not.toBe(held);
    expect(applyFilter(producer(SHIP_KIND), replaced)).toBeNull();
    expect(applyFilter(producer(OTHER_KIND), replaced)).not.toBeNull();

    const later: Captured[] = [];
    const nextCollector = await listen(later);
    servers.push(nextCollector);
    await exportPair(receiver, baseUrl(nextCollector));
    expect(later).toHaveLength(1);
    expect(later[0]?.body.includes(Buffer.from(OTHER_KIND))).toBe(true);
    expect(later[0]?.body.includes(Buffer.from(SHIP_KIND))).toBe(false);
  });

  it("keeps the held Filter when a reordered push carries an older epoch", async () => {
    const receiver = await start();
    const newer = await postFilter(receiver, filterOf(2n, [OTHER_KIND]));
    expect(newer.status).toBe(200);
    const held = requireFilter(receiver);
    // The push is accepted on the wire, but the store refuses the regression.
    const older = await postFilter(receiver, filterOf(1n, [SHIP_KIND]));
    expect(older.status).toBe(200);
    expect(receiver.filterStore().get()).toBe(held);
    expect(receiver.filterStore().getEpoch()).toBe(2n);
  });
});

function filterOf(epoch: bigint, eventKinds: string[]): EventFilter {
  return create(EventFilterSchema, {
    epoch,
    specifications: [
      create(SpecificationFilterSchema, {
        specificationId: "sagashop.p4.ship-requires-prior-charge",
        specificationVersion: "v1",
        eventMatch: create(EventMatchSchema, {
          eventKinds,
          projectedAttributeKeys: ["sagashop.order.id"],
          deliveryMode: DeliveryMode.SHIP_ASYNC,
        }),
      }),
    ],
  });
}

function producer(kind: string): ProducerEvent {
  return create(ProducerEventSchema, {
    id: "01f0c0ffee-event",
    kind,
    schemaVersion: "sagashop-contract-v1",
  });
}

function requireFilter(receiver: VerdictLogReceiver): EventFilter {
  const filter = receiver.filterStore().get();
  if (filter === undefined) {
    throw new Error("filter store was not replaced");
  }
  return filter;
}

async function start(): Promise<VerdictLogReceiver> {
  const receiver = await startVerdictLogReceiver();
  receivers.push(receiver);
  return receiver;
}

async function postFilter(
  receiver: VerdictLogReceiver,
  filter: EventFilter,
): Promise<Response> {
  return post(
    receiver,
    encodeProbeLogExport({
      payloadType: EVENT_FILTER_PAYLOAD_TYPE,
      body: toBinary(EventFilterSchema, filter),
    }),
  );
}

function post(
  receiver: VerdictLogReceiver,
  body: Uint8Array,
): Promise<Response> {
  return fetch(receiver.url, {
    method: "POST",
    headers: { "content-type": "application/x-protobuf" },
    body: Buffer.from(body),
  });
}

async function exportPair(
  receiver: VerdictLogReceiver,
  sentinelBaseUrl: string,
): Promise<void> {
  const probe = createProbeTracer({
    tracerName: "sagashop-order",
    otlp: { sentinelBaseUrl, sourceHandle: "sagashop-order" },
    filterStore: receiver.filterStore(),
  });
  try {
    endSpan(probe, SHIP_KIND, "01f0c0ffee-ship");
    endSpan(probe, OTHER_KIND, "01f0c0ffee-other");
    await probe.flush();
    expect(probe.exportRefusals()).toEqual([]);
  } finally {
    await probe.shutdown();
  }
}

function endSpan(
  probe: ReturnType<typeof createProbeTracer>,
  name: string,
  eventId: string,
): void {
  const fields: ProbeSpanFields = {
    eventId,
    sequenceEpoch: 7n,
    sequenceNumber: 1n,
    schemaVersion: "sagashop-contract-v1",
    acknowledgedFilterEpoch: 1n,
    claimedSensitivity: Sensitivity.INTERNAL,
  };
  const span = probe.tracer.startSpan(name, {
    attributes: probeSpanAttributes(fields),
  });
  span.end();
}

function listen(captured: Captured[]): Promise<Server> {
  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer) => {
      chunks.push(chunk);
    });
    request.on("end", () => {
      captured.push({ body: Buffer.concat(chunks) });
      response.writeHead(200, {
        "content-type": "application/x-protobuf",
        "content-length": "0",
      });
      response.end();
    });
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve(server));
  });
}

function baseUrl(server: Server): string {
  const address = server.address();
  if (address === null || typeof address === "string") {
    throw new Error("test collector did not bind");
  }
  return `http://127.0.0.1:${String(address.port)}`;
}

function close(server: Server): Promise<void> {
  return new Promise((resolve, reject) => {
    server.close((error) => {
      if (error !== undefined) reject(error);
      else resolve();
    });
  });
}
