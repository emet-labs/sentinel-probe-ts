import { describe, it, expect } from "vitest";
import fc from "fast-check";
import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import {
  DeliveryMode,
  EventFilterSchema,
  EventMatchSchema,
  ProducerEventSchema,
  SpecificationFilterSchema,
  type EventFilter,
  type ProducerEvent,
} from "../../src/generated";
import { applyFilter } from "../../src/filter/apply-filter";
import { createFilterStore } from "../../src/client/filter-store";
import {
  decodeProbeLogExport,
  encodeProbeLogExport,
  EVENT_FILTER_PAYLOAD_TYPE,
} from "../../src/otlp/log-codec";

// Pinned like apply-filter.property.test.ts: fast-check's default seed reads
// the wall clock. A dropped kind stays dropped on every draw (ADR-0006
// relevance, never sampling).
const PROPERTY_RUN_PARAMETERS = { seed: 0, numRuns: 200 } as const;

const SHIP_KIND = "sagashop.order.ship.requested";

const droppedKindArb = fc
  .string({ minLength: 1, maxLength: 12 })
  .map((text) => `kind.${text}`);

describe("received Event Filter drops stay dropped", () => {
  it("a kind outside the ship filter stays dropped", () => {
    fc.assert(
      fc.property(droppedKindArb, (dropped) => {
        const held = holdFromLog(filterKeeping(SHIP_KIND));
        const event = producer(dropped);
        expect(applyFilter(event, held)).toBeNull();
        expect(applyFilter(event, held)).toBeNull();
        expect(applyFilter(producer(SHIP_KIND), held)).not.toBeNull();
      }),
      PROPERTY_RUN_PARAMETERS,
    );
  });
});

function filterKeeping(kind: string): EventFilter {
  return create(EventFilterSchema, {
    epoch: 1n,
    specifications: [
      create(SpecificationFilterSchema, {
        specificationId: "sagashop.p4.ship-requires-prior-charge",
        specificationVersion: "v1",
        eventMatch: create(EventMatchSchema, {
          eventKinds: [kind],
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

/** Decode the same log bytes the Probe receiver accepts, then replace the store. */
function holdFromLog(filter: EventFilter): EventFilter {
  const records = decodeProbeLogExport(
    encodeProbeLogExport({
      payloadType: EVENT_FILTER_PAYLOAD_TYPE,
      body: toBinary(EventFilterSchema, filter),
    }),
  );
  const record = records[0];
  if (record === undefined || record.body.kind !== "bytes") {
    throw new Error("filter log did not decode to bytes");
  }
  if (record.payloadType !== EVENT_FILTER_PAYLOAD_TYPE) {
    throw new Error("filter log payload type was lost");
  }
  const decoded = fromBinary(EventFilterSchema, record.body.value);
  const store = createFilterStore();
  if (!store.set(decoded)) {
    throw new Error("filter store did not replace");
  }
  const held = store.get();
  if (held === undefined) {
    throw new Error("filter store is empty after replace");
  }
  return held;
}
