import { describe, it, expect } from "vitest";
import { create } from "@bufbuild/protobuf";
import {
  DecisionAction,
  DecideRequestSchema,
  DecideResponseSchema,
  EventFilterSchema,
  ProducerEventSchema,
} from "../../src/generated";
import { ProbeClient } from "../../src/client/probe-client";
import { createFilterStore } from "../../src/client/filter-store";
import type { EventFilter } from "../../src/generated";

function makeFilter(epoch: bigint | undefined): EventFilter {
  return create(EventFilterSchema, { epoch, specifications: [] });
}

function makeEvent(id: string, kind: string) {
  return create(ProducerEventSchema, {
    id,
    kind,
    schemaVersion: "sentinel.model.v1",
  });
}

describe("filter-store reference-swap semantics (S2)", () => {
  it("get returns undefined before first set", () => {
    const store = createFilterStore();
    expect(store.get()).toBeUndefined();
    expect(store.getEpoch()).toBeUndefined();
  });

  it("set returns true on first set and swaps the reference", () => {
    const store = createFilterStore();
    const f = makeFilter(5n);
    expect(store.set(f)).toBe(true);
    expect(store.get()).toBe(f); // exact reference identity
    expect(store.getEpoch()).toBe(5n);
  });

  it("set returns false when epoch is unchanged (no swap)", () => {
    const store = createFilterStore();
    const f = makeFilter(5n);
    store.set(f);
    expect(store.set(makeFilter(5n))).toBe(false);
    // original reference still held
    expect(store.get()).toBe(f);
  });

  it("set returns true when epoch changes and swaps reference", () => {
    const store = createFilterStore();
    store.set(makeFilter(5n));
    const newFilter = makeFilter(6n);
    expect(store.set(newFilter)).toBe(true);
    expect(store.get()).toBe(newFilter);
  });

  it("shouldRefresh returns true when no filter held", () => {
    const store = createFilterStore();
    expect(store.shouldRefresh()).toBe(true);
    expect(store.shouldRefresh(1n)).toBe(true);
  });

  it("shouldRefresh returns false when newEpoch is undefined and filter exists", () => {
    const store = createFilterStore(makeFilter(5n));
    expect(store.shouldRefresh()).toBe(false);
  });

  it("shouldRefresh returns true when epoch differs", () => {
    const store = createFilterStore(makeFilter(5n));
    expect(store.shouldRefresh(6n)).toBe(true);
    expect(store.shouldRefresh(5n)).toBe(false);
  });

  it("never mutates held filter in place — stable reference survives mid-flow set", () => {
    const store = createFilterStore();
    const f1 = makeFilter(5n);
    store.set(f1);
    // caller snapshots the filter
    const snapshot = store.get();
    // mid-flow: a new filter arrives
    store.set(makeFilter(6n));
    // snapshot is still the old reference (stable for the in-flight flow)
    expect(snapshot).toBe(f1);
    expect(store.get()).not.toBe(f1);
  });
});

describe("ProbeClient", () => {
  it("currentFilter returns undefined before first refresh", () => {
    const client = new ProbeClient({
      sourceHandle: "gateway.tool-calls",
      sentinelBaseUrl: "http://sentinel.local:7070",
    });
    expect(client.currentFilter()).toBeUndefined();
    expect(client.acknowledgedEpoch()).toBeUndefined();
  });

  it("setFilter swaps filter and acknowledgedEpoch stamps", () => {
    const client = new ProbeClient({
      sourceHandle: "gateway.tool-calls",
      sentinelBaseUrl: "http://sentinel.local:7070",
    });
    const f = makeFilter(42n);
    expect(client.setFilter(f)).toBe(true);
    expect(client.currentFilter()).toBe(f);
    expect(client.acknowledgedEpoch()).toBe(42n);
  });

  it("setFilter with same epoch returns false (no-op)", () => {
    const client = new ProbeClient({
      sourceHandle: "gateway.tool-calls",
      sentinelBaseUrl: "http://sentinel.local:7070",
    });
    client.setFilter(makeFilter(42n));
    expect(client.setFilter(makeFilter(42n))).toBe(false);
  });

  it("refreshOnEpoch guards against no-op when epoch unchanged", () => {
    const client = new ProbeClient({
      sourceHandle: "gateway.tool-calls",
      sentinelBaseUrl: "http://sentinel.local:7070",
    });
    client.setFilter(makeFilter(42n));
    expect(client.refreshOnEpoch(42n)).toBe(false);
    expect(client.refreshOnEpoch(43n)).toBe(true);
  });

  it("buildDecideRequest carries source_handle, filter_epoch, producer_event", () => {
    const client = new ProbeClient({
      sourceHandle: "gateway.tool-calls",
      sentinelBaseUrl: "http://sentinel.local:7070",
    });
    client.setFilter(makeFilter(7n));
    const event = makeEvent("evt-1", "approval.granted");
    const req = client.buildDecideRequest(event, "req-1", "idem-1", 5000n);
    expect(req.requestId).toBe("req-1");
    expect(req.idempotencyKey).toBe("idem-1");
    expect(req.sourceHandle).toBe("gateway.tool-calls");
    expect(req.filterEpoch).toBe(7n);
    expect(req.producerEvent).toBe(event);
    expect(req.remainingTransportBudgetNanoseconds).toBe(5000n);
  });

  it("buildDecideRequest omits remainingTransportBudgetNanoseconds when undefined", () => {
    const client = new ProbeClient({
      sourceHandle: "gateway.tool-calls",
      sentinelBaseUrl: "http://sentinel.local:7070",
    });
    client.setFilter(makeFilter(7n));
    const event = makeEvent("evt-1", "approval.granted");
    const req = client.buildDecideRequest(event, "req-1", "idem-1", undefined);
    expect(req.remainingTransportBudgetNanoseconds).toBeUndefined();
  });

  it("buildDecideRequest omits filterEpoch when no filter held", () => {
    const client = new ProbeClient({
      sourceHandle: "gateway.tool-calls",
      sentinelBaseUrl: "http://sentinel.local:7070",
    });
    const event = makeEvent("evt-1", "approval.granted");
    const req = client.buildDecideRequest(event, "req-1", "idem-1", 1000n);
    expect(req.filterEpoch).toBeUndefined();
  });

  it("initialFilter seeds the store", () => {
    const f = makeFilter(99n);
    const client = new ProbeClient({
      sourceHandle: "gateway.tool-calls",
      sentinelBaseUrl: "http://sentinel.local:7070",
      initialFilter: f,
    });
    expect(client.currentFilter()).toBe(f);
    expect(client.acknowledgedEpoch()).toBe(99n);
  });

  it("decideFunc returns the installed DecideResponse", async () => {
    const client = new ProbeClient({
      sourceHandle: "gateway.tool-calls",
      sentinelBaseUrl: "http://sentinel.local:7070",
    });
    const request = create(DecideRequestSchema, { requestId: "req-1" });
    await expect(client.decideFunc()(request)).rejects.toThrow(
      "DecideResponse receiver is not configured",
    );
    const response = create(DecideResponseSchema, {
      requestId: "req-1",
      action: DecisionAction.DENY,
    });
    client.setDecisions({
      decide: async () => response,
    });
    const got = await client.decideFunc()(request);
    expect(got).toBe(response);
    expect(got.action).toBe(DecisionAction.DENY);
  });

  it("is detect-only without a decision source: holds Filters, decideFunc rejects", async () => {
    const client = new ProbeClient({ sourceHandle: "gateway.tool-calls" });
    expect(client.setFilter(makeFilter(3n))).toBe(true);
    expect(client.acknowledgedEpoch()).toBe(3n);
    const request = create(DecideRequestSchema, { requestId: "req-1" });
    await expect(client.decideFunc()(request)).rejects.toThrow(
      "DecideResponse receiver is not configured",
    );
  });

  it("reads the decision source passed to the constructor", async () => {
    const response = create(DecideResponseSchema, {
      requestId: "req-1",
      action: DecisionAction.PERMIT,
    });
    const client = new ProbeClient(
      { sourceHandle: "gateway.tool-calls" },
      { decide: async () => response },
    );
    const request = create(DecideRequestSchema, { requestId: "req-1" });
    await expect(client.decideFunc()(request)).resolves.toBe(response);
  });
});
