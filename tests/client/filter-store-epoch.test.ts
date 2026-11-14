import { describe, it, expect } from "vitest";
import { create } from "@bufbuild/protobuf";
import {
  EventFilterSchema,
  SpecificationFilterSchema,
  type EventFilter,
} from "../../src/generated";
import { createFilterStore } from "../../src/client/filter-store";

const U63_MAX = (1n << 63n) - 1n;
const U63 = 1n << 63n;
const U64_MAX = (1n << 64n) - 1n;

/** A Filter whose single specification id is `label`, so a test can tell references apart. */
function filter(label: string, epoch: bigint | undefined): EventFilter {
  return create(EventFilterSchema, {
    epoch,
    specifications: [
      create(SpecificationFilterSchema, {
        specificationId: label,
        specificationVersion: "v1",
      }),
    ],
  });
}

describe("filter-store epoch order (#464)", () => {
  it("first set applies whatever the epoch", () => {
    for (const epoch of [7n, 0n, undefined]) {
      const store = createFilterStore();
      const first = filter("first", epoch);
      expect(store.set(first)).toBe(true);
      expect(store.get()).toBe(first);
      expect(store.getEpoch()).toBe(epoch);
    }
  });

  it("equal epoch with identical content is a no-op that keeps the held reference", () => {
    const store = createFilterStore();
    const held = filter("a", 5n);
    store.set(held);
    expect(store.set(filter("a", 5n))).toBe(false);
    expect(store.get()).toBe(held);
  });

  it("a strictly higher epoch replaces", () => {
    const store = createFilterStore();
    store.set(filter("a", 5n));
    const next = filter("b", 6n);
    expect(store.set(next)).toBe(true);
    expect(store.get()).toBe(next);
  });

  it("a lower epoch is refused and the held Filter kept", () => {
    const store = createFilterStore();
    const held = filter("a", 5n);
    store.set(held);
    expect(store.set(filter("b", 4n))).toBe(false);
    expect(store.get()).toBe(held);
    expect(store.getEpoch()).toBe(5n);
  });

  it("epoch 0 after a higher epoch is refused; a higher epoch after 0 replaces", () => {
    const store = createFilterStore();
    const held = filter("a", 3n);
    store.set(held);
    expect(store.set(filter("zero", 0n))).toBe(false);
    expect(store.get()).toBe(held);

    const zeroStore = createFilterStore();
    zeroStore.set(filter("zero", 0n));
    const one = filter("one", 1n);
    expect(zeroStore.set(one)).toBe(true);
    expect(zeroStore.get()).toBe(one);
  });

  it("an epoch-less Filter after an epoch-bearing one is refused, including epoch 0", () => {
    for (const epoch of [5n, 0n]) {
      const store = createFilterStore();
      const held = filter("a", epoch);
      store.set(held);
      expect(store.set(filter("none", undefined))).toBe(false);
      expect(store.get()).toBe(held);
    }
  });

  it("an epoch-bearing Filter replaces an epoch-less one; epoch-less after epoch-less is a no-op", () => {
    const store = createFilterStore();
    const none = filter("none", undefined);
    store.set(none);
    expect(store.set(filter("other", undefined))).toBe(false);
    expect(store.get()).toBe(none);
    const zero = filter("zero", 0n);
    expect(store.set(zero)).toBe(true);
    expect(store.get()).toBe(zero);
  });

  it("orders epochs as unsigned 64-bit values", () => {
    const store = createFilterStore();
    expect(store.set(filter("a", U63_MAX))).toBe(true);
    expect(store.set(filter("b", U63))).toBe(true);
    const top = filter("c", U64_MAX);
    expect(store.set(top)).toBe(true);
    expect(store.set(filter("d", U63))).toBe(false);
    expect(store.get()).toBe(top);
  });

  it("a seeded store refuses a regression", () => {
    const seeded = filter("seed", 9n);
    const store = createFilterStore(seeded);
    expect(store.set(filter("old", 8n))).toBe(false);
    expect(store.get()).toBe(seeded);
  });

  it("a refused set does not move later comparisons", () => {
    const store = createFilterStore();
    store.set(filter("a", 5n));
    expect(store.set(filter("b", 2n))).toBe(false);
    expect(store.set(filter("c", 3n))).toBe(false);
    expect(store.shouldRefresh(4n)).toBe(false);
    const six = filter("d", 6n);
    expect(store.set(six)).toBe(true);
    expect(store.get()).toBe(six);
  });

  it("shouldRefresh is true only for a strictly newer epoch", () => {
    expect(createFilterStore().shouldRefresh(0n)).toBe(true);
    expect(createFilterStore().shouldRefresh()).toBe(true);
    expect(createFilterStore(filter("none", undefined)).shouldRefresh(1n)).toBe(
      true,
    );
    const store = createFilterStore(filter("a", 5n));
    expect(store.shouldRefresh()).toBe(false);
    expect(store.shouldRefresh(4n)).toBe(false);
    expect(store.shouldRefresh(5n)).toBe(false);
    expect(store.shouldRefresh(6n)).toBe(true);
    const high = createFilterStore(filter("b", U63));
    expect(high.shouldRefresh(U63_MAX)).toBe(false);
    expect(high.shouldRefresh(U64_MAX)).toBe(true);
  });
});
