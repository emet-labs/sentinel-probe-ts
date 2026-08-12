import type { Transport } from "@connectrpc/connect";
import { create } from "@bufbuild/protobuf";
import type { EventFilter, ProducerEvent, DecideRequest } from "../generated";
import { DecideRequestSchema } from "../generated";
import { createFilterStore, type FilterStore } from "./filter-store";
import { createSentinelTransport } from "./transport";

export interface ProbeClientConfig {
  sourceHandle: string; // the Probe's source_handle, used in DecideRequest.source_handle
  sentinelBaseUrl: string; // Sentinel decision endpoint base URL
  initialFilter?: EventFilter; // optional seed (e.g. from local cache) before first refresh
}

export class ProbeClient {
  private readonly store: FilterStore;
  private readonly config: ProbeClientConfig;

  constructor(config: ProbeClientConfig, transport?: Transport) {
    this.config = config;
    this.store = createFilterStore(config.initialFilter);
    // transport is injected; if not provided, create a default one (for convenience in tests)
    if (transport) {
      this.transport = transport;
    } else {
      this.transport = createSentinelTransport({
        baseUrl: config.sentinelBaseUrl,
      });
    }
  }

  private transport: Transport;

  /** Current EventFilter for this source (may be undefined before first refresh). Stable reference. */
  currentFilter(): EventFilter | undefined {
    return this.store.get();
  }

  /** Acknowledged filter epoch (ProducerEvent.acknowledged_filter_epoch). */
  acknowledgedEpoch(): bigint | undefined {
    return this.store.getEpoch();
  }

  /**
   * Swap in a new EventFilter reference. Returns true if actually updated (epoch changed or first set).
   * Source of the new filter is out of scope for the SDK core: in v1 the filter is pushed
   * to the Probe (ADR-0006). The SDK exposes setFilter(filter) for the host to call when the
   * push arrives; refreshOnEpoch is the guard that no-ops when the epoch is unchanged.
   */
  setFilter(filter: EventFilter): boolean {
    return this.store.set(filter);
  }

  refreshOnEpoch(newEpoch?: bigint): boolean {
    return this.store.shouldRefresh(newEpoch);
  }

  /** Build a DecideRequest against the held filter epoch. */
  buildDecideRequest(
    event: ProducerEvent,
    requestId: string,
    idempotencyKey: string,
    remainingBudgetNs: bigint | undefined,
  ): DecideRequest {
    const epoch = this.store.getEpoch();
    return create(DecideRequestSchema, {
      requestId,
      idempotencyKey,
      sourceHandle: this.config.sourceHandle,
      filterEpoch: epoch,
      producerEvent: event,
      remainingTransportBudgetNanoseconds: remainingBudgetNs,
    });
  }

  /** Expose the transport for the enforcement gate to create a Connect client. */
  getTransport(): Transport {
    return this.transport;
  }
}
