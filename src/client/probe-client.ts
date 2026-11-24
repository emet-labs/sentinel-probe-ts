import { create } from "@bufbuild/protobuf";
import type {
  EventFilter,
  ProducerEvent,
  DecideRequest,
  DecideResponse,
} from "../generated";
import { DecideRequestSchema } from "../generated";
import { createFilterStore, type FilterStore } from "./filter-store";

/** OTLP log receiver the gate reads. It does not dial the Decide RPC. */
export interface DecisionSource {
  decide(request: DecideRequest): Promise<DecideResponse>;
}

export interface ProbeClientConfig {
  sourceHandle: string; // the Probe's source_handle, used in DecideRequest.source_handle
  // The OTLP base URL the host passes to its exporter. ProbeClient never dials it.
  sentinelBaseUrl?: string;
  initialFilter?: EventFilter; // optional seed (e.g. from local cache) before first refresh
}

export class ProbeClient {
  private readonly store: FilterStore;
  private readonly config: ProbeClientConfig;
  private decisions: DecisionSource | undefined;

  /**
   * `decisions` is the OTLP log receiver the gate reads (or any `DecisionSource`
   * in tests). Without one the client is detect-only: it holds Filters, and
   * `decideFunc` rejects, so the gate applies its fail mode and never permits.
   */
  constructor(config: ProbeClientConfig, decisions?: DecisionSource) {
    this.config = config;
    this.store = createFilterStore(config.initialFilter);
    this.decisions = decisions;
  }

  /** Current EventFilter for this source (may be undefined before first refresh). Stable reference. */
  currentFilter(): EventFilter | undefined {
    return this.store.get();
  }

  /** Acknowledged filter epoch (ProducerEvent.acknowledged_filter_epoch). */
  acknowledgedEpoch(): bigint | undefined {
    return this.store.getEpoch();
  }

  /**
   * Swap in a new EventFilter reference. Returns true if actually updated (first set or a
   * strictly newer epoch). An equal epoch is a no-op; an older or epoch-less Filter is
   * refused and the held one kept (see FilterStore for the full epoch order).
   * Source of the new filter is out of scope for the SDK core: in v1 the filter is pushed
   * to the Probe (ADR-0006). The SDK exposes setFilter(filter) for the host to call when the
   * push arrives; refreshOnEpoch is the guard that no-ops unless the epoch is newer.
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

  /**
   * Install the OTLP log receiver `decideFunc` reads. Replaces any previous
   * source. Does not open a connection.
   */
  setDecisions(source: DecisionSource): void {
    this.decisions = source;
  }

  /**
   * Gate dependency. Returns the DecideResponse the installed receiver decoded
   * for `request.requestId`. Does not call SentinelDecisionService/Decide.
   * With no receiver installed it rejects, and the gate applies its fail mode.
   */
  decideFunc(): (request: DecideRequest) => Promise<DecideResponse> {
    return (request) => {
      const source = this.decisions;
      if (source === undefined) {
        return Promise.reject(
          new Error("DecideResponse receiver is not configured"),
        );
      }
      return source.decide(request);
    };
  }
}
