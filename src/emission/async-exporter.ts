import type { ReadableSpan } from "@opentelemetry/sdk-trace-base";
import { ProtobufTraceSerializer } from "@opentelemetry/otlp-transformer";
import { diag } from "@opentelemetry/api";
import { partialSuccessOf, rejectedSpans } from "../otlp/partial-success";
import type { SequenceAllocator, SequenceSlot } from "./sequence";
import { ProbeSpanExportError } from "./span-to-event";

export type ProbeDeliveryErrorKind =
  | "transport"
  | "http"
  | "rejected"
  | "duplicate-event-id"
  | "undecodable"
  | "encode"
  | "queue-overflow"
  | "flush-timeout"
  | "closed";

/**
 * An Event that was accepted for export but did not reach Sentinel. Its
 * Sequence slot is FAILED, so `complete_through` never passes it.
 */
export class ProbeDeliveryError extends ProbeSpanExportError {
  constructor(
    readonly kind: ProbeDeliveryErrorKind,
    message: string,
    readonly details: {
      /** HTTP status; 0 or absent when there was no response. */
      status?: number;
      /** The response body, truncated, for diagnosing a refusal. */
      responseBody?: string;
      attempts?: number;
      cause?: unknown;
    } = {},
  ) {
    super(message);
    this.name = "ProbeDeliveryError";
  }
}

/** Tuning for the bounded asynchronous exporter. Every field has a default. */
export interface AsyncExportOptions {
  /**
   * Maximum Events waiting to be sent. Overflow policy: the Event that does
   * not fit is dropped (newest first), its slot is marked FAILED and
   * `onError` receives a `queue-overflow` error. Default 2048.
   */
  queueSize?: number;
  /** Maximum Events per POST. Default 16. */
  maxBatchSize?: number;
  /** Attempts per POST, counting the first, on transport errors. Default 4. */
  maxAttempts?: number;
  /** First retry delay in ms; doubles per attempt with jitter. Default 100. */
  initialBackoffMs?: number;
  /** Cap on the retry delay in ms. Default 2000. */
  maxBackoffMs?: number;
  /** Per-request timeout in ms. A timeout is a transport error. Default 10000. */
  requestTimeoutMs?: number;
  /**
   * How long `flush()` (and so `shutdown()`) waits for the queue to drain.
   * Events still queued then are marked FAILED. Default 10000.
   */
  flushTimeoutMs?: number;
  /** Injected for tests. Defaults to the global `fetch`. */
  fetch?: typeof fetch;
  /** Injected for tests. Defaults to `setTimeout`. */
  sleep?: (ms: number) => Promise<void>;
}

interface Item {
  span: ReadableSpan;
  slot: SequenceSlot | undefined;
}

const MAX_BODY_CHARS = 512;

/**
 * Bounded queue and single sender for ended spans. `enqueue` never blocks
 * and never throws; every outcome ends in `markExported` or `markFailed` on
 * the span's slot. Retries cover transport errors only: an HTTP response,
 * even a 5xx, is final, because Sentinel answered.
 *
 * Duplicate Event id policy: when Sentinel refuses a second delivery of an
 * Event id it holds (`evidence_conflict` / `identity_conflict`), the error
 * kind is `duplicate-event-id`, the slot stays FAILED, `complete_through`
 * never passes it, and nothing is retried. Missing evidence never looks
 * complete. Any other rejection (`slot_conflict`, a closed boundary) also
 * stays FAILED.
 */
export class SpanExportQueue {
  private readonly queue: Item[] = [];
  private draining: Promise<void> | undefined;
  private closed = false;
  private readonly cfg: Required<
    Omit<AsyncExportOptions, "fetch" | "sleep">
  > & { fetch: typeof fetch; sleep: (ms: number) => Promise<void> };

  constructor(
    private readonly url: string,
    private readonly headers: Record<string, string>,
    private readonly sequence: SequenceAllocator | undefined,
    private readonly onError: (error: Error) => void,
    options: AsyncExportOptions = {},
  ) {
    this.cfg = {
      queueSize: positive(options.queueSize, 2048),
      maxBatchSize: positive(options.maxBatchSize, 16),
      maxAttempts: positive(options.maxAttempts, 4),
      initialBackoffMs: options.initialBackoffMs ?? 100,
      maxBackoffMs: options.maxBackoffMs ?? 2000,
      requestTimeoutMs: positive(options.requestTimeoutMs, 10_000),
      flushTimeoutMs: positive(options.flushTimeoutMs, 10_000),
      fetch: options.fetch ?? fetch,
      sleep: options.sleep ?? sleepMs,
    };
  }

  enqueue(span: ReadableSpan, slot: SequenceSlot | undefined): void {
    if (this.closed) {
      this.fail(
        [{ span, slot }],
        new ProbeDeliveryError("closed", "exporter is shut down"),
      );
      return;
    }
    if (this.queue.length >= this.cfg.queueSize) {
      this.fail(
        [{ span, slot }],
        new ProbeDeliveryError(
          "queue-overflow",
          `export queue full (${String(this.cfg.queueSize)}); Event dropped and its slot marked failed`,
        ),
      );
      return;
    }
    this.queue.push({ span, slot });
    this.kick();
  }

  /** Resolves when the queue is empty and nothing is in flight, or on timeout. */
  async flush(): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<"timeout">((resolve) => {
      timer = setTimeout(() => resolve("timeout"), this.cfg.flushTimeoutMs);
    });
    const idle = (async (): Promise<"idle"> => {
      while (this.queue.length > 0 || this.draining !== undefined) {
        this.kick();
        await this.draining;
      }
      return "idle";
    })();
    const winner = await Promise.race([idle, timeout]);
    clearTimeout(timer);
    if (winner === "timeout") {
      const abandoned = this.queue.splice(0);
      if (abandoned.length > 0) {
        this.fail(
          abandoned,
          new ProbeDeliveryError(
            "flush-timeout",
            `flush timed out; ${String(abandoned.length)} queued Events marked failed`,
          ),
        );
      }
    }
  }

  /** Drain, then refuse further Events (they are marked FAILED). */
  async shutdown(): Promise<void> {
    await this.flush();
    this.closed = true;
  }

  private kick(): void {
    if (this.draining !== undefined) return;
    this.draining = this.run().finally(() => {
      this.draining = undefined;
      if (this.queue.length > 0) this.kick();
    });
  }

  private async run(): Promise<void> {
    // Yield once so Events ended in the same tick share a POST.
    await Promise.resolve();
    while (this.queue.length > 0) {
      await this.send(this.queue.splice(0, this.cfg.maxBatchSize));
    }
  }

  /** Never throws. */
  private async send(batch: Item[]): Promise<void> {
    try {
      const failure = await this.post(batch.map((item) => item.span));
      if (failure === undefined) {
        for (const item of batch) {
          if (item.slot !== undefined) this.sequence?.markExported(item.slot);
        }
        return;
      }
      if (batch.length > 1 && failure.kind !== "transport") {
        // One refused Event must not fail its neighbours: resend one by one.
        for (const item of batch) await this.send([item]);
        return;
      }
      this.fail(batch, failure);
    } catch (error) {
      this.fail(
        batch,
        new ProbeDeliveryError("encode", String(error), { cause: error }),
      );
    }
  }

  private async post(
    spans: ReadableSpan[],
  ): Promise<ProbeDeliveryError | undefined> {
    let body: Uint8Array | undefined;
    try {
      body = ProtobufTraceSerializer.serializeRequest(spans);
    } catch (error) {
      return new ProbeDeliveryError(
        "encode",
        `cannot encode spans: ${String(error)}`,
        {
          cause: error,
        },
      );
    }
    if (body === undefined) {
      return new ProbeDeliveryError("encode", "cannot encode spans");
    }
    const payload = new Uint8Array(body);
    let last: unknown;
    for (let attempt = 1; attempt <= this.cfg.maxAttempts; attempt += 1) {
      let status: number;
      let bytes: Uint8Array;
      try {
        const response = await this.cfg.fetch(this.url, {
          method: "POST",
          headers: {
            ...this.headers,
            "content-type": "application/x-protobuf",
          },
          body: payload,
          signal: AbortSignal.timeout(this.cfg.requestTimeoutMs),
        });
        status = response.status;
        bytes = new Uint8Array(await response.arrayBuffer());
      } catch (error) {
        last = error;
        if (attempt < this.cfg.maxAttempts) {
          await this.cfg.sleep(this.backoff(attempt));
        }
        continue;
      }
      if (status < 200 || status > 299) {
        const text = new TextDecoder().decode(bytes).slice(0, MAX_BODY_CHARS);
        return new ProbeDeliveryError(
          "http",
          `Sentinel answered HTTP ${String(status)}: ${text}`,
          { status, responseBody: text, attempts: attempt },
        );
      }
      try {
        const partial = partialSuccessOf(bytes);
        if (partial !== undefined) {
          // Same warning OTel's own exporter logs; the demo roles read it.
          diag.warn(
            "Received Partial Success response:",
            JSON.stringify({
              rejectedSpans: Number(partial.rejectedSpans),
              errorMessage: partial.errorMessage,
            }),
          );
        }
        const rejected = rejectedSpans(bytes);
        if (rejected === 0n) return undefined;
        // A second delivery of an Event id Sentinel already holds is refused
        // deterministically (never retried), and the slot stays FAILED: that
        // slot number never reached Sentinel as an Event, so completeness
        // through it would be overstated.
        const duplicate = isDuplicateEventIdRefusal(partial?.errorMessage);
        return new ProbeDeliveryError(
          duplicate ? "duplicate-event-id" : "rejected",
          duplicate
            ? `Sentinel already holds an Event under this id and refused the redelivery (${partial?.errorMessage ?? ""}); the slot stays FAILED`
            : `Sentinel rejected ${String(rejected)} span(s) in an HTTP ${String(status)} response`,
          { status, attempts: attempt },
        );
      } catch (error) {
        return new ProbeDeliveryError(
          "undecodable",
          "Sentinel's 2xx response body did not decode",
          { status, attempts: attempt, cause: error },
        );
      }
    }
    return new ProbeDeliveryError(
      "transport",
      `export failed after ${String(this.cfg.maxAttempts)} attempt(s): ${
        last instanceof Error ? last.message : String(last)
      }`,
      { attempts: this.cfg.maxAttempts, cause: last },
    );
  }

  private backoff(attempt: number): number {
    const exp = Math.min(
      this.cfg.maxBackoffMs,
      this.cfg.initialBackoffMs * 2 ** (attempt - 1),
    );
    return exp * (0.5 + Math.random() / 2);
  }

  private fail(items: Item[], error: ProbeDeliveryError): void {
    for (const item of items) {
      if (item.slot !== undefined) this.sequence?.markFailed(item.slot);
    }
    try {
      this.onError(error);
    } catch {
      // A throwing callback must not break the sender.
    }
  }
}

/** `evidence_conflict` / `identity_conflict`: Sentinel holds this Event id already. */
function isDuplicateEventIdRefusal(message: string | undefined): boolean {
  return (
    message !== undefined &&
    (message.includes("evidence_conflict") ||
      message.includes("identity_conflict"))
  );
}

function positive(value: number | undefined, fallback: number): number {
  return value !== undefined && Number.isFinite(value) && value > 0
    ? Math.floor(value)
    : fallback;
}

function sleepMs(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
