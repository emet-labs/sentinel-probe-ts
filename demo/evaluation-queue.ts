/**
 * Settling on sentinel-periphery's evaluation worker (#454).
 *
 * An OTLP/HTTP 200 from periphery means the evidence is stored, not that it
 * was evaluated: evaluation and the Probe push run on the worker after the
 * response, and back-to-back posts coalesce into one pass over the latest
 * store. `GET /v1/evaluations/queue` serves the worker's counters. A reader
 * that must see what its own earlier posts formed reads `requested` once,
 * then polls until `completed` reaches it. The route carries counts only:
 * no Verdict id and no Binding value. `not_evaluable_specifications` may be
 * `null` (a store fault: unknown, never zero, #755); these helpers do not read it.
 *
 * `dashboard/e2e/support/evaluation-queue.ts` is a deliberate near-copy for
 * the browser specs, which cannot import across the package boundary. Keep
 * the two in step.
 */

/** `GET /v1/evaluations/queue`, as periphery serves it. */
export interface EvaluationQueue {
  requested: number;
  completed: number;
  idle: boolean;
  passes: number;
  coalesced: number;
  failed_passes: number;
  pushes: { sent: number; failed: number; unchanged: number; owed: number };
}

/** A refusal to settle: the route failed, or the deadline passed. */
export class EvaluationNotSettled extends Error {
  override name = "EvaluationNotSettled";
}

export interface SettleOptions {
  /** Aborts the reads, as a role's shutdown signal does. */
  signal?: AbortSignal;
  /** Give up after this long. Default 30 s. */
  deadlineMs?: number;
  /** Wait between reads. Default 10 ms. */
  pollMs?: number;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function counter(value: unknown, name: string): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new EvaluationNotSettled(
      `GET /v1/evaluations/queue: ${name} is not a count`,
    );
  }
  return value;
}

/** Reads `GET /v1/evaluations/queue` once. */
export async function readEvaluationQueue(
  base: string | URL,
  signal?: AbortSignal,
): Promise<EvaluationQueue> {
  const url = new URL("/v1/evaluations/queue", base);
  const response = await fetch(url, signal === undefined ? {} : { signal });
  const text = await response.text();
  if (response.status !== 200) {
    throw new EvaluationNotSettled(
      `GET /v1/evaluations/queue returned ${String(response.status)}: ${text}`,
    );
  }
  const body: unknown = JSON.parse(text);
  if (!isRecord(body)) {
    throw new EvaluationNotSettled(
      `GET /v1/evaluations/queue: not an object: ${text}`,
    );
  }
  const pushes = isRecord(body.pushes) ? body.pushes : {};
  return {
    requested: counter(body.requested, "requested"),
    completed: counter(body.completed, "completed"),
    idle: body.idle === true,
    passes: counter(body.passes, "passes"),
    coalesced: counter(body.coalesced, "coalesced"),
    failed_passes: counter(body.failed_passes, "failed_passes"),
    pushes: {
      sent: counter(pushes.sent, "pushes.sent"),
      failed: counter(pushes.failed, "pushes.failed"),
      unchanged: counter(pushes.unchanged, "pushes.unchanged"),
      owed: counter(pushes.owed, "pushes.owed"),
    },
  };
}

/**
 * Resolves once every evaluation requested before this call has finished,
 * pushes included, and returns the counters that showed it. A request made
 * after the first read is not waited for.
 *
 * @throws {EvaluationNotSettled} when the route fails or `deadlineMs` passes.
 */
export async function evaluationSettled(
  base: string | URL,
  options: SettleOptions = {},
): Promise<EvaluationQueue> {
  const deadlineMs = options.deadlineMs ?? 30_000;
  const pollMs = options.pollMs ?? 10;
  const started = performance.now();
  const first = await readEvaluationQueue(base, options.signal);
  const target = first.requested;
  let last = first;
  while (last.completed < target) {
    if (performance.now() - started > deadlineMs) {
      throw new EvaluationNotSettled(
        `evaluations did not settle within ${String(deadlineMs)} ms: completed ${String(last.completed)} of ${String(target)}`,
      );
    }
    await new Promise((resolve) => setTimeout(resolve, pollMs));
    last = await readEvaluationQueue(base, options.signal);
  }
  return last;
}
