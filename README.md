# TypeScript Probe SDK for Sentinel

[![CI](https://github.com/emet-labs/sentinel-probe-ts/actions/workflows/ci.yml/badge.svg)](https://github.com/emet-labs/sentinel-probe-ts/actions/workflows/ci.yml)
[![License: MPL-2.0](https://img.shields.io/badge/License-MPL--2.0-informational.svg)](LICENSE)

The TypeScript Probe SDK for [Sentinel](https://github.com/emet-labs) — instrument a
Node.js application as a Sentinel **Probe**: the in-process component that reports what your
application really did, as Events, and receives Sentinel's Verdicts and Event Filters in
return.

Sentinel verifies cross-system action sequences against Specifications you declare, using
recorded evidence rather than logs and dashboards. A Probe is how your code joins that
contract. Missing evidence is never a pass: until Sentinel can show it has seen everything
a source emitted, a Verdict that depends on that source stays Inconclusive.

## Requirements

- Node.js 24 or later.
- A [Sentinel](https://github.com/emet-labs) deployment on the same host as the Probe.
  The receiver uses the IPv4 loopback address `127.0.0.1`. Start it before Sentinel,
  following the order below.

## Installation

The package is not yet on npm. Until it is, build it from this repository (see the
development environment below) and consume it from your project. The generated protobuf
types are committed, so a bare clone builds with no code generator.

## Quickstart

The Probe wire is OTLP/HTTP protobuf, in both directions:

- each ended OTel span is exported as one Event to Sentinel's `POST /v1/traces`, with the
  `x-sentinel-source-handle` header naming your source;
- completeness signals go to `POST /v1/logs` on the same base URL, with the same
  `x-sentinel-source-handle` header;
- Sentinel posts Verdicts and published Event Filters as OTLP logs to the Probe's loopback
  log receiver.

Start the Probe and its log receiver first. Then start Sentinel with
`SENTINEL_PROBE_LOG_URL` set to the receiver's full `http://127.0.0.1:<port>/v1/logs`
URL, and publish the Specification only after the receiver is listening. Sentinel reads
this URL once at startup and does not retry a failed Filter push. If the receiver's port
changes when the Probe restarts, restart Sentinel with the new URL and publish again.
One Sentinel process has one Probe log URL, so only one Probe process receives these
Verdicts and Event Filters today.

Both ingest routes require a source handle admitted by your Sentinel deployment; replace
`checkout-service` below with that handle. A missing header returns HTTP 401; an unknown
handle returns HTTP 403, and neither stores evidence. A completeness record's
`sentinel.source_handle` must match the header; the SDK exporter sets both.

When your operator configures API authentication (`SENTINEL_API_TOKENS_FILE`), every
route also needs a client token: pass `bearerToken` in `otlp` and to
`createCompletenessExporter`, and the SDK sends it as `Authorization: Bearer`. A loopback
Sentinel without a token file needs none. A blank token is refused when the exporter is
built.

Sentinel accepts `Content-Type: application/x-protobuf`, with identity or gzip encoding.
OTLP/JSON, OTLP/gRPC and other encodings are unsupported (HTTP 415 on the HTTP route).
An invalid span can refuse the whole request during decoding, including an unknown
`sentinel.*` attribute. Admission conflicts may instead return HTTP 200 with nonzero
`partial_success.rejected_spans`; this is still a failed export for completeness.
The OTel span name becomes the Event kind.

```ts
import { randomUUID } from "node:crypto";
import {
  createCompletenessExporter,
  createCompletenessHeartbeat,
  createProbeTracer,
  createSequenceAllocator,
  startVerdictLogReceiver,
} from "@sentinel/probe-sdk";

const sentinelBaseUrl = "http://127.0.0.1:8080";
const sourceHandle = "checkout-service";

// The loopback log receiver: point Sentinel's SENTINEL_PROBE_LOG_URL at receiver.url.
// Each Event Filter it receives replaces the Filter held in receiver.filterStore().
const receiver = await startVerdictLogReceiver({ port: 4319 });

// One sequence allocator per source (see "Sequence numbers and completeness").
const sequence = createSequenceAllocator();

// Drops Events the held Event Filter does not select; exports kept spans in full, and
// stamps sentinel.sequence.epoch and sentinel.sequence.number when each span starts.
const probe = createProbeTracer({
  tracerName: sourceHandle,
  otlp: { sentinelBaseUrl, sourceHandle },
  filterStore: receiver.filterStore(),
  sequence,
});

// Declares this source's completeness on POST /v1/logs.
const heartbeat = createCompletenessHeartbeat({
  source: sequence,
  filterStore: receiver.filterStore(),
  exporter: createCompletenessExporter({ sentinelBaseUrl, sourceHandle }),
  onError: (error) => console.error(error),
});
heartbeat.start();

const span = probe.tracer.startSpan("checkout.charge.completed", {
  attributes: {
    "sentinel.event.id": randomUUID(),
    "sentinel.schema.version": "1.0.0",
    "sentinel.acknowledged_filter_epoch": Number(receiver.filterStore().getEpoch() ?? 0n),
    "sentinel.claimed_sensitivity": "SENSITIVITY_INTERNAL",
    "order.id": "order-1001",
  },
});
// ... the work the Specification watches ...
span.end();

// On a clean exit: flush the exports, then send the final completeness report.
await probe.shutdown();
await heartbeat.shutdown();
await receiver.close();
```

Every exported OTel span carries `sentinel.event.id`, `sentinel.schema.version`,
`sentinel.acknowledged_filter_epoch` (0 until the first Event Filter arrives),
`sentinel.claimed_sensitivity` (a `Sensitivity` name other than `SENSITIVITY_UNSPECIFIED`)
and the two sequence attributes. A causal predecessor goes in `sentinel.parent.event.id`,
or in a link's own `sentinel.event.id`. An OTel span that breaks this contract is refused
before anything is sent: `span.end()` throws `ProbeSpanExportError` (or
`SpanIdPredecessorError`), and `probe.exportRefusals()` keeps the refusal. A span id
never stands in for a missing Event id.

The receiver swaps each Event Filter Sentinel publishes into `receiver.filterStore()` (a
no-op when the epoch is unchanged or older). The tracer drops an Event the held Filter does not
select, but exports each kept span in full, with every attribute. `applyFilter` projects
a `ProducerEvent` if you need the attribute projection.

Start Probe spans as roots, or stamp the parent's Event id in
`sentinel.parent.event.id`: an ambient OTel parent without that Event id is refused.

### Enforcement gate

The gate is in the SDK, but Sentinel does not answer decision requests yet (see Status).

```ts
import type { ReadableSpan } from "@opentelemetry/sdk-trace-base";
import {
  enforcementGate,
  generateIdempotencyKey,
  generateRequestId,
  producerEventFromProbeSpan,
} from "@sentinel/probe-sdk";

// `ended` is the ReadableSpan a SpanProcessor.onEnd receives; pass your processor in
// EmissionOptions.spanProcessors. Ask before the action becomes irreversible.
async function mayProceed(ended: ReadableSpan): Promise<boolean> {
  const outcome = await enforcementGate(
    producerEventFromProbeSpan(ended),
    receiver.filterStore().get(),
    undefined, // or an absolute monotonic deadline in nanoseconds
    {
      decide: (request) => receiver.decide(request),
      nowMonotonicNs: () => process.hrtime.bigint(),
      acceptedFailModeFor, // the FailMode your deployment contracted per Specification
    },
    { sourceHandle, requestId: generateRequestId(), idempotencyKey: generateIdempotencyKey() },
  );
  // permit, fail-open-permit and no-filter proceed; deny, defer and fail-closed-deny do not.
  return ["permit", "fail-open-permit", "no-filter"].includes(outcome.kind);
}
```

## What the Probe does

| Module | Duty |
|---|---|
| `emission` | OTel spans become Events. `createProbeTracer` exports each ended OTel span to `POST /v1/traces`, dropping Events the held Filter does not select, exporting kept spans in full, and refusing a span that breaks the Event contract (`probeSpanAttributes`, `producerEventFromProbeSpan`, `spanToEvent`). `createSequenceAllocator` numbers the Events |
| `otlp` | The loopback log receiver for Verdicts, Event Filters and DecideResponses (`startVerdictLogReceiver`), and completeness signals on `POST /v1/logs` (`createCompletenessHeartbeat`, `createCompletenessExporter`) |
| `client` | Holds the versioned Event Filter for your source (`createFilterStore`) |
| `filter` | Explicit `ProducerEvent` projection — drops attributes no Specification needs. Never samples (`applyFilter`) |
| `enforcement` | The blocking decision — permit / deny / defer, with per-Specification fail modes and a monotonic latency budget (`enforcementGate`). Not answered yet: see Status |
| `config` | Source Tier resolution from deployment config, never hard-coded (`loadSourceTierConfig`, `tierForHandle`) |

## Sequence numbers and completeness

To show it has seen everything a source emitted, Sentinel needs two things from the
source:

- **Sequence numbers.** Every exported Event carries `sentinel.sequence.epoch`, its
  Sequence Epoch, and `sentinel.sequence.number`: 1, 2, 3, … within that epoch.
- **Completeness signals.** A `ProducerCompletenessSignal` on `POST /v1/logs` declares, for
  the current epoch, `last_emitted` (the highest number allocated) and `complete_through`
  (the highest number up to which every Event was exported successfully), with the Filter
  epoch the Probe acknowledges. The source's Watermark advances from these signals.

The SDK provides both:

- `createSequenceAllocator(options?)` returns a `SequenceAllocator`. Create one per source
  and pass it as `EmissionOptions.sequence`. The tracer then allocates a slot when each
  OTel span starts, before the Event Filter runs, and stamps both sequence attributes. An
  OTel span that already carries both keeps them, so you can reserve a slot with
  `allocate()` ahead of its Event and stamp it on the span yourself.
- After each export the tracer marks the slot. An export succeeded only when Sentinel
  answered HTTP 2xx with no rejected spans (`partial_success.rejected_spans` absent or 0);
  anything else marks the slot failed. An Event the Event Filter drops is marked filtered.
- `createCompletenessHeartbeat(options)` returns a `CompletenessHeartbeat`. After `start()`
  it reports the allocator's declaration every 15 seconds by default; `report()` sends one
  on demand. It acknowledges the FilterStore's epoch (0 before the first Event Filter),
  sends one signal at a time, and restates the previous signal when nothing has changed.

**`complete_through` never runs ahead of the evidence.** It advances only across a
contiguous run of successful exports. A failed export, an OTel span that never ends, and
today an Event the Event Filter dropped each hold it below that slot: the epoch stays open
and the Verdicts that depend on this source stay Inconclusive instead of passing. The
allocator does not retry. Re-export the identical Event and call `markExported(slot)`.

**The epoch rolls after a declared close.** A signal whose `complete_through` equals
`last_emitted` is a declared close, and Sentinel accepts nothing more in that epoch. The
allocator seals it, and the next allocation opens a new epoch: the greater of the previous
epoch plus one and the clock's Unix milliseconds. Expect a new Sequence Epoch after every
quiet period. If Sentinel has not yet accepted the previous epoch's final declaration
under the Filter epoch the Probe now acknowledges, the heartbeat restates it before the
first signal of the new epoch.

**A restarted process needs a strictly greater epoch.** By default the first epoch is the
clock's Unix milliseconds. If your clock can step backwards across a restart, persist the
last epoch and pass it as `previousEpoch`: the allocator then starts at the greater of the
clock and `previousEpoch + 1`, and refuses an explicit `epoch` that is not greater than
`previousEpoch`. Without it, a clock that stepped backwards yields an epoch that Sentinel
refuses with HTTP 409.

**Idle sources.** `declareIdle()` reports the source as intentionally idle. The next
allocation, or `declareActive()`, makes it active again.

**`stop()` and `shutdown()`.** `stop()` cancels the schedule and sends nothing more: use it
when the process must go silent. `shutdown()` waits for a running report and sends one
final report, which is a declared close only if every slot was exported. On a clean exit,
shut the tracer down first so its exports settle, then call `shutdown()`.

## Status

- **Detect-only.** Sentinel ingests Events, evaluates Specifications and reports Verdicts.
  It blocks nothing.
- **Decide is not served.** Sentinel answers no decision requests today. When an enforcing
  Specification selects an Event, the gate asks the log receiver for a DecideResponse and
  waits for the effective blocking budget in whole milliseconds (no wait under 1 ms):
  the smallest Enforcement Latency Budget among the selecting Specifications, capped
  by your deadline, sent as the request's Transport Budget. No answer
  arrives, so the gate then resolves by its fail mode: `fail-closed-deny` when one of
  those Specifications is fail-closed and your deployment accepted that,
  `fail-open-permit` otherwise.
- **One wire.** OTLP/HTTP protobuf, as described above, is the only Probe wire.
- **Unversioned.** There is no release yet, and no compatibility guarantee before one: the
  API and the wire may still change. A `0.1.0` package manifest is not a release.

A Specification with no blocking budget or a zero budget resolves by fail mode at once.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). This repository is a published mirror; pull
requests are reviewed and re-landed upstream.

## License

[MPL-2.0](LICENSE)

## Development environment (this mirror): Devbox + just

This repository pins its own toolchain — `devbox.json` + `devbox.lock` — and every task
runs inside it, the same convention as the Sentinel source repository:

    devbox install        # once; resolves devbox.lock
    devbox shell          # then `just --list` for the recipes

`build`, `test`, `lint` and `fmt-check` reuse the canonical gate names of the source
repository, scoped to this one language.

The toolchain is tested with Devbox 0.19.0. Devbox release installs are a launcher that
runs `DEVBOX_USE_VERSION` when it is set, so `export DEVBOX_USE_VERSION=0.19.0` keeps you
on the tested version.
