# Changelog

## Unreleased

### Added

- `createSentinelProbe` takes `epochStateFile`. A Probe that shuts down cleanly records the
  Sequence Epoch Sentinel accepted as sealed, and the next start declares it as its
  predecessor. Such a restart needs no `rearm-activation`.

### Changed

- A `decide()` after `VerdictLogReceiver.close()` rejects at once with
  `Error("log receiver closed")` and arms no timer, unless an answer for its request id was
  already stored (#536).

## 0.2.0 - 2026-12-03

Pre-MVP milestone 1.

### Added

- `createSentinelProbe` takes `bearerToken` and presents it on the Event export and the
  completeness heartbeat. Before this, only the lower-level tracer and exporter took one, so
  the wired Probe could not reach a Sentinel that requires API authentication.

### Breaking

- The Connect transport is removed (#462). Sentinel serves no `SentinelDecisionService.Decide`
  RPC; the enforcement gate reads each DecideResponse from the OTLP log receiver (ADR-0040).
  - `createSentinelTransport` and `TransportOptions` are no longer exported, and
    `ProbeClient.getTransport()` is gone.
  - `new ProbeClient(config, transport)` becomes `new ProbeClient(config, decisions?)`, where
    `decisions` is a `DecisionSource` such as the `VerdictLogReceiver`. `setDecisions` still
    installs or replaces it. Without one the client is detect-only: it holds Filters, and
    `decideFunc()` rejects, so the gate applies its fail mode.
  - `ProbeClientConfig.sentinelBaseUrl` is optional. It is the OTLP base URL the host passes
    to its exporter; `ProbeClient` never dials it.
  - The `@connectrpc/connect` and `@connectrpc/connect-node` dependencies are removed.
