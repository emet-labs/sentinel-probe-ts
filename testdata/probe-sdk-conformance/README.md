# Probe SDK conformance fixtures

This directory is the language-neutral test contract for handwritten Probe behavior. The
protobuf files and ADR-0023/0024 are authoritative; these fixtures record examples of that
contract and do not replace the wire schema. TypeScript is consulted only where those
authorities are silent.

`manifest-v1.json` is the only discovery entry point. Version 1.0.0 is the previous
version: it accepts `spec_match`, `int128`, and `enforcement_gate`, rejects unknown fields
and tokens, and rejects duplicate JSON object keys at every depth. All integers are
canonical base-10 strings. Adding a field, suite, or operation requires a new format
version and coordinated updates to every SDK loader.

Version 1.1.0 registers the `otlp_signal` suite. Its cases are the golden requests in
`testdata/otlp/`, named by path, so a loader cannot skip the wire. Protobuf bytes stay in
those files. A case marked `reject` must fail in every loader. The checker still accepts
version 1.0.0 documents as the previous version and rejects a loader that does not
implement `otlp_signal`.

Version 1.3.0 registers the `sequence_completeness` suite (#461): the Probe-side Sequence
allocator and completeness heartbeat every SDK exports. Suite-document versions are claimed
per suite kind in advance. The manifest version is assigned at merge: the greater of the
previous manifest version plus one minor and the highest suite version listed. The manifest
version can therefore skip a version that a suite document claims.

Version 1.2.0 holds the `decision_wait` and `filter_store` suites (#464), and manifest 1.4.0
lists them. Every SDK runs both through its production code: the log receiver and its
decision adapter, and the FilterStore. Only the timer or the clock is injected.

Version 1.5.0 is the `decision_wait` suite again (#535, #536), and manifest 1.5.0 lists it. It
adds a remaining budget under 1 ms, the `close` step and the adapter field `asks`. The 1.2.0
`decision_wait` document stays accepted as the previous version, and it keeps every budget a
whole number of milliseconds.

Version 1.6.0 holds the `decision_wait` and `otlp_signal` suites again (#489), and manifest 1.6.0
lists them. The 1.5.0 `decision_wait` and 1.1.0 `otlp_signal` documents stay accepted as the
previous versions.

- `otlp_signal` adds two `DecideResponse` goldens. `decide-response-split.bin` answers
  `req-split-1` with Deny and two per-Specification records, `spec-permit` (Permit) and
  `spec-deny` (Deny); a loader asserts both. `decide-response-unspecified.bin` answers
  `req-unspecified-1` with an unspecified aggregate action. Sentinel's encoder refuses to send it;
  it is a hostile fixture. Its row is `reject: true` and still carries its `decide_response`
  body, so `decision_wait` can read its request id. A `decide_response` row rejects exactly when
  an action in it is `unspecified`, and `unspecified` appears on no other row. Each loader runs
  a rejected row through its production inbound refusal: Go `otlp.DecodeInboundLogs`, Python
  `decode_return_logs` (`UnspecifiedDecisionAction`), the JVM `OtlpCodec.decodeInbound`
  (`UnspecifiedDecisionAction`), Elixir `Codec.decode_probe_logs` (`{:decision_refused, …}`),
  .NET `OtlpLogReceiver.Ingest` (400), Rust `decode_inbound_logs` (`unspecified-action`), and
  TypeScript a POST to a loopback `startVerdictLogReceiver` (400).
- `decision_wait` adds a required `expected.delivery`: `"accepted"` or `"refused"`, the
  receiver's answer to every delivery of the case, or null when no step delivers. It is
  `"refused"` exactly when the answer golden is a rejected `otlp_signal` row. A runner asserts it
  (HTTP 200 or 400, or Python's `accept()` returning or raising). A refused answer is never an
  answer: a matching refusal fails the pending wait at once (the fail mode for a gate case,
  `error` for an adapter case), a refusal delivered before the ask arms nothing, and every later
  ask for that request id fails the same way without arming. The cases
  `unspecified-action-fails-the-pending-wait`, `adapter-unspecified-action-fails-the-pending-wait`
  and `adapter-stored-refusal-is-an-error` pin that, and `per-specification-decisions` pins that
  a gate takes the aggregate Deny of the split golden, not the first record or the record of the
  first Filter entry. What a Probe does when the aggregate action and the records disagree is not
  decided, and no vector pins it.

`enforcement_gate` stays 1.0.0 and adds `unspecified-action`: a decider answering unspecified
fails closed with the reason `unspecified-action`.

`sequence-completeness-v1.json` holds two case shapes, told apart by their keys, with ids
unique across both:

- A **scenario** case (`id`, `start`, `steps`) drives one allocator and one heartbeat
  against an injected clock (`clock_unix_ms`; nanoseconds are milliseconds × 10^6), an
  injected Filter-epoch reader and an injected send function. The step `op`s are
  `allocate`, `export_ok`, `export_fail`, `filter_drop`, `set_filter_epoch`, `clock`,
  `idle`, `active`, `tick` (`report()`), `shutdown` and `restart` (a new allocator and
  heartbeat; `previous_epoch: "inherit"` passes the old allocator's epoch, and on
  `expect_error` the old pair stays in use). `tick` and `shutdown` list one `send` outcome
  per signal sent, the expected signals in order, and the expected filtered ranges. For
  every expected signal a loader asserts every listed field, the presence of
  `last_emitted`, `complete_through` and `acknowledged_filter_epoch` (including zero), the
  clock domain `unix`, an uncertainty of 0, and `restates_previous`. `restates_previous`
  is true exactly when the signal, re-encoded with the previous sent signal's
  `producer_reported_at` nanoseconds, is byte-identical to that previous signal's
  encoding. `expect_error` names a stable error code: `epoch-not-greater`,
  `sequence-overflow` or `filter-epoch-regressed`.
- A **partial-success** case (`id`, `response_hex`, and `rejected_spans` or
  `undecodable: true`) pins how every SDK reads an `ExportTraceServiceResponse` body. An
  export succeeded only on HTTP 2xx with `rejected_spans` 0 (absent counts as 0); an
  undecodable 2xx body is a failure.

`decision-wait-v1.json` pins how long a Probe waits for a `DecideResponse` log. Each case
names its `request_id` and an `answer` golden (`../otlp/decide-response.bin`, which answers
`req-charge-1` with Deny). `before_ask: ["deliver"]` delivers the answer to the receiver
before the ask. `on_wait` lists what happens once the wait is armed: `deliver` delivers the
answer, then `expire` fires the expiry; `close` closes the receiver instead, which fails the
wait (the fail mode for a gate case, `error` for an adapter case). `expected.armed_wait_ns` is
the wait the receiver arms, or null when it arms none. There are two case shapes:

- `via: "gate"` runs the production gate with the receiver's adapter as its decision
  dependency. The fields are the `enforcement_gate` fields, and the gate reads its clock
  exactly twice. `expected` holds the outcome `kind`, `decide_calls` and the request's
  `remaining_transport_budget_ns`, which is also the armed wait. No `reason` is pinned.
- `via: "adapter"` calls the adapter directly with `remaining_transport_budget_ns` (null
  is absent). `expected.result` is the answer's action or `error`. An absent budget, or one
  under 1 ms, arms no wait and is an error unless the answer was already delivered. `asks`
  (a decimal of 2 or more, absent meaning 1) repeats the same ask that many times: every ask
  returns `expected.result`, and only the first may arm a wait, because the answer is kept.
  `asks` needs a delivered answer.

A runner asserts the outcome, that the wait was armed exactly once for `armed_wait_ns` or
never, and, for a gate case, `decide_calls`, the request's budget and that the gate's clock
script was fully consumed. Each SDK maps the steps onto its own seam:

| SDK | `deliver` | `expire` | `close` | Armed |
|---|---|---|---|---|
| TypeScript | POST to the receiver from the `decisionTimer` | call `expire()` | `receiver.close()` from the `decisionTimer`; `afterEach` does not close it again | `decisionTimer` called once with `armed_wait_ns` |
| Go | `ServeHTTP` in-process from the `DecisionTimer` | return an already-fired channel | `r.Close()` from the `DecisionTimer`, which returns a channel that never fires | `DecisionTimer` called once with `armed_wait_ns` |
| Python | `accept()` on the first receiver clock read | the clock reads `anchor + armed - 1`, then `anchor + armed` | `close()` on the first receiver clock read; only that read is consumed | the first read is the arm; the wait expires at `anchor + armed` and not before. The `expire` reads are consumed only when no answer was delivered |
| JVM | POST to `logUrl` from `DecisionTimer.arm` | call `onExpire()` | `close()` from `DecisionTimer.arm` | `arm` called once with `armed_wait_ns` |
| .NET | `Ingest` from the `TimeProvider`'s `CreateTimer` | fire the timer callback | `Dispose()` from the `TimeProvider`'s `CreateTimer` | one timer created with a due time of `armed_wait_ns` |
| Elixir | POST to the receiver origin from `decision_timer:` | send `{:decision_timeout, ref}` | `Receiver.stop/1` from `decision_timer:` | `decision_timer:` called once with `armed_wait_ns` in milliseconds |

A remaining budget under 1 ms counts as elapsed in every SDK (#536): no wait is armed, and the
ask fails unless an answer is already stored. TypeScript and Elixir timers cannot wait less
than 1 ms, and waiting past the budget is worse than failing early. An armed wait in a case
is still a whole number of milliseconds: a 1.5 ms wait runs 1.5 ms in Go, the JVM and Python,
but about 1 ms in TypeScript, Elixir and on .NET's system clock. That wait never outlives the
budget, so it is not a gap, but no vector arms one. A gate case's remaining budget is at least
1 ns, because the gate does not ask with none left.

Two differences are allowed, and no vector pins them:

- **An answer at the instant of expiry.** Go, Python and Elixir re-read the stored answer
  after their wait wakes, so an answer stored before the waiter re-acquires the store wins.
  TypeScript, the JVM and .NET take the first completion. Go cannot take the first completion
  without replacing its channel timer seam, because `select` picks at random when both
  channels are ready, and `answer-before-expiry` relies on the re-read. The difference lives
  inside one scheduling instant, and either outcome is a real Sentinel answer or the fail
  mode, never a missing answer turned into a permit. The checker refuses an
  `expire`-then-`deliver` vector.
- **An ask after Elixir's `stop/1`.** The stored answers go with the receiver's process, so an
  ask after `stop/1` is `{:error, :closed}` even for an id that was answered. Every other SDK
  still returns a stored answer after close. Both are an answer or the fail mode.

`filter-store-v1.json` pins the Filter-epoch order. A case seeds the store with `initial`
(or nothing) and runs `set` and `should_refresh` steps. Each Filter is `{label, epoch}`: the
label is its single `specification_id`, and the epoch is a decimal string below 2^64 or null
(absent). A `set` step asserts the returned `applied`, the held Filter's label and the
held epoch's presence and value, and that the held Filter is the one last applied (Elixir
compares the term). A `set` at an epoch equal to the held one lists no `applied`: it pins
only the held label and epoch, so the case holds whatever #534 decides, and a runner stops
asserting the held reference for the rest of that case. A `should_refresh` step asserts the
returned boolean.

Beyond the schema, the checker recomputes these two suites. For `decision_wait` it
recomputes the gate's remaining budget and requires `armed_wait_ns` to equal it, requires
`on_wait` to be empty exactly when no wait is armed (a budget under 1 ms arms none, nor does a
stored answer or refusal), and derives each expected outcome and `delivery` from the answer
golden, the request id and the fail mode. It refuses `close` with an answer as its outcome,
`asks` without a delivered answer or matching refusal, a refused golden in a document before
1.6.0, and `["deliver","expire"]` after a matching refusal, which cannot tell a refused wait from
an expired one. For `filter_store` it replays the epoch
order over every step, and it refuses an equal epoch with a different label, so #534's open
case cannot be written into a vector. `tools/test-probe-sdk-conformance-checker.py` breaks
committed vectors one at a time and asserts the checker refuses each.

Beyond the schema, the checker proves that the vectors pin the never-ahead invariant
without any SDK. Each expected `complete_through` must equal the contiguous run, from 1,
of slots that earlier `export_ok` steps named for that epoch. A slot dropped by the Event
Filter does not count until #542. Each `last_emitted` must equal the highest number an
earlier `allocate` returned for that epoch. `restates_previous` must agree with the listed
fields. In `sequence_completeness`, Sequence epochs, sequence numbers and Filter epochs stay
at or below 2^53 − 1, so the TypeScript loader can execute every vector.

The files are handwritten and reviewed. Generated protobuf output must never be copied here.
Absolute `local_deadline_ns` values are process-local monotonic values; only relative
`remaining_transport_budget_ns` values may enter a DecideRequest.

## Epoch chain in `sequence_completeness` (ADR-0024 amendment, `formal/wire-spec.md`)

Wire fields 8-11 of `ProducerCompletenessSignal` (`predecessor_epoch`, `sealed_at`,
`superseded`, `attempted`) are asserted by four optional keys of an expected signal:
`attempted` (decimal), `predecessor_epoch` and `sealed_at_ns` (decimal, or `null` when the
field must be absent) and `superseded` (`false` means absent). A loader asserts exactly the
keys a vector lists. The step `op` `attempt` is a hook entry that fails before allocation
(`NoteAttempt` only); `allocate` is a hook entry that succeeds, so a loader calls
`NoteAttempt` and then `Allocate`. The step `op` `allocate_pending` (C2 amendment of
2026-11-15) is the `Allocate` half of an entry an earlier `attempt` step already counted: a
loader calls `Allocate` only, with no `NoteAttempt`, and asserts the `expect`ed slot. An
`attempt` followed by `allocate_pending` is the race window, and a `tick` between them must
not seal. An epoch seals only when `attempted == last_emitted` as well as
`complete_through == last_emitted`, so the checker also refuses `sealed_at` on a row whose
`attempted` is above `last_emitted`, and a listed null `sealed_at` on a row that is closed
(`complete_through == last_emitted == attempted`). The previous-epoch re-send now carries `superseded` and
`sealed_at`, so it is no longer a byte restatement of the closing row
(`restates_previous: false`). The checker refuses `attempted < last_emitted`, a predecessor
not below the epoch, `sealed_at` on an unclosed row or after the report, and `superseded`
without `sealed_at`. A Probe built without the feature has no vector: its absence is the
legacy encoding, covered by each SDK's own tests.

The `otlp_signal` golden `completeness-chain.bin` carries the four epoch-chain fields on a
closed, superseded row (`predecessor_epoch`, `sealed_at_ns`, `superseded`, `attempted`; all
optional keys of the case's `completeness` object). `completeness-order.bin` stays the
legacy-shaped golden with none of them, so a decoder must accept both. A loader asserts a
chain key only when the case lists it.

## The executed-vector count (#489)

A loader that silently stops running a vector must fail the gate, so `just test` counts what
each SDK executed instead of reading its test sources.

- With `SENTINEL_CONFORMANCE_REPORT_DIR` set, every conformance test writes
  `<dir>/<sdk>/<suite kind>/<part>.json`, where `<sdk>` is one of `typescript`, `python`, `go`,
  `jvm`, `dotnet`, `elixir` and `rust`, and `<part>` matches `[A-Za-z0-9._-]+` (one per test
  function or parametrized case). The content is exactly
  `{"manifest_version", "format_version", "executed": [ids]}`.
- An id is listed only once its assertions passed, and the part is written at the end of the
  test through a temporary file and a rename, so a failing test reports nothing. Unset, nothing
  is written: mirrors and ad-hoc runs are unchanged.
- `tools/check-probe-sdk-conformance.py --executed DIR` validates the contract and then reads
  the reports. The expected matrix is every manifest suite for every SDK, except
  `enforcement_gate` and `decision_wait` for Rust (ADR-0032 addendum); a suite a later manifest
  adds is required from all seven by default. It fails on a missing SDK, suite or report, an
  unknown directory, part or key, an id reported in two parts, a missing or extra id, and a
  wrong `manifest_version` or `format_version`. On success it removes the directory.
- `just test` passes a fresh directory per invocation (`.generated/conformance/<uuid>`), so a
  report from an earlier run is never read: missing evidence fails. The malformed corpus is not
  counted.
