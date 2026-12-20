# Detailed guidance — flink-connector-gcp-cloudtasks

Module-scoped guidance, read when working in this module. Repository-wide rules
(build, workflow, version policy, licensing, package layout) stay in the root `AGENTS.md`.
This file holds the rules a session must follow; each decision's record — context, evidence,
declined alternatives — is the named ADR under `docs/adr/` or the docs page.

## Sink (`docs/adr/0048`, `docs/adr/0129`, `docs/adr/0134`, `docs/adr/0158`)

- **The eager, stateless writer is the default delivery mode.** Opt-in DataStream and Table
  `EXACTLY_ONCE` uses the staging writer and production committer from `docs/adr/0158`.
  Preserve immutable named envelopes, no sends before checkpoint completion, deadline checks before
  every send, strict fail-before-send expiry, and no Flink writer state. Reuse the v1
  `CloudTasksCommittableSerializer` compatibility contract when changing durable state.
  `CloudTasksStagedCreationLifecycleTest` pins operator restore/rescale and
  `CloudTasksStagedRecoveryITCase` exercises retained filesystem checkpoints and stop/savepoint recovery.
  Do not equate those fake-service tests with #1245's real-service acceptance.
  Keep the fixed-queue/failJob restrictions, v2beta3 retention readback and explicit out-of-guarantee
  expiry policies aligned with the DataStream recovery runbook.
- Use `docs/adr/0162` for the delivery order: implementation can start from ADR-0158 without a
  separate primitive performance pass. #1246's assessment is done: the mode keeps up at the
  measured rates, adds most of a checkpoint interval to task latency, ships `@Experimental`, and ADR-0104's
  p95 threshold does not apply to it (ADR-0162, 2026-09-24). Keep #1241's inconclusive result
  distinct from that sequencing decision.
- **One `CreateTask` RPC per record**; `BatchCreateTasks` was measured and declined on v2beta3
  (#937) and again on GA v2 after `google-cloud-tasks` 2.99.0 (#1590), both in `docs/adr/0129`
  — do not adopt a batch create without superseding that record. Re-check that ADR's
  re-evaluation triggers at every `libraries-bom` bump that moves `google-cloud-tasks`.
- No rate knobs and **no queue auto-creation** — pacing lives on the queue, and an auto-created
  queue would discard the throttling that is the reason to use the service. External HTTP and
  App Engine targets are separate serializer arms. OIDC vs OAuth is the external HTTP target's
  choice, so that builder rejects setting both; App Engine uses the task `oneof`'s internal
  request arm and optional same-project service/version/instance routing.
- **A task-level dispatch retry configuration is a static serializer setting** (`docs/adr/0218`):
  `withRetryConfig(RetryConfig)` on both target serializers and the `task.retry.*` Table keys.
  Send field 12 only when something is set — an empty `RetryConfig` replaces the queue's policy
  with Cloud Tasks' defaults — and never complete a partial one: unset fields take the service
  defaults, not the queue's, as ADR-0218's probes record. The Table layer rejects a written `0` for
  attempts, doublings or either backoff, which the service reads as unset; the shared
  `TaskRetryConfigChecks` refuses a minimum backoff above the maximum, counting an unset bound at
  the service default, and also runs in the staged envelope check.
  No per-row metadata column without superseding that ADR. The emulator drops field 12, so assert
  it on recorded requests, not on emulator readback.
- **Retries belong to one sink-owned loop in the eager writer or staged committer**, never gax `createTaskSettings`;
  `NOT_FOUND` keeps its separate short budget. A failed create parks with a due time; parked
  creates count against `maxInFlightTasks` and drop on close.
- Keep `CloudTasksCredentials` package-private in `sink.writer`; do not lift it to the module
  root to match its four siblings. They are `@Internal`-public only because sub-packages must
  import them (`docs/adr/0055`'s scope reading), and this module's one consumer
  (`DefaultTaskCreatorFactory`) shares its package — the
  [#1043](https://github.com/flink-gcp/flink-connector-gcp/issues/1043) review judged the
  divergence deliberate.
- **Transport sizing controls channel capacity** (`docs/adr/0134`): an explicit
  `channelPoolSize` resizes the production channel pool; unset leaves the client's default single
  channel, it is never derived from `maxInFlightTasks`, and beside `emulatorEndpoint` it is
  rejected — the emulator arm keeps its caller-owned single channel (`docs/adr/0081`, `0208`). gax retry
  and batching policy stay untouched; staged creates additionally carry an absolute per-attempt deadline. `ChannelPoolSettings` is class-level `@BetaApi` in the
  pinned gax — an internal call, tier-irrelevant under `docs/adr/0141`; reread it on a BOM bump.
- **Every Cloud Tasks gRPC channel holds a `GrpcEventLoops` lease** (`docs/adr/0208`, #2243): the
  production creator's client and the retention readback's client open through
  `GrpcEventLoops.open` with the lease applied to their settings, and the readback's client closes
  when its call returns. The emulator arm's client and its caller-owned channel come from
  `EmulatorChannels.openLeasedClient`, with `CloudTasksSettings`' transport defaults, and the
  channel closes after the client, on the failure path too. Do not hand that arm's target to gax through an instantiating
  provider instead: ADR-0208 records the two emulator setups it breaks. `CloudTasksEventLoopITCase` and `DefaultTaskCreatorFactoryTest` check that the channels
  run on the group and that closing releases it.
- **A production endpoint is a `ClientEndpoint`, never a second nullable beside the emulator's**
  (`docs/adr/0213`, #2489). `CloudTasksSinkConfig` and `DefaultTaskCreatorFactory` carry the one
  value; both the v2 creator and the v2beta3 retention readback take a service endpoint through
  their settings' `setEndpoint`, never on the transport provider, so a resized pool keeps it and
  gax's automatic switch to the mTLS host is off. That switch is not gax's experimental S2A path,
  which still applies to an endpoint whose target the default `cloudtasks.googleapis.com:443`
  contains (`docs/adr/0213`). Only an emulator skips the readback. The client library reads no
  emulator variable (google-cloud-tasks 2.104.0), so there is no emulator variable to refuse;
  re-check on a BOM bump before assuming so.
- Recheck the v2beta3 retention client on a BOM bump: `CloudTasksClient` and `CloudTasksSettings`
  are `@BetaApi` in the pinned SDK. ADR-0158 records this dependency; losing that surface
  requires a replacement retention readback or an explicit operator-verified deployment decision,
  never silently disabling the default check.
- Task naming: unnamed in the default eager mode; staged envelopes always carry a persisted name; `taskIdExtractor(...)` on the **sink builder**, key hashed
  SHA-256, `ALREADY_EXISTS` = success; do not treat the contradictory name-release estimates as a
  precise minimum retention guarantee.
  Use Google's documented `tombstoneTtl` semantics where that configuration applies, and direct
  users to the official creation and Queue references (`docs/adr/0154`).
  Do not require individual vendor confirmation or guarantees beyond the published specification;
  validate connector behavior within the supported configuration and recovery scope.
  `httpTarget(url)` uses the existing two-stage immutable schema
  API. `appEngineTarget(relativeUri)` returns a mutable builder: `withBody(...)` binds the body
  type, optional settings stay on that builder, and `build()` produces the immutable serializer.
  External HTTP bodies go
  out only under POST/PUT/PATCH; App Engine bodies only under POST/PUT, matching their distinct
  proto contracts. Queue-level `appEngineRoutingOverride` remains authoritative over task-level
  routing.

## Lineage (`docs/adr/0160`)

- Report only the effective `FixedDestinationResolver` queue through `LineageVertexProvider`.
  Never evaluate a user resolver, serializer or task-ID extractor, or enter client/credential code
  during extraction. Unknown DataStream queues have an empty dataset list in a non-null vertex.
- Pass the catalog identity through the Table sink's copy/runtime path into `LineageMetadata`
  on the concrete eager or staged sink to retain the physical queue facet and runtime capabilities.
  HTTP/App Engine targets and task naming do not add datasets.
  Keep Flink 2.x graph/listener tests in `src/test/java-flink2`; direct inspection and
  serialization tests also run on 1.20.

## Failure policy, metrics and tracing (`docs/adr/0049`, `docs/adr/0186`, `docs/adr/0220`)

- **In the default eager mode, exactly three failures are routed**: serializer rejection, extractor throw, creation
  rejected `INVALID_ARGUMENT`. An extractor's missing key is per-stream and fatal; a serializer
  `null` is a skip (`docs/adr/0001`).
- The transient half of classification scans the whole chain; the `INVALID_ARGUMENT` half
  deliberately does **not** — the asymmetry was found by mutation testing, and the scanning
  variant is the worse code. The routing branch sits before the `asyncError` early-return.
- `numRecordsSend` counts inside `dispatch(...)` under `pending == null`; error classes classify
  every failed attempt under its outermost status, so no sum is exact retry volume: first failures
  count, while a retry selected by a nested transient status is counted under the outer status.
  No separate retries counter exists. `ALREADY_EXISTS` is `tasksDeduplicated`, never an error;
  per-queue counters are looked up per record (no per-destination state exists to cache a handle
  on).
- Client RPC metrics (`docs/adr/0186`): `CloudTasksClientMetrics` is the adapter and a
  `[[subgroups]]` source, so a new leaf owes a templated docs row. The client has no metrics of
  its own; `DefaultTaskCreatorFactory.applyTracerFactory` sets gax's public
  `OpenTelemetryMetricsFactory` as its tracer factory, on both arms (composed with tracing per
  `docs/adr/0220`). Every component that owns a
  creation client registers `rpcMethod.CreateTask` when it opens (the eager writer, the staged
  committer) and passes the `ClientMetrics` to `TaskCreatorFactory.create`, whose creator closes
  them after its client. A new RPC on that client needs its method registered too, or it is
  dropped with one `WARN`. On a BOM bump re-read two facts: `setTracerFactory` is `@BetaApi`, and
  gax records nothing unless the stub settings declare library metadata
  (`CloudTasksClientMetricsITCase` fails if they stop).
- Client OpenTelemetry tracing (`docs/adr/0220`, on ADR-0214's supplier and checks): the tracer
  factory follows two switches through `DefaultTaskCreatorFactory.tracerFactory` — metrics alone
  keep `OpenTelemetryMetricsFactory`, tracing alone gets `OpenTelemetryTracingFactory`, both a
  `CompositeTracerFactory` with the tracing factory first (gax's composite completes its tracers in
  reverse order and catches nothing). The writer resolves the supplier inside its failure-handler
  guard; the `EXACTLY_ONCE` committer resolves it before the retention readback, which records into
  the same instance but exports no client metrics; the staged writer never resolves it. The
  instance is an argument, never a field of the serializable factory. On a BOM bump re-read that
  `ApiTracerFactory` is still `@InternalApi` and `setTracerFactory` `@BetaApi`, that both stubs
  declare library metadata (the factory is otherwise inert) and the composite's
  dispatch order; `CloudTasksTracingITCase` and the loopback span tests in
  `DefaultTaskCreatorFactoryTest` fail if spans stop.

## Table sink (`docs/adr/0107`; shared rules `docs/adr/0139`)

- A single option value a DataStream builder rejects is renamed to its option key through the
  shared `base.table.OptionSetters` (`docs/adr/0133`); a new mapper line goes through it, and
  cross-field checks keep the restate-in-DDL-keys judgment (`docs/adr/0007`).
- A mapped option carries no default and no description restates one (`docs/adr/0139`); the
  table-owned target selection and method options carry theirs, recorded in
  `CloudTasksConnectorOptionsTest`, whose `noDescriptionRestatesADefault` guards the
  descriptions — the reference page or the table page's row is where a default is written. "The
  default HTTP method" naming a per-row-overridable option's role, and the constraint absence
  imposes on `url`/`relative-uri` metadata, are deliberately outside the rule.
- Preserve the Table delivery/staged option mapping to the shared runtime and SQL-key diagnostics.
  `Context.isBounded()` rejects the batch-planner context, not finite STREAMING input; ADR-0158
  records this distinction. Keep the common time metrics scoped to writer ownership/current commit
  invocation and use Flink's pending count for the full collector.
- `cloud-tasks` is insert-only and maps one table to one fixed queue. `target.type` defaults to
  external HTTP and can select App Engine without translating between their protobuf request arms.
  A generic Flink format sees physical columns only; writable target metadata configures the task
  around the body.
- HTTP POST/PUT/PATCH and App Engine POST/PUT invoke the body format. Fixed request options are
  defaults and non-null row metadata overrides them; header names compare case-insensitively. With
  no fixed address, the selected target's `url` or `relative-uri` metadata must be declared `STRING
  NOT NULL` in the catalog schema. Wrong-family options and metadata are rejected.
- Selecting `task-id` installs the existing sink-builder extractor — never name a task in the table
  serializer. API credentials, OIDC/OAuth dispatch tokens and network reachability remain three
  separate concerns. App Engine rejects dispatch-token options and exposes separate service,
  version and instance metadata; queue-level routing override remains authoritative.
- The built-in `form-urlencoded` format accepts only `STRING` and `ARRAY<STRING>`, preserves
  physical schema and array order, and owns `application/x-www-form-urlencoded` for body-carrying
  methods. Fixed and metadata headers may repeat that value but may not conflict with it.
