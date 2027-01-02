# Detailed guidance — flink-connector-gcp-bigtable

Module-scoped guidance, read when working in this module. Repository-wide rules
(build, workflow, version policy, licensing, package layout) stay in the root `AGENTS.md`.
This file holds the rules a session must follow; each decision's record — context, evidence,
declined alternatives — is the named ADR under `docs/adr/` or the docs page.

## Admin calls (`docs/adr/0041`)

- **Every admin call is a `com.google.bigtable.admin.v2` request on a V2 client**:
  `BigtableTableAdminClientV2` and `BigtableInstanceAdminClientV2`, opened from
  `BaseBigtableTableAdminSettings` and `BaseBigtableInstanceAdminSettings`, in main code, the test
  harnesses and the SQL jar's smoke test alike (#1622, #2322). Requests name their project,
  instance and table in full; the settings carry none of them. The wrapper clients
  (`BigtableTableAdminClient`, `BigtableInstanceAdminClient`), their `create` factories and their
  settings classes are `@ObsoleteApi` since 2.89.0, and so are nearly all of their model methods,
  whose model types parse every family's value type, so a family type the SDK does not know would
  fail the whole read (ADR-0156). No source in the Bigtable modules names a wrapper type or calls
  `getBaseClient()`. Test harnesses build families with `BigtableAdminProtos`;
  `BigtableTableAdminTest` and `ColumnFamilyTypesTest` pin the sink's create and modify requests
  field by field.

## gRPC event-loop group (`docs/adr/0208`, #2264)

- **Every Bigtable client is opened through `BigtableClients`** (`openData`,
  `openTableAdmin`, `openInstanceAdmin`), never `Bigtable*Client.create`. The data client is not a
  gax `BackgroundResource`, so it is held by base's `LeasedClient` from
  `GrpcEventLoops.openAutoCloseable` (#2312), which closes the client with its own `close()` and
  then the lease; the lease goes on the stub settings' instantiating provider through
  `Lease.applyTo(TransportChannelProvider)`. `openData` takes the settings *builder*: a settings
  `toBuilder()` round trip is not guaranteed to carry every field, which is why the stub `applyTo`
  stays package-private. The data client's emulator arm keeps the SDK's
  `newBuilderForEmulator(host, port)`, whose own plaintext configurator the lease composes after.
- **The admin clients are gax clients** (#2322): `GrpcEventLoops.open` holds them, so their close is
  bounded and waits for termination. Their settings come only from
  `BigtableClients.tableAdminSettings` / `instanceAdminSettings` (the admin family's one endpoint
  branch: credentials, or none on an emulator, and a configured endpoint on the settings), and
  `openTableAdmin` / `openInstanceAdmin` take that builder and the same `ClientEndpoint`. The
  emulator arm opens a caller-owned plaintext channel through `EmulatorChannels.openLeasedClient`,
  from the API's transport defaults.
- **`BIGTABLE_EMULATOR_HOST` without a configured emulator endpoint opens no client**, a configured
  production endpoint included (`EmulatorHostVariableChecks.checkUnsetFor` keys on
  `!ClientEndpoint.isEmulator()`, ADR-0213; #2322): `BigtableDataClients.settings` and both admin
  settings methods refuse it, because the data client's SDK settings would follow it and the admin
  ones would not. `BigtableCredentials` reads default scopes from settings that never read the
  variable (`EnhancedBigtableStubSettings.newBuilder()`,
  `Base*AdminSettings.getDefaultServiceScopes()`), never from `BigtableDataSettings.newBuilder()`,
  which the variable switches to no credentials, and not from the default-credentials builders,
  whose class gax marks `@BetaApi`. Real-GCP harnesses refuse the variable through the test helper
  `NoEmulatorVariable`. `EmulatorHostVariableChecksTest` holds the wiring in a child JVM that sets
  the variable.
- **Production endpoints are two `ClientEndpoint`s, one per API** (`docs/adr/0213` § Bigtable,
  #2491): `endpoint` moves the Data API clients, `admin-endpoint` both Admin API clients;
  `emulator-endpoint` moves both. Every class below the builders takes a non-null `ClientEndpoint`
  (data, admin, or both), never a nullable `EmulatorEndpoint`; the table layer carries the option
  strings and parses them under their keys (`TableEndpoints`, `validateEndpoints`). Components that
  open admin clients take the pair together (MutateRows and staged sinks, Change Streams source incl.
  the reader-side `DefaultChangeStreamRestoreResolver`, catalog: `BigtableEndpoints.checkPaired` /
  the factory); data-only components (scan, conditional/RMW sinks and Async I/O, SQL functions,
  lookups, full cache) take `endpoint` alone and their builders have no admin setter. The endpoint
  goes on the settings (`stubSettings().setEndpoint`, `Base*AdminSettings.setEndpoint`), never the
  provider. A new client must take the matching `ClientEndpoint`; a new admin-using component must
  join the paired rule.
- **A read component checks its profile against a configured endpoint before it starts**
  (`ProfileEndpointChecks`, `docs/adr/0213` § Bigtable, #2496): a regional endpoint answers a Data
  Boost profile `UNAVAILABLE`, which the client would retry for ten minutes per `SampleRowKeys` or
  point read. With an endpoint and a profile set, the sampler (on its `PerCallClientRunner`), each
  lookup's open and every FULL cache load (Flink clones the format per load, so no instance flag
  can limit it) compare no-retry `SampleRowKeys` calls (profile, default profile, profile) and fail
  at once only on `UNAVAILABLE`, served, `UNAVAILABLE`. A new read path that takes a profile and an
  endpoint must run it; a scan restored with its plan already taken does not sample and does not
  check.
- **A JobManager-side client is opened per call through base's `PerCallClientRunner`**: the row-key sampler
  and the Change Streams coordinator (profile check, retention, partition listing incl. the 10 s
  reconciliation scan). Every new JobManager call goes through `runner.call(<settings builder
  supplier>, <the BigtableClients.open* matching those settings>, client -> <async
  callable>.futureCall(...))` (settings prepared under the runner's monitor, the client built
  outside it), never a synchronous SDK method;
  `close()` cancels the call in flight and does not wait for a client being built. An owner's `close()` closes its `PerCallClientRunner` *before* clearing its credentials,
  or a call slipping in between builds settings with none and reaches Bigtable as ADC. The
  catalog is the exception: like every connector catalog it holds one leased admin client from
  its first request until it closes (owner, 2026-11-23; the SQL Gateway closes catalogs before the
  session's class loader).
- **JobManager-side data clients never export to Cloud Monitoring** (owner, 2026-11-23): the
  sampler and coordinator pass `false` to `applyClientMetrics` whatever the source option says,
  and the option's docs say it governs the readers only. The built-in exporter's
  `MetricServiceClient` takes no channel settings, so its channel runs on gRPC's group; that
  residual on TaskManager clients (export on by default) is recorded in ADR-0208, not fixed, and
  tracked upstream in #2297.
- Event-loop checks: `BigtableEventLoopITCase` (sink, reader, sampler) and
  `BigtableCatalogITCase.holdsItsClientOnTheGroupUntilItCloses` on the emulator; the Change Streams
  coordinator has no emulator path (the emulator has no change streams).
- `BigtableChangeStreamSplitEnumerator.close()` logs a failure to close its coordinator client at
  WARN, an `Error` included, before it throws it: `SourceCoordinator.close()` closes an enumerator
  through `IOUtils.closeQuietly`, which drops what `close()` throws (`docs/adr/0208`, #2370); keep it.

## Sink design (`docs/adr/0041`, `0042`, `0074`, `0145`)

- Implemented, never adopted or vendored; the serializer SPI keeps
  `BaseRowMutationSerializer`'s shape, and null = skip is `docs/adr/0001`'s contract.
- The four SDK facts (`@BetaApi` batcher acquisition, `@InternalExtensionOnly` `Batcher` — hence
  the `MutationBatcher` SPI and `sendOutstanding()` over `flush()`, the client's own blocking
  flow controller — keep the writer's caps below it, and `@InternalApi`
  `RowMutationEntry.toProto()`) are checked, not assumed; reread them on a client upgrade
  (`docs/adr/0041`). Two more, measured by `docs/adr/0074`: that flow controller is **one per
  client**, shared by every batcher of an instance, so sharing a client subdivides nothing and the
  writer-global caps still bind first; and `Batcher.closeAsync()` memoizes the future `close()`
  waits on, which is what makes the two-phase teardown cost one wait rather than one per table.
- **The writer's per-record `toProto()` is one of four identical constructions, three of them the
  client's own, and its cost is measured** — so it is not re-argued as an optimisation without
  engaging those numbers, and no local fix exists to argue for: the entry exposes neither its key,
  its mutations nor its size. The lever is upstream (#236, `docs/adr/0041`).
- **Retries stay in the client**: no retry knobs for what the client retries. The `recovery*`
  knobs are not that — they budget the sink-owned auto-creation repair (`docs/adr/0073`), the
  same `recovery*`-vs-`retry*` line the BigQuery options draw. `TableDestination` sits at the
  module root and `appProfileId` is a builder option, not part of it.
- **Per-record destinations are a batcher pool over a client per (project, instance)**
  (`docs/adr/0074`; client lifetime superseded by `docs/adr/0145`): `table(...)` is sugar for a
  `FixedDestinationResolver` and the two setters are last-writer-wins; **resolve runs before
  serialize** (`FailedMutation` checkNotNulls its destination) with the null-skip still ahead of
  the pool; a `null` destination fails the write and is never routed; **no `instanceof` fast
  path**. The in-flight bounds stay **writer-global** —
  that is what keeps `drainInFlight()` meaning "the writer is empty" and the park bound one number.
  The adapter holds **no client**: the factory owns them, reference-counts successful batcher
  creations, and closes a client after its last table is safely evicted; otherwise the first
  batcher to close kills its instance's siblings invisibly. Each writer subtask holds at most
  `maxActiveInstances` open-or-closing clients. Last-table release normally moves SDK close to
  bounded daemon reapers; if the runtime refuses the handoff, it closes synchronously to avoid a
  leak. The permit survives until physical close, so a creation at limit waits interruptibly
  rather than growing a close queue. The writer safely drains before evicting the least recently
  used instance at capacity. `close()` is one `Closers` list, every `shutdown()`
  before any `close()`; the isolation pass's opening `sendOutstanding()` covers **every** live
  batcher, and missing one either hangs the task thread or trips the tripwire on a healthy stream.
- **`INVALID_ARGUMENT` alone is routed, `FAILED_PRECONDITION` deliberately not** — cite gRPC's
  state-independence definition and AIP-194, never the plausibility of what a code names. The
  routing condition takes both halves, reading the chain differently (`docs/adr/0042`).

## Staged exactly-once design (`docs/adr/0163`)

- Read ADR-0163, ADR-0166 and the local sizing evidence before changing staged writes.
  ADR-0166 permits implementation before final evaluation; #1319 recorded production service
  correctness acceptance on 2026-09-14, and #1327's Stage 2 campaign declined the performance gate
  on 2026-09-21 on visibility latency. ADR-0166 then retained the mode as experimental development
  functionality: no supported workload is claimed, and the campaign machinery that produced the
  verdict was removed. Read `docs/adr/evidence/0163-bigtable-stage2-assessment.md`
  before proposing any change that assumes the mode can be released.
- Stage immutable per-envelope identities in Flink committer state, never a row-wide checkpoint
  high-water mark. Preserve all earlier envelope markers on each row and reject whole-row deletes
  and mutations targeting the reserved family. Markers have no automatic GC.
- Keep the normal-recovery guarantee distinct from rollback or replay from before a notified
  synchronous savepoint. The original probes simulate Flink operator hooks. The subsequent local harness
  exercises MiniCluster recovery and emulator transport; its evidence and remaining service gates
  are in `docs/adr/evidence/0163-bigtable-local-staged-harness.md`. Neither is production acceptance.
- `BigtableStagedSinkRealGcpITCase` is the native-transport half of that acceptance; its scope
  and the paths it cannot reach are in `docs/adr/evidence/0163-bigtable-native-transport-acceptance.md`.

## Single-row request runtime (`docs/adr/0148`)

- `CheckAndMutateRow` and `ReadModifyWriteRow` run on their own runtime under `sink.singlerow`,
  the module's second write family. The batching runtime lives in `sink.mutaterows.writer`;
  tests mirror each runtime's package. Keep the two client factories' pool lifecycles separate
  under ADR-0148's measured consolidation decision.
  `BigtableClientReaper` sits at the module root because both client factories take permits
  from it (`docs/adr/0145`).
- A `RowRequest<R>` builds the SDK request only inside `start(client, destination)`, from the
  destination the resolver produced — that is what reconciles per-record destinations with SDK
  request builders that carry their own table id. No SDK `Row`, `RowCell` or request builder
  reaches a public surface: `ReadModifyWriteRow` answers are transformed into `BigtableRow` on
  the gax thread.
- **The SDK deadline is the only timeout, retryable codes stay empty, and there is no connector
  retry loop**: `requestTimeout` goes through `setSimpleTimeoutNoRetriesDuration` on both stub
  settings, and `DefaultSingleRowClientFactoryTest` pins the SDK defaults (20 s, no retryable
  codes) so a BOM bump that changes them fails the build. Do not add a retry knob.
- Failure boundary: `INVALID_ARGUMENT` is row-level (to the `FailureHandler<FailedRequest>` on
  the sink surface), and so is an `IllegalArgumentException`/`IllegalStateException` thrown
  synchronously from `RowRequest.start` — the SDK's own request validation, which is
  state-independent; any other synchronous throw is the client refusing work and fails the write.
  `DEADLINE_EXCEEDED`, `UNAVAILABLE`, `ABORTED`, `CANCELLED` and a cancelled
  future are *ambiguous* and fail the job with the message stating what a replay does to each
  RPC; everything else, `NOT_FOUND` included, is fatal. No isolation pass, no auto-creation.
  `RequestFailures` reads the chain through `BigtableErrorClassifier` so the two families
  cannot drift.
- The async surface (`BigtableRequestFunction<IN, R, OUT>`) has **no failure handler** — the
  handler contract is task-thread and answers arrive on gax threads — and never waits on
  in-flight work: at the instance cap it evicts an idle instance or fails the record naming
  `maxActiveInstances` (the factory's wait for the evicted client's close remains). Its
  counters are `ThreadSafeSimpleCounter`s through the base helpers' supplier overloads; the sink
  surface keeps `SimpleCounter`. Capacity is `AsyncDataStream`'s, documented as
  `maxInFlightRequests` through the conditional and read-modify-write helpers; Flink's operator timeout must sit above
  `requestTimeout`. Preserve the original request and resolved destination through completion;
  outcome policies run after successful-RPC and predicate counters (ADR-0152).
- **`BigtableRequestFunction.timeout` completes the result on every path** (#1203, ADR-0148's
  refinement). The operator's retry mode (`*WithRetry`) holds an input between attempts under the
  same `ResultFuture`, and Flink has no fallback if the function returns without completing: with
  no ledger entry the function fails the input naming that no request was in flight, and when it
  finds the entry settled by an answer still being handed off it completes the result itself,
  saying the request answered as the timeout elapsed. The answer drops its ledger entry only after
  the hand-off, so a missing entry means nothing is in flight and nothing is completing, but
  releases the in-flight counts before it, so the next input finds an answered instance idle at
  the cap. Do not move the ledger removal before the hand-off, do not move the count release after
  it, do not make the settle-lost timeout yield or defer its completion to the answer, and do not
  count a no-entry or an answered-at-timeout timeout under any request counter; the refinement
  records the measurement or review finding behind each. Retry mode is the job's retry,
  supported; its semantics, and the Flink 1.20/2.x difference in what a failure raised from
  `timeout` does, are on the DataStream page and in the refinement, not here.
- The ten runtime counters are registered with their `BigtableMetricNames` constant spelled at
  each `counter(...)` call: `check-metric-docs` reads the registrations and cannot see through a
  helper that takes the name as a parameter.
- `FailedRequest.getPayloadBytes()` remains `null`: the conditional model's job-graph encoding
  is not a dead-letter format (ADR-0152). `sink.write-mode` selects ordinary `upsert`, atomic cell
  replacement through `keep-latest` (ADR-0153), row-absence insertion through `insert-if-absent`,
  DDL-defined conditional commands through `conditional` (ADR-0167), read-modify-write
  `append`/`increment` (ADR-0155), or contributions through `aggregate` (ADR-0156).
  Keep request options mapped through `RequestOptionsMapper` and guard explicit mode-incompatible
  options with `WriteModeOptionChecks`.
- The insert-if-absent SQL mode keeps the ordinary family/qualifier schema and codec. Its unset RPC predicate
  tests the entire stored row, including undeclared families. Keep INSERT-only changelog handling,
  preserve repeated inputs through the planner and retain ADR-0149's per-cell writer clock.

## DDL-defined conditional SQL commands (`docs/adr/0167`)

The DDL-defined `conditional` sink is a separate shared-source surface (ADR-0167).
Keep its exact physical-column bindings, runtime rejection of referenced NULLs in both branches,
and INSERT-only/write-only schema distinct from the Flink 2.x function contract below.
Validate command DDL before ordinary BigtableTableSchema derivation; keep the ordered templates
serializable without captured codec lambdas and reuse the conditional request runtime.
Aggregate timestamps are explicit nonnegative buckets; only SetCell can use a writer-clock default
or the explicit -1 server-time sentinel. Empty deletion intervals must not become unbounded.

## Async SQL functions (`docs/adr/0161`)

- Keep the two result-emitting SQL functions and their tests in the Flink 2.x roots; 1.20 artifacts
  omit them. Named SET templates fix destinations and operation structures at specialization.
- Reuse the single-row runtime. Reject Flink async automatic retries, require its timeout above the
  SDK deadline, and retain the SQL planner's streaming-only boundary. There is no SQL UDF timeout
  callback: task close cancels outstanding RPCs.
- Preserve numbered operation order and the exact SQL operand types. Require NOT NULL types for
  the row key and every supplied operand at planning, including unused operands and operands of an
  unselected branch: Flink otherwise bypasses eval for NULL. It does not inherit the SQL sink's
  NULL omission policy.
- Return raw changed cells and decode an integer only for a cell whose last rule is increment,
  keyed by family and binary qualifier rather than response position.

## Read-modify-write API (`docs/adr/0155`)

- Keep the public request and rules immutable and serializable, preserving repeated columns and
  mixed DataStream operations in list order. Build the SDK request against the actual resolved
  destination through the existing single-row adapter.
- Return only final changed cells in `ReadModifyWriteResult`, with destination and `BigtableRow`;
  keep the nested row serializer snapshot in its explicit Flink serializer. No callback is repeated
  to construct output. Empty append values fail; zero and negative increments remain operations.
- SQL uses the ordinary family/qualifier schema and one write mode per DDL. Append accepts string
  and binary cells; increment accepts BIGINT; a MAP family's entries become rules with its value
  type checked the same way (ADR-0172). NULL cells/families/map values omit rules, all-null rows fail,
  INSERT-only input is preserved, and timestamp metadata is unavailable. Keep mode-specific
  validation in `ReadModifyWriteSchemaChecks` and `WriteModeOptionChecks`.
- Delegate increment arithmetic and overflow to Bigtable. No pre-read, saturation, retry or
  application-level deduplication is inferred. Runtime counters count attempts in a subtask, not
  unique service applications across recovery.

## Batch knobs, and entries versus mutations (`docs/adr/0082`)

- **Every count this connector exposes counts entries; Bigtable's own limit counts mutations**, and
  the two are never reconciled here because **the client does it** — `MutateRowsBatchResource`
  flushes past 100,000 mutations whatever `batchElementCountThreshold` says, and `Mutation`
  refuses to build a single entry that large. So a mutation-counting layer on this side (the
  Spanner cell-weight shape, `docs/adr/0077`) is duplication, not a gap, and an over-limit
  `MutateRows` cannot be produced through this sink to be measured. **`BulkMutation` is no second
  guard.** Its running count is on the `add(ByteString, Mutation)` overload, and the batcher
  calls `add(RowMutationEntry)`, which counts nothing. The batch-level invariant therefore rests on
  that flush alone, which is why `BigtableClientMutationLimitTest` pins it rather than trusting it.
- The knobs that count are spelled for it: `maxInFlightEntries`, `inFlightEntries`,
  `parkedEntries`. "Mutation" stays the word for the *thing* — `FailedMutation`, `MutationBatcher`,
  a mutation the service refused — and "entry" is the word for what is *counted*. A new counter
  picks by that rule rather than by which reads better.
- **Both thresholds are bounded at the setter: `batchElementCountThreshold` ≤ 19,999 and
  `batchRequestByteThreshold` ≤ 100 MiB − 1**, with package-private `*_LIMIT` constants and the
  figure in the `@param`, following `OptionChecks`' rule that a public compile-time constant inlines
  into callers.
  **Both sit one below the client's flow-control budget**, at 20,000 entries / 100 MiB.
  The constants are written as subtractions rather than literals.
  `BigtableBatchingCallSettings.Builder.build()` requires each threshold
  to be *strictly* below its budget and throws otherwise. A value past either ceiling is not a loose
  batch but `Failed to create a Bigtable mutation batcher` on a task manager. Neither ceiling is a
  service figure, and none exists: Bigtable documents no per-request size at all. The pair
  `DefaultMutationBatcherFactoryTest` (the client accepts them) and `BigtableWriterOptionsTest`
  (they are these numbers) is what keeps a ceiling one-too-high from shipping.
- **The in-flight bounds are warned about at `build()`, never capped** — ADR-0077's second shape
  (refuse the illegal, warn about what cannot take effect as meant). A ceiling would be wrong here:
  the client's budget is **per client** and the sink holds one per (project, instance), so a
  multi-instance resolver legitimately exceeds one of them, and nothing at `build()` knows how many
  instances it will name. The comparison is `>`, measured: gax admits the whole budget and blocks
  only past it. The defaults must not trip it, or every task manager logs it — pinned by a test,
  not left to chance.

## Table auto-creation (`docs/adr/0073`)

- Off by default (`CREATE_NEVER`); `CREATE_IF_NEEDED` requires `tableCreateOptions` with ≥1
  family, and the reverse combination is rejected too — a disposition without a schema is the
  feature #233 argued against. GC rules travel in the sink's own `Serializable` `GcRule` model
  (the client's `GCRules` does not serialize); its `maxAge` converts seconds-and-nanos, never
  `toNanos()`, so ADR-0068's ceiling deliberately does not apply.
- **`NOT_FOUND` outranks everything in the classifier** — ahead of the transient-anywhere check,
  `PubSubErrorClassifier`'s precedence — and, unlike Pub/Sub's ADR-0006, **the disposition gates
  the parking itself** (no cascades, no ordering keys). `tableMissing` is the only thing that
  makes a repair call the admin; consumed per attempt, the ensure not repeated once it has
  succeeded — and a *failing* ensure spends an attempt from the recovery schedule rather than
  the job (the SDK gives the admin RPCs no retry layer of their own).
- **A missing application profile is its own class, ahead of the missing table** (#2215): the
  service answers it with the same `NOT_FOUND`, so the classifier reads the measured description,
  anchored to the end of the message because the missing-family description quotes the row key.
  Never parked, never routed; it fails the job under either disposition, naming the profile. Do
  not match the missing table's wording instead — the service's is measured only on an instance
  holding no tables, and a miss would stop the repair.
- **Repair before isolation, and the two queues never drain each other**: a solo `NOT_FOUND`
  from the isolation pass migrates to `pendingRepair` (the tripwire invariant survives verbatim);
  a repair's re-application can park entries for isolation. `flush()` loops over both passes;
  each is self-bounding. No `repairNeeded` flag — queue non-emptiness is the trigger, and since
  `docs/adr/0074` that conclusion rests on *no ordering keys* alone, not on one fixed table. Per-row
  order (`docs/adr/0190`) does not change it: a held row's turn sits with an entry in one of the
  two parks or in flight, so a repair still has a non-empty queue to start from.
- **One repair covers every table an incident left missing**, and `ensuredThisRepair` is a **set**
  — a boolean creates the first and silently skips the rest, then dies naming undeclared column
  families (`docs/adr/0074`). A failing ensure re-arms the failed table *and every one it did not
  reach*. One `TableCreateOptions` serves every table; the budget is shared across them, so an
  unrepairable table abandons the others' parked work. A post-ensure missing-family response is
  matched against the entry and the ensure's live-family snapshot: an absent referenced family is
  undeclared by construction and fails immediately (#432), while an ambiguous `NOT_FOUND` retains
  the bounded retry.
- `ensureTable` is idempotent and **add-only**: `CreateTable` first, on `ALREADY_EXISTS`
  reconcile by reading live families and adding only the absentees in one atomic request (a
  blind add of one existing family fails the rest with it); an existing family's GC rule is
  never compared or updated, and neither is an existing table's timestamp granularity, which
  `TableCreateOptions` sends only on creation (ADR-0149's 2026-12-12 refinement). The SDK retries neither admin RPC (empty retryable sets) and a
  `RetryingTableAdmin` tier is deferred until a rate-limit shape is observed.
- **The reconciliation is self-bounding too**, at declared families + 1 — the exact bound its own
  termination argument asserts (a losing round shrinks the missing set strictly), enforced as a
  `for` budget with a tripwire rather than left as a comment (#414). Spending it is a
  contradiction, not a slow ensure, and it fails into the recovery schedule instead of holding the
  task thread — where the only symptom would be checkpoints that stop completing, never the
  reconciliation behind them. **Its three admin operations are functional values**, bound
  to a real client only by `ensureTable`: ADR-0047's shape, and the only seam a test can drive —
  the client is final and per-call, and nothing short of interposing on the RPC stream times a
  concurrent family addition to land between one call's read and its modify.
- A parked `NOT_FOUND` **is** counted under `errorClass.NOT_FOUND.errors` per entry (no identity
  to confirm — unlike ADR-0043's batched row-level exclusion); `parkedEntries` sums both
  queues; `columnFamiliesAdded` counts additions to a pre-existing table only.
- The emulator answers a missing **table** with the service-shaped `NOT_FOUND` fan-out (measured
  2026-08-08), so the emulator suite drives that repair end-to-end; the missing-**family** leg is
  gated-suite-only (emulator says `INTERNAL`).

## Stalled waits (`docs/adr/0078`)

- **The two mailbox waits report a stall; they do not bound one.** No knob, no sink-side timeout —
  measured: the client gives up on a stalled `MutateRows` at its own 10-minute total timeout
  (601 s black hole, 586 s refused), and `yield()` was already interruptible, so neither premise
  ADR-0052 answers for Pub/Sub holds here. What survives is ten minutes in which no counter moves
  and Flink's checkpoint timeout may fail the job first, naming nothing about Bigtable.
- **The report is not separable from the loop**: `yield()` never returns while nothing arrives, so
  both waits run `tryYield()` + a 1 ms park. Three things that shape carries and a rewrite must
  keep — **the loop reads `Thread.interrupted()` itself** (`tryYield` does not, `parkNanos` does not
  clear it; dropping it silently breaks cancellation, the one property the measurement found
  working); the idle time is read **after** `tryYield` comes back empty, never before; and the park
  interval is set by mail latency, not by the warning threshold.
- Progress is stamped on the **gax callback thread**, on failure as well as success — a failure is
  the client answering. `lastCompletionNanos` and the metric reporter's `activeClients` mirror are
  the two volatile cross-thread signals. Ordinary gauges also sample scalar task-thread state, but
  no reporter receives the mutable access-order map. The warning is rate-limited
  **writer-wide**, never per wait: one `flush()` can make a whole `maxInFlightEntries` of them.
- `awaitCapacity()` sends every live batcher once per wait; `drainInFlight()` does not, because its
  callers send immediately before.

## Solo confirmation and teardown (`docs/adr/0045`, `0046`, `0047`)

- A `ROW_LEVEL` verdict answering a batched submission is parked and confirmed solo by
  `runIsolationPass()` — **the discriminator is our own submission, never the exception's
  shape** (`docs/adr/0045`, which also carries `maxConsecutiveRejections`, the #361 bound on a
  dropping policy's pass: consecutive confirmed rejections, reset by any applied mutation, never
  serializer rejections, and never the pass's own loop budget — that one is an invariant
  tripwire, not a policy).
- The batcher's shutdown report (`BatchingException`) is absorbed and WARN-logged, never thrown;
  `InterruptedException` and gax's `IllegalStateException` still propagate; the contract is on
  `MutationBatcher.close()` (`docs/adr/0046`; the cross-connector rule is `docs/adr/0003`).
  **No `SinkWriter.close()` may `yield()`** — Flink quiesces the mailbox before closing
  operators, so a teardown drain parks forever.
- `BigtableBatcherAdapter` holds **four** functional values — `add`, `sendOutstanding`,
  `closeAsync`, `close` — and **no client**: the factory owns and closes those (`docs/adr/0074`
  reversed that half of `docs/adr/0047`, whose prose still describes the original three-plus-client
  shape). Its teardown closes through `Closers.closeAll`, not `try`/`finally` (`docs/adr/0047`). A
  row-count assertion is not evidence that a flush flushed — gax's 1 s delay-threshold timer
  hides a broken `sendOutstanding()` from every emulator IT.

## Metrics (`docs/adr/0043`; conventions in the base module's detailed guidance)

- Per-destination counters behind `perDestinationMetrics`, default off, and a `table(...)` sink is
  **not** excepted — "one table" is a property of a resolver the writer does not inspect
  (`docs/adr/0074`, refining `docs/adr/0043`); `errorClass` counts RPC failures only;
  `statusCode` reports the chain's outermost classifiable status; `close()` zeroes the
  gauge-backing counters **before** `Closers.closeAll`; every failure reaching the writer is
  counted except a batched row-level rejection, whose place `parkedEntries` takes.
  `activeClients` gauges the bounded instance set; `capacityEvictions` and `idleEvictions`
  count logical client removals, not table-batcher removals.
- Client-library metrics (`docs/adr/0186`): `BigtableClientMetrics` is the adapter and a
  `[[subgroups]]` source, so a new leaf owes a templated docs row. Every component that owns a data
  client takes both options and registers the one RPC method its client calls when it opens; a
  method missing from that list is dropped with a single `WARN`, so a new call site adds its method
  there and to the docs' component table. The emulator ITs (`BigtableClientMetricsComponentsITCase`,
  `BigtableLookupClientMetricsITCase`) hold the names against the real client; Change Streams has no
  emulator, so its two names rest on the client's span names.
- The Flink export and the Cloud Monitoring export are independent in the client:
  `disableInternalMetrics()` is the only switch the connector uses to remove the built-in exporter,
  and `NoopMetricsProvider` does not remove it. Since 2.91.0 the client also omits the exporter
  when it has no credentials, and, logging a `WARNING`, beside a regional, Private Service Connect,
  private or restricted endpoint or one outside the universe domain or off port 443.
  `BigtableDataClients.applyClientMetrics` is the one place both are applied, and the emulator builder
  has already disabled the exporter, so a settings test reads production settings. On the session
  (vRPC) path, `MetricsImpl.newTableTracer` returned a no-op tracer when internal metrics were
  disabled (2.85.0 through 2.89.0), so turning the Cloud Monitoring export off also hid session
  calls from the Flink export; since 2.90.0 it records into the user recorder either way (ADR-0186's
  2026-12-10 refinement). A scan's single-row-key reads, which the client records as `ReadRow`, are
  unregistered on the reader, so they are dropped with one `WARN` whatever the export. 2.86.0
  also routes `CheckAndMutateRow` and `ReadModifyWriteRow` through the session shim when the
  service enables the path for those methods (`CheckAndMutateRowShim`,
  `ReadModifyWriteRowShim`), under their own method names. Since 2.88.0 all four methods resolve
  their load through `SessionScope` alone: the service's session diversion, global or per method;
  the deprecated flat `session_load` no longer diverts any of them; on that path the conditional
  and read-modify-write components keep their series under 2.90.0. The owner declined a workaround
  for the 2.85.0-2.89.0 gap. Re-read both facts on a client upgrade.
- Only the at-least-once batch factory closes its client metrics. The other components leave theirs
  open, because their group ends with them; the single-row client factory must not close them,
  since the staged committer shares one set between its per-profile factories. An enumerator's
  group outlives the enumerator, so enumerators take theirs from
  `BigtableClientMetrics.registerForEnumerators`, one registration per enumerator metric group
  (`docs/adr/0188`); registering per enumerator, or per source object, freezes the series after a
  coordinator reset or an adaptive-scheduler restart.
- The `FULL` lookup cache's input format gets no metric group from Flink, so it applies only the
  Cloud Monitoring option.
- The Table layer holds both options as `@Nullable Boolean` and calls a builder setter only for a
  set option (ADR-0139); a component with no builder (the lookups, the SQL functions) resolves an
  unset one through `BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_*`, which the builders
  start from too. Never write a literal `true`/`false` default for either. The seams' `useClientMetrics` is defaulted, unlike `useCredentials`.

## OpenTelemetry tracing (`docs/adr/0230`, on ADR-0214's supplier and ADR-0224's owners, #2576)

- **Set tracing on a data client only through `BigtableDataClients.applyTracing`.** It sets
  `BigtableTracing.tracerFactory`: gax's `OpenTelemetryTracingFactory`, given the context the client
  drops (googleapis/google-cloud-java#15653), inside `IsolatedTracerFactory`. Never set a bare
  factory: the client isolates no tracer, and one that throws as a `MutateRows` attempt starts
  leaves the batch's futures incomplete for good.
- `IsolatedTracerFactory` and its tracer declare every method of gax's interfaces.
  `IsolatedTracerFactoryTest` fails when a `libraries-bom` bump adds one; declare and guard it there.
- Every TaskManager-side owner of a data client resolves `BigtableTracing.TRACING` once as it
  starts: `createWriter`, `createCommitter`, `createReader`, a function's or lookup's `open`, and the
  `FULL` cache format's `configure`. Hand the instance on to the owner's `ProfileEndpointChecks`
  call too. Never resolve it in an enumerator, a coordinator, an admin client or the catalog.
- When `BigtableTracingFactoryITCase`'s plain-factory case fails on a bump, the client gives the
  factory its context: re-examine `BigtableTracing`'s hand-built one on both the classic and the
  session path (#2577). When `BigtableTracingTest`'s unwrapped control fails, the client may have
  started to isolate tracers; re-measure every throw point before touching the wrapper.
- `BigtableTracingRealGcpITCase` forces only a point read onto the client's session path, because the
  service refused conditional and read-modify-write requests there on 2027-01-02. It logs the path
  the service chose for the others. When that log shows them on the session path, force them too and
  drop the "offline only" statements in the DataStream page and ADR-0230.
- Never derive `rpc.method` from the client's span name: `ReadRow` names a call on the `ReadRows`
  RPC.

## Authorized views (`docs/adr/0217`, #1997)

- **The view is a setting beside the table, never a `TableDestination` component.**
  `authorizedViewId(...)` lives on the source, sink, conditional and read-modify-write builders, the
  Table key `authorized-view-id` and the SQL function setting `authorized-view-id`; a sink applies
  the one id to every table its resolver names. Destination identity, metric labels, `TableRowKey`
  ordering and every serializer stay table-only.
- **Every data request builds its target through `BigtableTargets.of(table, view)`**; a new
  `TableId.of(...)` or a deprecated `String`-table-id SDK overload on a data path is a bypass that
  reads or writes the table behind the view. No structural test or shared target type holds this
  (both declined under #2563, ADR-0217); tests asserting the view name a request sends do, so a new
  view-reachable request path adds one. The profile checks, which run only at a production
  endpoint, have none. A read
  reaches it through `BigtableReadTarget.toTargetId()` (see Materialized views below); the batcher
  factory carries the view as a constructor argument, and the single-row runtimes resolve it once
  into `DestinationState.target`.
- **Refused with a view, each where its surface assembles**: Change Streams (the protos carry no view
  name), `CREATE_IF_NEEDED` (the writer re-checks it, so a view's `NOT_FOUND` never enters the table
  repair), `sink.write-mode = aggregate` (its family-type check reads table metadata) and
  `EXACTLY_ONCE` (its profile and marker-family checks need metadata no view grant reaches; a view
  path was declined under #2474, ADR-0217 § Alternatives declined, with its reopening conditions).
  Admin calls and the catalog stay table-only.
- **The emulator implements no view RPC** (`BigtableEmulatorReadDeviationITCase` pins it). Target
  tests run against `RecordingBigtableService`, a loopback gRPC fake on the emulator-endpoint path,
  asserting both `table_name` and `authorized_view_name`; service behaviour is in
  `BigtableAuthorizedViewRealGcpITCase`, which impersonates the role-less `e2e-bigtable-view-only`
  account (#2473) granted on a view of its own ephemeral instance.

## Materialized views (`docs/adr/0223`, #1998)

- **Every bounded read addresses a `BigtableReadTarget`**: a table, a table through an authorized
  view, or a continuous materialized view. The scan's sampler, opener, split reader, the
  profile-endpoint check, both lookups and the `FULL` cache take one per call or per instance and
  build the request target with `toTargetId()`; none builds a `TableId` of its own. Writes and
  Change Streams keep `TableDestination`, which a materialized view never reaches.
- **A materialized view replaces the table; it does not sit beside it.** `materializedView(project,
  instance, id)` on `BigtableSourceBuilder` and the Table key `materialized-view-id` are refused
  beside `table` / `authorized-view-id`, by the sink factory, and under `scan.mode =
  change-stream`. `table` is no longer in `requiredOptions()`: the factory's `requireTable` keeps
  Flink's wording for every path that still needs it.
- **A view's cells are read as stored.** A materialized-view Table source passes a `null` null
  literal to `RowToRowDataConverter`, which then uses the plain decoders (no empty-cell or
  `null-string-literal` NULL), and the factory admits only `BOOLEAN`, `BIGINT`, `DOUBLE`, character
  and binary strings, with a string or binary row key: any other type would decode a view's
  eight-byte values under another layout without failing (a `TIMESTAMP` output is microseconds).
  Structured row keys are read as raw bytes and never decoded; the catalog lists no view. Add no
  `PrepareQuery`/`ExecuteQuery` read path before structured row keys are generally available
  (#2549).
- **The view's row marker is skipped by the same `null` literal.** Every view row carries one
  `default:` cell with an empty qualifier and value; the converter drops exactly that cell in view
  mode, because a `MAP` over `default` would show a `""` entry or fail a fixed-width decode. A
  table's empty qualifier is data, so never widen the skip to tables, and never hand a table
  source a `null` literal.
- **Lineage** reports kind `bigtable-materialized-view`, name `materializedViews/{id}`.
- **The emulator crashes on a materialized view admin RPC** (#2551, upstream
  googleapis/google-cloud-go#21201): no test may send one to it. Targets are proven on
  `RecordingBigtableService`, which accepts exactly one of the three names; the service's answers
  are measured by `BigtableTableSourceRealGcpITCase`'s materialized view tests.

## Scan source (`docs/adr/0080`, `0083`)

- **One coordinator client belongs to one Change Streams enumerator** (`docs/adr/0128`).
  `BigtableChangeStreamSourceConfig` carries a `ChangeStreamCoordinatorClientFactory`, not a client,
  and it is not `@Nullable` any more: the source used to mint inline only when the configuration
  held none, which left a test-injected client shared by every enumerator. The coordinator holds no
  SDK client: each call opens one through `PerCallClientRunner`, whose one-way closed flag refuses a
  call that overtakes the teardown (#2264; the lazy accessors that replaced a check-then-create
  race in #990 are gone with it).
  An initialization failure the enumerator closed before reporting goes through base's
  `AsyncStartupFailureReporter` (#2369): WARN from `close()` if it was thrown while open, INFO
  where it is thrown after the close, which may have caused it.

- **One sampler belongs to one enumerator** (`docs/adr/0128`). `BigtableSourceConfig` carries a
  `RowKeySamplerFactory`, not a sampler, and `BigtableScanSource` mints one in both
  `createEnumerator` and `restoreEnumerator`, closing it itself if the enumerator's constructor
  throws before taking it. `RowKeySampler` is deliberately not `Serializable`. The sticky flag is a
  level down, in the sampler's `PerCallClientRunner` since #2264; the reader-side holders of
  `LazyBigtableDataClient` — `DataClientRowStreamOpener` and the change-stream
  `DataClientChangeStreamOpener` — are unaffected, because a reader's copy is deserialized per
  task attempt.

- **The two lazy data-client seams rely on their owners' teardown, not on operation leases**
  (`docs/adr/0142`, refined by #2264). The scan reader stops its fetchers before closing the
  row-stream opener; the Change Streams reader cancels active reads before closing its opener. The
  scan enumerator's sampler left the holder in #2264: its close cancels a sampling call in flight,
  and the enumerator still ignores a completion after close. (The holder's client does hold an
  event-loop lease, ADR-0208; that covers the channels, not an operation.)
  `LazyBigtableDataClient.close()` clears both the client and pushed credentials, and credential
  injection takes the same monitor so nothing can restore the holder's provider after close. That
  guarantee covers the holder's reference, not another seam that shares the same provider, such as
  the Change Streams restore resolver. An operation lease would duplicate the two owners' lifecycle
  protocols.

- **The assignment protocol is the base module's** (`docs/adr/0083`): `BigtableScanSplitEnumerator`
  extends `PullAssignmentSplitEnumerator` and supplies the sampling — `restore`, the sampling call,
  the plan and its report, the counters, its own `snapshotState`. What the bullets below say about
  assignment still holds; it is just no longer written here, so a change to it changes both sources
  and belongs in `flink-connector-gcp-base`.

- **A split is one row-key range and the range is the remaining work**; a checkpoint truncates it
  to start **exclusively** at the last successfully deserialized row key. No offset exists to resume
  at — `ReadRows` takes a range — so progress is measured in input rows, never in output records.
  Like BigQuery and Spanner, the deserializer may collect zero, one, or many records while one
  successful call advances input progress once. A truncated range **may be empty** and the reader
  finishes such a split **without opening a stream** — load-bearing, not tidy: the service refuses
  an inverted range with `INVALID_ARGUMENT` rather than answering it empty (#481), so a reader that
  opened one would fail the job. The builder rejects an empty *configured* range, and that
  asymmetry is deliberate.
- **A filter naming a column family the table lacks fails the read with `NOT_FOUND`** (#481) —
  documented behaviour, not a gap: the source deliberately does not pre-validate a filter's
  families against the table, which would cost every scan a metadata read to soften an error the
  service already reports precisely.
- **The split reader's delivered key and the split state's emitted key are two clocks**: reopen from
  the reader's or the element queue is handed over twice inside one *successful* run; checkpoint the
  reader's and in-flight rows are dropped.
- **A cancelled `ServerStream` is indistinguishable from an ended one** — measured: `cancel()` makes
  the iterator report the end, and a consumer already blocked gets a thrown error instead. The
  `cancelled` flag decides whether a split finished, never the stream's behaviour.
- **A restore of a recorded plan never re-samples**, and the `planned` flag is not
  `!pending.isEmpty()`: it guards split-id stability against tablets that moved.
  `rowKeySamplesTaken` reports the same fact at runtime: it does not move for a restore of the plan
  (it counts across coordinator resets, `docs/adr/0188`).
- **Overlapping configured ranges are merged, not rejected** — nested prefixes otherwise emit their
  shared rows twice from one green run. Prefix→range is **always** the SDK's `ByteStringRange.prefix`
  (all-`0xFF` has no successor). `RowRanges` is the one home for the range algebra, and every range
  crossing a boundary is **copied**: the vendor type is mutable and its `clone()` is not public API.
- **No `Query` in the config or the split, and no options object.** The serialization trap the design
  predicted does **not** reproduce (block-data framing bounds the read) — the reasons that survive
  are format ownership, unreadability and mutability, so the guard is a reflective field test, not a
  round-trip. An empty `*Options` class fails `check-option-docs` outright.
- **`Query.limit()` stays deferred** and the SDK agrees: `shard` refuses a request carrying one.
  `maxRowsPerFetch` and `maxBytesPerFetch` instead bound each hand-off into Flink's element queue;
  the byte estimate is measured during SDK row materialization, a single oversized row progresses,
  and one look-ahead row may sit outside the target. The Table keys are bounded-scan-only and use
  `OptionSetters`.
- **Retries stay in the client** on this side too: `ReadRowsResumptionStrategy` resumes a broken
  stream from its last key. A sampling failure **fails the job**; no single-split fallback.
- **Data Boost's own serving was measured once, by hand** (#248, ADR-0080 § Data Boost
  measurement). Any instance is Enterprise unless told otherwise, so a Data Boost profile needs no
  special instance (`createDataBoostAppProfile`). The recurring testable statements are that a
  configured `appProfileId` reaches the wire, and that a regional endpoint's refusal of a Data Boost
  profile fails the scan and the lookups at once (#2496); only the gated suite can make them — the
  emulator ignores profiles. Data
  Boost serves lookup point reads too (ADR-0095), but refuses writes and Change Streams with
  `UNIMPLEMENTED`.
- **Split planning is never an emulator test**: the emulator models no tablets (final key plus
  ~1-in-100 randoms). Since `583.0.0-emulators` every response also *trails* an end-of-table
  marker, so a three-row table answers `['c'@2, ''@3]` and an empty one `['']`, where
  `441.0.0-emulators` answered `['c'@2]` and nothing; the planner drops empty-key samples, so no
  plan moved. Measured 2026-08-09 and 2026-09-03. The gated table is **pre-split**; the failover
  ITCase scripts both seams, because one split cannot show a reassignment.

## Change Streams source (`docs/adr/0094`, `0097`)

- **The enumerator is the metadata store.** It checkpoints unassigned and assigned partitions,
  pending merge targets, missing-partition timers, a bounded run's completed ranges, the resolved
  start time and a monotonic split-id counter; there is no
  Beam-style metadata table or change-stream name. A restored plan never calls
  `GenerateInitialChangeStreamPartitions` again.
- **A close is final only once a completed checkpoint covers it** (#2206). Keep a closed split in
  `pendingCloses` until a checkpoint whose coordinator snapshot ran after the transition completes,
  and leave it out of the snapshot. `addSplitsBack` re-queues the *returned* split, never the
  ledger's progressed copy, including one whose close is pending; a `PartitionsRestoredEvent`
  from a reader's `start()` takes a pending close back. A re-read split's successors already
  exist: its id stays in the checkpointed `rereads` until its next close is final, and that close
  creates none. Once a close has waited `firstCheckpointTimeout` with no completed checkpoint,
  closes are final at once until one completes. Readers, not the coordinator, check restored
  assigned splits against retention: the ledger's copy lags one completed checkpoint. A restored
  closed split that has expired is read again from `resumeFallback`, never reported.
- **Successors wait for the close to be final** (#2194, the Spanner hold of ADR-0099). Create
  successors when the transition arrives and gate only their assignment: the covering snapshot must
  carry them. `heldParents` blocks every unassigned split created *after* a held partition whose
  range overlaps it; never drop the creation-order check (two holds would wait for each other) and
  never switch to a per-child list (partial-token and tokenless recoveries escape it). Release a
  hold only through a final close or the timeout; a close taken back keeps its hold and its age.
  The timeout clears holds but keeps a re-read's `rereads` mark. No hold at parallelism 1, under
  `PartitionHandoff.IMMEDIATE`, or when the transition says the reader attempt emitted nothing; a
  restored re-sent transition says so. Any loop over `unassigned` must skip held splits, through
  `isAssignable`, whose `blockers` cache is valid only while the cached blocker is still held:
  without it, a mass close costs coordinator time cubic in the partitions (33.7 s for 2000).
- **Every transition is acknowledged; applying one is idempotent.** A reader keeps a closed split
  (split format v2 carries its successors) until `PartitionTransitionAckEvent`, re-sends it from
  `start()` after a restore, and does not report `END_OF_INPUT` before every ack. The coordinator
  acks a transition for a split it does not hold as assigned and ignores it, and acks only the
  attempt that sent it: an unguarded `sendEventToSourceReader` to a failed attempt fails the job,
  and a stale ack to the next attempt drops its own close. Registrations are counted per subtask
  (Flink passes attempt numbers only under concurrent execution attempts). `addReader` also drops
  the previous attempt's `ReaderState`, and a deferred capacity report counts only for the attempt
  that sent it: a `HybridSource` skips `addSplitsBack` when it returns no split of this source
  (#2406); for a plain source both are no-ops. Readers release the
  split output Flink creates for each restored closed split, or the source watermark stalls.
- **Nothing goes to a reader that has not polled since the coordinator's latest snapshot** (#2404,
  ADR-0097, ADR-0099). Readers send `ReaderPolledEvent` from the first `pollNext` after each
  `snapshotState`; `assignAvailable`, the transition acknowledgement and `signalNoMoreSplits` go
  through `mayReach`, and `assignBeyondFreeSlots` gives each split to the least-loaded reader that
  passes it. The gating snapshot is the latest one not aborted and not a batch snapshot (id -1), and a
  newly registered reader is reached at once, as in the Spanner module. A `HybridSource` switch and
  a restarted reader's catch-up through earlier sources are outside the gate (#2406); the fix
  belongs in Flink (#2407), and a connector-side registration probe was declined (ADR-0097). A new
  assignment path must go through the same gate; `notifyCheckpointComplete`,
  capacity reports, reconciliation and the first-checkpoint timer all reach the assignment routines.
- **Positions arrive per completed checkpoint, not per heartbeat.** Readers send the floor entry
  of their recorded snapshots from `notifyCheckpointComplete`, and current positions at most once
  a second only until a checkpoint completes; an assigned split takes every report.
- **A merge target waits for coverage, not a token count.** Every `CloseStream` contributes a token
  whose own partition range names its parent; only a coalesced set covering the entire target can
  become one split with the full token list. A split is the same rule's one-token case.
- **The native SDK surface stops at the reader boundary.** `GenerateInitialChangeStreamPartitions`,
  `ReadChangeStream`, `ReadChangeStreamQuery`, `ChangeStreamMutation`, and its entry types carry an
  Apache-Beam-only `@InternalApi` annotation in the pinned client; its aggregate `Value` model is
  `@BetaApi`. Because the connector-owned public model mirrors that unstable surface, the whole
  change-stream public surface — `BigtableChangeStreamSource(+Builder)`, the deserialization
  schemas, `BigtableChangeStreamMutation` and its nested types — is `@PublicEvolving`, not
  `@Public` (`docs/adr/0141`, `docs/adr/0124`'s revision). The reader inspects complete SDK
  mutations, converts only retained entries to the
  connector-owned public model, and exposes no public raw-SDK escape. With no entry filters it
  bypasses filter evaluation but still performs the public-model conversion. Reread the input
  surface on every client upgrade and extend `BigtableChangeStreamMutationConverter` — the one
  fail-closed `instanceof` chain over the SDK's own types — for every new SDK entry or value
  subtype before accepting it.
- **The connector's own entries dispatch through a visitor, not `instanceof`** (ADR-0126).
  `BigtableChangeStreamMutation.Entry` and `Value` declare package-private `accept` methods and
  `ChangeStreamMutationDispatcher` carries the two `@Internal` visitor contracts, so adding a
  subtype fails to compile at every handler — the serializer's write half, the table envelope
  converter, and the selected-cell classifier — rather than reaching a runtime message. Callers
  outside the connector branch on `Entry.getKind()` or `Value.getType()`. Three things the visitor
  does **not** hold, all of which an added subtype still needs by hand: the serializer's
  `readEntry`/`readValue`/`copyEntry`/`copyValue` stay `switch`es over a wire tag, the copy path's
  `tag < SET_CELL || tag > MERGE_TO_CELL` bound refuses a sixth tag until it is widened, and the
  SDK-side converter above still needs editing — though not finding: see the next rule.
- **The client's own entry and value sets are pinned where the bump lands, not where the job runs.**
  `BigtableChangeStreamSdkEntrySurfaceTest` asserts `Value.ValueType`'s constants and the method set
  of `ChangeStreamRecordAdapter.ChangeStreamRecordBuilder` — the surface a `ChangeStreamMutation` is
  assembled through, so every entry kind the client can build is a method on it. That is what makes
  the SDK's method-less `Entry` marker interface pinnable without a classpath scan. It is the
  reader's half of the libraries-bom bump `BigtableWriterMutationCaseTest` covers for the sink, and
  the two additions it would have caught, `addToCell` and `mergeToCell`, arrived in the same client
  release that grew `Mutation.MutationCase`.
  A `mvn compile` without `clean` can miss the breakage — measured, an incremental build reported
  success while a clean one named all three handlers.
- **The application profile is required and single-cluster.** Preflight rejects a visible
  multi-cluster policy; missing permission to read profile metadata does not add a new requirement,
  and the reader translates the service rejection instead. Start-position and restore-expiry
  behavior is ADR-0094's shared contract.
- **`ChangeStreamRestoreResolver` wraps the base restore seam because this module also resolves
  splits at the reader** (`docs/adr/0138`): the enumerator calls the base API directly, and the
  wrapper adds only what the reader-side path needs — serializability, the reader's one
  credentials load, a split-shaped signature; the policy stays the base
  `StartPositionResolver`'s. Spanner resolves at the enumerator alone and uses the base API
  bare; do not read the wrapper as a second restore policy or port it there.
- **The change-stream opener holds the shared client holder rather than its own lifecycle**
  (`docs/adr/0131`, refined by #1046). `DataClientChangeStreamOpener` carried the module's third
  copy of the lazy client lifecycle — left out of the #956 fold because its credentials arrived by
  push while the scan seams still pulled, an asymmetry #974 removed. It measures clean against
  ADR-0131's question: `open(...)` retains nothing, every stream's lifecycle lives in the reader's
  `ActiveRead`, and nothing re-checks after an unguarded call. So it delegates to
  `LazyBigtableDataClient` like the scan source's two seams, and the closed-before-use failure is
  the holder's, naming the seam and the table. The seam has no emulator-endpoint source, so the
  holder is constructed with none.
- **The service partition always goes onto the wire as `[closed start, open end)`, even when an
  endpoint is empty.** The SDK uses an empty key for an infinite endpoint but the service still
  requires the protobuf boundary oneof to be set. `RowRanges.copyOf` intentionally normalizes the
  empty key for internal algebra, so the reader reconstructs the explicit boundary pair before
  building either a `ReadChangeStream` request or an SDK continuation token (#533).
- **That normalization is owed on the way *in*, not only on the way out** (#943). Every range the
  service hands back — `generateInitialPartitions`, and every `ChangeStreamContinuationToken`
  partition — is built by `ByteStringRange.create`, which unlike the four setters leaves an empty
  key as a *bounded* bound. So `ChangeStreamCoordinatorClient.generateInitialPartitions` declares
  normalized output, `DefaultChangeStreamCoordinatorClient` folds both its branches through
  `RowRanges.copyAll`, and the reconciler folds the token partitions it reads directly. Skipping it
  is silent: a table's last partition reads as a range ending at the empty key, so no gap is ever
  reported for it, and its first never matches the `MissingPartition` remembered from the previous
  scan, so neither grace period elapses and the partition is never restarted.
- **A bounded run's finished ranges stay in the reconciliation ledger** (#951). A partition that
  reaches `boundedTimestamp` closes with no successor, so it leaves `assigned` and nothing replaces
  it, while `generateInitialPartitions` goes on reporting that keyspace for as long as the table
  exists.
  The
  enumerator therefore records those ranges under `bounded`, the reconciler counts them as covered,
  and they are checkpointed so a restore keeps the account. Skipping it deadlocks the run: a
  non-empty missing ledger blocks `signalBoundedCompletionIfDrained`, and that signal is the only
  thing that stops the scans. **The `bounded` gate is load-bearing in the other direction** — a
  continuous run has no end time to close a stream at, so a successorless close there is a loss and
  must still be restarted.
- **A bounded completion signal is owed to readers that register after the ledger drains** (#1041).
  `signalBoundedCompletionIfDrained` broadcasts only to readers registered at that moment, while
  Flink registers a later reader in the enumerator context before calling `addReader` on both
  supported minors. `addReader` therefore replays no-more-splits when `boundedComplete` is already
  set. Without that replay, an empty late reader stays at `NOTHING_AVAILABLE` instead of reaching
  `END_OF_INPUT`, so the bounded job can remain unfinished.
- **Before rendering a byte string, read `RowRanges`' class javadoc and pick by who reads the
  result** (#1012, ADR-0080). Four forms, and the choice is not made by package: escaped
  (`RowRanges.format`) for a person reading a log line or an exception message; Base64 for a pattern
  the user writes (`family:qualifierBase64` — the row-key options take Base64 only when
  `scan.row-key-encoding` asks, its default being `UTF8`);
  `toStringUtf8()` only where the value is text by construction, which among row keys, qualifiers
  and cell values means a qualifier built from a DDL field name and nothing else; and **not rendered
  at all** in a value type a user's own code logs — `FailedMutation` prints the mutation's size,
  `BigtableChangeStreamMutation` has no `toString`. An exception message is the deliberate
  exception, having one chance to name the offending row and no accessors. **That last arm bounds a
  `toString`, not an object graph**: a `FailedMutation` from a serialization failure has a `null`
  `getRowKey()`, so its `getCause()` is the only place the row can be named — and whether it is
  depends on that message: the table sink's empty-mutation refusal carries the escaped key, its
  other refusals name none, and a `FailedMutation` may equally wrap what a user's own serializer
  threw. Measured on #1012.
  `toStringUtf8()` on anything else exposes and destroys the value at once, since invalid UTF-8
  becomes U+FFFD rather than failing.
- **`RowRanges` lives at the module root**, not under `source/`: it serves both source directions
  and both halves of the table layer — 26 importers in the main tree across ten packages — which is
  ADR-0055's rule for a type belonging to the connector as a whole. Moved there in #1012. Six
  packages do not import it, the DataStream `sink/` tree among them — which for that tree follows
  from the rendering rule above rather than being a separate one.
- **`RowRanges.format` is a renderer and never an identity** (#910). Range identity is
  `ByteStringRange.equals`; the rendering call sites are correct as they are, and the four
  `StartPositionResolver.resolveRestored` arguments are labels for a log line and a message, which
  that resolver never compares.
- **`escape` spends `*` on the sentinel, so it escapes `0x2A` like an unprintable byte** (#947).
  `format` prints `*` for an absent bound, and `*` is printable, so a bound *at* that key used to
  render identically to no bound — one string for two ranges, in exactly the warning an operator
  reads to tell two partitions apart. The renderer is injective over every reachable bound shape and
  a test asserts that as a property; correctness does not rest on it, and must not be made to.
- **The connector-owned mutation supplies its own tagged serializer.** It preserves all mutation
  metadata and the ordered typed entries and values in the pinned 2.80.0 input model. Its
  `@TypeInfo` annotation keeps later `TypeInformation.of(BigtableChangeStreamMutation.class)` calls
  on that serializer instead of reflective Kryo (#533, #586).
- **The connector-owned mutation is named for the product, and compares by value** (#921, #922). The
  SDK owns the plain `ChangeStreamMutation` name, so every boundary between the two used to qualify
  one of them; `BigtableChangeStreamMutation` lets both be imported. It carries `equals` and
  `hashCode`, and **deliberately no `toString`** — the row key and cell values are the row's own
  data, and the same rule already governs Spanner's `DataChangeRecord`. A redacting `toString`
  rendering only sizes was considered and declined: redaction is a property of one implementation,
  not an invariant, since no test can pin the absence of user data in a free-form string and every
  later widening of it is individually plausible. Do not add one to either type without settling
  both connectors together.
- **Entry filters are output projection, not an RPC predicate.** Family and qualified-column regexes
  run on the complete SDK mutation before retained entries are converted for the user deserializer.
  Qualified columns match `family:` plus canonical padded standard Base64; family deletes bypass
  qualifier filters. An empty projection is delivered by default or bypasses conversion and
  deserialization under the explicit skip flag, while both paths advance token and low-watermark
  state and report removed entries (#586).
- **Concurrency is a reader-subtask bound, not a service quota** (`docs/adr/0103`). The enumerator
  fills the free slots a reader advertises, then, once every subtask has reported, hands every
  split still left to the reader holding the fewest (#1893), because a split waiting for a free
  slot would not be read while the readers' partitions stay stable. A report can predate splits
  already sent, so the reader also reports the splits its attempt has received and the
  enumerator counts the rest as in flight. The reader keeps every split beyond its bound in FIFO
  order and rotates at emitted heartbeats. Each active read has at most
  one outstanding response, and the shared handover queue has the same bound as active reads.
  Remove a response before requesting the next one, and keep the physical read slot occupied until
  a cancelled RPC actually terminates. The five-second heartbeat that paces those rotations is an
  internal constant, deliberately not the builder option Spanner's is (#980); it is also the unit of
  `missedHeartbeatIntervals`, so read `docs/adr/0103` before exposing or changing it.
- **Delivered and emitted positions remain separate for every active Change Streams partition.**
  Only the task thread advances checkpointed state. An RPC failure retains the emitted split and
  fails the task without reporting a transition; connector cancellation can rotate or close a read
  but never completes it. Reader lag gauges use the minimum checkpointed assigned position, and
  enumerator lag uses the oldest unassigned position; both clamp clock skew and overflow.
- **An estimated low watermark is checkpoint progress and observability, not a Flink source
  watermark** (`docs/adr/0109`). Bigtable explicitly permits a future record below an earlier
  estimate, so neither a coordinator-wide minimum nor a finite delay can prove the non-early
  contract. The builder exposes no native-watermark opt-in, the Table source does not implement
  `SupportsSourceWatermark`, and applications own any ordinary watermark strategy and late-data
  policy they choose.

## Table API / SQL (`docs/adr/0086`, scan `docs/adr/0092`, Change Streams `docs/adr/0106`; shared rules `docs/adr/0014`, `docs/adr/0139`)

- The `table` layer maps onto the DataStream builders, never re-implements: one `ConfigOption` per
  setter, applied through `OptionSetters` (`docs/adr/0133`), no default restated. Table-owned options have no
  builder setter behind them and form a separate partition in `BigtableOptionParityTest`. The eleven
  defaulted table-owned options are `scan.mode`, `scan.change-stream.debezium.key-prefix`, `null-string-literal`, `decode.trailing-bytes`,
  `scan.change-stream.selected-cell.garbage-collection`, `scan.row-key-encoding`, `lookup.async`, `sink.cell-timestamp.truncate-to-millis`,
  `sink.insert-only-input-mode`, `sink.map-family.update-mode` and `sink.write-mode`; `sink.aggregate.column-family-types` is required
  in aggregate mode and has no default. `scan.change-stream.changelog-mode` is deliberately required so
  selecting a Change Streams interpretation remains explicit, and so is
  `scan.change-stream.debezium.input-mode` under `debezium`. A mapped option gaining a
  default and a defaulted table-owned option losing its own both fail. "No default restated"
  covers the *description* as well (#1045, `docs/adr/0139`):
  `BigtableConnectorOptionsTest.noDescriptionRestatesADefault` rejects the shared restatement
  phrases, and a failure edits the description — the reference page (mapped options) or the table
  page's row (table-owned options) is where a default is written. The HBase-provenance sentence
  on `null-string-literal` is deliberately outside the rule: it says whose the default is, not
  what it is.
- **Change Streams defaults to no interpretation: its DDL explicitly selects the exact
  insert-only mutation envelope, the constrained selected-cell upsert contract, or the
  Debezium-compatible output of either** (#600, #603, ADR-0106, ADR-0226).
  It preserves the row key and ordered `SetCell`, `DeleteCells`, `DeleteFamily`, `AddToCell` and
  `MergeToCell` entries through discriminated raw-value, raw-timestamp, integer and typed-bytes
  fields.
  It never claims row-level update or delete semantics without before and full after images.
  Reject a primary key, any physical schema change, an unknown future SDK entry/value subtype and
  every option owned by the bounded scan instead of widening or ignoring the contract.
  **A Change Streams table is source-only**: reject `scan.mode = change-stream` on the sink path,
  and reject the Change Streams options there too. Keep the scan and lookup options a sink cannot
  act on accepted — one table legitimately scans and writes under separate application profiles.
- **Selected-cell mode is stateless because the producer supplies the complete logical value.**
  Require exactly one physical primary key and at least one non-key field besides the commit
  columns below; decode the mutation row key with `CellValueCodec` and the remaining non-key fields
  with insert-only `value.format`.
  Accept only one full selected-column or selected-family delete followed by exactly one selected
  `SetCell` for `UPDATE_AFTER`, or that delete alone for a key-only `DELETE`.
  A garbage-collection mutation that deletes the selected column (any range) or family emits
  nothing under `scan.change-stream.selected-cell.garbage-collection = ignore` (the default) and a
  key-only `DELETE` under `delete`, with no source-cluster comparison (`docs/adr/0226`, a released
  behaviour change: it used to fail the job). The mutation cannot tell the column's last version
  from an older one (measured), so never make `delete` the default or read the range as proof of
  removal, and do not add a `fail` value (owner). A GC entry that sets or aggregates the selected
  cell fails under either setting. Build no expiry of your own: the change stream's GC record is the service's deletion,
  delivered days after max-age, and the docs cite Google for that delay.
  Ignore unrelated entries and fail on every ambiguous user mutation, wrong source cluster on a
  user mutation, aggregate mutation, and zero/multiple/null format output.
  Do not add a lookup, snapshot bootstrap, old-value state, or format metadata.
  `scan.change-stream.commit-timestamp-column` and `scan.change-stream.tie-breaker-column` name
  non-key `TIMESTAMP_LTZ(9)` and `INT` columns the source fills from the mutation on every row, a
  key-only delete included, and `value.format` does not decode (`docs/adr/0194`). They are physical
  because before Flink 2.5 reading a metadata column keeps Flink's `ChangelogNormalize`, which completes a delete
  from the held row; `SelectedCellCommitColumnsPlanTest` pins that 2.x drops it for a
  physical-only query and 1.20 does not, and that 2.5 drops it for a metadata query too
  (FLINK-41803).
- **`debezium` mode emits insert-only Debezium-compatible rows from one of two inputs**
  (`docs/adr/0226`). `scan.change-stream.debezium.input-mode` is required there, has no default,
  and is refused under the other modes, on bounded scans and on sinks. `envelope` wraps every
  mutation (GC included) as `op = c` with the envelope image as `after`, refuses the selected-cell
  options, `value.format`, `decode.trailing-bytes` and the key prefix, and takes no key copy — never give the
  envelope output a row-key message key. `selected-cell` reuses the classifier and the shared
  `SelectedCellDecoder`: replacement `u`, delete `d` (selected-cell GC too, only under `delete`), key-only `before`, and
  exactly one `key_<field>` (prefix from `scan.change-stream.debezium.key-prefix`, #2624) naming the row-key image field, plus at least one other image field
  (refused in SQL and in the DataStream builder, as the keyed mode requires a non-key column).
  `DebeziumSelectedCellDeserializationSchema.Builder#trailingBytes` defaults to `REJECT` while SQL's
  `decode.trailing-bytes` keeps `ignore`; do not align them. Both refuse a SQL primary key and the
  coordinate-column options (the values are in `source.ts_ns` / `source.tie_breaker`). Non-key
  image fields must be nullable (a null means "not sent"); refuse NOT NULL at planning, and the
  DataStream builder relaxes them itself. The `source` catalogue in `DebeziumRowLayout` is closed;
  adding a field is an owner decision. `selected_cell_family` / `selected_cell_qualifier` (BYTES;
  empty stays empty, not null) are filled for the selected-cell input and null for the envelope,
  which therefore requires them nullable. Both APIs project through `DebeziumRowLayout` and
  `DebeziumRowDataDeserializationSchema`; keep Bigtable's copy independent of Spanner's. A
  layout-rule refusal names the SQL options or the builder setters according to the API that
  configured the layout; check each rule once, in `DebeziumRowLayout`. The DataStream schemas take
  no table or profile: `BigtableChangeStreamSourceBuilder#build()` calls
  `BigtableChangeStreamDeserializationSchema#forSource(BigtableChangeStreamSourceDescription)` on
  every deserializer and never inspects its type (owner: no `instanceof` there). Both schemas
  return a bound copy; one that never receives the call (e.g. wrapped by a user who did not
  forward it) fails in `open()`. `DebeziumSelectedCellDeserializationSchema#forSource` refuses a
  source that filters entries, because a `DeleteFamily` survives qualifier filters and a
  filtered selected `SetCell` would read as `d`.
  `DebeziumMutationDeserializationSchema` keeps accepting the filters: `entries` hold the retained
  entries, and a fully filtered mutation is a `c` with empty `entries` unless
  `skipMessagesWithoutChange(true)`.
- **Readable Change Streams metadata is scalar mutation data, not source protocol state** (#601,
  ADR-0106). `mutation-type` is `STRING NOT NULL`; `source-cluster-id` is nullable and maps the GC
  model's empty id to null; `commit-timestamp` and `estimated-low-watermark` are
  `TIMESTAMP_LTZ(9) NOT NULL`; and `tie-breaker` is `INT NOT NULL`. Append only the planner-selected
  keys in the order it supplies and retain `java.time.Instant` nanoseconds. Continuation tokens
  remain checkpoint state, and a partition's estimated low watermark does not implement
  `SOURCE_WATERMARK()` (#604).
- **The DDL model and the cell encoding are Flink's HBase connector's, and the encoding is
  normative** — one atomic column is the row key, every `ROW<...>` column is a family, cell bytes
  are `Bytes` as `HBaseSerde` applies them. `HBaseSerde` is the interop target, **not**
  `HBaseTypeUtils`: the two disagree on `DATE` and `TIME`, and only the first is what a Flink SQL
  HBase job writes. `CellValueCodecTest`'s golden vectors are the record; a round-trip test would
  pass with the interop broken. Three traps they pin: `true` is `0xFF`; a `TINYINT` must not go
  through a numeric overload (a `byte` widens to `short`); and the length rules are HBase's own
  (ADR-0136, #1037) — `Bytes.toBoolean` rejects any length but one while the other fixed-width
  decoders read an overlong value's prefix, a tolerance `decode.trailing-bytes = reject` opts out
  of uniformly. The policy travels beside the declared type through `TypedFieldDecoder`; do not
  add a decode path that resolves without it. **The interop is the byte layouts, not
  the error policy**: a decimal overflowing its declared `DECIMAL(p, s)` is a decode failure —
  `IllegalArgumentException` from the codec, wrapped by the address-naming guards — never the
  silent `NULL` the HBase connector reads, which aliased real data onto the empty-cell convention
  and put a null in a NOT NULL row key (#1038, ADR-0135). Rescaling to the declared scale rounds
  and is not an overflow by itself; the overflow is judged after rounding, so a rounding carry
  can overflow a value whose stored digits look representable.
- **A top-level `MAP<STRING|BYTES, V>` column is a column family too** (`docs/adr/0172`), this
  connector's addition to the HBase model and the shape #1216's catalog derives. Keep the `ROW`
  encoding untouched; map values reuse the codec's field encoder through an `ArrayData` element
  getter, so there is one layout switch — do not add a second one over `ArrayData`. A cell-less map family reads `NULL`,
  never an empty map — the pushed `m IS NOT NULL` family prefilter depends on it. `BYTES` keys live
  in an unsigned-order tree map: a `byte[]` hashes by identity, and a hash map keeps one entry per
  version (measured). Writes follow `sink.map-family.update-mode`: `merge` sets cells only,
  `replace` puts `DeleteFromFamily` first in the same entry. `append`, `increment` and `aggregate`
  write one rule or `AddToCell` per non-null entry and check the map's value type where they check a
  qualifier's (#1569), so a map family never passes their type loops vacuously; any new loop over
  `Family.getQualifiers()` must decide what a map family means there. A null map key fails through
  the one shared `RowDataSerializationSchema.nullMapKey` message, and an error naming a map key
  renders it with `RowRanges.format`, never `toStringUtf8()`. `sink.map-family.update-mode` stays
  rejected in the three modes. A map makes
  the mutations per entry data-dependent; the client's `Mutation` refuses the 100,001st (or one past
  200 MiB) inside `serialize()`, so an oversized map is a routed serialization failure (the count bound
  measured; the byte bound read from the client source); the staged writer bounds an
  entry at 99,999 plus its marker and fails the job instead. Do not move map
  mutation-building out of `serialize()`, or the writer's later `toProto()` check fails the job instead.
- `BigtableTableSchema` and `CellValueCodec` sit at the **`table` root**, not in a subpackage: both
  directions share them and neither may import the other (ADR-0055's module-root rule one level
  down). A colon in a family name is rejected there — `familyNameRegexFilter` refuses one even
  escaped, so such a family would be writable and never selectively readable.
- **Upsert for an updating query, and a `-D` deletes the whole row.** `UPDATE_BEFORE`, a null row
  key, a row key encoding to zero bytes and **a row whose every family is null** each fail the
  record rather than skipping it; the HBase connector drops two of them, which leaves an incomplete
  table under a green job, and the last would otherwise reach the service as a mutation-less entry
  and return an `INVALID_ARGUMENT` naming nothing.
- **An insert-only query is upsert by default, with a table-local insert-only compatibility mode**
  (#496, ADR-0102). FLIP-558's 2.3 planner may demand `ON CONFLICT` of that default when it cannot
  infer the query's upsert key, including a plain `INSERT .. VALUES`; that is the cost of exposing
  Flink's conflict strategies and Bigtable's physical upsert capability. The
  `sink.insert-only-input-mode = insert-only` escape restores #488's append answer for an
  INSERT-only requested changelog, so a clause-less statement is portable across 1.20, 2.3 and
  2.4; it must never narrow an updating requested changelog. The existing
  `CrossVersionChangelogMode` remains the only per-major API seam. The planner-wide alternative is
  `table.exec.sink.require-on-conflict = false`, which older versions ignore. The docs page's ON
  CONFLICT section is owed an edit with any change here.
- **Whether a delete may carry the upsert key alone is answered by the DDL's primary key** (#470).
  Declaring one makes that key the row key; declaring none lets the planner key its upserts on
  whatever the query is unique by, so the sink asks for whole rows and the planner completes each
  one — measured on 2.2.1, that is a `ChangelogNormalize` on a query carrying deletes and nothing
  at all on an insert-only one. Answering `true` unconditionally, as this layer did until #470,
  sends a delete with a null row key — measured end to end, the job dies on "The row-key column
  'rowkey' is null". **The completion is from what the job has seen**, so a `-D` for a key this job
  never inserted is dropped; that is the planner's behaviour and it already applied wherever a
  primary key was declared, which is why a test proving `deleteRow` must ride the insert and the
  delete on one stream or use a retract source. **`ChangelogMode.upsert(boolean)` and `keyOnlyDeletes()` do
  not exist on the 1.20 LTS build** — naming either anywhere, including in a test, breaks that
  build and not this one, which is why the answer goes through `CrossVersionChangelogMode`, package-private beside
  its only caller as `CrossVersionCheckpointId` is — unlike `CrossVersionSink`, which is public
  because sinks in sibling packages implement it.
- **Two rows for one key in one `MutateRows` have no defined winner** (the proto says entries may be
  applied in any order, even for the same row) and, inside a millisecond, no second cell version
  either. An integration test that needs an order sends them from **separate jobs**, or sets
  `OrderingMode.PER_KEY` (`docs/adr/0190`); one that
  batches them is asserting the emulator's submission order. **Separate *requests* are not enough,
  and `sink.batching.element-count-threshold` = `1` is not the escape hatch it looks like** —
  measured on #470's follow-up, one entry per request made a delete stop taking effect on the 1.20
  build, because the requests one job has in flight are concurrent rather than ordered. A test that
  cannot use two jobs — the table layer's delete test, since `ChangelogNormalize` knows only what
  its own job has seen — asserts something order-independent instead. Writable `timestamp`
  metadata is a nullable `TIMESTAMP_LTZ(6)` applied identically to every cell a row writes and
  ignored by a delete; absent or null metadata takes the writer clock the schema stamps itself,
  through the transient `CellClock` seam (ADR-0149) — not the client library's. The reading is
  microseconds and every writer-clock `SetCell` is sent `CLIENT_AUTO_GENERATED` (#1999), so the
  service stores it at the table's granularity; the entry is built with the model and re-marked
  through `fromProtoUnsafe`, which is sound only while a row's cells share one timestamp source.
  An explicit timestamp keeps its origin, and an aggregate contribution keeps the clock's
  millisecond, unmarked: it addresses a cell and is sent unchanged. The emulator client's
  `MillisTimestampInterceptor` rounds every client-generated `SetCell` to the millisecond, so the
  production path's microseconds are observable only on the service or through a client without
  it (`BigtableEmulatorDeviationITCase`). This connector stamps only mutations it builds: a
  DataStream serializer that builds its own `RowMutationEntry` owns its timestamps and still gets
  the client's clock.
  The client reuses one mutation for its own retry, but Flink replay serializes again, so ordinary
  upsert replay idempotence requires a stable explicit record timestamp; keep-latest has ADR-0153's
  replacement semantics. Bigtable validates millisecond
  granularity by default; `sink.cell-timestamp.truncate-to-millis=true` explicitly opts into
  dropping the final three microsecond digits. **#471 measured but did not convert the
  observation into a guarantee** (ADR-0093): 86,196 same-row pairs, mirrored across request sizes
  2 through 19,998, produced zero reversals on real Bigtable. The default retains the bulk path and
  the caveat; a permanent test asserting submission order without the mode would contradict the
  service contract.
- **Per-row order is opt-in, in both write families** (`docs/adr/0190`, #1620):
  `OrderingMode.PER_KEY` on `BigtableWriterOptions` and on `BigtableRequestOptions`, one
  `sink.ordering-mode` key mapped by both mappers (the parity test pins it as shared). The key is
  `TableRowKey` — table plus row key — taken from the `toProto()` the writer already builds for the
  size. In `BigtableWriter` both parks keep the row's turn; the turn ends on success, on a routed
  solo verdict and on a fatal answer. Resolve the destination's state *after* `awaitCapacity`,
  because the wait can now run the repair and the isolation pass, whose `stateFor` may evict an
  instance. The wait's one-send-per-wait rule has an exception: after it submits ready entries
  itself it may send again, or they sit in the accumulator until the client's 1 s timer.
  `OrderingMode` is an `@Experimental` closure stop, because the `@Public` `BigtableWriterOptions`
  names it (ADR-0124's revision); do not copy Firestore's `@PublicEvolving`, whose options type
  is not `@Public`. `aggregate`, the staged sink and both async helpers refuse `PER_KEY`; `bufferedEntries` and
  `bufferedRequests` (sink surface only) report the held writes. The emulator ITs fail without the
  mode in most runs (3 of 4 and 4 of 4, measured), so they are the regression tests; `*RowOrderTest` pins each turn rule (killed by
  mutation, 2026-10-29).
- **Keep-latest replaces only physically written cells** (ADR-0153): append an unbounded column
  delete immediately before each SetCell in one row entry. Keep null scalar encoding, skip null
  families, preserve undeclared cells, and retain the ordinary DELETE, timestamp, changelog and
  writer-option paths. GC remains independent. Replay bounds visible versions but can change the
  timestamp and winning value; do not claim ordering or exactly-once effects.
- **Table creation takes its families from the DDL and its rule from two keys**, unioned when both
  are set, and **at least one is required** under `create-if-needed` — stricter than the DataStream
  API, because ordinary upsert can accumulate versions across replay. Keep that requirement
  independent of the write mode (ADR-0153). Defaulting the rule instead was declined: that would be
  this layer inventing a default rather than mapping one.
- **The table source serves projection as a family filter** (`docs/adr/0092`): retained families
  become an interleave of `exactMatch`, a projection retaining **no** family becomes the keys-only
  chain (`cellsPerRow(1)` + `value().strip()`) — an empty interleave would drop every row, not
  strip them — and the filter is applied even unprojected, which is what keeps undeclared families
  off the wire for `SELECT *` and makes the declared-but-absent-family `NOT_FOUND` uniform. The
  converter resolves the *original* schema plus a projected-index array; never re-derive a
  narrowed `BigtableTableSchema` — `of()` rejects the rowkey-less and empty shapes a projection
  legitimately produces. A family none of whose declared qualifiers has a cell reads as a `null`
  field (the sink's mirror; `HBaseSerde`'s row-of-nulls declined), and the latest cell version is
  chosen by the converter. Every read retaining a family also starts its filter with
  `cellsPerColumn(1)`, ahead of the existence conditional so the predicate tests the latest
  version; the keys-only chain takes none (#1841). Keep the converter's choice: the link saves
  transfer and is not what makes today's answer right. Keep the link first too: it holds the
  predicate's input equal to the converter's, so a later pushed predicate cannot match on a
  version SQL never sees.
  Range keys default to UTF-8; `scan.row-key-encoding=BASE64` accepts only canonical padded RFC
  4648 standard Base64 and retains the decoded `ByteString` across scans and every lookup cache
  mode. `scan.row-ranges` is a semicolon-separated union of `[start,end)` entries with backslash
  escapes for grammar characters; one endpoint may be omitted, and diagnostics name the one-based
  entry. It is additive with prefixes and the legacy single-range pair before the existing
  normalization. The factory rejects a bound or prefix element that decodes empty because the
  client silently widens one to the whole table. **The family filter decides row membership,
  not only row width**: a row appears iff a retained family has a cell, and a keys-only query
  sees every physical row — the wide-column model's row existence, pinned by the emulator ITCase.
  HBase makes membership projection-dependent too but adds declared qualifiers individually; a
  retained family holding only an undeclared qualifier therefore appears here and not there. The
  compensating labelled-branch mapping was declined (ADR-0092).
- **Filter pushdown is exact for safe row-key predicates and best-effort for cells** (#518,
  refinements in `docs/adr/0092` and `docs/adr/0095`). Direct field-literal equality, inequality,
  `IN` and null tests become row ranges when their byte representation is exact. Ordering is
  limited to `VARCHAR` and `VARBINARY`. Fixed-width integer and temporal equality uses a prefix
  range because their decoders ignore suffix bytes by default — and under
  `decode.trailing-bytes = reject` those predicates stay residual instead, because no range is
  exact for a fixed-width key there: the prefix set admits a suffix-bearing key as an `=` match
  (unvalidated when a projection drops the key) and its complement excludes it from a `<>` scan
  that must fail on it. The converter validates the row key under `reject` even when the
  projection dropped it (ADR-0136). An empty string or binary literal remains
  residual because the SDK normalises an empty bound to unbounded, so pushing one down would widen
  the scan rather than narrow it — an SDK fact, not an emulator one. `CHAR`, `BINARY`,
  `BOOLEAN`, `DECIMAL` and floating point remain residual. Configured prefixes and configured
  ranges remain a union, then intersect with exact SQL ranges. Positive family or qualifier predicates become
  necessary existence filters but also remain residual: never push raw values across codec nulls,
  byte-order differences or cell versions. Compose the existence predicate as a conditional whose
  true branch is the projection filter, and preserve that plan in a FULL loader created from the
  filtered source. Only streaming mode passes a looked-up table's pre-join predicates (never a
  left join's post-join `WHERE ... IS NULL`) to this ability
  (row-key ranges and qualifier conditions alike); batch mode keeps them in `LookupJoin.where`
  (#2219, held by `BigtableTableSourceITCase`). All cache modes evaluate the residual. Point lookup membership
  uses `RowRanges.contains`, not the stricter split-planning `cuts`; a closed-start key belongs to
  the range.
- Require the row-key equality for a lookup. Additional whole-family ROW keys with scalar children
  go through `base.table.LookupKeyFilter` in NONE/PARTIAL, comparing converted values before caching
  by the full tuple. Reject those ROW keys with FULL: its standard nested-row index is representation
  dependent. Keep MAP, metadata and nested lookup key paths unsupported (ADR-0095).
- `BigtableOptionParityTest` reflects over **four** surfaces, widening the Pub/Sub precedent (which
  reflects over options builders only), and **two** further assertions ride along: no option feeds
  two setters, and every option that feeds something other than one setter is accounted for. Adding
  a setter to `BigtableSinkBuilder` now costs either an option or an exemption carrying its reason;
  `BigtableSourceBuilder` joins when the `scan.*` options do.
- The table layer's compile-scope Table API dependency is `flink-table-common` at `provided` —
  measured: the whole surface this layer needs, up to `DefaultLookupCache`, is in it.
  `flink-table-runtime` is `provided` too, for `InternalTypeInfo` alone: the DataStream Debezium
  schemas must type their nested value rows with Flink's RowData serializer (`docs/adr/0226`,
  Spanner's precedent, the shared `flink-api-tiers.toml` entry). The SQL uber-jar does not bundle
  it; do not let anything else from it into main code without a tier entry.

- Asynchronous lookup retries use `base.table.AsyncLookupRetries` (ADR-0039); keep the read,
  row conversion and failure classifier here, and the stack-safety and late-callback tests in base.

## Catalog (`docs/adr/0178`; shared shape `docs/adr/0168`)

- **One instance is the one database, named by its id**; no `default-database`, and
  `databaseExists` asks nothing. A table resolves as `_key` (the `PRIMARY KEY`, `NOT NULL`) plus
  one `MAP` per family in **name order** — the admin protobuf map has no order contract, and a
  column order that moved between lookups would move a plan. Keep the order sorted.
- **`key-type` (`bytes` default, `string`) types `_key` and every map key, never a value.** It is
  the one catalog-owned option and the one with a default, because a hint cannot change a schema
  (ADR-0168 refined). Under `bytes`, Flink rejects `_key = 'x'` and `m['q']` (no string-to-`BYTES`
  literal coercion, unlike GoogleSQL); `CAST('x' AS BYTES)` folds and is still pushed. Under
  `string`, `LIKE` on `_key` is not pushed.
- **Value types:** `BIGINT` only for a sum/min/max aggregate whose input, and reported state if
  any, is a big-endian or unset-encoding `int64` (unset only with no unknown field in the
  encoding — that is how a newer encoding parses); every other family is `BYTES`, never a
  `getTable` failure. **HLL is decided by its aggregator, never by its state type**: the proto
  names `int64` as the sketch's count-estimate conversion, and `BIGINT` would read each sketch's
  first eight bytes under the default trailing-bytes policy. The emulator has no aggregate
  families, so `BigtableCatalogSchemaTest` builds the client's protobufs instead.
- A family named `_key` fails `getTable` naming the table (the emulator accepts the family).
  No Change Streams table is resolved (a table with a change stream is listed as an ordinary
  table); authorized and materialized views are not listed; the catalog emits no
  `sink.aggregate.column-family-types`, which the source path rejects.
- Tables are listed with `NAME_ONLY` and read with `SCHEMA_VIEW` (see Admin calls), so an
  unknown value type reaches the mapping instead of failing in the client's models.

## Explicit service-account credentials (`docs/adr/0086`)

- ADC remains the default.
  `serviceAccountKeyFile(...)` and the shared Table option `service-account-key-file` carry only a
  path through Flink serialization; never serialize parsed credentials, key JSON or a provider.
- Load and scope the service-account key once per runtime component, and push the provider into
  every seam that component owns; a seam carries no path and loads nothing itself.
  Share one loaded provider across every client family that component owns: sink data and
  table-admin; scan sampling and reading; lookup data clients including FULL cache; Change Streams
  coordinator data, table-admin and instance-admin; and reader stream and restore clients.
  The seam interfaces declare the injection (`ChangeStreamOpener`, `RowStreamOpener` and
  `RowKeySampler` abstractly, `ChangeStreamRestoreResolver` defaulted because resolving can be a
  pure function of the split), so no caller reaches a seam by downcast.
- A configured path must be nonblank and is mutually exclusive with emulator mode.
  Credential-loading failures use the stable sanitized message and carry no cause, path or key
  material.
- Adding another Bigtable client family requires extending the module-local credential loader's
  scope union and adding a direct settings-injection assertion. The single-row client factory is
  the precedent: `DefaultSingleRowClientFactoryTest.injectsTheRuntimeCredentialProvider` asserts
  the provider reaches its settings, and `SingleRowRequestSinks` loads the key before it opens
  anything so a missing file fails with nothing to release.

## E2E and emulator (`docs/adr/0044`)

- The gated suite creates an ephemeral instance per gated **class** (`flink-it-<epoch>-<runId>`
  naming + two-hour sweep); nothing persistent exists to run against. The gate variables cost
  nothing by themselves since #245's `@Tag("gated")`.
- The Table-source gated class shares one ephemeral instance across its scan and Change Streams
  acceptance. The Change Streams test uses a separate single-cluster profile and table, and a
  finite end timestamp so SQL collection terminates without cancellation.
- What real Bigtable answers each rejection with is measured, not inferred; client-side
  `Mutation` limits never reach the wire and arrive as serialization failures.
- `BigtableEmulatorDeviationITCase` asserts what the *emulator* does (INTERNAL instead of
  `INVALID_ARGUMENT`/`NOT_FOUND`, per offending entry rather than per request) so an image bump has
  to declare a change — the emulator-is-not-an-authority rule enforced, not breached. It works: the
  2026-09-03 bump to `583.0.0-emulators` failed here because the emulator stopped accepting an
  empty row key **on the mutate paths** — `ReadModifyWriteRow` still accepts one, which is why that
  half moved to `BigtableEmulatorReadDeviationITCase` rather than being deleted (#1196). Treat a
  failure in either class as a measurement to record, never as a test to relax, and check whether
  the deviation moved before concluding it closed.
- `StubWriterInitContext` cannot drive this writer; emulator tests inject through
  `createWriter(batcher, mailbox, metricGroup)`, and the MiniCluster job tests cover the
  production path.

## Aggregate Table writes and typed families (`docs/adr/0156`)

- Keep SQL aggregate input INSERT-only, with all declared families mapped to INT64 SUM/MIN/MAX/HLL and all integer contributions expressed through AddToCell; a MAP family contributes one per non-null entry and its value type is the integer input type (ADR-0172).
  Skip null families and cells, reject an empty contribution, and preserve repeated same-key inserts.
- Preserve ADR-0149 timestamp behavior: explicit bucket timestamps or a per-cell writer clock when absent/null.
  Do not describe a fixed timestamp as deduplicating an aggregate input.
- Keep aggregate input DDL sink-only; state reads use separate BIGINT numeric and BYTES HLL qualifiers.
- Keep typed provisioning serializable without SDK types, an untyped family raw, and reconciliation add-only. Options containing any aggregate type validate every declared existing type with fatal mismatches; raw-only options reconcile existing families by name only.
  Read raw admin protos so an unknown type in an undeclared family cannot break inspection.
  SQL validates/ensures at writer startup; typed DataStream creation options validate before a destination first sends; raw-only writers retain lazy admin access.

## Configured resource lineage (`docs/adr/0160`)

- Keep lineage on both concrete sources and all three sink families returned by public builders.
  Inspect the effective fixed resolver, including single-row request configuration, without evaluating it.
- Store runtime catalog names and DataStream/Table selection in `LineageMetadata`; keep physical
  table identities and unknown-destination namespaces in `BigtableLineage`.
- Table factory catalog names survive Dynamic Table copies and runtime copies. Retain the MutateRows
  aggregate startup destination and expected families when making a lineage copy.
- Both Change Streams Table modes name the data table and use the source's actual boundedness.
  Lookup and Async I/O/SQL functions are outside FLIP-314 Source/Sink extraction.
- Keep graph/planner tests in the Flink 2.x root; direct metadata and serialization tests run on 1.20 too.
  Declare `flink-runtime` directly as provided while preserving SQL jar listener API exemptions.
