# Detailed guidance — flink-connector-gcp-spanner

Module-scoped guidance, read when working in this module. Repository-wide rules
(build, workflow, version policy, licensing, package layout) stay in the root `AGENTS.md`.
This file holds the rules a session must follow; each decision's record — context, evidence,
declined alternatives — is the named ADR under `docs/adr/` or the docs page.

## Sink design (`docs/adr/0075`)

- **The destination is a database, not a table.** The serializer's `Mutation` names its own table,
  so one sink writes to as many tables as it produces. That is why `DatabaseDestination` is at the
  module root, why the cell weights cover the whole database, and why there are no
  per-destination metrics — the cardinality would be the serializer's to choose. It is also why
  the siblings' `DestinationResolver`/`CreateDisposition` surface has no Spanner counterpart:
  per-record routing already lives inside the mutation (`docs/adr/0138`).
- **No admin seam, no auto-create** (`docs/adr/0138`): creating a relational Spanner table means
  deriving typed DDL from the Flink schema and running a long-running operation — a design of its
  own, not a `create()` behind a disposition flag. The sink writes to tables the user owns; an
  auto-create proposal is a feature with its own issue, not a gap repair.
- **The table sink writes no metadata** (`docs/adr/0138`): a mutation carries only declared
  column values, so there is no out-of-band per-record field for a `WritableMetadata` column to
  write, and `SpannerDynamicSink` stays a plain `DynamicTableSink`.
- **The sink writes table operations only** (#2016). `SpannerWriter.unsupportedOperation` routes a
  queue `SEND`/`ACK`, or any `Mutation.Op` added later, before the cell weights, the size estimate
  or the primary keys read it — those all assume a table, columns and values. Supporting queues
  starts from a real-service measurement of whether `BatchWrite` accepts them, not from widening
  that switch.
- **One mutation per `MutationGroup`.** The group is the unit `BatchWriteResponse` reports a
  status for; anything else gives up per-record failure routing, which is the whole reason this
  sink uses `batchWriteAtLeastOnce` rather than a commit. Measured, not assumed: every rejection
  shape `SpannerRejectionITCase` provokes comes back per group.
- **The writer is synchronous — no mailbox, no in-flight bookkeeping.** This RPC has no
  asynchronous or self-batching form, so there is nothing to wrap. Do not port the Bigtable or
  Pub/Sub writer's machinery here on the assumption that it was forgotten.
- **The client library retries this RPC not at all** (`SpannerStubSettings.batchWriteSettings` is
  `no_retry_0_codes`; `runWithSessionRetry` recovers only a lost session). The retry loop and its
  knobs are the connector's, the Cloud Tasks shape rather than the Bigtable one. Recheck on a
  client upgrade.
- **The connector gives only the data client's `BatchWrite` RPC a 30-second default timeout.**
  It covers the complete server stream, including one that reports some groups and then stalls.
  The generated client setting has no retries; `SpannerWriter` owns retries of undecided groups.
  Reads and admin RPCs keep their client-library settings. Revalidated against
  google-cloud-spanner 6.120.0 for `docs/adr/0075`.
- **Check a transaction option against `BatchWriteRequest`, not against `Options`** (#1992).
  `transactionOptions` hands every knob to `batchWriteAtLeastOnce`, and the client copies only what
  the request has a field for: the priority and tag (`request_options`) and the change-stream
  exclusion. A commit delay has no field there, which is why the sink offers none (#2064). The
  emulator honours the exclusion but records no transaction tag, not even a commit's, so a tag
  claim is the gated suite's to make.
- **The transaction tag is checked at the setter** under ADR-0127's third shape: Spanner's
  tag-limitations page says it truncates past 50 characters, replaces a character outside ASCII
  32-126 with an underscore, and strips leading underscores, all without an error. Round one of
  #2065 removed the character check on the proto comment alone; the page is what shows the
  replacement is silent, so cite it rather than the proto when the check is questioned.
- **Batch write has no replay protection**, so idempotence is the serializer's to supply; it is
  documented on the SPI and on the sink, never enforced.
- `SpannerDatabaseAccess` holds its three operations as functional values over the `Spanner`
  service handle, for the reason `docs/adr/0047` gives for the Bigtable batcher adapter. A test
  faking `DatabaseClient` itself is the thing this exists to avoid.
- `null` from the serializer is skip, and the check sits immediately after the serializer's
  `catch`, ahead of the buffer, the weights and every metric that counts a send (`docs/adr/0001`).
- **Per-row order is a flush, not a sequencer** (`docs/adr/0189`). Under `OrderingMode.PER_KEY`
  the writer sends its batch before a mutation whose row the batch holds; the synchronous writer
  already keeps order between requests. Do not port Firestore's `PerKeyWriteSequencer` here.
  `PrimaryKeys` names a row from the primary keys and their column types read at open (this mode
  only, so `NONE` opens as before), and read again, once per name, for a table they do not list;
  a name still unlisted stays ordered against the whole batch. Never re-read on a schedule, and a
  failed re-read fails the job after the batch write's transient retries (ADR-0189). The Table
  sink's serializer narrows both schema reads to its one table by implementing
  `SingleTableSerializationSchema`, and the reads take that table name (`null` for the whole
  database); do not add a builder setter or a scope type for it. A key value compares only
  in its column type's client-library representation; any other representation, and every other
  doubt, resolves to the whole table.
  Do not reintroduce wire-form or string normalization: review found ways it could split a row.
  Table names fold in both dialects. `OrderingMode` is an `@Experimental` closure stop on the
  `@Public` options (ADR-0124's revision), unlike Firestore's `@PublicEvolving` namesake. The
  emulator does not reorder a request's groups and neither did the service in the 2026-10-29
  measurement, so the unit tests are the firing control, not an IT. The emulator's
  `INFORMATION_SCHEMA` is not the service's: it lists a `PRIMARY KEY ()` table in `INDEXES`, the
  service does not, so a schema-query change is measured on the service before it is claimed.

## Error handling (`docs/adr/0076`)

- **Routed: `INVALID_ARGUMENT` and `ALREADY_EXISTS`, per group only.** Retried: `ABORTED`,
  `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`. Everything else fails the job.
- **A constraint violation is `constraintViolationPolicy`'s decision, defaulting to `FAIL_JOB`.**
  It covers **both** `FAILED_PRECONDITION` (NOT NULL, over-long value, foreign key) and
  `OUT_OF_RANGE` (`CHECK`) — measured; a policy covering one of them is a bug, not a subset.
  The default is failing for two reasons, and the first is the load-bearing one: a constraint
  violation usually means the record-to-column mapping is wrong rather than that one record is
  anomalous, so failing is right *even under a dropping handler*; and `FAILED_PRECONDITION` is
  also what every write gets while a CMEK key is unreachable, which self-heals.
- **Never split a status by its message text** to separate those cases. Spanner's own error-codes
  page says the message may change at any time.
- **Do not add a three-valued fail/DLQ/drop option.** `failedMutationHandler` already is that
  choice; two policies over one decision can contradict each other (ADR-0076).
- **A failure of the request is never routed**, whatever its status: it names no mutation, and the
  mutations it carried have no reported outcome.
- Both code mappings (`ErrorCode` → gax, canonical number → gax) are written-out switches, and
  `SpannerErrorClassifierTest` iterates every value of both. A code added to the client library
  must fail a test rather than silently become unclassifiable.

## Batching and cell weights (`docs/adr/0077`)

- **Bounding the request the writer builds is correctness, not tuning** — but read the quotas page,
  not only the batch-write how-to, before saying which limit a knob defends. 80,000 mutations and
  100 MiB are `Commit`'s; the only row naming batch write is **per mutation group** (80,000), and
  the batch-write page's one sentence is about **size**. So no per-request mutation count is
  documented for this RPC at all: `maxBatchBytes` defends a documented request-level limit,
  `maxBatchCells` and `maxBatchMutations` are proxies for size. Beam's defaults are commit-shaped,
  which is how the per-request framing got in.
- **All three batch knobs are bounded at the setter** (#435): 80,000 / 80,000 / 100 MiB,
  package-private `*_LIMIT` constants with the figure named in the `@param` (the `OptionChecks`
  rule — a public compile-time constant inlines into callers).
  The byte ceiling is **measured** (#441, 2026-08-10): the service refuses at exactly 104,857,600
  bytes and accepts well above 10 MiB, so the looser of the two readings was right and the constant
  did not move. It defends a refusal Spanner documents — under `RESOURCE_EXHAUSTED`, which this
  connector retries, so it is not a fail-fast boundary. The **cell ceiling is
  precautionary** — no request-level mutation count is documented either way.
- **`MAX_BATCH_MUTATIONS_LIMIT` is *derived* — `= MAX_BATCH_CELLS_LIMIT`, never a second literal.**
  Every mutation costs at least one cell, so a batch never holds more mutations than cells; that
  derivation is *why* the number is the same, and writing 80,000 twice would leave the mutation
  ceiling cutting below what a batch may hold the moment the cell ceiling moved.
  `SpannerWriterOptionsTest` pins the equality rather than the value.
- **The three limits are ANDed**, so a batch flushes on whichever binds first and raising one alone
  usually changes nothing. Any claim of the form "setting X large breaks the job" has to name the
  knob that *binds*, or it is false — round two of #435 caught exactly that claim, inherited from
  the issue. The one statically detectable case is `maxBatchMutations` above the *configured*
  `maxBatchCells`, which can never take effect; `build()` **warns** rather than rejecting, because
  the configuration works and refusing it would reject something harmless. That is the only log
  statement in an options class in this repository, and the reason is that nothing else — no
  exception, no changed value — could tell the user.
- **A single mutation that breaches a limit on its own is still never rejected** — the check runs
  before a mutation joins the batch, so Spanner's own refusal names the real limit. A range delete
  over an indexed table costs one for the table **plus one per index per row it matches**, which is
  the one way this sink can reach the per-group 80,000 at all; with no secondary index it costs one
  however many rows it hits, and the sink's single-row estimate is then exact.
- `maxBatchCells` counts index entries, read once from `INFORMATION_SCHEMA` when the writer opens
  — dialect-branched across every visible user schema (the Table sink's one table only),
  primary-key index excluded by name, and
  keyed by schema plus table. GoogleSQL names match case-insensitively; PostgreSQL catalog names
  preserve the distinction created by quoted identifiers. Reading it at creation is what makes an
  unreadable schema a job that never starts.
- **Each `INFORMATION_SCHEMA` statement lives with the model it builds** (`CellWeights.query`,
  `PrimaryKeys.query`, `SpannerInformationSchema`, `SpannerTableReadResolver.metadataQuery`,
  `SpannerChangeStreamMetadataAdapter`), each behind its own exhaustive dialect `switch`. Do not gather them into one holder; ADR-0077 records
  why. A fix to a filter they repeat (the system-schema list, the `PRIMARY_KEY` name, GoogleSQL's
  empty catalog name) goes into every statement that carries it.
- **A table the weights do not know is counted without index entries, never rejected.** The
  default's 16-fold headroom under the 80,000 ceiling is what absorbs that, so raising
  `maxBatchCells` toward it is a real trade and the docs say so.
- **The client library exposes no public route from a `Mutation` to its wire form**, and
  `Mutation.toString()` truncates strings at 36 characters. Hence: the byte limit is an estimate,
  and the dead-letter payload is the Java-serialized `Mutation`. Recheck both on a client upgrade
  — a public conversion appearing upstream would reopen the payload encoding.

## Batch source (`docs/adr/0085`, `docs/adr/0083`)

- **The bounded source's source, split and enumerator families use `BatchRead`.**
  `SpannerBatchReadSource`, `BatchReadSplit`, its state and serializers, and
  `SpannerBatchReadSplitEnumerator` describe one Flink path; `PartitionPlanner` and `PartitionPlan`
  retain the vendor noun for the Spanner planning operation they model.
- **The assignment protocol is the base module's**: `SpannerBatchReadSplitEnumerator` extends
  `PullAssignmentSplitEnumerator` and supplies only the planning step — `restore`, the partition
  call, the plan and its report, the counters, its own `snapshotState`. A change to assignment
  changes both sources and belongs in `flink-connector-gcp-base` (`docs/adr/0083`).
- **A split is one server-planned partition, and the partition is the unit of progress.** There is
  no position inside one to resume at, so a checkpoint records which partitions a reader still
  holds and recovery re-reads each whole. Do not add an offset: `partitionQuery` gives no order
  contract — a query is partitionable only when its plan begins with a distributed union, which
  rules out the top-level `ORDER BY` that would fix an order — and the emulator's own re-execution
  being stable is not a promise. (The emulator refuses `ORDER BY` too, but its check is *stricter*
  than the service's, so it is not evidence for what Spanner does.)
- **A wake-up costs a partition its progress, deliberately**, and the duplicate is logged at WARN
  and counted by `partitionsReread`. Reading on instead would hold a subtask until the client's own
  read deadline whenever the service went quiet. The case is rare because this enumerator assigns
  only on request, so a mid-partition wake-up comes from `SplitFetcher.shutdown()` — which never
  fetches again.
- **Each bounded fetch has public row and decoded-content byte bounds** (`docs/adr/0085`, #1140).
  `maxRowsPerFetch` and `maxBytesPerFetch` bound the TaskManager hand-off, not Spanner partition
  planning or transport paging. The byte estimate is logical content rather than retained heap,
  and one oversized row is emitted alone. A row read ahead at the byte boundary stays only with the
  open stream; wake-up discards it and replays the whole partition, so it is never checkpoint state.
- **The `cancelled` flag decides whether a split finished, never the read's behaviour** — measured:
  closing a `ResultSet` from another thread ends a blocked `next()` either by returning `false` or
  by throwing `CANCELLED`. Both shapes occur.
- **The split serializer writes both vendor values with Java serialization**, which is this
  repository's one exception to "a checkpointed split owns its own byte format" and is forced: the
  partition token is opaque, the accessors are package-private and there is no public factory.
  The exposure is bounded by the snapshot, not by the format.
- **One planner belongs to one enumerator** (`docs/adr/0128`). `SpannerSourceConfig` carries a
  `PartitionPlannerFactory`, not a planner, and `SpannerBatchReadSource` mints one in both
  `createEnumerator` and `restoreEnumerator`, closing it itself if the enumerator's constructor
  throws before taking it. `PartitionPlanner` is deliberately not `Serializable`, so a field of
  that type on the configuration fails to serialize the job graph rather than reappearing as a
  restart loop. `StructStreamOpener` stays an instance on the configuration: a reader's copy is
  deserialized per task attempt, so its identical one-way `closed` flag starts false each time.
- **Nobody calls `cleanup()`** (`docs/adr/0208`, #2265). The planner opens its client for one
  `plan` call and closes it, with the transaction handle, before `plan` returns, because a
  JobManager-side client must not outlive its call; `cleanup()` needs an open client and would end
  every reader's read if it released the session. Readers close their own transaction handle and
  never call it either. Against the pinned client it is a no-op (multiplexed session).
- **Every Spanner client is opened through `SpannerClients.open`**, which holds a `GrpcEventLoops`
  lease for the client's life and returns base's `GrpcEventLoops.LeasedClient<Spanner>` (from
  `openAutoCloseable`, #2312); close the holder, never the
  `Spanner` inside it (`docs/adr/0208`). Settings come from `SpannerClients.settings` or, for a
  component that sets more, `settingsBuilder`: never from a `toBuilder()` copy of built settings,
  whose `build()` drops the event-loop configurator when an emulator host is set — `open` refuses
  such settings. **A JobManager-side client** (the planner's, the Change Streams coordinator's)
  closes when its call returns, and runs that call in a cancellable gRPC `Context` that its
  `close()` cancels first; the catalog keeps one client until it closes. The coordinator's
  `close()` also covers a client still being created: the creation is recorded under the monitor
  before `create()`, `close()` waits for it, and a client that arrives after `close()` is closed
  outside the monitor (#2305). A `close()` that takes the installed client over publishes its own
  release, so a further `close()` waits for it. A client close that `initialize()` runs and that
  fails after the enumerator closed is logged at WARN, an `Error` included, since
  `onInitialized` drops it; so is the planner's close of a client built after its
  `close()`. The enumerator does not drop an initialization failure (#2358): Flink runs
  `onInitialized` on a closed enumerator or, after `shutdownNow()`, never, so one observed while
  open is recorded under the monitor and logged by `close()`, after it waits for the release, if
  `onInitialized` has not reported it, and one observed after the close is logged where it is
  observed; only the closed enumerator's refusal is not logged, and a failed call of a client
  `close()` took over is logged at INFO, since that close may have caused it. Keep this tracking
  rather than base's `AsyncStartupFailureReporter`: `docs/adr/0208` records why (#2391). Flink
  itself suppresses, on purpose, a failure `onInitialized` throws if its coordinator context closes
  before Flink's handler sees it; do not add handling or an upstream report for it: `docs/adr/0208`
  records why (#2371). `close()` logs a failure to close the client it took over before throwing
  it, since
  Flink closes the enumerator through `IOUtils.closeQuietly`. Do not cancel a creation: a failed or
  cancelled emulator check leaves the
  library's stubs open (#2306). The planner therefore builds
  its client in `Context.ROOT`, outside the call's cancellable context, and its `close()` waits
  for the build.
- **A production endpoint is a `ClientEndpoint`, never a second nullable beside the emulator's**
  (`docs/adr/0213`, #2490). Every component below the builders takes the one value, and
  `SpannerClients` turns a service endpoint into the settings' host (`setHost(getHttpsUrl())`),
  never a channel provider, which would drop the event-loop configurator. `setHost` is also what
  overrides `SPANNER_EMULATOR_HOST`, so nothing in the environment is refused for it; the endpoint
  branch turns DirectPath off and refuses `GOOGLE_SPANNER_EXPERIMENTAL_LOCATION_API` when the
  settings build. `SpannerClientsTest`'s child-JVM tests hold all three against a client bump. The
  built-in Cloud Monitoring export beside an endpoint is the library's decision; do not turn it off
  for every endpoint, which would override `SPANNER_MONITORING_HOST`. The table layer refuses the
  `endpoint`/`emulator-endpoint` pair in `validateCredentialsMode`, which the catalog shares.
- **`SpannerClients.open` also lets grpc-gcp's static executor drop its idle threads**
  (`SpannerStaticExecutors`, `docs/adr/0210`, #2296): `GcpManagedChannel.SHARED_BACKGROUND_SERVICE`
  would otherwise hold every finished job's class loader (a separate TaskManager-side retention
  after change-stream jobs is Flink's compiled-class cache, #2317; the Flink report is tracked by
  #2355). Never shut it down: the field is final, and a client opened later in the same class
  loader schedules on it. A field the reflection cannot read only logs;
  `SpannerStaticExecutorsTest` is the tripwire on a `libraries-bom` bump, and
  `SpannerStaticExecutorsITCase` keeps the harness's client closed because an open client rightly
  keeps one thread. The client's `MultiplexedSessionDatabaseClient.MAINTAINER_SERVICE` needs no
  adjustment since google-cloud-spanner 6.130.0 (#2518); the same test fails if a client release
  stops building it with remove-on-cancel and a core-thread timeout of at most a minute, and the
  adjustment then comes back. Remove the rest when #2314 resolves upstream. The class keeps its
  name although it adjusts one executor today; the rename was declined (ADR-0210, #2550).
- **The deserialization SPI emits zero or more non-null records synchronously through a collector.**
  The collector is valid only for the deserializer call and must not be retained. Emitting nothing
  increments `recordsSkipped` once for the input row. The progress model is unchanged: a reader
  resumes only at a whole-partition boundary, so any interrupted partition is replayed from its
  start regardless of how many outputs each row produced.
- **`SpannerRpcPriority` is at the module root, with the enum-to-SDK mapping on it**, because both
  directions take it — `DatabaseDestination`'s reasoning applied. The mapping is one written-out switch,
  so a value added to either side fails to compile rather than silently changing what a job asked
  for; do not grow a second copy in a direction's own package.
- **The two option families are assembled separately** in `BatchClientPartitionPlanner`:
  `Options.dataBoostEnabled` answers with a `ReadAndQueryOption` and `Options.priority` with a
  `ReadQueryUpdateTransactionOption`, which are siblings rather than one hierarchy. Both are a
  `ReadOption` and a `QueryOption`, so each call site builds its own array — a cast to unify them
  compiles and fails at run time.
- **Directed-read options are the default of every client a source opens, never a request option**
  (`docs/adr/0216`, #2012): the bounded planner and readers, the change-stream coordinator and
  readers, and the Table lookup pass them to `SpannerClients.settings(..., DirectedReadOptions)`, so
  metadata reads are routed with the data reads. Do not add them to `queryOptions`/`readOptions`: a
  `Partition` keeps its request options in the checkpoint, and one set there would outrank the
  reader's default after a restore with changed options. Sinks and the catalog do not take them.
  `DirectedReadOptionsChecks` refuses only what Spanner would silently ignore (no list, an empty
  list); a selection with neither field is Spanner's to refuse (`INVALID_ARGUMENT`, measured). The
  Table value is read token by token as one strict JSON document with no name repeated in an
  object and every `location` a string or `null` (`DirectedReadOptionMapper`): `JsonFormat` alone is
  lenient, drops what follows the first value, keeps the last of repeated names, and turns a
  non-string `location` into its text. That a request carries the options is held by
  `DirectedReadRequestTest` against `StallingSpannerServer`, which records each `ExecuteSqlRequest`
  and `ReadRequest`; the emulator accepts the options and routes nothing, and Spanner's
  serving-location metrics do not report where a partition read was served.
- **Client tracing (`docs/adr/0228`, on ADR-0214's supplier) selects OpenTelemetry before every
  client.** `SpannerClients.builder` calls `SpannerTracing.selectOpenTelemetry()` before the first
  `build()`, which would otherwise fix the library's static framework to OpenCensus for the class
  loader, and always sets an instance, `OpenTelemetry.noop()` for `null`, because an unset one means
  the global. Never build main-code `SpannerOptions` outside it. Each TaskManager-side owner resolves
  through `SpannerTracing.resolve` as it starts, before it opens or registers anything; JobManager
  planning, coordination and the catalog pass `null`. Create a batch transaction
  only under `SpannerTracing.leaveCallersSpan()`, and read a `DatabaseClient`'s dialect only through
  `SpannerTracing.dialect`: the library ends the current span with them, tracing or not. A test of tracing calls
  `TracingFramework.reset()` first: test classes share a JVM, and any plain `SpannerOptions` in one
  leaves OpenCensus chosen for the rest. The library records no span for partitioning a read, so
  assert a planner's presence or absence by its `CreateMultiplexedSession` span.
- `SpannerClients` at the module root builds the service handle both directions open. The
  emulator-versus-credentials branch is exactly what `docs/adr/0064` exists for; do not grow a
  second copy.
- **The reader seam keeps a lazy handle; the planner opens one per `plan` call** (`docs/adr/0208`,
  #2265). A `LazyBigtableDataClient`-style holder was measured and declined (`docs/adr/0131`), on an
  argument about the planner's former transaction interlock that #2265 removed: the planner now
  re-checks `closed` only to close a handle opened after `close()`. Re-weigh a holder against the
  opener alone, and record it against ADR-0131, before extracting one.
- `SpannerCredentials` loads only service-account JSON and returns `null` when no credential
  override is configured. Serialize only `serviceAccountKeyFile` paths: bounded and Change Streams
  coordinators load on the JobManager, bounded and Change Streams readers and sink writers load on
  TaskManagers, and Table lookup functions load when they open. Load once per runtime component,
  never once per client. A seam the component must inject into carries no path: `StructStreamOpener`
  and `PartitionPlanner` take `useCredentials` abstractly, and `SpannerBatchReadSource` loads and
  pushes — so no caller reaches a seam by downcast and an implementation that omitted the method
  would not compile. Abstract narrows the silent substitution rather than removing it: an
  implementation may still discard what it is handed and reach Spanner as the process's ADC, which
  nothing logs or counts, so keep that cost in the declaring javadoc.
  `PartitionPlanner` reaches the component through a factory, so what travels is the factory and
  the push is unchanged; the factory carries no key-file path either.
  A seam that builds its own client reads the path itself at the same boundary:
  the two Change Streams client factories load in `create()`, and `SpannerDatabaseRowLookup` loads
  in `open()`. Restored components reload independently, emulator endpoints are mutually exclusive,
  and loading failures remain cause-free so paths and credential material cannot leak.
- **A test needing a `Partition` or a `BatchTransactionId` goes through
  `src/test/java/com/google/cloud/spanner/TestPartitions.java`** — the second file in this
  repository declaring a vendor package, taken under `docs/adr/0067`'s bar and recorded in
  `docs/adr/0085`. Do not treat it as a precedent for a third.

## Change Streams coordinator (`docs/adr/0099`, `docs/adr/0094`)

- **Keep the change-stream public surface at `@PublicEvolving`** (`docs/adr/0141`,
  `docs/adr/0124` and `docs/adr/0221`). The original group moved down from `@Public` before
  the `1.0.0` tag and stays at this tier until it has survived a release under real use.
  It includes `SpannerChangeStreamSource(+Builder)`, `SpannerChangeStreamDeserializationSchema`,
  `DataChangeRecord`, `Mod`, `ModType` and `ValueCaptureType`. Apply the same tier to
  `SpannerChangeStreamDeserializationSchema.identity()`, `DebeziumEnvelopeFunction` and
  `DebeziumEnvelopeKeySerializationSchema`. Treat `source.changestream.debezium` as public API
  and the `source.changestream.enumerator` and `source.changestream.reader` stages as internal.
  The path calls no vendor change-stream API (plain SQL over the TVF).
- The enumerator state is the only partition-lifecycle recovery record; do not add Beam's external
  metadata table. Its version-5 state checkpoints the ledger generation, the bound or its absence,
  only unfinished entries, and split-id proofs for finished parents still named by `CREATED` children. Remove a
  finished split immediately, remove each proof when its last child becomes schedulable, and keep
  the bound of an empty bounded ledger, which no partition is left to carry. Versions 1 and 2
  remain readable as validated complete ledgers and compact during restore; version 3 recorded
  only boundedness, so its completed bounded ledger compares by boundedness alone. Versions 1 to 4
  read as ledger generation 0.
- The enumerator owns one checkpointed source-watermark frontier: the minimum safe watermark across
  every `CREATED`, `SCHEDULED`, `RUNNING` and pending `FINISHED` ledger entry, built from the
  positions completed checkpoints recorded (Debezium's low watermark). Broadcast it to every reader,
  including readers with no assigned split, each once `mayReach` holds (#2404), and reject any transition that would move it backwards
  unless live positions were ever applied. Maintain its counted ordered runtime index incrementally
  and rebuild that index from the ledger. Readers report progress on `notifyCheckpointComplete`
  (Flink CDC's `IncrementalSourceReaderWithCommit`) and, until their first completed checkpoint,
  live at most once a second; never add a per-record coordinator event again (#2204).
- **Nothing goes to a reader that has not polled since the coordinator's latest snapshot** (#2404,
  ADR-0099). A stop-with-savepoint stops the source, then snapshots it, then finishes the task once
  the savepoint completes; an event that reaches a finished task fails it and the stop, and
  `SourceEventWrapper`, `AddSplitEvent` and `NoMoreSplitsEvent` are not loss-tolerant. Readers send
  `ReaderPolledEvent` from the first `pollNext` after each `snapshotState`, waking an idle reader
  for it; every assignment, watermark, finish acknowledgement and end signal goes through
  `mayReach` and waits in the enumerator until that report. The gating snapshot is the latest one not
  aborted and not a batch snapshot (id -1; a `HybridSource` forwards it), in a `TreeSet` pruned below
  each completion and below the oldest snapshot every reader reported, so a failed manual savepoint
  never reopens a
  stop-with-savepoint's stopped readers. A newly registered reader is reached at once (making it wait
  stalls it for good after an ordinary savepoint, which Flink never announces as complete) and
  inherits no waiting request or acknowledgement; a finished reader reports nothing (`HybridSource`
  forwards the other reader events to the current source's coordinator). A `HybridSource` switch and
  a restarted reader's catch-up through earlier sources are outside the gate (#2406); the fix
  belongs in Flink (#2407), and a connector-side registration probe was declined (ADR-0099). Never
  send from `notifyCheckpointComplete` or a timer around that gate, and never send from inside
  `snapshotState` (Flink's assignment tracker already counts such a split toward the next checkpoint).
- A finish is final only once a completed checkpoint covers it (#2204, ADR-0099): every finished
  partition, one that emitted nothing included, stays in the ledger as pending `FINISHED` until then, because region
  failover keeps the coordinator while Flink returns post-checkpoint assignments through
  `addSplitsBack`. A returned split restarts at the returned position, never at reported progress;
  a returned or restored (`PartitionsRestoredEvent`) pending finish becomes unfinished, and
  `reconcileAfterRollback` demotes scheduled children and re-proves parents. Without a completed
  checkpoint within `firstCheckpointTimeout`, finishes become final at once and the frontier follows
  live progress.
- Child discovery does not finish a parent. A reader forwards every child-partitions record and
  sends a separate completion event only after its query ends successfully. A child becomes
  schedulable only after every named parent is finished.
- A reader keeps a finished split, with the child reports it forwarded, in its checkpointed state
  until a `PartitionFinishedAckEvent` arrives, and a restored reader sends both again (#2205,
  ADR-0099; Flink CDC's `finishedUnackedSplits`). The coordinator acknowledges every finish and
  must keep applying a repeated finish or child report idempotent, including a child report for a
  compacted parent whose child has finished since. Do not add a periodic re-request: a lost
  reader-to-coordinator event fails the task. The split position and watermark stop before the
  first child-partitions record, as Debezium's offset does, so a restored query meets it again.
- A whole-ledger fallback starts the next ledger generation (#2409, ADR-0099). Every split carries
  its ledger's generation (split format 3), the initialization event names the coordinator's, and a
  reader drops each restored split of another generation before it opens a query or re-reports a
  finish; restore reports and each progress entry carry the generation, and the coordinator ignores
  another generation's. Never replace this with an instruction that a completed checkpoint clears:
  from Flink 2.1 an unaligned checkpoint's urgent trigger overtakes the queued initialization, so a
  completed checkpoint can hold the discarded ledger's reader splits. Keep restored finished splits
  in a list, not keyed by id, until the initialization: after rescaling, one reader can restore
  two of them under one id. A stamp lost on any copy path (`with*`, child discovery) would drop a
  live split at the next restore, so the enumerator state rejects an entry of another generation.
- The reader releases the split output Flink creates for each restored finished split, and for
  each restored split it drops, on its next `pollNext` (#2238). At the initialization only a dropped
  queued split joins that release; a restored finished split's output is due already. It skips an id queued or
  running again (the fallback's replacement null-token split shares the initial id), because
  releasing an output Flink no longer holds fails the task in streaming execution (even with
  `noWatermarks()`). The coordinator's source watermark goes through the main output, so an
  unreleased output does not hold it back, but under a timestamp-based strategy without idleness
  it pins the split-local watermark at `Long.MIN_VALUE`.
- A finished parent's children wait for a checkpoint too (#2193, ADR-0099's revision): under the
  default `PartitionHandoff.AFTER_CHECKPOINT` the coordinator holds the parent until a checkpoint
  whose `snapshotState` ran after the finish completes, because the parent's last records can still
  be in flight when a child read by another subtask overtakes them. Keep the hold runtime-only (a
  restored checkpoint is complete, so every recorded finish is released), skip it at parallelism 1
  and after a parent whose reader reported no emitted record (do not special-case the initial
  query: Spanner's docs do not promise it returns no data), and keep the no-checkpoint fallback a
  warning, never a failure: the coordinator cannot read the job's checkpoint configuration, so it
  measures `firstCheckpointTimeout` before the first *completed* checkpoint. A `snapshotState` call
  is not that evidence: Flink snapshots coordinators for every savepoint but reports completion only
  for a checkpoint or a synchronous savepoint.
  Do not measure per-key order on the emulator without classifying each move by lineage: it moves
  a key outside the lineage.
- A valid restored ledger wins and never seeds another null-token query. If an unfinished position
  expired, the default is failure; an explicit fallback discards the entire Spanner ledger and
  seeds one null-token query because advancing one old token can skip its terminal child record.
- The public bound (`boundedTimestamp`, `scan.bounded.timestamp-millis`) is inclusive and travels
  with the ledger: the initial entry carries it and every child inherits it. A restore whose
  configured bound differs from the checkpointed one fails; do not re-bound a restored ledger,
  because finished partitions are no longer in it (ADR-0099). A start or fallback resolving after
  the bound fails initialization, and such a failure is logged if the enumerator closes before it
  reports it (#2358; see the client bullet above).
- Missing explicit retention metadata uses the configured fallback, whose connector default is
  seven days.
- Initialize the dialect, stream scope, watched tables and their all-columns mode, retention,
  partition mode, value-capture type, and exclusion options before releasing readers. Log the
  effective settings and warn when an explicit column list will not follow later schema additions
  automatically.
- Restored readers queue their splits until the coordinator's metadata and expiry check completes.
  The initialization releases those of the coordinator's ledger generation and drops the rest, which
  after a whole-ledger fallback is all of them. Do not let Flink's independently restored reader state bypass the
  coordinator decision.
- A bounded ledger signals no more splits only after every partition is finished. Runtime queues
  and dependency indexes are rebuilt from the checkpointed ledger rather than serialized beside it.
- `MUTABLE_KEY_RANGE` is rejected before assignment. Its partition start, end, move-in and move-out
  records are a different protocol, not extra records this immutable-key-range ledger can ignore.

## Change Streams reader (`docs/adr/0101`, `docs/adr/0099`)

- `SpannerChangeStreamRecordEmitter` owns record filtering, deserialization, split progress and
  coordinator events, while `SpannerChangeStreamReader` owns asynchronous query capacity, the
  one-slot handover and query completion (`docs/adr/0138`). Keep record-specific work behind the
  emitter seam so it remains directly testable without opening a query.
- Each reader subtask opens at most `maxConcurrentQueriesPerSubtask` asynchronous TVF queries,
  default eight. Excess restored splits stay in a FIFO owned by the reader and remain in its
  checkpoint until capacity returns.
- One query may hand the mailbox only one undrained result. Its `AsyncResultSet` callback returns
  `PAUSE`, and the reader calls `resume()` only after the mailbox emits or processes that result.
  A query error fails the task while retaining the split; only successful end-of-query sends the
  separate partition-finished event.
- Every query uses `executeQueryAsync` on a strong single-use read-only transaction. GoogleSQL is
  decoded from its nested `ARRAY<STRUCT>` envelope and PostgreSQL from the JSON TVF; Change Streams
  does not enable Data Boost.
- `DataChangeRecord.ColumnType` keeps the complete recursive descriptor as normalized JSON with
  object members sorted recursively. Do not flatten it to the pinned SDK's `Type.Code`:
  `TOKENLIST`, annotations, nested arrays, and future service codes have to survive. `Mod` also
  preserves absent values separately from explicit JSON `null`.
- `DataChangeRecord` carries a `@TypeInfo` factory that selects the connector-owned field
  serializer from `TypeInformation.of(DataChangeRecord.class)`. Keep that path independent of
  reflective Kryo and JDK module openings. Its immutable copy contract, length-prefixed JSON and
  versioned serializer snapshot are part of the raw-record network and state boundary.
- Table and column filters run after dialect-specific decoding and before the user deserializer.
  Patterns fully match the Spanner-reported table name or `table.column`; do not case-fold,
  substring-match, or look up a historical schema. Primary-key metadata and keys always survive.
- Determine filter activation once when constructing the emitter. When all table and column lists
  are empty, pass the original record directly to the deserializer without calling the filter or
  allocating its result. `skipMessagesWithoutChange` alone does not activate filtering.
- When an active column filter retains every column in the record's metadata, return the original
  record before parsing or rebuilding its mod value JSON.
- Column projection removes a rejected non-key name from `columnTypes` and every mod's old and new
  value objects. Empty projections are delivered by default; `skipMessagesWithoutChange` is the
  explicit opt-in to skip them. Either filter outcome still advances split progress.
- A checkpoint stores the active and queued splits with their greatest consumed timestamp and
  watermark. Restore queries that timestamp inclusively, so the boundary can repeat and delivery
  is at least once; advancing it would skip records that share a commit timestamp.
- Data records carry their commit timestamp as the Flink event timestamp. Heartbeats advance the
  partition watermark reported to the coordinator, while child-partitions records are coordinator
  events rather than user records. Readers emit only the coordinator's unfinished-ledger frontier
  through the main source output and never mark a quiet partition idle.
- Convert an inclusive Spanner heartbeat instant to Flink milliseconds by subtracting one after
  `toEpochMilli()`, saturating at `Long.MIN_VALUE`. A later nanosecond instant can truncate to the
  same millisecond, and Flink treats records at or below its watermark as late.
- A reader does not open fresh or restored queries until the coordinator initialization event.
  Preserve queued state in checkpoints while waiting, and reject duplicate or unknown
  initialization events.
- The Change Streams deserialization SPI is collector-based and may emit zero or more outputs for
  one `DataChangeRecord`. Every output gets that record's commit timestamp; a successful call with
  zero outputs increments `recordsSkipped` once; and an exception leaves split progress unchanged
  for at-least-once replay.
- The enumerator owns `changeStreamPartitionsDiscovered`, the scheduled-partition lag,
  `changeStreamPartitionLedgerEntries`, and `changeStreamFinishedParentProofs`; each reader owns
  query-open, active-query, queued-partition, queued-lag, missed-heartbeat,
  latest- and longest-non-heartbeat-wait, and output-filter counters.
  The longest wait starts at zero per reader task attempt, updates only for non-heartbeats, and
  never decreases.
  These are aggregate coordinator or reader-subtask metrics: never put partition tokens in metric
  labels.
- `missedHeartbeatIntervals` excludes the initial null-token query and reports the maximum whole
  intervals across active token queries. Lag gauges use the oldest current position, clamp a future
  position to zero, saturate overflow, and read zero for an empty set.
- Do not duplicate `numRecordsIn`, `currentEmitEventTimeLag`, `watermarkLag`, or `sourceIdleTime`.
  The Flink source runtime derives the metrics available in that Flink version from the commit
  timestamps and source-wide watermarks this reader emits.

## Table API / SQL (schema objects `docs/adr/0096`; shared rules `docs/adr/0139`)

- Table API schema-object options accept one unquoted or canonically quoted component.
  The connector checks component and quote structure but does not copy Spanner's character,
  length, or keyword rules; it decodes SQL quoting before assembling the native data-API name,
  and `INFORMATION_SCHEMA` and the native data APIs remain authoritative.
- No option description restates a default (`docs/adr/0139`). `SpannerConnectorOptionsTest`
  records the defaulted exceptions — the table-owned selectors the factory reads with `get()`,
  and the three change-stream knobs whose `defaultValue()` shares the builder's constant — and
  guards the descriptions; the reference page or the table page's row is where a default is
  written. "Unset fails the source" on `scan.resume-fallback.mode` is a contract, not a
  default, and stays.
- No option key starts with `schema` (`docs/adr/0096`): Flink drops such a key when it rebuilds a
  table from a persisting catalog's properties. `SpannerConnectorOptionsTest` uses the shared
  catalog round-trip assertion for every option the factory registers. The five 1.0.0/1.1.0
  `schema`-prefixed keys
  stay `withDeprecatedKeys` spellings; the factory refuses an option set under both spellings by
  reading `fallbackKeys()` of every registered option, so a future deprecated key is covered
  without a list to update, and names a malformed schema by the key the DDL wrote.
- The value converters ride two class-level `@BetaApi` core types, `com.google.cloud.ByteArray`
  and `com.google.cloud.Date` — internal calls, tier-irrelevant under `docs/adr/0141`; reread
  them on a BOM bump.

- Row-level statements (`docs/adr/0231`): send the rows of a `DELETE` or an `UPDATE` through
  `RowLevelSerializationSchema`, never `RowDataSerializationSchema`; they hold the primary key and
  then the assigned columns, not the table's layout. Keep an update Spanner's `update`. Keep the
  planning-time refusals of a key that does not read back unchanged and of a table where Spanner
  allows `NULL` in a declared `NOT NULL` column: Flink drops a condition on such a column, and its
  generated code replaces the `NULL` with a default value, which can be another row's key.
- Accept a `DELETE` in `applyDeleteFilters` only with a recorded scan without a timestamp bound
  (`CurrentDeleteScan`), because Flink does not tell the sink about a hint, and a condition that
  `SpannerDeleteCondition` translates whole, with the compared columns of the declared types. Add a
  form to `SpannerDeleteCondition` only together with its row in
  `aPushedDownConditionSelectsTheRowsAScanDoes`, which compares it with Flink's own evaluation.
  Compare the changed table by its Flink identifier (`ScannedTables`), never by scan order: Flink
  can convert the scan of a subquery first.
- `SpannerPartitionedDelete` runs in the submitting process. A new `SpannerWriterOptions` field that
  describes how a write is made, rather than how the writer batches, belongs in its
  `updateOptions` too.
- Asynchronous lookup retries use `base.table.AsyncLookupRetries` (ADR-0039); keep the read,
  row conversion and failure classifier here, and the stack-safety and late-callback tests in base.
- Require every primary-key equality and preserve declaration order for the point read. A key
  with a `TIMESTAMP_LTZ(p < 9)` part reads the probe's bucket as a range ordered by the live
  `COLUMN_ORDERING`, and keeps the rows whose truncated key equals the probe (#2061). Additional
  top-level physical scalar keys go through `base.table.LookupKeyFilter`, comparing converted values
  before caching by the full tuple. Keep nested key paths, metadata and extra ARRAY/MAP/ROW keys
  unsupported (ADR-0098).
- `lookup.cache = FULL` loads through `SpannerFullCacheInputFormat`, which runs the bounded scan's
  own `SpannerSourceConfig` from `scanBuilder`: never build a second read path for the cache. One
  split per load, one snapshot per load, partitions read sequentially; the planner's client closes
  when the plan returns and no session is released (see `cleanup()` above). `open()`, each fetch and
  `close()` run inside `GrpcEventLoops.interruptibleReleases()` (#2269, `docs/adr/0208`); keep any
  new call that can release a lease there inside it too, and do not open the scope on a writer,
  reader or enumerator path. `close()` turns every release failure into an `IOException`, which Flink's
  loader logs without discarding the load. `lookup.async` is refused with FULL in the lookup
  config, and a fixed `scan.timestamp-bound.read-timestamp` only on the FULL lookup path, so scans
  keep it. FULL keys are any mapped top-level type except FLOAT/DOUBLE/ARRAY, because Flink's index
  compares with `equals` (ADR-0098); the check is `base.table.FullCacheLookupKeys` (#1847). A
  condition on the looked-up table that holds before the join (not a left join's post-join
  `WHERE ... IS NULL`) reaches the lookup source only in streaming mode; batch mode keeps it on
  `LookupJoin where=[...]` (#2219, held by `SpannerTableSourceITCase`). A load is narrowed only by the key of
  the read it uses: a primary-key predicate compiled into a key constraint, or under `scan.index` a
  predicate on the index's key. Point reads are gated before the RPC by the primary-key constraint
  alone.

## Table Change Streams CDC (`docs/adr/0105`, `docs/adr/0221`)

- A single option value a DataStream builder rejects is renamed to its option key through the
  shared `base.table.OptionSetters` (`docs/adr/0133`); a new mapper or translation line goes
  through it, and cross-field checks keep the restate-in-DDL-keys judgment (`docs/adr/0007`).
- `scan.mode` defaults to the independent bounded source. Change-stream mode implements only
  `ScanTableSource`: no bounded projection or filter pushdown and no lookup provider. It is
  **source-only** — reject it on the sink path, and reject the change-stream options there too,
  because both directions build the physical schema through the same converter and a write would
  otherwise land in the watched table (`docs/adr/0096`).
- Match `DataChangeRecord.tableName` through `SpannerTableName`'s dialect-aware native API key.
  A record for another watched table emits nothing and still advances source progress; never use a
  regex to approximate named-schema or quoted-identifier identity.
- Full changelog mode requires `NEW_ROW_AND_OLD_VALUES`. Emit an adjacent before/after pair by
  copying the complete new row and overlaying the reported old values. Upsert mode accepts
  `NEW_ROW` and `NEW_ROW_AND_OLD_VALUES`, requires the DDL and record primary keys to match, and
  emits key-only deletes.
- Keep changelog-mode branches exhaustive. In `debezium` mode accept every value capture type and
  emit one outer insert per mod (`docs/adr/0221`, owner decisions under
  [#2567](https://github.com/flink-gcp/flink-connector-gcp/issues/2567)). Build each image
  from the keys plus the values the record sends, as Debezium does; only an update under
  `NEW_ROW_AND_OLD_VALUES` lays the old values over the complete new row for its before image.
  Never pair emitted changelog rows. Keep the whole record staged. Do not reintroduce a capture
  type restriction for this mode without the owner; the `full` and `upsert` checks are separate.
- Validate the named envelope layout before building the watched schema from its nullable,
  identical images. Apply type markers to image fields. Refuse SQL primary keys and the three
  upsert coordinate options. Check any key copies as a complete set against record metadata,
  taking their values from the after image or the before image for deletes. Their prefix is
  `scan.change-stream.debezium.key-prefix` (default `key_`, #2624): it changes only the copies'
  names, and the modes without copies refuse the option.
- A null non-key image field means "not sent", so non-key image fields are always nullable: the SQL
  layout refuses an image field without a key copy declared NOT NULL and names it, and
  `DebeziumEnvelopeFunction` widens the fields outside `primaryKey(...)` itself.
- Keep the source catalogue in `DebeziumEnvelopeLayout` separate from the readable metadata inventory.
  Preserve Spanner's sequence, the original mod number and checked commit epoch units. Sample the
  outer processing timestamps once per record. Never use them for change ordering.
- Split one raw identity stream with per-table `DebeziumEnvelopeFunction` adapters. Use the same
  converter as SQL, keep table runtime provided, and confine Kafka, registry and format examples
  and their interoperability tests to docs-validation. Forward key serializer initialization and
  reject null bytes from a wrapped Flink serializer.
- Validate every declared watched column (image fields in `debezium` mode) against the
  record's recursive type descriptor. Ignore
  extra watched columns, but fail on missing declared columns, incompatible native types, named
  type FQNs, capture modes, or absent values needed for a complete row. In `debezium` mode every
  capture type is accepted, and a declared non-key column or value is treated as not sent (null)
  only where Spanner sends part of a row: a column that an update under `OLD_AND_NEW_VALUES` or
  `NEW_VALUES` does not list (it lists only the key and changed columns), and before values under
  a capture type without old values. A column such an update lists must still have its new value and, under
  `OLD_AND_NEW_VALUES`, its old value, as measured. Every other record lists every watched column,
  so an absent declared column or value still fails it (owner, #2567); declared key columns must
  always be present and every listed column keeps its type check.
- Keep absent JSON members distinct from explicit JSON null. In `full` and `upsert` modes a missing
  complete-row value is not a nullable value and must never become SQL null.
- Stage every row from one `DataChangeRecord` before collecting any of them. A malformed later mod
  must not partially emit the record. Failures name sanitized record identity, the mod index and,
  when the converter's own validation refused the record, that check's constant reason
  (`RecordRefusal`); never put a record value in a reason, and do not attach a cause containing
  JSON or credential paths.
- Keep record validation and changelog construction in `DataChangeRecordToRowDataConverter`.
  `SpannerChangeStreamRowDataDeserializationSchema` is the collector and produced-type adapter;
  do not grow physical conversion branches back into that SPI wrapper.
- Expose stable scalar `DataChangeRecord` fields through `SupportsReadingMetadata` in the order the
  planner selects them. Keep raw JSON, partition tokens, low watermarks, runtime timestamps, and
  configured resource names outside the metadata surface.
- `mod-number` is zero-based in the original record's mod list. Preserve it while staging rows, and
  attach the same number to both rows of a full-mode update.
- Advertise `commit-timestamp` as non-null `TIMESTAMP_LTZ(9)`. A SQL watermark column must declare
  the key as `TIMESTAMP_LTZ(3)` because Flink rowtime precision stops at 3; the compatible planner
  cast is intentional.
- `SupportsSourceWatermark.applySourceWatermark()` adds no generator. The FLIP-27 reader already
  timestamps data records at commit time and emits the coordinator's unfinished-ledger heartbeat
  frontier, and that remains the only progress policy.
- Reuse `StructToRowDataConverter` through typed synthetic Spanner values so bounded, lookup, and
  CDC paths retain one decimal, UUID, JSON, PROTO, ENUM, timestamp, array, and null contract.
- Flink 1.20 uses its sole upsert declaration, while Flink 2.x declares key-only deletes through
  the boolean overload in their versioned `CrossVersionChangelogMode` sources. Do not call the
  newer overload from common code.
- **Commit coordinates a delete carries are physical columns, not metadata** (`docs/adr/0194`):
  `scan.change-stream.{commit-timestamp,sequence,mod-number}-column` name non-key columns of exactly
  `TIMESTAMP_LTZ(9)`, `STRING` and `INT`, in `upsert` mode only (a `full`-mode retraction must
  repeat the withdrawn row), that `ChangeStreamCoordinateColumns` resolves before the schema
  converter is built, so record validation and conversion run over the remaining watched columns and
  each converted row is widened back. Before Flink 2.5, reading any metadata column keeps Flink's
  `ChangelogNormalize`, which completes a key-only delete from the held row;
  `SpannerChangeStreamCoordinatePlanTest` pins that 2.x drops it for physical-only queries and 1.20
  does not, and that 2.5 drops it for metadata queries too (FLINK-41803). Do not make the coordinates metadata again, and keep the values identical to the
  metadata column of the same name.

## Catalog (`docs/adr/0168`, `docs/adr/0176`)

- `SpannerCatalog` extends base's `AbstractReadOnlyCatalog`; the read-only answers live there. This
  module owns listing, the database-id grammar, the `INFORMATION_SCHEMA` statements
  (`SpannerInformationSchema`, one statement per dialect behind a `switch`) and the type mapping.
- Table names go through `SpannerObjectName`: `format` and `parse` are inverses, and a part is
  quoted exactly when its bare spelling would decode to a different name. Never split a catalog
  name on `.` by hand, and never emit a PostgreSQL part bare without checking that it folds to
  itself; `SpannerObjectNameTest` holds the round trip over an adversarial alphabet.
- A default-schema table carries `table` alone, in the native spelling; a named-schema table
  carries `named-schema` and `table` in canonical quoting. Mixing the two forms targets a different
  table for a mixed-case PostgreSQL name.
- `SPANNER_TYPE` is parsed by `SpannerTypeSpelling` (module root, shared with the sink's
  per-row order) from the spellings measured on the service and the
  emulator, which differ: the service reports `PROTO<fqn>`/`ENUM<fqn>`, the emulator a backticked
  FQN alone, which is classified from `GetDatabaseDdl`'s proto descriptors, never from the name.
- Marker values pass through `SpannerMarkerValues`, which quotes as Flink's own option serializer
  does: a quoted Spanner column name may contain `;`, `,` or `:`.
- Stored generated columns stay in the schema and are listed in `generated-columns`; the
  sink skips them, and a change-stream table refuses a non-key one at planning, because Spanner
  change streams do not watch it. Hidden columns and generated columns that are not stored are left
  out; the service's read API refuses the latter, which the emulator does not.
- The emulator is not the service: `SpannerCatalogRealGcpITCase` (gated) holds the spellings, the
  system schemas and the read-API refusal against Spanner itself (ADR-0176's Evidence).

## Client-library metrics (`docs/adr/0186`)

- `SpannerClientMetrics` is the adapter and a `[[subgroups]]` source, so a new leaf owes a
  templated row on the DataStream page. Every client-owning component registers the RPC methods
  its client calls when it opens, before the client exists; a method missing from that list is
  dropped with a single `WARN`, so a new call site adds its method there and to the page's
  component table. `SpannerClientMetricsITCase` fails on such a `WARN`.
- The enumerators' `ClientMetrics` come from `SpannerClientMetrics.registerForEnumerators`, one
  registration per enumerator metric group, never closed (`docs/adr/0188`): the group outlives every
  enumerator, and a second registration there would be refused. The planner and the
  coordinator's client record into them and never close them. Every other seam that owns the
  `Spanner` handle owns its `ClientMetrics` and closes it after the handle.
  `PartitionPlanner` and `StructStreamOpener` take it through abstract `useClientMetrics`; the two
  Change Streams factories through `create(ClientMetrics)` (a refinement of `docs/adr/0128`);
  the sink's factory and the lookup through their constructors and `open(MetricGroup)`.
- The two client-metrics defaults live once, in `SpannerClients.DEFAULT_EXPORT_CLIENT_METRICS_*`:
  every builder starts from them and the Table lookup resolves an unset option to them (ADR-0139).
- `SpannerClients.applyClientMetrics` is the one place both choices reach the settings. The Cloud
  Monitoring export is only ever turned off, never on, so `SPANNER_DISABLE_BUILTIN_METRICS` keeps
  working. Since 6.129.0 each `SpannerOptions` owns its exporter, which the client's `close()`
  stops after a final export bounded at ten seconds (ADR-0186's 2026-12-10 refinement), so off
  keeps exactly that client out of it; before, it was process-wide
  (`BuiltInMetricsProvider.INSTANCE`).
- The client records nothing into a provider in its emulator mode, which `setEmulatorHost` turns
  on. The package-private `SpannerClients.bypassEmulatorModeForTesting` is test-only; the emulator
  branch turns the Cloud Monitoring export off unconditionally. Before 6.129.0 that was needed:
  `enablegRPCMetrics` had no credentials guard and started the client's exporter once the mode was
  left. Since 6.129.0 it checks `usesNoCredentials()` too; the explicit off keeps the test path
  from depending on that check. An ITCase
  using the switch restores it after the job and needs `SPANNER_EMULATOR_HOST` unset.
- Re-read on a client upgrade: the eight `spanner/client/` instruments and their units, the
  `method` attribute's `Spanner.` prefix, which RPCs retry (`attempts` equals `operations` only for
  the unretried ones), and the emulator-mode test in `createApiTracerFactory`.

## Testing

- Emulator ITs pin `gcr.io/cloud-spanner-emulator/emulator`, **not** the `google-cloud-cli` bundle
  the other connectors use: its Spanner emulator predates `BatchWrite` (added in v1.5.31), so the
  whole write path would answer `UNIMPLEMENTED`.
- Shared legacy fixtures keep identifiers lower case and unquoted so one set of mutations and one
  query can serve both dialects. Named-schema coverage also uses each dialect's quoted spelling and
  verifies that the connector decodes it to the native catalog name.
- The production `createWriter(WriterInitContext)` is covered by the emulator ITs rather than by a
  closed-port unit test: this sink reads the schema while creating the writer, so a closed port
  costs the client's whole retry budget (27 s, measured 2026-08-09) to prove less.
- An emulator is never the authority. The gated real-GCP suite (#224) is what confirms the
  rejection table, the schema read in both dialects, which query shapes the service will plan, how
  many partitions it plans, Data Boost, and Change Streams checkpoint, savepoint, retention, and
  fallback behavior in both dialects — and it is the only place a client is built over
  application-default credentials rather than an emulator endpoint.
- **The gated suite's instance is ephemeral, one per gated class** (`docs/adr/0088`, following
  `docs/adr/0044`):
  100 processing units — the floor for a regional configuration — in the `STANDARD` edition, which
  is set rather than defaulted because it is the cheapest edition carrying Data Boost — **measured
  on that instance, not read off the editions page** — and because the free-trial instance that
  would otherwise be tempting is one of the few places Data Boost is
  explicitly unsupported. Nothing persistent is provisioned: an instance bills for as long as it
  exists. The E2E account holds `roles/spanner.editor`, **not** `roles/spanner.admin`: editor
  carries every permission the suite uses, and admin would add `setIamPolicy` on four resource
  kinds to a CI identity.
- **A gated class creates its databases once, in its own `@BeforeAll`, and shares them.** The
  emulator classes can afford a database per test method; against the service each one costs
  seconds, and a test that only reads a schema does not need a database of its own.
- Both markers stay on the concrete classes, never on `AbstractSpannerRealGcpITCase` — and its
  javadoc writes `{@code @EnabledIfEnvironmentVariable}` with no argument list, or
  `just check-gated-tags` picks the base class up as an unpaired gate.
- **Real Spanner refuses extra DDL in a `CreateDatabase` request for a PostgreSQL-dialect
  database**, where the emulator applies it (measured 2026-08-10) — so the gated harness issues
  `updateDatabaseDdl` separately for that dialect and keeps the one-call form for GoogleSQL. A new
  harness that creates a PostgreSQL database will meet this too.
