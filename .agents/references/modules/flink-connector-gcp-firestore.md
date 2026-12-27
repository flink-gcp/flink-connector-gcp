# Detailed guidance — flink-connector-gcp-firestore

Module-scoped guidance, read when working in this module. Repository-wide rules
(build, workflow, version policy, licensing, package layout) stay in the root `AGENTS.md`.
This file holds the rules a session must follow; each decision's record — context, evidence,
declined alternatives — is the named ADR under `docs/adr/` or the docs page.

## Module shape (`docs/adr/0170`)

- **One module, two package roots**: `connector.firestore` (Native mode, `firestore.v1`) and
  `connector.datastore` (Datastore mode, `datastore.v1`). They share nothing beyond
  `flink-connector-gcp-base` and `connector.firestore.common` (ADR-0170's #2066 refinement:
  `@Internal`, no `firestore.v1`/`datastore.v1` types; owner 2026-11-07, not base, not a third
  root); extract a helper there only when its second consumer exists. Each root
  carries its own `CrossVersionSink` under `src/main/java-flink1` / `java-flink2`.
- **Both `FULL` loads extend `firestore.common.table.FullCacheInputFormat`** (ADR-0170's #2225
  refinement): it owns the one-split lifecycle (transient reset, pending rows, failed-open
  cleanup, idempotent close, log lines, a release's exception as `IOException` so Flink keeps a
  read load; an `Error` that fails first stays an `Error`). A subclass plans in `planLoad` (the
  base's final `createInputSplits` returns it as the one split), opens its split reader in
  `openReader` and passes the page reader to `closeWithLoad` the moment it opens it, converts in
  `emit` and names its table in `describe`.
  Never add a "no progress" guard to the read loop: a Datastore page can return no entity and
  move its cursor (#1847's round-one defect).
- The design comment and implementation order on #355 settled the sub-issues #1540–#1546; read
  them before starting one. CDC is deferred in ADR-0170 and an exactly-once mode on #355, each
  with reopen conditions — do not start either without engaging those conditions.
- Public types enter at `@PublicEvolving` (ADR-0141's youth clause).

## Native-mode sink (`docs/adr/0171`)

- **The writer sends through the client library's `BulkWriter`, on an executor the writer owns,
  and never calls `BulkWriter.close()`** (it waits without a bound). Closing the access shuts the
  executor down.
- **Two library defects are worked around, and `BulkWriterDefectsITCase` pins them**: a failed write
  never releases its pending-operation slot, so the writer replaces the `BulkWriter` before a
  submission could reach 500; and the rate limiter overflows an `int`, so the library always gets a
  rate ceiling and never its own disabled throttling (#2603). They are reported upstream
  (ADR-0171), but that test, not the issues, reports a fix: when it fails after a BOM bump,
  re-examine the workaround rather than the test.
  The same test holds two defects google-cloud-firestore 3.56.0 fixed. The options accept a rate
  below 20 only because of one of them, so a regression there needs that floor back.
- **`FirestoreWrite` still rejects every value the library would refuse**, so the failure is routed
  and names its field; a refusal that reaches the writer fails the job.
- **The library sends on no timer** — at 20 writes (10 with a retry) or on `flush()`, and a
  retried write joins whatever batch is open. Every pass of a wait that finds the mailbox empty
  asks it to send (`sendOutstanding`); asking once per wait can strand a retry. Never wait on the
  library's `flush()` future; wait on the writer's own ledger.
- **Rates start at 1**; a starting rate below 20 is also the library's batch size for the
  `BulkWriter`'s life. `maxInFlightWrites` defaults to 250 so failed writes do not force a
  replacement each.
- **`DocumentSizeEstimator` is the `Write`'s wire size**, not Firestore's storage formula;
  `DocumentSizeEstimatorTest` holds it equal to a proto reconstruction of the library's `Write`,
  and `DocumentSizeEstimatorITCase` to the request the library actually sends — add a new
  vocabulary type to `everyValueType()` or an operation to `everyOperation()`, which both read.
- **The library reports a request-level status against every write of the request.** That is why
  `INVALID_ARGUMENT` is parked and confirmed alone before routing, and why its `errorClass` count
  waits for the solo verdict. Measured on the emulator and on the service (#1706): every
  `INVALID_ARGUMENT` shape fans out across the request; `ALREADY_EXISTS`, `NOT_FOUND` and
  `FAILED_PRECONDITION` answer only their write. A missing or malformed database id answers
  `NOT_FOUND`, and a Datastore-mode database `FAILED_PRECONDITION`, for every write.
- **Routing**: `INVALID_ARGUMENT` (after solo confirmation); `ALREADY_EXISTS` for `CREATE` only,
  outside `maxConsecutiveRejections`, except for an `add` (`hasDrawnId`), which is re-sent under
  a new id, never routed; `FAILED_PRECONDITION` only for a write carrying
  `lastUpdateTime` and only under `preconditionFailurePolicy(ROUTE_TO_FAILURE_HANDLER)`.
  `NOT_FOUND` is never routed. Both ADR-0042 halves apply.
  `FirestoreErrorClassifierTest` iterates every gRPC code.
- **Retries are the library's, in two layers**: `BulkWriterRetryPolicy` keeps the library's
  retryable set (pinned against the `BatchWrite` call settings) and makes the write's attempt
  count configurable as `writeMaxAttempts`; that backoff has no knobs because the library exposes
  none. The transport's per-call retries are the Pub/Sub-shaped `retry*` options, mapped by
  `DefaultFirestoreDatabaseAccessFactory.retrySettings` onto the library's `BatchWrite` values.
- **A value the library would refuse is rejected; one it encodes needs its own reason to be
  refused** (#1747). These have one: the
  BSON classes and a subtyped `Blob` (#1589), the library's `DocumentReference`, a POJO.
  `FirestoreWriteChecks` converts `Integer`, `Float`, `Date` and `Instant` to the `Long`, `Double`
  and `Timestamp` they are sent as, and passes `VectorValue` through. Never hand a `Date` to the
  library (it sends a pre-epoch one that is not a whole second with negative nanos,
  google-cloud-java#14635) and never call `Timestamp.of(java.sql.Timestamp)` (one second late
  just before the epoch, #14636); #1748 tracks both. A value the library converts to another type (`BigDecimal`, an enum) stays rejected.
- **Field names are literal in every operation**; `update` goes through the `FieldPath` overload.
- **`FirestoreDocumentReference` never reaches the library**: `BulkWriterDatabaseAccess` replaces
  it, at any depth, with a `DocumentReference` of its own client. The library would encode an
  unreplaced one as a bean map without an error, so any new path that hands fields to the library
  must replace it too; `FirestoreWriterITCase` reads each operation's reference back.
- **Same-document order is opt-in (`docs/adr/0187`)**: `OrderingMode.PER_KEY` /
  `sink.ordering-mode = per-key` orders by document path in `PerKeyWriteSequencer`. A write keeps its
  document's turn until the library answers it, a write parked for a solo re-send included;
  a completion mail only readies the next write, never submits it (a submission inside a mail
  would share an isolation pass's solo request). Buffered writes count against both in-flight
  bounds, and drawn-id creates bypass the sequencer. `PerKeyWriteSequencer` lives in `base.sink`
  since Bigtable adopted it (#1620, `docs/adr/0190`); Spanner (#1619) takes the same spelling.
- **A production endpoint (`endpoint`, `docs/adr/0213`) is set on the Native client's channel
  provider in `FirestoreClients.serviceOptions`, never through `setHost`**: `GrpcFirestoreRpc` opens
  a plaintext, credential-less channel for any host containing `localhost`
  (`FirestoreClientsTest.aServiceEndpointIsDialledOverTls` holds it). Beside it,
  `FIRESTORE_EMULATOR_HOST` makes the client fail to open, since `FirestoreOptions.build()` would
  swap in the emulator. Datastore mode sets it on `DatastoreSettings` and on the query splitter's
  `DatastoreOptions.Builder.host`; every client of both modes takes one `ClientEndpoint`.
- The emulator endpoint reaches the client through the builder; without one, a Native client
  follows `FIRESTORE_EMULATOR_HOST` as the library would, with a warning, and with one the variable
  is ignored, with a warning. **Native clients run on the event-loop group** (`docs/adr/0208`,
  #2330, #2343): for the service, `FirestoreClients.open` builds the options, applies the lease to
  the provider they carry (the library's tracing configurator, present only when the options'
  OpenTelemetry instance is not the no-op one, stays first) and builds again, with the transport's executor factory wrapped so a
  failed creation gives its executor back; an emulator client sends every call through
  `EmulatorFirestoreRpc` (a `GrpcFirestoreStub` set through `setServiceRpcFactory`) on a
  caller-owned plaintext channel, and always sets the emulator host so the library never reads the
  variable. Keep `EmulatorFirestoreRpc`'s retry settings equal to `GrpcFirestoreRpc`'s
  (`EmulatorFirestoreRpcTest`), its own background executor (stopped by `shutdownNow()`) apart
  from the shared one it gives back, and cut the channel before its bounded close.
- **Native client tracing (`docs/adr/0227`, on ADR-0214's supplier and ADR-0224's owners) overrides
  the library's default-on tracing.** `FirestoreClients.settings` takes the resolved instance as a
  required argument and always sets `FirestoreOpenTelemetryOptions` before the first build, with
  `OpenTelemetry.noop()` for `null`: given none, the library reads `GlobalOpenTelemetry.get()` on
  every build, which pins the no-op global (a later `set` throws). Never build Native options that
  carry no instance, including in a new client-opening path. Each TaskManager-side owner resolves
  through `FirestoreTracing.resolve`, which refuses `FIRESTORE_ENABLE_TRACING=false|off` before
  calling the supplier and then applies `TRACING`'s checks, at the places ADR-0224 names (writer
  guard, `createReader`, lookup `open`, `FULL` format `configure`); the enumerator never resolves
  and its planner's client gets the no-op instance. `FirestoreTracingITCase` holds the unset case
  against a registered global, and `FirestoreClientsTest` the pinning and the service path's gRPC
  `CLIENT` span. On a BOM bump re-read `TraceUtil.getInstance`, the global fallback in
  `EnabledTraceUtil`, and `MetricsUtil.shouldCreateEnabledInstance` (hard-coded `false` in 3.55.0):
  once built-in metrics default on, the tracing instance governs them too.
  **Close a Native client through `FirestoreClients.close`** (`shutdownNow()` then `close()`):
  cancelling a query's future does not end its `RunQuery` stream, and `close()` alone waited 300 s
  for it (`ClientQueryPlannerCloseITCase`).

## Native-mode source (`docs/adr/0173`)

- **A split is a `RunQueryRequest` plus the job's read time.** Both read shapes share it; the
  serializer writes the query's protobuf encoding length-prefixed. Never put a `Query`,
  `QueryPartition` or `DocumentReference` in state: none is `Serializable`, and each belongs to a
  client.
- **One snapshot per job.** The planner takes the read time from a one-document probe's response,
  never from the process clock (the service refuses a future read time); a restore from a
  checkpoint that recorded the plan never plans again. The partition request sets no read time,
  as the library's `getPartitions` set none (the RPC accepts one), which is harmless because its
  partitions tile the document-name space.
- **Both builders' `readTime` truncate to the microsecond** (#1689, owner's choice over refusing):
  the service accepts only a microsecond-precision read time, so the instant given could never be
  read, and flooring picks the latest microsecond at or before it. That it sees the same writes
  is backed for Native mode by `common.proto`'s "microsecond aligned" `Precondition.update_time`,
  measured on the service for Native mode (#1706) and only on the emulator for Datastore mode.
  Every path, the Table API's `scan.read-time` included, goes through
  the setter; a new path that builds a read time must truncate too.
- **Cursors are the library's `startAfter(DocumentSnapshot)`** (`QueryCursors`), for pages and for
  checkpoints alike; a checkpoint also shrinks the `limit` and drops the `offset`. Do not hand-build
  a cursor. **Every query is ordered explicitly before it is read** (`QueryCursors.withCursorOrder`,
  in the planner and when the split reader starts a split; #2088): an Enterprise-edition database
  answers a query without `orderBy` in no name order, so an implicit first page loses documents.
  The derivation mirrors the library's `createImplicitOrderBy` (pinned by `QueryCursorsTest`)
  except that `!= null`/`!= NaN` count as inequalities, as the service counts them. The planner's
  probe refuses a query whose projection omits an ordered field.
- **An Enterprise-edition database refuses `PartitionQuery`** (`FAILED_PRECONDITION`); the planner
  keeps that a planning failure and names `partitionCount(1)` (owner, 2026-11-07; ADR-0173).
- **A page is materialised** (a read-time transaction has no streaming read), so `pageSize` bounds a
  fetch's memory — plus up to one page per mid-stream library retry, appended before the reader's
  cut — and a fetch is one request, which `wakeUp()` waits for.
- **The library retries a broken page from its last document with `limit` and `offset`
  unchanged.** So the reader cuts every page to its limit, and the planner resolves a query's
  `offset` into a cursor; a split never carries an offset. Read through `ReadTimeQueries`
  (`ReadTimeQueries.start`, `runAsyncTransaction`, interruptible). The page reader holds its client
  in `LazyFirestoreClient` (one-way close), and its `close()` cancels every page in flight through a
  derived future first (`shutdownNow()` drops a scheduled gax retry, so the read's own future may
  never complete); the planner opens one per `plan` through `PerCallClientRunner.session`, its own
  RPCs through `ClientSession.call`. **The planner pages `PartitionQuery` itself** (#2346): each
  page is a session call on the client's own RPC (`getOptions().getRpc()`), so a close cancels
  it, and `QueryPartitions` turns the cursors into partitions as `getPartitions` did (one
  partition without a call, at most `n - 1` cursors, document-name order with numeric ids first and UTF-8
  strings). Do not go back to `getPartitions`: it fetches a later page inside the first page's
  callback, where a close cannot reach it. The `partitions` seam takes the session.
- The emulator answers `PartitionQuery` with `UNIMPLEMENTED`; emulator tests cut partitions through
  `FixedPartitionsPlannerFactory` (an override of `ClientQueryPlanner.partitions`). Real partition
  counts are `FirestoreSourceRealGcpITCase`'s. A database younger than an hour refuses an older
  read time for predating it (`INVALID_ARGUMENT`), so the one-hour and PITR windows were measured
  once by hand (ADR-0185), not in the suite.
- Unit tests mint snapshots through the library's `@InternalApi` `Internal.snapshotFromProto`
  (`TestDocuments` in this project's test package), so no vendor-package helper exists here.
- A user query is planned from its wire form (`Query.fromProto(toProto())`), which is what readers
  rebuild; planning on the original reverses a `limitToLast` offset.

## Native-mode Table API sink (`docs/adr/0179`)

- **A table is one collection; the PRIMARY KEY (one `STRING` column) is the document id** and is
  never a field. No key means `FirestoreWrite.add`: a `CREATE` under a drawn id that the writer
  re-draws on `ALREADY_EXISTS`, so a row never replaces a document (a lost answer stores it twice;
  #1680, owner's choice over reading back). A key that is empty or holds `/` fails the record: it would
  silently address another document. `update` declares no deletes (restart loop otherwise).
- **`sink.write-mode` is `merge` (default, `setMerge`, Firestore's recursive merge: a MAP key
  removed from the row stays stored), `replace` (`set`) or `update`** (#1729, owner 2026-10-11:
  merge means Firestore's behaviour; a user who wants the row as the whole document picks
  `replace`). Do not add a top-level-only merge mode without a new owner decision.
- **Types are checked when the statement is planned by `FirestoreTableSchema`**, and the converter
  (`RowDataToFirestoreConverter`) assumes that check ran. Add a type to both, plus the type table
  on the table docs page. The read side (#1608) reuses the schema class and its markers.
- **Markers are `geo-point-field-paths` / `reference-field-paths`** (BigQuery's path grammar,
  ARRAY transparent, MAP values `.value`). **No option key may start with `schema`**: Flink's
  `CatalogPropertiesUtil` drops such options from a persisted table silently. An unknown
  or mistyped marker path is refused, never ignored.
- **A builder cross-check whose message names setters is restated in option keys** in
  `WriterOptionsMapper` (throttling) or called with the keys as names (`retrySettings` overload).
  Assert a phrase only the connector's message carries: `FactoryUtil` echoes every option.
- **The failure handler stays `failJob`**, so `maxConsecutiveRejections` has no option; the parity
  test records why. Same-document order is kept only under `sink.ordering-mode = per-key`
  (ADR-0187); a test that writes one key twice and expects order must set it.
- **Run module tests with `-am`** (or install base first): another session's install can replace
  the base SNAPSHOT in `~/.m2`, and `LineageIdentifiers.firestoreCollection` then fails with
  `NoSuchMethodError`. In `flink-sql-connector-gcp-firestore`, never pass an ITCase to `-Dtest`:
  the default test execution would run it against the unshaded classes before the jar exists.

## Native-mode Table API scan (`docs/adr/0179`, scan section)

- **The read mapping is the write mapping, strictly** (owner, 2026-10-04): only a 32-bit BSON
  integer widens (into BIGINT) and an exact integer into DOUBLE (|n| ≤ 2^53); every other value
  outside the mapping is a mismatch under `type-mismatch-policy`, including a reference into
  another database (`DocumentReference.getPath()` drops the database). Do not add a lenient
  string rendering; widening the mapping is a decision, recorded in ADR-0179.
- **A failure's remedy follows `Mismatch.readableAsNull()`**: offer `type-mismatch-policy = 'null'`
  only when a nullable field lies around the value, which a `NOT NULL` column can still contain.
- **Every field is selected as a segment-wise `FieldPath`** in its encoded form
  (`FieldPath.toString()`, read back with `FieldPath.fromServerFormat`): the single collection's
  `FirestoreCollectionQueryFactory`, the lookup, and the collection-group scan through the builder's
  `select(FieldPath...)`. Never pass a column name to `select(String...)`, which splits dots.
- **Nested projection** (ADR-0179 revision, #1839): `FirestoreDynamicSource.fieldMask` selects a
  projected `ROW` field's path only as deep as every field on it is nullable, never into a
  geo-point `ROW`; `FirestoreToRowDataConverter.createPath` reads the rest. A table with a `NOT NULL`
  field inside a nullable `ROW` answers `supportsNestedProjection()` false: Flink before 2.4 would
  produce that field `NOT NULL`, and `COALESCE(r.a, -1)` then fails the NOT NULL enforcer. Those
  versions also fold `r.a IS NULL` to false for such a field whatever the source does; the guard
  neither causes nor cures that. FLINK-41766 fixed the projected type in 2.4.0; keep the guard until
  every supported line has it (#2050). Both policies push (owner): a non-map value on the
  path reads as NULL even under `fail`. `FirestoreTableNestedProjectionITCase` compares projected
  rows with the whole column's fields; keep that oracle when changing the converter.
- **A collection-group table declares no PRIMARY KEY** (ids repeat across the group, and the planner
  trusts a key to be unique); `document-path` identifies a document there.
- **The emulator can run a collection-group scan only with `scan.partition.max-partitions = 1`**:
  one partition is answered without the RPC the emulator lacks.
- `type-mismatch-policy` and the markers carry no `scan.` prefix because the lookup reads
  through the same converter (`FirestoreToRowDataConverter`).

## Native-mode Table API filter pushdown (`docs/adr/0197`)

- **A pushed equality is a necessary condition; every predicate stays a residual**
  (`FirestoreFilterPushDown`, owner 2026-11-05). The service matches `5` to `5.0` and NaN to NaN,
  so never remove a predicate from the residual, and never push a shape whose filter could drop a
  document Flink keeps. A new type or operator needs its matching measured on the emulator, a
  Standard- and an Enterprise-edition database (the editions differ for `!=`) before it is pushed.
- **The search for comparisons is shared** (`firestore.common.table.PredicateMatcher`, #2066,
  widened by #2076): `AND` flattening, either-way-round `=`/`<>`/`<`/`<=`/`>`/`>=`, bare
  `BOOLEAN`/`NOT`, `IS NOT NULL`, an `OR` of equalities on one reference (`IN`), nested paths
  (refused below a nullable `ROW` for a `NOT NULL` field), one `<>` or `IS NOT NULL` per query, and
  at most 30 disjuncts counted by `Translator.width` (a Datastore integral-`DOUBLE` `IN` counts its
  values). `TimestampBound` (truncated reads as whole-microsecond bounds) and `OrderedStrings`
  (a string range only under a literal below U+D800) are shared too. Column checks and value
  mapping stay per mode; a shape change that both modes take goes in the matcher, and both plan
  tests pin it.
- **Never push a string or id range whose literal has a char >= U+D800**: Flink compares two Java
  strings by UTF-16 code units (`BinaryStringData.compareTo`), the service by UTF-8 bytes (#2076).
- **Index requirements are the service's** (owner, #2076): do not add logic predicting composite
  indexes; a refusal fails at job start. Native `scan.filter-push-down.enabled` (default `true`) is
  the off switch; off, only an id equality or `IN` is pushed.
- Pushed since #2066: the document id (`FieldPath.documentId()`, only a value
  `FirestoreDocumentLookups.isStorableId` accepts), `ROW` fields as `FieldPath.of(segments)`
  (never through a geo point, never a reference-marked path), and CHAR/BINARY (`=` and
  `IS NOT NULL` only), which the planner presents bare only beside a literal of the column's
  length. Since #2076: ranges, `<>`, `IS NOT NULL` (scalars only) and `IN` on fields; `=`, `IN`
  and ranges on the id; coarse TIMESTAMP_LTZ as covering bounds.
- **An inequality's field must stay in the mask** (`FirestoreCollectionQueryFactory`):
  `startAfter` takes the ordered field from the last document.
- **Never send Native `!=` or `!= null`**: `!=` matches values of every other type, which a
  range does not (the old cursor reason lapsed with #2088's explicit ordering; ADR-0197). `<>` goes as
  `< v OR > v` (`OR = NaN` on DOUBLE), `IS NOT NULL` as `>=` the type's lowest value
  (`OR = NaN` on DOUBLE); a `<>` counts 2-3 toward the 30 disjuncts.
- Declined on purpose: reference-marked columns, `IS NULL` (a missing field matches nothing),
  `IS NOT NULL` on ARRAY/MAP/ROW, strings or bytes over 1,500 bytes (1,500 exactly for `=` only),
  an `OR` across references, and collection-group scans (Standard needs a collection-group index;
  `PartitionQuery` takes no filter). `ARRAY_CONTAINS` never reaches `applyFilters` on Flink 1.20.5
  or 2.2.1.
- Both `type-mismatch-policy` values push; a mismatch in an excluded document does not fail the scan.
- `FirestoreTableFilterPushDownITCase` compares against a collection-group table of the same
  documents, which pushes nothing, in pages of two; keep that oracle when adding shapes. The gated
  class compares against the same scan with `scan.filter-push-down.enabled` off, on both editions.

## Table API limit pushdown, both modes (`docs/adr/0201`)

- **A pushed limit is the query's `limit`, and a limited scan is one split** (owner, 2026-11-07,
  over a per-split limit that reads split count × limit, all billed): a collection-group scan
  becomes one collection-group query (`FirestoreCollectionQueryFactory.collectionGroup`), a
  Datastore kind scan one limited query that `SplittableQueries` does not cut. `applyTo(builder,
  split)` leaves the partition count unset then; both builders refuse it on a one-split query.
- **The filter interaction is the planner's**: it pushes a limit only with no operator between it
  and the scan, and every pushed predicate stays a residual `Calc`, so a limited scan carries no
  filter. Each source still drops the limit beside a pushed filter; keep that guard. The plan tests
  pin both modes; the emulator ITs' firing control is an unlimited collection-group scan with four
  partitions, which the emulator cannot plan.

## Native-mode Table API lookup (`docs/adr/0179`, lookup section)

- **Only the document id addresses a point lookup** (`NONE`, `PARTIAL`); a keyless table (every collection-group table) is
  refused in `FirestoreDynamicSource.lookupKeys`. Additional top-level physical scalar keys are
  post-read equalities through `base.table.LookupKeyFilter`, before caching by the complete tuple.
  Rows come from the scan's
  `RowDataDeserializationSchema`, so projection, metadata and the mismatch policy stay one path.
- **A key that cannot be an id joins no row without a read**
  (`FirestoreDocumentLookups.documentId`): NULL, empty, `.`, `..`, `__…__`, over 1,500 bytes, or
  holding `/` (`document("a/")` reads `a`).
- **The client library has no blocking read**: `FirestoreDocumentLookup` is `readAsync` only, and
  the blocking function waits on it through `FirestoreDocumentLookups.await`, which rethrows the
  library's exception.
- **`FirestoreLookupErrorClassifier` mirrors the client's `BatchGetDocuments` retry set**
  (`retry_policy_1_codes`); `FirestoreLookupErrorClassifierTest` compares the two, so a
  libraries-bom bump that moves the library's set fails there.
- The lookup functions are `public`: the planner refuses a function class that is not.
- **`FULL` is loaded by the scan's own configuration** (ADR-0179 revision, #1846):
  `FirestoreFullCacheInputFormat` takes the `FirestoreSourceConfig` that `scanBuilder` builds for
  the scan, so a new scan knob reaches the load unless it is a snapshot choice. `scan.read-time`
  never reaches a load (a lookup reads documents as they are); do not refuse it with `FULL` as
  Spanner does. Each load plans again in `createInputSplits` and returns ONE split that reads every
  planned query serially through `FirestoreSplitReader` (a collection group at one partition).
  Never return several splits: Flink loads them on parallel threads through one shared
  `RowDataSerializer`, whose `MapDataSerializer.copy` is not thread-safe for `GenericMapData`.
  Streaming mode offers a condition on the looked-up table that holds before the join (never a
  post-join one such as a left join's `WHERE c.tier IS NULL`) to the lookup source as it offers a
  scan's, so what filter pushdown accepts (never `ARRAY_CONTAINS`) narrows the
  load; batch mode does not (#2219). Document both; never call a load "every document" or
  "filtered" without the mode.
- `FULL` keys are any top-level produced field, metadata included, whose `GenericRowData.equals`
  is SQL `=`: not DOUBLE, ARRAY, MAP or ROW, checked by `base.table.FullCacheLookupKeys` (#1847). `document-path` is what joins a collection-group
  table, which `NONE`/`PARTIAL` still refuse. `lookup.async` with `FULL` is refused in
  `FirestoreLookupConfig`.

- Asynchronous lookup retries use `base.table.AsyncLookupRetries` (ADR-0039); keep the read,
  row conversion and failure classifier here, and the stack-safety and late-callback tests in base.

## Datastore-mode sink (`docs/adr/0175`)

- **The SPI carries the client library's `FullEntity<Key>` and `Key`** (both serializable; a test
  round-trips every value type); `FailedMutation`'s payload is the Java-serialized
  `DatastoreMutation`. Their protobuf conversion is package-private, so **`EntityProtos` repeats
  it** (#1729, owner's choice over committing merges apart from `Batch`): `EntityProtosTest` holds
  it equal to the library's through `FullEntity.fromPb` and `calculateSerializedSize` and iterates
  every `ValueType`, so a type a BOM bump adds fails there. Meaning is read through
  `value.toBuilder().getMeaning()`, the only public route.
- **The writer is synchronous** (Spanner shape): one non-transactional `CommitRequest` at a time,
  encoded by `EntityProtos` in the writer's order and sent through the generated client's
  synchronous `commitCallable()`, on the task thread. `Batch` is not used: it cannot carry `Mutation.property_mask`, which
  `upsertMerge` needs. **Each write is encoded once**, when it enters the buffer
  (`EncodedMutation`, #1744): its size is taken from that encoding, and every commit carrying it,
  retries and solo re-sends included, sends the same instance. `DatastoreDatabaseAccess.commit`
  takes the encodings; do not encode again behind it, and keep the write beside its encoding, since
  `FailedMutation` carries the serializer's own write. **It commits before a key repeats** — the
  API refuses a non-transactional commit naming a key twice — and that rule is also what keeps one
  subtask's writes to a key in order (barring a timed-out attempt the service applies late). Do
  not let a batch hold a key twice.
- **`upsertMerge` masks every value the entity holds** (`EntityProtos.mergePaths`): one
  `PropertyPaths.segment` per name, recursing into an embedded entity (an empty one adds no path,
  as Firestore's merge treats an empty map), stopping at an array (the mask cannot enter one) and a
  null. It never masks an absent property, so it never deletes one. `PropertyPaths` is the one
  copy of the mask grammar, shared with the lookup's mask; do not quote a name anywhere else.
- **`updateProperties` masks the entity's top-level names only** (`EntityProtos.topLevelPaths`,
  #1743): an `update` replacing each property whole, an embedded entity included, refused with
  `NOT_FOUND` like `update`; an entity without properties is refused at build. Every operation
  that can earn `NOT_FOUND` must be named in `DatastoreWriter.earns` and in the fake's
  `servesLikeTheService()` refusal.
- **Every Datastore gRPC client is the generated `v1.DatastoreClient`, opened through
  `DatastoreClients.open`** on the connector's event-loop group (ADR-0208's #2329 section): never
  the library's `Datastore` or its `DatastoreRpc`, whose emulator arm builds its own channel on
  gRPC's shared group and cannot read a `dns:///` target. The emulator arm is a caller-owned
  channel (`EmulatorChannels.openLeasedClient`) with `NoCredentialsProvider`; the generated client
  never reads `DATASTORE_EMULATOR_HOST`. Two things `Datastore` did are kept by hand, each held by
  `DatastoreClientsTest`: a service-account key goes out as a self-signed scoped JWT
  (`useJwtAccessWithScope`), and an `http://` or `https://` emulator endpoint loses its scheme
  before gRPC sees it (`dns:///` is kept). Both are the gRPC clients' only: the planner's HTTP
  splitter still exchanges a locally signed assertion for an access token at the token endpoint,
  and refuses either scheme. The credential statements describe a key in the default universe
  domain; a key for another universe domain was not examined.
- **Client OpenTelemetry tracing (`docs/adr/0224`, on ADR-0214's supplier and checks) is gax's
  `OpenTelemetryTracingFactory`, set by `DatastoreClients.settings`** from its required
  `OpenTelemetry` argument (`null` for none) before the transport is chosen; nothing is composed with it, since Datastore mode exports no client metrics.
  Every TaskManager-side client owner resolves `DatastoreTracing.TRACING` once as it starts and
  passes the instance down, never in a serialized field: the writer inside its failure-handler
  guard (`DatastoreCommitSink.createWriter`'s factory function), the reader in `createReader`
  (`QueryPageReader.useOpenTelemetry`), the lookup in `open`, and a `FULL` cache's input format in
  `configure` (the planning format once as the cache opens, each load's deserialized copy for its
  page reader), so a no-op instance fails the lookup's open before a first load could fail late
  (#2225). Never move it into `planLoad`/`openReader`.
  The enumerator never resolves it and never calls `QueryPlanner.useOpenTelemetry`
  (`DatastoreBatchSourcePlannerLifecycleTest` holds it with a throwing supplier); the HTTP splitter
  has no seam. A new client-opening path takes an instance too, or records it as untraced. On a BOM
  bump re-read that `setTracerFactory` is `@BetaApi` and that `DatastoreStubSettings` still
  declares library metadata (the factory is otherwise inert); `DatastoreTracingITCase` fails if
  spans stop.
- **The sink's client makes one attempt per call** (`DatastoreClients.singleAttempt` on every
  unary method); the writer owns retries on the `recovery*` schedule. An id allocation goes
  through the generated client too and fails with the gax `ApiException`; its keys are decoded
  through `Entity.fromPb`, since `Key.fromPb` is package-private.
- **The default database id is empty** in the Datastore API, which refuses `(default)`;
  `DatabaseDestination` normalizes it. A key of another project or database is routed before it is
  sent.
- **Routing**: a refused commit whose status a write could earn (`INVALID_ARGUMENT` always,
  `ALREADY_EXISTS` beside an insert, `NOT_FOUND` beside an update or an `updateProperties`) is
  re-sent one write at a time;
  a write refused alone is routed only for an operation that can earn the status. **`NOT_FOUND` is
  routed only after a lookup of the key is answered** (owner's decision, 2026-10-03); a refused
  lookup fails the job as a missing database. The lookup is one `Lookup` through the client's RPC
  object, never `Datastore.get`, which re-sends a deferred key without a bound. `maxConsecutiveRejections` counts `INVALID_ARGUMENT`,
  keys addressing another database and a routed `NOT_FOUND` (#1750: a wrong kind or namespace
  misses every update; the replayed delete ends a replay's run), never `ALREADY_EXISTS`.
  `DatastoreErrorClassifierTest` iterates every gax code.
- **Ramp-up throttling** (`RampUpThrottle`) is Beam's `RampupThrottlingFn` shape, one permit per
  record that reaches the buffer; retries and solo re-sends are not throttled.
- The emulator (same binary, `--database-mode=datastore-mode`, set in
  `AbstractDatastoreEmulatorITCase`) applies the writes ahead of the refused one in the request for
  `ALREADY_EXISTS`, `NOT_FOUND` and an oversized entity, and nothing for any other
  `INVALID_ARGUMENT` (re-measured in the writer's order by #1729; `Batch` had sent inserts and
  updates first, which looked like "applies nothing"), serves any database id
  and enforces no request size; `DatastoreRejectionITCase` pins each fact it asserts. The service
  (#1707, `DatastoreRejectionRealGcpITCase`) differs: a commit refused with `ALREADY_EXISTS` or
  `NOT_FOUND` applies EVERY other write, one refused with `INVALID_ARGUMENT` applies none, a 10.5 MiB
  commit is applied, and a missing or malformed database refuses update and lookup with `NOT_FOUND`.
  So the confirmation pass meets inserts the refused commit already wrote: an insert's
  `ALREADY_EXISTS` counts as applied when `lookup` (which returns the stored `Entity`, or null when
  missing, deferred or unreadable) finds exactly the insert's entity (`storedAsWritten`); a
  different entity, null, or a lookup that fails after its transient retries routes it. A match
  ends the run of rejections as an applied write does (#1750); a routed insert leaves it as it
  was. The unit-test fake models the emulator by default and the service under
  `servesLikeTheService()`; test a routing change under both.

## Datastore-mode source (`docs/adr/0177`)

- **The input is a kind, a protobuf `com.google.datastore.v1.Query`, or a GQL string** (owner's
  decision, 2026-10-03). Do not accept the high-level `EntityQuery`: its conversion to the wire
  form is package-private or `@InternalApi`. A GQL query is parsed at planning with `LIMIT 0`
  appended, falling back to running it as written on `INVALID_ARGUMENT`.
- **`QuerySplitter` is called over the proto-client HTTP `Datastore`** (`SplitterClient`, built
  through `HttpDatastoreRpc`'s factory; owner's decision, 2026-10-03), on the JobManager only while
  planning. It takes an emulator endpoint as an HTTP `host:port` (`EmulatorEndpoint.httpAuthority`,
  #2338, moved to the base in #2343, where Native mode's emulator host takes it too): an
  emulator endpoint with an HTTP scheme or gRPC's `dns` scheme reaches it as the `host:port` the
  gRPC clients dial, and a new such form goes into `SplitterClientITCase`'s
  `endpointPrefixes()`. Readers and the
  planner's own queries use the generated client with the retry settings the library's
  `Datastore` applied (`DatastoreClients.libraryRetrySettings()`, which
  `DatastoreClientsTest` compares with the library's). **The planner opens a client per plan**: its
  GQL parse, read-time probe and statistics queries are one `PerCallClientRunner` session, which
  `close()` cancels; the splitter runs after it (ADR-0208). The page reader waits on a future
  derived from each page's call (`ApiFutures.transform`), never on the call's own, and its
  `close()` cancels those before closing the client: the client's bounded close ends in
  `shutdownNow()`, which drops a scheduled gax retry, and a cancellation between two gax attempts
  can miss the call, so a waiter on the call's future could be stranded.
- **The splitter's ranges are rebuilt in the service's key order** (`KeyRanges`; owner's decision,
  2026-10-03): its comparator orders names by UTF-16 code unit, the service by UTF-8 byte
  (measured on the emulator and the service), and misordered boundaries make ranges overlap. Do not hand the
  splitter's output to readers directly. `datastore-v1-proto-client` is not managed by
  libraries-bom; it arrives through `google-cloud-datastore`, never at a hand-kept version.
- **`SplittableQueries` is the splittability rule, stricter than the splitter's**: one kind, no
  order/limit/offset/cursor/`DISTINCT ON`, filters only `EQUAL` and `HAS_ANCESTOR` under `AND`,
  none of no type, and no projection other than keys-only (the service refuses a key range on a
  projection of properties without a composite index; #1707). Anything else is one split. `SplittableQueriesTest` iterates every operator.
  A nearest-neighbour search is refused outright (`whyNotReadable`): paging would change what it
  finds. So are the metadata kinds `__namespace__`, `__kind__` and `__property__`
  (`whyKindNotReadable`, exact names; #1690, kept by #1717 on 2026-10-11). The refusal is scope,
  not a service limit: the service carries both cursors and resumes (#1707), but the emulator
  answers `__kind__` and `__namespace__` without them (`__property__` returns nothing), so only
  the gated suite could test such a read (the service honours the read time for all three; #1548).
  The message gives no reason; do not reinstate "cannot page through or resume".
  `kind(...)` and `query(...)` refuse at build, a GQL query in `ClientQueryPlanner.parseGql`.
  Statistics kinds (`__Stat_*__`) stay readable. Key-based resume, a split replayed from its
  beginning, and a one-split read are declined (ADR-0177 revision); read it before adding any.
- **The estimated split count is Beam's (`entity_bytes`/64 MiB, 12..50,000) with the parallelism
  as a further floor.** Statistics failures fail planning; absent statistics take the floor.
- **Projected index values are read back** (`ProjectedValues`, owner's decision 2026-10-03):
  meaning-18 integers become timestamps (microseconds), meaning-18 strings become blobs, as
  `ProjectionEntity` does, and only for a query that projects; `ProjectionEntity` itself cannot be
  built outside its package.
- **`splitCount` is bounded at `MAX_SPLIT_COUNT` (50,000)**: the splitter checks no upper bound,
  sizes a list from the count and holds 32 sampled keys per boundary.
- **A page is one unary `RunQuery`**; the offset stays on the query and the service spends it
  page by page. A checkpoint starts the query at the cursor after the last emitted entity, drops
  the offset and reduces the limit. A batch that claims more without moving fails the read, and a
  spent limit finishes the split whatever the batch says, so no page asks for zero entities.
  Repeats a list-valued ordering or inequality produces across pages are the service's and are
  passed on (documented, owner's decision); a keyless projection result fails the read.
- The emulator samples no `__scatter__` keys and keeps no statistics; emulator tests cut ranges
  through `FixedSplitsPlannerFactory` (an override of `ClientQueryPlanner.split`), and the planner's
  RPC-level steps are unit-tested through `FakeQueries`; `FakeDatastoreStub` stands in for the
  generated client where a test needs one. `DatastoreEmulatorReadDeviationITCase`
  pins each emulator fact the docs' deviation table states; with `DatastoreSourceEmulatorITCase`
  it pins the emulator evidence ADR-0177 records.

## Datastore-mode Table API sink (`docs/adr/0184`)

- **Factory `datastore` (`DatastoreDynamicTableFactory`) is the second line of the module's
  `Factory` service file**; the uber jar's `FirestoreSqlConnectorPackagingITCase` and
  `DatastoreSqlConnectorSmokeITCase` hold both factories. The scan (#1652) and lookup (#1653)
  extend this factory and `DatastoreTableSchema`; the type mapping is their read-back contract.
- **No write is an `insert`** (owner, 2026-10-10): its replay fails the job on every restart under
  the table's fail-job handler. **`sink.write-mode`** (#1729, owner 2026-10-11) is `merge`
  (default: `upsertMerge`), `replace` (`upsert`) or `update` (`updateProperties`, #1743), the
  Native-mode table's names; it is refused without a PRIMARY KEY. `update` declares no deletes
  (the restart loop otherwise), fails a delete the planner still sends with the Native-mode
  message, and is refused on a key-only table. A keyless table upserts whole (an allocated id names
  no stored entity), under ids the service allocates (`AllocateIds`, owner 2026-10-10: a
  guarantee against silently replacing an entity, which random names only made improbable). The
  guarantee covers allocated ids only, not self-chosen numeric ids in the same kind. The writer
  allocates and hands its allocator to the serializer through the `@Internal`
  `KeyAllocatingSerializationSchema`; an allocation failure fails the job (it is the database's,
  not the record's); the serializer keeps only the answered id. Batch size is the writer option
  `idAllocationBatchSize` / `sink.id-allocation.batch-size`, default 1,000: measured 2026-10-10,
  100 per call halved key-less throughput, 1,000 is within 7% of a keyed table, and the real
  service accepts 20,000 keys per call (no 500 limit). The public SPI still takes complete keys
  only.
- **The PRIMARY KEY is one `STRING` (name) or `BIGINT` (id) column.** Kind, namespace, project and
  property names are checked at planning only for what every write would be refused for
  (ADR-0127). Project and namespace grammar go through a probe `Key`; the reserved pattern
  (`__.+__`: the emulator stores the kind `____`) and the 1,500-byte limit live once in
  `DatastoreTableSchema`. A key name is data and stays the service's.
- **`sink.unindexed-columns` marks the column and every value nested in it**; an array's elements
  carry the mark because `entity.proto` forbids it on the array value. The emulator enforces the
  1,500-byte indexed-string limit, so `DatastoreTableSinkITCase` has a real firing control.
- **The sink declares key-only deletes (`upsert(true)`) unconditionally.** Flink 2.3 fails a
  key-only delete into a table with a `NOT NULL` non-key column (FLINK-40477, fixed in 2.4.0);
  that is Flink's bug, and asking for full deletes instead drops deletes of keys the job never saw
  (measured). Owner, 2026-10-10: do not work around it; document nullable columns. No test may
  assert the failure: the Flink 2.4 build has the fix.
- **A test of a query keyed differently from the table sets `table.exec.sink.require-on-conflict`
  to `false`.** Flink 2.3 otherwise refuses the statement in the planner before the sink sees it
  (#1757), while 1.20 ignores the setting and 2.4 defaults it to `false`, so one assertion holds on every CI version.
- **Option keys follow ADR-0137**: `sink.buffer-flush.*` (connector-owned buffer),
  `sink.request-timeout`, `sink.recovery.*`, `sink.throttling.*`. Docs live on their own page,
  `docs/content/docs/connectors/table/datastore.md`, one page per `connector` identifier.
- **Names follow the Firestore table package** (`RowDataSerializationSchema`,
  `WriterOptionsMapper`, `CrossVersionChangelogMode` in `datastore.table.sink`). The changelog shim
  is a per-package copy, as Spanner, BigQuery and Bigtable keep theirs. The timestamp conversion
  repeats the Native-mode package's; hoisting it into base is deferred (PR #1677 round one).
- **Markers are `geo-point-field-paths` / `reference-field-paths`** (ADR-0184's #1730 section;
  Native mode's keys and path grammar, no `MAP`). A key value is a `ROW<kind, name, id>` with an
  optional `ancestors ARRAY<ROW<kind, name, id>>`, always in the table's own project, database and
  namespace: the service refuses a key value of another database and of a nonexistent project
  (another existing project is unmeasured), stores one of another namespace, and the scan reads
  that as a mismatch. A new type goes into
  `DatastoreTableSchema`, both converters and the docs type table together; data-only failures
  (no kind, neither/both of name and id, out-of-range point) fail the record, never the plan.
- **A kind's lineage identity comes from `datastore.DatastoreLineage.kind`**, which the source and
  the table sink both call, so the two report the same `datastore-kind` resource.


## Datastore-mode Table API scan (`docs/adr/0184`, scan section)

- **Options**: `scan.partition.max-partitions` (→ `splitCount`), `scan.read-time`,
  `scan.max-rows-per-fetch`, and `type-mismatch-policy`, its own enum in `datastore.table`
  because the roots share only base.
- **No projection reaches the service** (owner, 2026-10-10): a Datastore projection query drops
  entities without an indexed value of every projected property and repeats array values; the
  scan reads whole entities and converts only produced columns. Do not "optimize" this into a
  projection query.
- **Filter pushdown is opt-in** (owner, 2026-11-07, #1831): `scan.filter-push-down.enabled`
  (default `false`) is the user's assertion that filtered properties are indexed, because a
  Datastore filter never matches an unindexed value. With it, `DatastoreFilterPushDown` pushes
  comparisons as necessary conditions (every predicate stays residual, ADR-0197's shape). Only a
  query of equalities stays splittable; a range, `<>`, `IN`, `OR` or `IS NOT NULL` makes one split
  (owner accepted the trade under the opt-in, #2076), and `scan.partition.max-partitions` is then
  not applied. The service orders every integer below every double, so `DOUBLE` `=` on an
  integral value is `IN [long, double]` (both zeros for 0), `>`/`>=` use an integer bound, and
  `<`/`<=`/`<>` the value. A key `IN` is pushed without the option, like the key equality.
- **A key equality is pushed without the option** (#2066): `__key__ ==` a key built by
  `DatastoreLookupKeys` (project, database, namespace; the service refuses another namespace).
  Property paths are joined by dots unquoted: `PropertyReference` has no quoting, and a dotted
  name matches both the property of that name and the embedded path (emulator and service), a
  superset the residual removes. Never route a filter's property through `PropertyPaths`.
- **Metadata** `key-name`/`key-id`/`version`/`create-time`/`update-time`/`read-time` reach the
  deserializer through the `@Internal` `EntityMetadata` and
  `DatastoreEntityMetadataDeserializationSchema` path (ADR-0177 revision); the public SPI is
  unchanged. `key-id` is how a key-less table reads its allocated ids.
- **Key column**: STRING ← key name, BIGINT ← key id; the other form, and a key with a parent,
  fail the read under either policy. A kind with mixed key forms or child entities is read by a
  key-less table via the metadata.
- **Reserved kinds stay refused for the scan too, except statistics kinds**: the source itself
  refuses the metadata kinds (#1690, ADR-0177 revision); a kind beginning `__Stat_` is read by the
  scan and the lookup since #1719 measured both against the service (ADR-0184 revision), and the
  sink still refuses every reserved kind.

## Datastore-mode Table API lookup (`docs/adr/0184`, lookup section)

- **Read through the generated `v1.DatastoreClient`, not `Datastore` or `DatastoreRpc`**:
  `lookupCallable().futureCall()` is the only future-returning `Lookup`; the blocking function
  waits on it (owner, 2026-10-10). The client is opened through `DatastoreClients.open` with the
  generated client's own retry settings. Never `Datastore.get` (unbounded deferral loop,
  ADR-0175).
- **A deferred key is a transient read failure** (`DatastoreEntityLookups.DeferredException`)
  within `lookup.max-retries`, never a miss (owner). `DatastoreLookupErrorClassifier` otherwise
  mirrors the generated client's `Lookup` retry set, `UNAVAILABLE` and `DEADLINE_EXCEEDED` only
  (no `INTERNAL`, unlike Native mode); its test compares the two sets.
- **`DatastoreLookupKeys` skips the read** for NULL, an empty name, id `0`, a name over 1,500
  bytes or `__.+__`: the emulator refuses a lookup of the empty name, id `0` or the over-long name
  with `INVALID_ARGUMENT`, and answers `__x__` as missing. A negative id
  is a real id (measured) and is read.
- **The request carries a property mask** of the produced columns, each name a
  `PropertyPaths.segment` (backquoted, `\` and `` ` `` escaped); `__key__` alone when only key/metadata are read (owner). Unlike a
  projection query it keeps unindexed values and arrays whole. No read options: strong reads;
  `scan.read-time` is scan-only and `read-time` is `LookupResponse.read_time` (owner).
- `DatastoreLookupConfig` is a per-connector copy of the lookup config, as Firestore, Spanner and
  Bigtable keep theirs.
- **`FULL` is loaded by the scan's own configuration** (ADR-0184's #1847 section, Native mode's
  shape): `DatastoreFullCacheInputFormat` takes the `DatastoreSourceConfig` that `scanBuilder`
  builds, without `scan.read-time` or a limit, and with `splitCount(1)` whenever the query is
  splittable: ONE split reading ONE key range, planned again in `createInputSplits` per load. The
  format refuses a configuration that would plan several ranges; never return several splits
  (shared `RowDataSerializer`, #2217). A load reads whole entities, so it joins on unindexed
  properties. Streaming mode offers a pre-join condition to the load as to a scan (property
  filters only under `scan.filter-push-down.enabled`, which then drops unindexed values as a scan
  does); batch mode
  does not (#2219). Keys: any top-level produced field, metadata included (`key-id`/`key-name`
  make a keyless table joinable), not DOUBLE, ARRAY or ROW, through
  `base.table.FullCacheLookupKeys`. `lookup.async` with `FULL` is refused in
  `DatastoreLookupConfig`.

## Testing

- The emulator is `gcloud emulators firestore` from the shared `google-cloud-cli` image
  (`FirestoreEmulatorContainers` in test-utils, pinned with the Bigtable and Pub/Sub classes).
  It does not enforce IAM, stores an array inside an array in `594.0.1-emulators` (up to
  `591.0.0-emulators` it refused one, as Google documents that a Standard-edition database does;
  the service has answered both ways, #1819 and #1895), and its statuses are not evidence about
  the service. Neither it nor the service refused a 10.5 MiB
  request.
- The gated suite (`FIRESTORE_IT_PROJECT`, ADR-0185) extends `AbstractFirestoreRealGcpITCase`: one
  Standard-edition database per class from `EphemeralDatabases`, which takes the edition so that
  `FirestoreTableRealGcpITCase` alone adds an Enterprise-edition one for the array-of-arrays round
  trip; public so that the
  Datastore-mode harness (#1707) can share it. Gate annotations stay on the concrete classes. Teardown waits for a delete's acceptance
  and the database's absence, never for the operation: a database holding data outlived the
  client's five-minute polling. `scripts/sweep-e2e.sh` deliberately does not sweep databases.
- A gated test's own direct write (a seed, a precondition document, an expected refusal) goes
  through the harness's `write(...)`, `setInOneBatch(...)` or `put(...)`, which retry
  `RESOURCE_EXHAUSTED` and `UNAVAILABLE` through `ThrottledWrites` (#2079, ADR-0185). Such a write
  must be an upsert, because one answered `UNAVAILABLE` may already be applied. A connector call
  under test, and a write whose throttle a test measures, do not go through it.
