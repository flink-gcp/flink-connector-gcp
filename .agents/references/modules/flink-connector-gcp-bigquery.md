# Detailed guidance — flink-connector-gcp-bigquery

Module-scoped guidance, read when working in this module. Repository-wide rules
(build, workflow, version policy, licensing, package layout) stay in the root `AGENTS.md`.
This file holds the rules a session must follow; each decision's record — context, evidence,
declined alternatives — is the named ADR under `docs/adr/` or the docs page.

## Lineage (`docs/adr/0160`)

- Keep extraction on the public builders' concrete Source/Sink objects. Read only configured
  `TableDestination` values and the effective `FixedDestinationResolver`; never evaluate a user
  resolver or discover query/view dependencies. The SQL factory's logical identity travels through
  Dynamic Source/Sink copies into the concrete runtime's shared `LineageMetadata` value,
  preserving sink abilities.
- Keep graph/planner tests in `src/test/java-flink2`; direct metadata and Java serialization tests
  also run on 1.20. The shared listener and SQL classloader contract is ADR-0160's.

## Table CDC profiles (`docs/adr/0111`)

- Debezium MySQL ordering uses the configured append-only source UUID list as causal epochs and
  encodes epoch, GTID transaction, binlog position, and row.
  Do not infer an epoch from timestamps or accept tagged, multi-source, or interleaved histories.
  Group Replication primary changes and multi-primary histories remain unsupported until MySQL and
  Debezium expose a durable group-wide ordering coordinate; the fixed group UUID cannot supply a
  failover epoch.
  Snapshot epoch zero is valid only for an empty destination.
- TiCDC ordering uses `commit_ts` alone, as one unsigned section, and validates `cluster_id`
  against the configured `sink.cdc.ticdc.cluster-id`.
  That field is the TiCDC cluster's own identifier, defaulting to `default`, not TiDB's.
  Do not add an epoch list, a `ts_ms` tie-breaker, or acceptance of a zero timestamp; the commit
  TSO already totally orders one cluster and survives TiCDC failover, while the source object's
  `ts_ms` is that same value truncated to milliseconds and zero is what the protocol's unused
  MySQL-inherited coordinates carry.
  The profile covers row changes only; DDL and watermark events carry no row and are shapes
  `debezium-json` cannot deserialize, and the protocol has no snapshot stream.
  Only TiCDC's new architecture emits them, from v8.5.4-release.1, and it is the only architecture
  from TiDB v9.0.0; watermarks additionally need `enable-tidb-extension`.
  State both bounds: one TiDB version alone tells a classic-architecture reader the wrong thing.
- Spanner ordering uses commit timestamp nanoseconds, record sequence, and mod number as three
  sections, and needs no configuration.
  Read the timestamp from `source.ts_ns`, never from the same-named field beside `source`, which is
  the connector's own processing time.
  Both the Debezium route and the native `spanner-change-sequence` metadata row must reach BigQuery
  through the one internal encoder, so their equivalence stays true by construction.
  Reject a negative commit timestamp rather than preserving its bits as the PostgreSQL LSN profile
  does, and do not add a `ts_ms` fallback, a snapshot policy, or an epoch list: Spanner assigns the
  commit timestamps.
  Never state the sections as a total order per primary key.
  Spanner's uniqueness guarantee is over sets of fields, so two transactions writing disjoint
  columns of one row may share a commit timestamp and encode to one sequence; that residual tie is
  documented, and `server_transaction_id` cannot break it because it is a distinguisher, not an
  order.
- Bigtable ordering (`docs/adr/0226`) reads `ts_ns` and `tie_breaker` from this repository's
  Debezium-compatible Bigtable records (`connector=bigtable`) and encodes four sections: minutes
  since the epoch, second within the minute, nanosecond within the second, and tie breaker plus
  2^31. They must stay byte-identical to the native selected-cell SQL in
  `BigtableExamples.sql`; `BigtableDebeziumSequenceSqlTest` (docs-validation) evaluates that
  expression from the resource and compares, signed tie-breaker extremes included. Change the two
  together or not at all, and do not add a `ts_ms` fallback.
- **The whole CDC public surface is `@Experimental` while #706 stays open** (`docs/adr/0141`):
  the upstream resolution shapes what the sequence-number providers receive, so the 13 CDC types
  sit below `@Public`. The four `BigQuerySinkBuilder` CDC setters are recorded closure
  stops (`docs/adr/0124`).
  The CDC table-provisioning calls `TableInfo.getLabels`/`setLabels` and
  `TimePartitioning.Builder.setField` are method-level `@BetaApi` — internal calls,
  tier-irrelevant; reread them on a BOM bump.

## Facade and serializers (`docs/adr/0016`, `0023`–`0027`, `0140`, `0211`)

- One builder, per-write-method SinkV2 implementations; connection multiplexing is the SDK
  pool's, never a self-built writer pool (`docs/adr/0016`). Write-method-only options live in
  nested options objects; `build()` requires the matching one and rejects the others
  (`DefaultStreamOptions` is optional by design — `docs/adr/0028`).
- Public conversion SPIs and ready-made format facades use the `*SerializationSchema` /
  `*DeserializationSchema` vocabulary (`docs/adr/0140`). `JsonDocumentOptions` names the JSON
  conversion policy because a JSON document carries no schema of its own. The package remains
  `serializer`, and internal helpers keep `Serializer` or `Deserializer` where that word names
  their implementation role. A public one-method SPI that is not the whole-record conversion takes
  `*Provider`, as `ProtoRowMessageProvider` does (`docs/adr/0140`, revision for #2047).
- A configured service-account key remains a path in the job graph and is loaded only when a
  runtime component creates its client.
  Every client in one write method must receive it; `FILE_LOADS` uses the same identity for
  BigQuery and GCS, while either emulator endpoint is mutually exclusive with it (#542).
  Credential-loading failures never include the path, key material, or parser cause.
- **A schema problem must never surface from `serialize()`** — every serializer derives eagerly
  (constructor / `of(...)`), because the lazy path reports misconfiguration through the
  `FailureHandler` catch, where log-and-drop leaves an empty table under a green job
  (`docs/adr/0023`, `0024`, `0027`). A serializer `null` is a skip (`docs/adr/0001`) and does
  not loosen this rule. **The transient-and-rebuilt half is `LazyDerivedState`, and the
  descriptor derivation is `RowDescriptors.derive`** (`sink.serializer`, both `@Internal`): the
  four record serializers — proto, Avro, JSON and `RowDataSerializationSchema` — go through them, so a new
  one adds a derivation rather than another double-checked holder (`docs/adr/0024`).
  `ProtoRowAugmentingSerializer` is not one of them: its cache is per destination and invalidated
  by fingerprint, which is a different shape. Never call `BQTableSchemaToProtoDescriptor` directly:
  derive through `RowDescriptors.derive`, which keeps the descriptor the same under every JVM
  default locale and refuses nested message types that would share a name with different fields
  (`docs/adr/0024`, revision for #2188).
- **Appended fields keep their field numbers across a fingerprint change** (`docs/adr/0113`,
  revision for #1950): both writers append retained bytes through the rebuilt stream writer, so
  `ProtoDescriptorAugmenter` counts down from `AUGMENTATION_CEILING` instead of following the base
  descriptor's highest number, and `ProtoRowAugmentingSerializer` fails an evolution that moves
  one. Do not number an appended field from the base again.
- **A writer rethrows `SchemaDerivationException` ahead of its row-failure `catch`** (`docs/adr/0113`,
  revision for #1954): `ProtoRowAugmentingSerializer.serialize` derives the schema again on a cache
  miss, which a serializer changing its fingerprint while serializing causes, and wraps that
  derivation's failure so it fails the job as `prepareWriteSchema`'s would. A new writer or row-failure boundary around
  `BigQuerySinkConfig.serialize` keeps the rethrow.
- Additional fields are absent unless `additionalFields(...)` is configured.
  Every built-in serializer reaches the common protobuf row boundary before the fields are added.
  Configured fields are physical singular scalar columns used by all three write methods; only the
  internal CDC allowlist may add descriptor-only fields (`docs/adr/0113`).
- **An extended row is the serializer's row followed by an encoded tail of the appended fields**
  (`docs/adr/0113`, revision for #2019); the engine neither parses nor re-encodes the serializer's
  row. That is equivalent only because every appended field is a singular scalar, whose last
  occurrence wins, and because `SerializedRow.checkWellFormed` refuses serializer bytes a tail
  could be read into and reports bytes that already carry an appended number, which the engine
  then builds the old way and splits; do not admit a message or repeated appended field without
  replacing the concatenation, and do not drop the check. `ProtoRowMessageProvider` is
  `@PublicEvolving` (#2047), so `checkWellFormed` trusts a handed-over message only for the
  serializer's descriptor instance without unknown fields, `getBase` hands over only such a
  message, and `ProtoToAvroConverter` refuses a base leaving a `required` field unset; do not
  widen either trust. A new built-in serializer implements `ProtoRowMessageProvider`, so that
  `FILE_LOADS` converts its message instead of parsing its bytes, and that writer reads the base
  and the tail through `SerializedRow`, which tolerates a descriptor instance other than its own.
- **A converter writing into the row descriptor derived from its own front end's table schema
  pairs fields by position, never by name** (`docs/adr/0024`, revision for #2179):
  `ProtoRowConverter`, `AvroRowConverter`, `RowDataToProtoConverter`, and a new built-in
  serializer's converter. The descriptor's names are lower-cased, so an exact lookup misses
  `hasNext`, and position does not depend on how they were lower-cased. `ProtoToAvroConverter` is
  not one of them: it reads any serializer's own descriptor, whose order it cannot assume, and
  pairs by `Locale.ROOT` name.
- **A protobuf field becomes a column name only through `ProtoSchemaOptions.columnName`**
  (`docs/adr/0211`): schema derivation, its case-collision check and `ProtoRowConverter`'s pairing
  guard all ask it, so `ColumnNaming.JSON_NAME` cannot reach one and miss another. Configured
  `jsonFieldPath`/`geographyFieldPath` paths keep the declared field names under either naming; do
  not switch them to column names without engaging ADR-0211.
- **The protobuf mapping is normative for every serializer**; `NULLABLE` is the default mode and
  `deriveRequiredColumns()` the opt-in on both proto and Avro sides — neither default is to be
  flipped per format again, and the method name went through two rejected candidates
  (`docs/adr/0026`).
- `dropRecursiveFields()` leaves out a field whose type is among the types enclosing it below the
  root, BigQuery's Avro load rule, under the same name on proto and Avro (`docs/adr/0212`). On the
  proto side `ProtoToTableSchemaConverter.isDroppedAsRecursive` is the only decision, and
  `ProtoRowConverter` asks it with the same enclosing types; a map entry type is never an enclosing
  type (`enclosesItsFields`), and the root is one only for the default rejection. Do not count the
  root or a map entry for dropping, and do not add a placeholder column for a STRUCT left empty.
- `JSON`/`GEOGRAPHY` are schema-derivation markers decided in the single
  `ProtoToTableSchemaConverter.markedType` point; a field claimed by both is rejected there, one
  extension number as both markers in `build()` (`docs/adr/0023`). Well-known types are
  recognised by full name **and** shape, answering `NONE` on a shape mismatch — never throwing
  (`docs/adr/0027`). Both converters classify through `ProtoWellKnownType.of(field, options)`,
  which answers `NONE` for a type `wellKnownTypesAsMessages` lists; keep the option-blind lookup
  private so a switch cannot ignore that option (`docs/adr/0027`, revision for #2107).
- The Avro serializer accepts `IndexedRecord` (so every temporal/decimal conversion accepts raw
  and converted values), rejects unstorable logical types at job start, and its round-trip
  identity with `TableSchemaToAvroConverter` is pinned (`docs/adr/0024`). The JSON serializer
  delegates to `JsonToProtoMessage`; its `BYTES`-column gap is pursued upstream, not patched
  locally (`docs/adr/0025`). Hand the library `RowDescriptors.lowerCased`, and, only when
  `JsonDocumentOptions` asks for it (off by default), first rename every key that reaches a field
  under either lower-casing, by its name or its placeholder as `RowDescriptors.fieldName` gives it,
  and whose default-locale and `Locale.ROOT` lower-casings differ; keep the renaming
  value-preserving, so a colliding key takes another spelling, never a merge or a drop, and cache
  each key's decision per locale (`docs/adr/0025`, revision for #2188).

## Error handling and recovery (`docs/adr/0017`, `0030`, `0071`, `0114`, `0181`)

- Only explicit `UnroutableRecord` results and row verdicts route to the `FailureHandler`.
  A bare resolver `null` and unexpected resolver exceptions stay fatal; an unroutable result is
  handled before serialization or per-destination state and increments only the global error
  counter (`docs/adr/0114`).
  `findRowLevel` rejects a row-detailed error
  whose own status is transient, and `replayBatches` carries the same no-progress guard as
  `retryBatches` (`docs/adr/0017`).
- The SDK watchdog timeout and `StreamWriterClosedException` are one client-side dead-writer
  verdict (`isWriterClosed`); repair in place, and do not add a bounded `future.get` — declined
  with reasons (`docs/adr/0017`).
- One default-stream repair carries its state — created table, reconciled schema, schedule,
  attempt — in the private `RepairState` value object `retryBatches` seeds and mutates; the
  repair steps read and write it instead of threading flags. Keep it private to the writer: it is
  a holder, not the shared retry executor `docs/adr/0039` evaluated and adopted nowhere.
- **A missing table answers `PERMISSION_DENIED`, not `NOT_FOUND`** — `isMissingTable` takes both
  codes, match status codes never message text (the *permission* named tracks neither the RPC nor
  whether the table is absent: three observations, `TABLES_GET` once and `TABLES_UPDATE_DATA`
  twice), exclude failures naming rows, and keep `scheduleFor`'s budget bounds at both
  `retryBatches` sites. The propagation window after auto-creation reaches
  **`BufferedStreamCommitter.flush` too** (~55 s per failing commit at the defaults: a commit stops
  at the first committable that exhausts the budget), which
  gates on `CREATE_IF_NEEDED` (no `tableCreated` flag to key on) and takes the narrower
  **`isExistenceMasked`** on a **widen-only-what-was-observed** rule — never on a claim about what
  an expired stream answers, which is unmeasured (`docs/adr/0030`, both halves measured). A
  mismatched Storage Write endpoint answers the same masked code: **do not stop the repair at a
  409** (a race-losing writer gets the same two answers); `AppendErrorClassifier.endpointHint`
  names a configured endpoint in the writers' and committer's failures instead (ADR-0213, #2497). **Never
  use `PERMISSION_DENIED` as a terminal example** — four tests and two javadoc sentences moved to
  `INVALID_ARGUMENT`, the second pair including the base module's `FailureHandler`.
- **The buffered writer's four append-side decisions take no missing-table verdict, and that is
  measured** (`docs/adr/0030`, its append arm): 140 trials, 0 denials at the first append against
  11 at the `FlushRows` taken on the same table immediately after — so the appends were not merely
  lucky with the timing. Do not widen `recover`, `resendAtSameOffset`, `replayBatches` or
  `probeRestoredStream` on the argument that the window reaches everything; `openAppender` is not
  a fifth site either, since `StreamWriter.build()` sends no RPC. **One** contrary observation
  earns a new issue naming the ADR, not a reopening of #382 — and the gated case *asserts* its
  append count is zero rather than logging it, so that observation stops a run instead of sitting
  in weekly output. The same run makes `createStream`'s allowance measured rather than defensive:
  a quarter of trials needed it, where the case that pre-creates its table had never once been
  denied.
- **A REST failure's retryability is `BigQueryTableAdmin`'s, never `AppendErrorClassifier`'s**, and
  it travels as `RetriableTableAdminException` so the client's `BigQueryException` stays in
  `sink.tables` — the whole point of the `TableAdmin` SPI (`docs/adr/0071`). The verdict borrows
  `BigQueryException.isRetryable()` rather than restating 5xx, adds HTTP 429 and the
  `rateLimitExceeded` reason `isLostRace` already names for the same per-table quota, and leaves
  `quotaExceeded` out (unobserved, and the reason BigQuery also uses for longer-boundary quotas).
  Measured 2026-08-08: sixteen concurrent creations of one absent table, five answered
  `403 rateLimitExceeded` with the SDK's own `isRetryable()` reporting `false`, so there is no
  client-side retry to sit behind. **None of the four creation sites retried even with the call
  inside the `try`** — two are guarded by a `tableCreated` flag, two return before their caller
  loops — so "move it inside" was never the fix.
- **The retry is `RetryingTableAdmin`, a decorator, and it is wired at the three places a
  `TableAdmin` is *constructed*** — both storage sinks on `recovery*`, `FileLoadsCommitter` on
  `schemaReconcile*` — never at the creation sites (`docs/adr/0071`). A use-site rewrite was tried
  first and **missed `LoadJobOrchestrator`**, which is the whole argument: construction sites are
  enumerable, use sites are not. Callers keep the SPI, and no site names a schedule, so none can
  name the wrong one. `create` and `ensureCdcTable` retry; `getSchema` and `updateSchema` pass
  through, because `updateSchema`'s `false` means re-read and repeating it would re-submit a stale
  proposal. **Take the wrapped set from `RetryingTableAdmin`'s javadoc, never from a count written
  here or in an ADR**: `ensureCdcTable` joined with CDC provisioning (`docs/adr/0112`), which
  ADR-0071 now records but originally predated. **Each wrap has a test asserting the schedule's
  attempt count**, since every other test injects its own admin and an unwrapped one ships green.
- **`updateSchema` sends a schema-only `tables.patch` with the snapshot's etag as `If-Match`**
  (`docs/adr/0181`). The library sends no `If-Match` and BigQuery ignores a body `etag`, so the
  old full-resource write-back was unconditional: a stale union failed the job with `400 invalid`
  and reverted concurrent description/label changes. The header rides a client derived per update
  (`conditionedOn`, a header provider) because the library's `toPb` is the only serialization that
  keeps every REST field attribute `mergeSchema` preserves — do not hand-build the schema JSON.
  Never put a read's non-schema attributes back into the patch resource.

## Commit order (`docs/adr/0192`)

- `OrderingMode.PER_TABLE` holds only because every default-stream append of a table either awaits
  the table's previous append first (`appendPending` through `awaitPreviousAppend`) or is awaited
  before anything else is sent (`retryBatches`). A new append site must do one of the two; do not
  pipeline a table's requests under the mode, since a failed default-stream request need not fail
  the ones behind it.
- A repair rebuilds the destination's state, and the pending rows move with it, so code that awaits
  a previous append re-reads the state from `states` afterwards and hands it back to the caller.
- `sink.ordering-mode` is a member of the default-stream option family for the foreign-family
  check although its key is the cross-connector spelling, outside `sink.default-stream.`; the
  mapper test adds it to the declared side by hand.
- An ordering test asserts that `NONE` reorders the same input, so it can fail.
- A CDC write requires a sequence (`docs/adr/0193`): `CdcOptions.Builder#build()` requires a
  sequence provider, and the Table sink rejects `sink.cdc.enabled` without a sequence metadata
  column in `getSinkRuntimeProvider`. Do not reintroduce sequence-less CDC or a key order under
  `NONE` without engaging ADR-0193: a split with requests in flight together measured wrong even on
  one connection.
- Under `PER_TABLE`, a CDC write ends a request before a row whose primary key it already holds
  (#1936), because equal sequences fall back to ingestion order and Flink's `ChangelogNormalize`
  gives a completed key-only delete the sequence of the change it deletes (ADR-0193). `CdcRowKeys`
  reads the key from the serialized bytes and must only ever merge keys, never split two keys
  BigQuery would compare as equal: an encoding with several spellings of one value (text for a
  non-`STRING` column, floating point, a collated `STRING`) is unreadable, and an unreadable key
  matches every row. The pending keys move with the pending rows when a repair rebuilds the state
  (`absorbPending`); a new path that moves pending rows must move them too. Request boundaries are
  kept by every repair, so do not merge batches on a re-send.

## Missing values (`docs/adr/0215`)

- A stream writer never sets the table-wide `default_missing_value_interpretation`: BigQuery keeps
  it for the connection, the SDK pool shares connections between writers, and a writer that left
  it unset received another writer's value (measured). Every writer goes through
  `StreamWriterRowAppenderFactory.applyMissingValueInterpretationMap`, which names the columns
  taking their default in the per-request map, by `BigQuerySchemaUtil.getFieldName` (a flexible
  column name travels in the field's `column_name` annotation); a new `StreamWriter` construction
  site calls it too.
- Do not "simplify" to the table-wide `NULL_VALUE`: it writes `NULL` into a column absent from the
  row schema, which otherwise receives its default (measured). An override that matches no
  top-level field fails the writer, since the computed map would drop it silently.
- A missing-value override's column name is matched through `RowDescriptors.sameColumn`, the
  descriptor's own `Locale.ROOT` lower-casing, in the setter, the Table factory and the writer
  alike. A second rule anywhere (`equalsIgnoreCase` alone, or either of two) lets one of them
  accept a name another refuses: `İd` lower-cases to three chars.

## Table metadata (`docs/adr/0182`)

- `TableCreateOptions` description and labels are creation options like the rest: applied when the
  sink creates a table under every write method, never to an existing table. CDC creation merges
  the labels with the provisioning label, whose key `flink_gcp_cdc` the builder refuses. Filling
  metadata on existing tables was built and removed by owner decision — do not reintroduce it
  without reading ADR-0182's declined alternative.

## Iceberg managed tables (`docs/adr/0202`)

- The sink writes an Iceberg managed table as an ordinary existing table: do not add a
  `biglakeConfiguration` check, a per-method refusal or Iceberg creation without engaging ADR-0202.
  Every path the service refuses (truncating or `WRITE_EMPTY` loads, schema update options, the
  overflow copy and query) fails with the service's own message. Change data capture was refused
  on 2026-11-07 and accepted on 2026-12-26 (#2611).
- `BigQueryIcebergManagedTableRealGcpITCase` asserts the truncating-load refusal and that change
  data capture applies upserts and deletes by sequence number; when either changes, the service
  changed, and the docs table and ADR-0202 change with it.

## Encryption keys (`docs/adr/0203`)

- The connector keeps an existing table's encryption, apart from the `WRITE_TRUNCATE` exceptions
  ADR-0203 records. `kmsKeyName` applies at creation;
  `FILE_LOADS` states the destination's actual key (read with its schema) on every
  `WRITE_TRUNCATE` job and on no other job — `LoadJobOrchestrator.jobKmsKeyName` is the one place.
  Stating a key on an append fails against a table with another key, and a `WRITE_TRUNCATE` job
  with no key resets a CMEK table to the default (measured); do not "simplify" either way.
- The query job identity digests `resultKmsKeyName` only when set, and the query priority only
  when it is not `INTERACTIVE`, so pre-key ids stay stable; `QueryJobIdentityTest` pins one. The
  queued wait of a `BATCH` query has no connector-side bound: BigQuery's queue timeout ends the
  job (`docs/adr/0087`, revision for #2014). GCS staging uses the bucket default key, by owner decision.

## FILE_LOADS (`docs/adr/0018`–`0021`, `0070`, `0071`, `0183`)

- Deterministic job ids + get-then-submit re-attach; loads commit **in the committer** on the
  checkpoint, synchronously; every overflow uses temp tables and inserts deterministic
  intermediate copy levels when more than 1,200 leaves must be combined.
  Ordinary dispositions finish with one copy per destination.
  `WRITE_TRUNCATE_DATA` instead builds one aggregate temp table with `WRITE_TRUNCATE` and finishes
  with a deterministic terminal query, because copy jobs do not support the data-only disposition.
  The whole plan is validated before side effects.
  The single committer then runs at most `maxConcurrentDestinations` destination actions at once,
  with one thread-confined BigQuery client per worker.
  Each job wave is submitted across all destinations before it is awaited.
  Every copy level is fully awaited before the next level is submitted.
  Commit-wide wave sizes bound pending jobs at 50,000 and interactive terminal queries at 1,000;
  destination concurrency must never multiply those limits (`docs/adr/0018`).
  An ordinary destination action failure stops new dispatch, drains every job already submitted in
  its wave, orders the primary and suppressed failures by the plan, and starts no cleanup.
  A JVM-fatal failure aborts the current worker action immediately; the coordinator interrupts its
  peers, drains them for at most 30 seconds and then propagates the fatal failure so an unbounded
  peer cannot hide it from Flink.
  Cleanup interruption propagates — after the bounded worker drain when cleanup is concurrent;
  staged objects remain, although temporary-table cleanup may already be partial.
  The polling attempt cap stays
  `Integer.MAX_VALUE` — do not expose it.
  **`awaitJob` re-fetches
  through `BigQuery#getJob`, never `Job#reload()`**: the convenience throws `BigQueryException`
  on a job carrying an error, which routed the ordinary failure past the `IOException` the SPI
  promises (#337; `docs/adr/0018`). **All three of the runner's `jobs.get` calls go through its
  `getJob(JobId, String)` helper** for the other half of that contract — a failed lookup must not
  leave the SPI as the client's unchecked type either — and the conflict lookup keeps the 409 as
  a suppressed exception. `BigQueryLoadJobRunner`'s unit tests drive it through a scripted
  `StubBigQuery`, with `Job` values minted by `TestJobs` (`docs/adr/0067`).
- **The job project travels in the committable** (`docs/adr/0206`): every FILE_LOADS job id, at
  creation and at every look-up, names the project the committable recorded, or the configured
  `parentProject` when it recorded none, and is left to the client's project only when neither
  exists. Never decide it from configuration alone at commit time: every restore re-commits the
  last checkpoint's committables, and a look-up in another project resubmits loads whose staged
  files a successful commit already deleted. The committer's batch check covers the project beside
  the checkpoint id and Flink job id. Unset `parentProject` keeps the project the client library
  resolves, the key file's or else the environment's default (CDC statements: the destination's),
  and records none, so a change is safe only from state written after the option was set. Do not move the default to
  each destination's project, and do not reject the option where no job is created (both declined
  by the owner).
- **The staging format is a real constraint**: Parquet cannot reach a `JSON` column, and "what
  the load job accepts" is answered only by a load job (`docs/adr/0019`). `DATETIME` stages as
  `local-timestamp-micros`; the literal parser keeps `ResolverStyle.STRICT`, which is
  load-bearing (`docs/adr/0020`). A new supported type owes a column in
  `everySupportedColumnTypeSurvivesTheLoad`.
- Every load reconciles against the live table via `ensureFinalTable`; the native
  `ALLOW_FIELD_*` options are kept deliberately, and the once-per-destination union warn is
  load-bearing (`docs/adr/0021`).
  Only that reconciliation creates the destination: a direct load is `CREATE_NEVER` whatever the
  sink's disposition, because a load creates a dropped table from its own configuration, without the
  creation options (#2181). Do not map the sink's disposition back onto it. Its recovery rests on
  `BigQueryLoadJobRunner.create` failing the attempt when its own `jobs.insert` returns the job
  already failed: probing past it, as past a previous attempt's failed job, spent every retry id in
  one attempt (measured) and stranded the retried commit (`docs/adr/0018`). The retry-id walk has
  no cap (the load runner and the query source's reuse walk alike), so that failure is also what
  keeps a refused submission from repeating within an attempt; do not reintroduce a cap.
- **Temporary tables take the destination's live layout** (`docs/adr/0183`): when a copy writes a
  column- or range-partitioned or clustered destination, leaf loads carry its partitioning and
  clustering from the reconciliation read, never from `TableCreateOptions`, and never its partition
  expiration or `requirePartitionFilter`; a time-partitioned leaf gets the explicit 10,000-year
  expiration so it cannot inherit a dataset default. Ingestion-time-only destinations and
  `WRITE_TRUNCATE_DATA` keep unlaid tables under unchanged names; the jobs filling them take the
  schema and incarnation stamps below, and their final copy or terminal query id is unchanged.
  Laid-out temporary names and the jobs filling them take the layout hash; the final copy takes the
  fixed `-laidout` marker, never the hash, or a clustering change between attempts repeats a
  succeeded copy. Each final copy names the other
  plan's id as `CopyJobSpec.getEquivalentJobId()`, and the runner re-attaches to a non-failed job
  under it; do not drop it, or adding or removing a destination's only clustering re-appends rows.
  Do not reintroduce deleting a table by comparing layouts (ADR-0183 declines it).
  Every temporary table, laid out or not and under `WRITE_TRUNCATE_DATA` too, is created first by
  `TableAdmin.prepareTemporaryTable` with a `tempTableExpiration` table expiration (a load cannot
  set one, and a partitioned table skips the dataset default table expiration when a default
  partition expiration is set), extended on every attempt; an unlaid one takes `TableLayout.NONE`
  and keeps its name. The jobs filling a temporary table carry a salt of the reconciled schema
  (`-s<hash>`, so a partial expiry plus a schema change refills every table instead of refusing
  the copy on every restart) and its creation time (`-t<millis>`).
  Never drop the incarnation stamp: a retry after a table expired would re-attach to the job that
  filled its predecessor and copy the empty table its preparation created, laid out or not, losing
  rows silently (#2290). Those loads and copies are `CREATE_NEVER`. A destination whose final
  copy succeeded under either id (`LoadJobRunner.copySucceeded`), or under `WRITE_TRUNCATE_DATA`
  whose terminal query did (`LoadJobRunner.querySucceeded`), skips preparation and loads; both
  count DONE without an error only, never a failed job, and are asked before the layout guard.
  Without that probe every restore after a successful commit recreates the deleted tables and loads
  deleted staged files, failing on every restart. Both probes wait for a final job an
  earlier attempt left pending or running before answering; never answer "not succeeded" for it,
  or the preparation can recreate an expired source empty under a copy that then succeeds without
  its rows. The same holds for intermediate and aggregate copies, whose ids name only the table
  they fill: preparation runs over the copy-filled tables from the top down, asks about each
  one's filling copy under the incarnation it now has (`TempTables.copySucceeded`, which waits),
  and prepares the leaves last. Keep that order. When such a copy succeeded, the tables it read
  and everything below them are only extended where they survive (`TempTables.extend`, so they live
  as long as the table above) and never created, loaded or copied; do not refill or recreate them,
  or a commit whose aggregate copy succeeded fails on every restart once its leaves expired and a
  lifecycle rule removed their staged files. The final copy and terminal query ids never take the
  stamps.
- **Temporary-table identity derives from the staged files, and the committable records the
  temporary dataset its run resolved** (`docs/adr/0018`, revision for #2289). A leaf's name hashes
  its partition's sorted URIs and its load id hashes that table; every other temporary name, copy
  id and terminal query id hashes the tables it reads, so do not give one material that bypasses
  them. The Flink job id and checkpoint id repeat across runs (HA application mode,
  older-checkpoint restores, two sinks into one table), so a name built from them alone lets a
  commit re-attach to another's copy and drop its rows silently. The planner names a destination's
  temporary tables in the recorded dataset, never from `tempDataset` at commit time: every
  temporary name and copy id hashes table paths, so a restore under another dataset would miss a
  copy its attempt completed and copy the rows again. A committable without a recorded dataset
  (`isStagedByOlderVersion`: serializer v2-v4, or v5 written back from them) keeps the 1.4.0
  names and final copy and query ids, which must stay byte-identical (the older-version batch and
  streaming pins in `LoadJobOrchestratorTempTableLayoutTest`), because planning it under new names
  stalls the restore of a commit whose files are already deleted. Its loads and intermediate copies
  take the incarnation stamp as every other commit's do (owner decision on #2290): a completed
  commit is skipped at its final copy or query, and an incomplete one refills its tables once. Keep "no dataset" impossible for anything
  the writer stages: the dataset goes to each file as it opens, the public constructors require
  one, and `FileLoadsCommittable.stagedByOlderVersion` is package-private for the serializer
  (tests reach it through `OlderVersionCommittables`); do not widen it. The committer
  compares the record's presence across a batch, never its value. Do not reintroduce a
  naming-scheme enum or derive the marker from the serializer version (ADR-0018 records both
  declined), and retire the older names only by the record's absence.
- **The load-job byte budget travels in the committable** (`docs/adr/0018`, revision for #2429).
  `maxLoadJobBytes` (1 GiB through 11 TiB, default 11 TiB) splits a destination's commit into
  concurrent temporary-table loads and one final copy or query; the writer stamps it on every finished file and
  `CommitPlanner` partitions with the recorded value, never the configured one, because the
  partitions decide every temporary name and job id that a restored commit must find again. The
  committer refuses a batch mixing budgets. Serializer v6 writes it; v2-v5 read as
  `FileLoadsCommittableSerializer.UNRECORDED_MAX_LOAD_JOB_BYTES`, the fixed 11 TiB every release
  before #2429 partitioned at. Never change that value or derive it from the default or the
  accepted maximum, which may move: another value can re-plan a restored commit under other
  temporary names and job ids, which would miss its earlier attempt's jobs.
  Do not derive the budget or its default from a reservation's size, and do not describe a
  reservation as faster than an uncontended shared pool (`docs/adr/0018`, revision for #2439):
  up to 500 slots no reservation reached the shared pool's median commit times, one load job gained
  little above 200 slots (84 s to 78 s at 500), and no split was consistently best below 400 slots.
- **Staged files are deleted by the committer-lifetime `StagedFileDeleter`, only from the point
  the Decision fixes** (`docs/adr/0018`, revision for #2442): after every job of the commit
  succeeded and temporary-table cleanup returned normally. Do not hand files over earlier, in
  either mode, or a restored commit can need a deleted file. `maxConcurrentStagingDeleteBatches`
  (default 8, 1-64) sets the batch requests in flight; one request of 100 files took 3-8 s however many
  were in flight (measured; serial deletion inside a request is the inference), so throughput
  follows requests in flight, not batch size, which is why the split
  rounds the batch count up to a multiple of the setting with a 10-file floor. The deleter owns its
  threads: do not run deletions on the destination pool, whose workers own BigQuery clients the
  next commit's loads need. `backgroundStagingDeleteEnabled` (default false, as ADR-0195's uploader
  first was) keeps at most one commit's deletion outstanding, awaited by the next commit after its
  jobs, and `close()` waits 30 s, then abandons and counts the rest. `StagingStorage.deleteObjects`
  is called concurrently and reports counts; the deleter logs the commit's outcome once.
  Each batch is a `FutureTask` that counts itself before completing, so a JVM-fatal error stays in
  its future and a committer thread rethrows it (the synchronous waiter, or the next commit after a
  background deletion); do not let it reach a pool thread's fatal-exit handler, and do not replace
  the futures with hand-built latches and flags (three review passes found ordering holes in that
  shape).
  `GcsStagingStorage.storage()` is synchronized for that reason. A never-delete mode was declined.
- **Staging files default to zstandard level 3, and the reason is CPU — never size.** Measured
  with this writer: deflate 11,436 ms against zstandard 3,182 ms for 2M rows, and 1.8% *more*
  bytes, so a size win must not be reintroduced from #283's 1,000-row probe (17% is a small-file
  artifact). `avroCompression(ZSTD | NONE)` and the shared `zstdLevel` make the trade-off
  configurable (`docs/adr/0196`); level 1 measured no faster than 3, so the CPU-saving points are
  the negative levels and `NONE`. Do not add snappy or deflate without engaging ADR-0196: zstandard
  matched or beat each on CPU and bytes, and snappy needs native libraries in the uber-jar.
  `CodecFactory.zstandardCodec()` has no no-arg overload. The
  library is `com.github.luben:zstd-jni`, which Avro declares `optional` — hence the explicit
  runtime-scope declaration. **Do not relocate it in the uber-jar**: its JNI symbols name the
  package, so a relocated class cannot call its native methods (`docs/adr/0035`). A packaging IT
  compresses with the jar's own Avro and zstd-jni.
- **Jackson is managed by the root `jackson-bom` import, paired with `avro-parent`'s pin like
  zstd-jni** (`docs/adr/0150`): the five artifacts the bundle ships and the set the Avro tests run
  on come from it, never from a version in this pom.
- **Parquet staging is opt-in and its dependencies are `provided`** (`docs/adr/0072`). Avro is the
  default and stays it: below **256 MiB of load input** Parquet was 2.2-3.5x slower than Avro for the row shape
  ADR-0072 measured — the regime every streaming checkpoint sits in — and 1.3-2.8x across the
  row shapes #1313 and #1704 measured, with little gain above it for the one shape measured there; compressed Parquet cannot be written without a
  Hadoop runtime ("No Hadoop" was measured false; only `UNCOMPRESSED` escapes, at 1.21x Avro's bytes). The `JSON`
  fallback is automatic and a correctness override, not a preference. Parquet's row-group size
  comes from `maxStagingFileBytes` and **must**: at Parquet's own 128 MiB default nothing reaches
  the stream until close and the roll never fires. A Parquet file rolls at the row-group boundary
  it expects to be nearest the threshold, assuming the next group matches the last, not on the byte
  count, which one near-full group rarely reaches (#1704).
  Both formats are written from the same Avro
  schema, so `TableSchemaToAvroConverter`'s rejections — including flexible column names — apply to
  Parquet unchanged.
- **The staging format travels in the committable, and load jobs group on it.** A committable
  restored from state must load as the format its file was written in, which configuration read at
  commit time cannot tell you — so `CommitPlanner` keys on `(destination, format)` and the
  transitional commit after a format change can contain two groups.
  `WRITE_APPEND` and `WRITE_EMPTY` retain separate direct loads when both groups fit.
  `WRITE_TRUNCATE` and `WRITE_TRUNCATE_DATA` must combine the groups through temporary tables and
  one final replacement action, so one direct truncate cannot erase the other format's rows.
  Job ids need no format segment: they hash the source URI list, which already differs.
  The serializer is v3 and **migrates v2** (the layout `main` has produced since #69, whose
  committables are all Avro by construction) where it still rejects v1.
  `enableListInference` on every Parquet load is not style: without it a `REPEATED` column loads as
  an empty array and the job reports success.
- **The staging roll threshold is a measured band, and smaller is not better**: the curve is a
  basin with a floor near 8 MiB, so any change to `maxStagingFileBytes` needs a floor as well as a
  ceiling, and the 10,000-URI cap is what the value trades *against* rather than what it is derived
  from (`docs/adr/0070`). The writer keeps no copy of the value and no test-only constructor takes
  it — it reads the option, so a test configures it the way a user would. Load-time numbers quoted
  anywhere carry their date and sample size; a superseding measurement edits them in place.
- **The FILE_LOADS writer's expensive destination state is active-only and hard-bounded**
  (#1128).
  `maxOpenDestinations` is per writer subtask and finishes the least recently used file before a
  new one opens; `destinationIdleTimeout` finishes inactive files on processing-time callbacks;
  every checkpoint finishes and clears the remainder.
  Checkpoint and end-of-input finalization is serial by default and may be bounded from 1 through 8
  with `maxConcurrentCheckpointFinalizations`; it drains every submitted close before returning on
  success, ordinary failure, or interruption, and reports results and ordinary failures in input
  order on the task thread.
  A JVM-fatal worker failure wakes the task thread, cancels its peers, and remains primary; a fatal
  submission or task-thread failure abandons the batch the same way, and once it is published a
  worker aborts rather than closes any file it starts afterwards (#1532).
  `StagedFileWriter.abort()` discards: it closes nothing, so it does no I/O, cannot fail and
  creates no object. Do not make it close the format writer or the staging stream; that encodes,
  uploads and finalizes a file no load references, on the fatal path and on every writer close.
  Not closing is safe only on the HTTP storage transport (the channel holds no connection between
  chunks), with codecs that hold no resource between blocks or pages (Avro zstandard, Parquet
  ZSTD and UNCOMPRESSED), and with Parquet's default heap allocator. Before switching
  `GcsStagingStorage` to gRPC, adding a codec or giving the Parquet builder an allocator, check
  what an unclosed writer or channel holds and revisit `abort()`; `deleteObjects` also calls
  `Storage.batch()`, which the gRPC client rejects as HTTP-only.
  Finalization does not parallelize appends, size rolls, capacity evictions, or idle closes
  (`docs/adr/0146`).
  `backgroundStagingUploadEnabled` (default true since #2034, ADR-0195) is the separate switch for those, sized by
  `maxInFlightUploadOperations` (default 2, rejected with the uploader off): one upload
  thread per writer runs upload operations (a full chunk, or a rolled, evicted or idle file's close
  with its last chunk) in submission order, bounded by permits per writer and deliberately uncapped
  (the name follows ADR-0137's connector-owned `inFlight` ledger); committables are released only after the uploader finalizes,
  uploader finalizations count towards `maxPendingFiles`, `prepareCommit()` drains the uploader and
  detaches the open files before the ADR-0146 finalization, and `close()` stops it without waiting
  (`docs/adr/0195`). A full chunk must reach the client uncopied, which is why
  `stagingUploadChunkBytes` must be a multiple of 256 KiB (the client aligns its buffer to that);
  do not let the uploader submit partial or misaligned chunks except as a file's last. The writer warns
  once at start when (open destinations + uploader operations) x chunk exceeds a quarter of the max
  heap; it never fails on that.
  `maxPendingFiles` separately bounds the finished and open file metadata retained until the next
  commit; reaching it fails before another file opens, and `pendingFiles` reports the current
  count.
  Do not remove this bound when changing eviction: active-file churn otherwise grows the
  committable list without limit between commits.
  Conversion succeeds before a new destination can evict a healthy one, and object names use one
  writer-global monotonic sequence because per-destination sequences cannot survive eviction.
  `maxSerializedRowBytes` applies to the row's encoded size before Avro conversion, computed
  without encoding a row the serializer handed over as a message; larger rows follow the failure
  policy without creating state, and only they are encoded, for their `FailedRow`.
  The documented Avro sizing baseline starts with one `stagingUploadChunkBytes` GCS chunk (4 MiB by
  default) per active destination, but
  Parquet also budgets one `maxStagingFileBytes` row group per active destination.
- **Staging uploads open under `BlobWriteOption.doesNotExist()`** (#2542): the Cloud Storage
  client retries the request that opens a resumable upload only under a generation precondition,
  while it retries chunks and finalization in any case. Keep the precondition. Do not replace it
  with a connector-level retry loop, which would nest a second retry budget around the client's,
  or with the uniform retry strategy, which would also retry deletes that carry no generation.
- **The staging client's retry settings are the five `stagingRetry*` options** (#2544), pinned at
  google-cloud-core's `ServiceOptions.getDefaultRetrySettings()` values; `FileLoadsOptionsTest`
  fails when a BOM bump moves the library's, and the pinned values then need a decision.
  `GcsStagingStorage.retrySettings(FileLoadsOptions)` starts from the library's settings, so the
  RPC timeouts stay the library's. They govern uploads only; the budget knob is
  `stagingRetryTotalTimeout`, gax's word (ADR-0137), not the Storage Write `maxRetryDuration`.
- **Deletions retry in `GcsStagingStorage.deleteObjects` on the committer's own budget** (#2543,
  `docs/adr/0018`): `stagingDelete{InitialBackoff,MaxBackoff,MaxAttempts}`, mapped by
  `FileLoadsOptions.toStagingDeleteSchedule()` and handed by `StagedFileDeleter` to every
  `StagingStorage.deleteObjects(List, RetrySchedule)` call, because `RetrySchedule` is not
  serializable and the storage crosses the job graph. The client retries neither a batch's
  requests nor a delete without a generation, so the objects whose deletion failed with an error
  the client's default `StorageRetryStrategy` idempotent handler retries
  (`GcsStagingStorage.isTransient`), or that a batch request failing as a whole left unanswered,
  are re-sent, one pass per attempt. Classify with that handler, not with `isRetryable()`, which
  misses a reset TLS connection. Do not drive these retries with the client's `RetrySettings`
  through gax, the change's first form: its full jitter breaks ADR-0039 and SDK-named knobs on a
  connector-owned loop break ADR-0028. Do not make the gated streaming IT tolerate leftovers the
  sink counted: a sink whose every deletion fails would pass it.

## Exactly-once (`docs/adr/0022`)

- One buffered stream per (subtask, active destination), reused across checkpoints, tracked in
  writer state; **streams are never finalized anywhere**; commit = synchronous `FlushRows`,
  `ALREADY_EXISTS` = success. Restore resolves duplicate state per destination, never across
  destinations. Clean destinations use `BufferedStreamOptions.destinationIdleTimeout` with the
  same end-of-successful-flush, non-end-of-input eviction boundary as the default-stream writer.
  Exactly-once ITs run against real GCP (the emulator keeps no flush cursor).

## Tuning (`docs/adr/0028`, `0029`)

- Connector budgets are `recovery*`, SDK knobs bare `retry*`/`maxRetryDuration` — revised on
  user feedback. Spanner adopted that vocabulary in
  [#1053](https://github.com/flink-gcp/flink-connector-gcp/issues/1053); the remaining Cloud Tasks
  `retry*` exception is being retired by
  [#1051](https://github.com/flink-gcp/flink-connector-gcp/issues/1051), and ADR-0028's original
  exception is superseded by `docs/adr/0137`.
  `maxInflightRequests` defaults to 100 (multiplexing guidance); the pool guard warns, never
  throws. The schema-wait schedule is deliberately not exposed.
- Eviction sweeps at the end of a successful `flush(boolean)`, skipped on `endOfInput` —
  placement is the design. `flushInterval` is a mitigation only; the guarantee still requires
  checkpointing.
- **Three production endpoints, one per host** (`docs/adr/0213` § BigQuery): `endpoint` (Storage
  API), `rest-endpoint` (REST, including the FILE_LOADS job client) and
  `sink.file-loads.staging-endpoint` (Cloud Storage). Each source or sink path requires every host
  it reaches, refuses a half-moved configuration, and refuses any production endpoint beside an
  emulator one; never derive one host from another. A new client site takes its API's
  `ClientEndpoint` (Cloud Storage: a nullable `ServiceEndpoint`, since FILE_LOADS has no emulator). The pooled default-stream writer takes the endpoint on its builder and keeps the
  pool, which `StreamWriterPoolKeyTest` pins to an endpoint-keyed pool (bigquerystorage 3.40.0);
  do not switch it to a non-pooled path. With a staging endpoint, `GcsStagingStorage` deletes one
  object per request, because regional endpoints refuse JSON batches (measured); do not add a
  batch-then-fall-back path.
- **Two emulator endpoints, one per transport**; `FILE_LOADS` rejects both; the goccy deviations
  live in exactly one place (`StreamWriterRowAppenderFactory`) and retire piecewise as releases
  carry their upstream fixes — per-deviation status and the canary trigger
  (`BigQueryEmulatorMissingTableDeviationITCase`) are in `docs/adr/0029`.
- **Every gRPC client holds a `GrpcEventLoops` lease** (`docs/adr/0208`): the emulator
  default-stream appender, `WriteClientBufferedStreamService`, `ReadClientSessionCreator` and
  `ReadClientRowStreamOpener` open a `LeasedClient`; the pooled default-stream appender holds a bare
  lease. `BigQueryDefaultStreamSink.createWriter` pins the group to the job's class loader
  (`GrpcEventLoops.pinTo`, #2268), because the SDK's static pool can carry a job's own writers on
  connections built from the connector's settings; do not add `pinTo` calls elsewhere without a
  client that outlives its last lease (`docs/adr/0208`). The emulator arms of `BigQueryReadClients`
  and `BigQueryWriteClients` open a caller-owned channel through `EmulatorChannels.openLeasedClient`,
  never an instantiating provider pointed at the emulator (`dns:///` and client-certificate
  failures, #2267); a `StreamWriter` built on such a client shares its channel,
  so close appenders before the client.
  **`ReadClientSessionCreator` opens a client per `create` and closes it when the call
  returns**, through base's `PerCallClientRunner` (#2312; JobManager: at the end of a job Flink
  does not wait for the enumerator's close before releasing the class loader); do not
  bring back a client held until `close()`. `BigQueryFullCacheInputFormat` runs `open()`, each
  `fetch()` and `close()` inside `GrpcEventLoops.interruptibleReleases()` (#2269); keep any new
  call that can release a lease there inside it too, and do not open the scope on a writer,
  committer, reader or enumerator path (`docs/adr/0208`). The pooled path sets `productionChannelProvider`, which restates the SDK's own
  pooled-writer transport settings; `StreamWriterRowAppenderFactoryTest` compares it with the SDK's
  through `TestStreamWriterSettings` (in the SDK's package, the `docs/adr/0067` reach), so a bump
  that changes them fails there. A new client site takes a lease too;
  `BigQueryWriteEventLoopITCase`/`BigQueryReadEventLoopITCase` observe the group's threads per
  client.

## Table API / SQL (`docs/adr/0031`–`0033`, `0035`; shared rules `docs/adr/0014`, `docs/adr/0139`)

- A single option value a DataStream builder rejects is renamed to its option key through the
  shared `base.table.OptionSetters` (`docs/adr/0133`); a new mapper line goes through it, and
  cross-field checks keep the restate-in-DDL-keys judgment (`docs/adr/0007`).
- No option carries a Flink default and no description restates one — a declared default, a
  derived one, or the value absence selects (`docs/adr/0139`). `BigQueryConnectorOptionsTest`
  holds both halves; `reference/bigquery.md` carries a default with its derivation, the
  FILE_LOADS location derivation included. A guard failure edits the description, not the test.
- The factory serves both directions.
  A sink and direct table source require `project`, `dataset`, and `table`; `scan.query` requires
  either `project` or `scan.parent-project` and is mutually exclusive with
  `scan.materialize-views`.
  `scan.parent-project` separates the Storage Read/query billing project from the table-owning
  `project`; absent, it defaults to `project`.
  The bounded source maps every DDL option onto `BigQuerySource.builder()` and converts Storage
  Read Avro values to `RowData` by physical field name (`docs/adr/0100`).
- The table source pushes down projection through `selectedFields(...)`, including the
  first physical column as a carrier for a zero-column planner projection.
  Nested paths become dotted selected fields (#1840); `NestedFieldPaths` owns the rules the
  projection, the converter and the filter translator share: stop at a `ROW` declaring only
  `RANGE` fields (`start`/`end`, either alone) or only fields of the measured `INTERVAL` record, drop a path below a selected one, and
  do not advertise nested projection when a `NOT NULL` field sits below a nullable `ROW`, which
  Flink before 2.4 types wrongly (FLINK-41766; #2050 tracks removing the rule).
  Before 2.5, Flink pushes nested paths only for a query without `WHERE`, because every predicate
  stays residual; 2.5 pushes them through the filter too (FLINK-39804). A plan test pins both. A view's generated `SELECT`
  folds a path to its top-level column (ADR-0100).
  Its filter pushdown is a conservative Storage Read prefilter: literal comparisons for integer,
  date, decimal, float, double, `BYTES` / `VARBINARY`, `BINARY(n)`, `TIME(0..3)`, `TIMESTAMP(0..6)`, and `TIMESTAMP_LTZ(0..6)` columns; boolean equality and
  inequality; BigQuery `STRING` equality; and null checks on those supported column types.
  Decimal and Flink `FLOAT` comparisons use weaker necessary bounds to cover source-side scale
  rounding and `FLOAT64`-to-`FLOAT` narrowing, respectively.
  Temporal comparisons cover the full source truncation bucket at the declared precision;
  unaligned or out-of-range literals remain residual (ADR-0100).
  Binary literals preserve raw bytes through hexadecimal escapes; ordered binary comparisons
  follow Flink's unsigned lexicographic order, held against Storage Read by the gated filter suite.
  `BINARY(n)` preserves source bytes at their actual length; direct comparisons use resolved
  literal bytes without padding/truncation. Remaining casts stay residual, including the implicit
  `VARBINARY` cast on SQL equality/inequality with different fixed lengths. Folded literal casts
  use their resulting bytes. Null predicates are independent of length (ADR-0100).
  String inequality and ordered comparisons are not translated.
  BigQuery `JSON` and `GEOGRAPHY` string equality is unsupported.
  Planning a hand-written table does not fetch the BigQuery schema, and a catalog table resolves
  `JSON` and `GEOGRAPHY` as plain `STRING`, so a Flink `STRING` column cannot detect those
  unsupported physical types before the Storage Read session is created.
  Collated `STRING` equality may admit extra rows, which the Flink residual removes.
  A `NestedFieldReferenceExpression` follows the scalar matrix as a quoted path
  (`` `r`.`a` ``) unless it passes a `RANGE`-shaped `ROW` or a `NOT NULL` field follows a nullable
  one. `CHAR`, other complex types, casts,
  functions, and field-to-field comparisons remain residual.
  A generated restriction is admitted only while the explicit-plus-generated UTF-8 text remains
  within Storage Read's 1 MB limit; a predicate that would cross the limit remains residual without
  discarding other generated restrictions that fit.
  Visit `AND` children in their original order, skipping unsupported or oversized children and
  trying later children with the remaining budget. `OR` requires every branch, permits partial
  `AND` branches, and releases all tentative budget if it fails; do not rebalance earlier branches.
  Keep every original filter as a Flink residual. Select measured fragments before rendering large
  literals, escaped identifiers, or compound text into one final buffer (ADR-0100). The buffer
  bound is not a heap limit on input expressions, traversal metadata, or scalar conversion.
  Keep both Boolean selection and compound-fragment rendering iterative; bounding generated bytes
  does not bound recursive stack consumption. Preserve original grouping and visit order rather
  than flattening or rebalancing expressions. Flink has separate measured failures on deep inputs
  (ADR-0100).
  `scan.row-restriction` is the raw BigQuery expression surface and is combined with generated SQL
  filters using separately parenthesized `AND` operands.
  A query source never rewrites its query; the restriction applies to its materialized result read.
- Storage Read `RANGE<DATE>`, `RANGE<DATETIME>` and `RANGE<TIMESTAMP>` are source-only rows whose
  nullable `start` and `end` fields use `DATE`, `TIMESTAMP` and `TIMESTAMP_LTZ`, respectively
  (#566; `docs/adr/0100`).
  A sink derives an ordinary `STRUCT` from the same row declaration and never infers a range from
  its field names.
- BigQuery `INTERVAL` remains rejected in both directions (#566; `docs/adr/0100`).
  Measured 2026-08-13, Storage Read returned the undocumented record
  `google.sqlType.INTERVAL(months int, days int, microseconds long)` and one value populated all
  three components.
  Flink splits intervals into year-month and day-time values, and its day-time internal value is
  milliseconds, so neither mapping is lossless; reject the raw-record `ROW` escape hatch too.
- No `format` option — the DDL schema is the schema (`docs/adr/0031`). Flink 1.20 resolves
  SQL `TIME(p)` to `TIME(0)`, while 2.3 and newer retain precision through `TIME(3)`; a programmatically
  constructed catalog type can retain milliseconds through `TIME(3)` on every supported version.
  `TIMESTAMP` → `DATETIME`, `TIMESTAMP_LTZ` → `TIMESTAMP` — both measured. `PARTITIONED BY` is
  rejected, not ignored.
- The buffered/FILE_LOADS mappers build unconditionally, the factory decides by write method —
  not a missing symmetry (`docs/adr/0032`). A rejection restating a builder rule fires on the
  same condition, pinned by a success-side test (the #289 lesson).
- **The factory reads the *session* configuration in exactly one place** — the two FILE_LOADS
  streaming rules, gated on `execution.runtime-mode` (#332; `docs/adr/0032`, which carries why
  that is safe and what was measured to establish it). Consequently the sink's pair is reached
  from SQL only by a value changed after the plan is built, and
  `BigQueryFileLoadsSinkTopologyTest` is their ordinary coverage.
- **`FactoryMocks` builds over an empty `Configuration`, so every `FactoryMocks` test is
  implicitly streaming.** A factory test therefore cannot round-trip a non-append
  `write-disposition`, and anything needing a checkpoint interval belongs in
  `BigQueryTableWriteMethodsPlanTest` against a real `TableEnvironment`.
- Table CDC consumes an upsert changelog only under the default stream and keeps writable sequence
  metadata after the physical row, outside schema derivation (`docs/adr/0111`).
  Preserve key-only delete serialization, reject `UPDATE_BEFORE`, and add Debezium ordering one
  connector profile at a time without a timestamp-only fallback.
- **CDC auto-creation is a recoverable Tables API plus verified-DDL protocol** (`docs/adr/0112`).
  Create schema and primary key through `tables.insert`; when maximum staleness is configured,
  use the pending/complete ownership label, verify through `INFORMATION_SCHEMA.TABLE_OPTIONS`, and
  never treat REST `Table.maxStaleness` as an oracle.
  `tables.insert`, `tables.patch`, and `tables.update` all silently dropped the field in the
  2026-08-14 measurement.
  Preserve restart completion, parallel idempotence, dynamic-destination re-entry, and the rule
  that an unlabeled existing table is verified but never modified.
  A default-stream table found missing is created through `BigQueryDefaultStreamWriter.createTable`
  (or `ensureCdcTable` directly, when a CDC destination's stream opens), the schema
  reconciliation's included: `StorageWriteSchemaReconciler` takes the writer's creation path as a
  callback rather than calling `TableAdmin.create`, which once re-created a dropped CDC table
  without its primary key or label (#2180). Do not give it a creation call of its own again.
- `sink.table-create.*` checks shape, never the clusterable scalar type list; the
  field-without-granularity rejection has no builder backstop and is load-bearing, and the
  `create-never` rejection has none either, since `build()` accepts creation options under
  `CREATE_NEVER` (`docs/adr/0033`).
- `requirePartitionFilter(true)` without time partitioning is rejected by `build()` because
  BigQuery drops it silently on an unpartitioned table (measured; ADR-0033's 2026-11-16
  revision). `buildTableInfo` sets it on the table, never on `TimePartitioning`, whose field the
  REST API deprecates; temporary tables never take it (`docs/adr/0183`).
- A CDC sink never creates a table with `requirePartitionFilter` (`docs/adr/0205`): a CDC table's
  query-time merge of unapplied upserts prunes no partitions, so BigQuery refuses even filtered
  queries. The mapper, `BigQuerySinkBuilder.build()` (fixed options, under `CREATE_IF_NEEDED`)
  and `CdcTableProvisioner` (provider options, before `tables.insert`) each refuse it; do not relax
  it for `max_staleness` without re-measuring, and `BigQueryRequirePartitionFilterRealGcpITCase`
  pins the refusal.
- The Storage Read API enforces `requirePartitionFilter` on a read session, so the source reads such
  a table only through a row restriction on the partitioning column: a pushed-down `WHERE` or
  `scan.row-restriction` in SQL, `rowRestriction(...)` in the DataStream API, and only the options
  for `_PARTITIONTIME`/`_PARTITIONDATE` (the latter exists only under daily partitioning). The
  refusal is the service's, in the enumerator's planning call when the job starts, and names the
  columns; do not add a client-side check for it (ADR-0033,
  "Revision: reading such a table, and ingestion-time partitioning"). Ingestion-time partitioning
  with the requirement is accepted: measured to keep it under every write method. Recent Storage
  Write API rows there have a NULL `_PARTITIONTIME`, so a pseudocolumn restriction without
  `OR _PARTITIONTIME IS NULL` drops them silently (measured).
- The uber-jar inherits `docs/adr/0015`; its own record — the slf4j exclusion, the two named
  commons relocations, the relocated Avro trade-off, the Arrow/netty weight it accepts — is
  `docs/adr/0035`. **Read both before changing this module's pom.** The shared half of that pom
  (shade `artifactSet`/`filters`/`transformers`, the dependency-recording executions, the licence
  execution) is in the **root pom's `pluginManagement`**, including the `META-INF` exclusions and
  the JDK-interface SPI filters that were found here; this module's pom carries its
  `<relocations>`, its surefire override and its dependencies. A change to the
  shared block is verified by a zero-delta comparison of both uber-jars' entry names and CRCs.

## Lookup (`docs/adr/0209`)

- The table source serves a lookup join only under `lookup.cache = FULL`; refuse `NONE`, `PARTIAL`,
  `scan.query`, `scan.materialize-views = true` and `scan.snapshot-time` in `getLookupRuntimeProvider`,
  never in the factory, because the same DDL may be scanned. Do not add a per-row lookup function.
- Build the load through `BigQueryDynamicSource#sourceBuilder(..., true)`, the scan's own builder,
  so projection, filters, `scan.row-restriction`, parent project, fetch bounds and retries cannot
  drift. The load differs only in carrying no snapshot time and asking for `maxStreamCount = 1`.
- `BigQueryFullCacheInputFormat` returns one split and creates its read session in `open`, on the
  copy Flink deserializes; never open a client in `createInputSplits`, which runs on a copy nobody
  closes. More splits would expose Flink's shared-serializer `MAP` race (#2217).
- Close the session creator as soon as the session exists, the split reader before its opener, and
  report a release failure as an `IOException` so Flink keeps a completely read load.
- The BigQuery emulator cannot read a `NULL` in a nullable column or any `DATETIME` value; keep
  `BigQueryTableFullCacheITCase` data free of both and hold those keys at planning.

## Catalog (`docs/adr/0168`, `docs/adr/0169`)

- The catalog is read-only and extends base's `AbstractReadOnlyCatalog`, which holds the lifecycle,
  the lazily opened client, every refused mutation and the answers given without a request, all
  `final`. `BigQueryCatalog` keeps only listing, resolution and the dataset-id grammar; a change to
  the shared answers belongs in base, where every connector catalog gets it.
- `BigQueryCatalogFactory` makes no request and loads no credentials; the REST client is built on
  the first metadata call through `BigQueryTableAdmin.restClient`, the one spelling of the
  emulator/key-file/ADC branches. The docs harness plans `CREATE CATALOG` offline and depends on
  this.
- `getTable` emits the connector identity options plus the catalog's carried options under the
  connector's keys; tuning stays per statement. Never add a catalog-level default for a scan or sink
  tuning option: an `OPTIONS` hint is how a statement tunes a catalog table. The carried set is the
  key file, the emulator endpoints, `scan.parent-project` and `sink.parent-project`; a new carried
  option needs ADR-0169 § Carried options' argument recorded there, and the factory checks it with
  the table layer's noun so a rejection reads the same at `CREATE CATALOG` and at planning.
- The type mapping is `BigQuerySchemaToFlinkConverter`, the inverse of the connector page's table;
  the page's "Read back through the catalog as" column and `BigQueryCatalogITCase`'s round trip
  move with it. A type the connector cannot carry fails `getTable` naming the column path; never
  drop a column.
- Primary-key columns are forced `NOT NULL` (Flink rejects a nullable key column, and the sink's own
  CDC tables have `NULLABLE` keys). Views resolve as tables carrying `scan.materialize-views`;
  `listViews` stays empty. Statistics stay `UNKNOWN` until ADR-0169's reopen condition holds.
- Catalog option keys are `BigQueryCatalogOptions`, spelled as their `BigQueryConnectorOptions`
  counterparts; their `Option` table is the page's `Catalog` section, scoped by `heading` in
  `option-docs.toml`. The factory reuses `BigQueryDynamicTableFactory.checkCredentials`,
  `checkEndpointsAreExclusive` and `validateEndpoints` rather than restating them, and refuses
  either emulator endpoint without the other and either production endpoint (`endpoint`,
  `rest-endpoint`) without the other. The staging endpoint is not carried (`docs/adr/0169`).
- The emulator's Storage Read serves a view directly, so a view test proves materialization only by
  the query job's result table in a named `scan.query-result-dataset`, never by its rows.

## Source (`docs/adr/0079`, `0083`, `0084`)

- A configured service-account key remains a path in the job graph.
  The JobManager loads it for the read-session client and for query or view materialization; each
  TaskManager loads it for its stream-reading client.
  Every source mode receives that path; the deployment must mount the same key at it on both
  process types.
  Absent uses ADC, and either emulator endpoint is mutually exclusive with it (#542).

- The whole Storage Read path runs through `BigQueryReadClient`/`BigQueryReadSettings`, both
  class-level `@BetaApi` in the pinned client while the service itself is GA — an internal call
  that does not touch the source's `@Public` tier (`docs/adr/0141`); reread the annotations on a
  BOM bump.

- **One read session creator belongs to one enumerator** (`docs/adr/0128`).
  `BigQuerySourceConfig` carries a `ReadSessionCreatorFactory`, not a creator, and
  `BigQueryStorageReadSource` mints one in both `createEnumerator` and `restoreEnumerator`, closing
  it itself if the enumerator's constructor throws before taking it. `ReadSessionCreator` is
  deliberately not `Serializable`. `QueryRunner` stays on the configuration and stays shared: it is
  not `AutoCloseable`, so no teardown makes reuse unsafe, and its lazy-build guard already names a
  second enumerator over the same object.

- **The assignment protocol is the base module's** (`docs/adr/0083`):
  `BigQueryReadSplitEnumerator` extends `PullAssignmentSplitEnumerator` and supplies the read
  session — `restore`, the planning call and its report, the counters, its own `snapshotState`.
  Everything the bullets below say about assignment still holds; it is just no longer written
  here, so a change to it is a change to both sources and belongs in `flink-connector-gcp-base`.

- **A split is one read stream plus the input rows already consumed, and the offset advances once
  after each successful deserializer call and its synchronous downstream emissions.** Zero, one,
  or many outputs advance it by one; a deserialization or downstream failure does not advance it.
  Split and split state are two types because two threads touch them. The read session is created
  once per plan, guarded by a checkpointed flag; a `readSessionsCreated` rise after a checkpoint
  that recorded the session means that guard failed (the counter spans resets, `docs/adr/0188`).
- **The enumerator keeps no ledger** — no subtask-to-splits map. That absence is the design (the
  reference implementation's change log records a "critical data loss bug in reader split handling"
  *fixed by adding* per-reader no-more-splits signalling — so the protocol, not the ledger, is what
  breaks quietly, and Flink already does the per-reader half), and it is why the
  enumerator reports counters rather than an assigned-splits gauge. Do not add one. Flink's *own*
  coordinator does suppress a request from a subtask already told there are no more splits, and
  clears that only on `subtaskReset` — the same reset that returns the splits — so do not write that
  a finished reader picks up a returned split.
- **The terminal-offset case rests on a measurement, not on a lookahead**: BigQuery answers a read at
  exactly the stream's row count with an empty stream (measured 2026-08-09). The per-record
  `lastInStream` envelope was designed and declined, and a `finished` flag on the split was
  implemented and removed — nothing can set it, since Flink drops a split's state before telling the
  reader it finished.
- **A pushed `LIMIT` is a per-stream bound held by `BigQueryStorageReadSource`, not by its config**
  (`docs/adr/0229`). The split's offset is its only state. Keep it off `BigQuerySourceConfig`, which
  the `FULL` lookup cache loads from, and keep the one-stream read to limits of up to 100,000 rows:
  a serial read of a large limit can outlive the session.
- Both stream-count knobs default to `0`. `maxStreamCount` is a cap and **never a floor** — a 6 MB
  table answers with one stream at `maxStreamCount(8)`, measured — so nothing may promise a count.
- **One emulator endpoint for a `table(...)` source, two for a `query(...)` one** (`docs/adr/0029`,
  `docs/adr/0087`): the read path makes no REST call, and the query job is one. That is ADR-0079's
  "revisit when the source grows a metadata call" answered rather than left open — do not restore
  the "makes no REST call at all" wording, and **do not add a metadata call to the read path**,
  which is what auto-detecting a view would have cost.
- **A view is read through a query job, and nothing infers one by default** (`docs/adr/0087`). The
  Storage Read API cannot read a logical *or* materialized view — both answer `INVALID_ARGUMENT:
  request failed: non-table entities cannot be read with the storage API`, same code and same words
  (measured 2026-08-10), which is why one mapping covers both. `table(...)` naming a view fails and
  gains a sentence naming `query(...)`. That hint is the module's one match on message text and the
  argument for it is narrow — it decorates a failure and never routes one — so do not cite it as a
  precedent for `isMissingTable`-style matching (`docs/adr/0030` still governs there), and **do not
  make it route** by materializing reactively off that error: that is the one shape of automatic
  view handling this module refuses outright.
- **`materializeViews()` is the opt-in, and it stays opt-in.** It spends one metadata call per plan
  to tell a view from a table, and making it unconditional would put that call on every ordinary
  table read — the property ADR-0079 asked to be revisited deliberately rather than eroded. Its
  generated `SELECT` folds `selectedFields` and **not** `rowRestriction`: the rule is **fold into
  SQL the connector wrote, never into SQL the user wrote**, which is also why `query(...)` is
  passed through untouched. `snapshotTime` is rejected beside it.
- **`queryLocation(...)` is required beside `query(...)` and `materializeViews()`**, and
  `scan.query-location` beside `scan.query` and `scan.materialize-views` (`docs/adr/0087`'s
  2026-12-20 revision, #2571). The runner names every job, so a lost submission response sends the
  client library's 409 absorber to `getJob` under the runner's id, and a `jobs.get` without a
  location finds a job only in the `US` or `EU` multi-region; the library then dereferences the
  `null`.
  Do not make the location optional again, and do not replace the requirement with a dry run or a
  catch of that exception: neither the absorber nor the runner's own conflict branch can find a job
  without its location. The catalog sets the view's dataset location on a resolved view, so
  catalog view reads need no option.
- **Where a query's result lands is the caller's choice, and neither path deletes anything at
  teardown** (`docs/adr/0087`). Unset is BigQuery's anonymous dataset — nothing created, no storage
  charged, a re-plan after the first query completed possibly a free cache hit onto the same table
  (measured); `queryResultDataset(...)` creates a table with a one-day expiration. A teardown-time
  delete is wrong in both: teardown also runs on a JobManager failover, where the restored job is
  still reading the session that table backs.
- **The query runs from `plan()` under the same flag as the read session, and neither the enumerator
  state nor any serializer changed for it.** Nothing after planning can tell the two kinds of source
  apart, since a split names a stream and the opener opens by stream name — so if a change here
  starts needing the table in the state, that is the signal something has been put on the wrong side
  of the seam. The query job's id is random by default; `reuseQueryResultWithin(...)` opts into a
  deterministic one (`docs/adr/0089`) keyed on the **Flink job name** — read out of the enumerator
  metric group's `<job_name>` variable, the one route to it, measured across a global failover on
  all three supported Flink versions by `BigQueryQueryJobIdentityITCase` — plus a digest of
  everything the runner reads and a window bucket. Do not key it on the JobID: in HA application
  deployments the JobID is derived from the HA cluster id and recurs across redeploys, so when it
  changes is not something a user can reason about (the finding that overturned #477's premise).
  The window is bounded at 24 h at the setter to match the result table's nominal one-day
  retention, not to guarantee the table outlives it (ADR-0089's 2026-12-10 revision);
  the previous window's id is only ever looked up, never submitted, which is what keeps BigQuery's
  six-month id retention from producing an unreachable id. Under the default scheduler a task
  failure never re-runs the query — only the global-restore path rebuilds the enumerator (measured,
  same ITCase); the adaptive scheduler rebuilds it on a task failure too (`docs/adr/0188`) — so the
  exposure the knob closes is a failover that rebuilds the enumerator before a checkpoint has
  recorded the plan (a checkpoint taken mid-plan records none), and the honest reading of the knob
  is "attempts inside a window share a result", redeploys included. Adopting
  a **finished** job spends one `getTable` on its result table (#485): the job's metadata names
  the table whether or not it still exists, so a table gone early — deleted by hand, or an
  anonymous cache table dropped inside its nominal day — is probed past like a failed link and
  the query runs fresh. Do not remove the check as redundant with the window arithmetic: the
  arithmetic bounds only the tables that expire on schedule.
- **Whose job a deterministic-id submission met is read from its `flink_gcp_submission` label,
  never from how `create` answered** (`docs/adr/0089`, revision for #2572). The client library
  returns a racing attempt's job and this attempt's own lost-response retry alike as created, and a
  local clock behind the service's lets either through as a 409. A matching value is the
  submission's own (a failure fails the attempt, #2181); another value or none is another
  submission's and goes through `adopt`; no configuration counts as own. Look a statusless job up
  in full before judging it, and keep that look-up outside the `create` handler. Do not drop the
  label for a creation-time comparison: overlapping inserts defeat it. The label leaves the query
  cache alone (measured 2026-12-20).
- **No recovery test against the emulator**, which ignores `ReadRowsRequest.offset` and answers from
  row zero; a green test there proves the opposite. The read-path deviations are pinned by
  `BigQueryEmulatorReadDeviationITCase`, each with a `@Disabled` twin carrying the correct
  behaviour, and the emulator harness uses a **hyphen-free project id** because the emulator's Avro
  namespace is `<project>.<dataset>` and a hyphen is illegal in one.
- The deserializer may declare a reader schema; rows are resolved into it. It emits zero or more
  non-null records synchronously through the call's collector and must not retain that collector.
  Emitting nothing increments `recordsSkipped` once for the input row. The shipped `GenericRecord`
  implementation answers with `GenericRecordAvroTypeInfo`, which is why `flink-avro` is a
  `provided` dependency — Kryo cannot serialize a `GenericData.Record` at all (measured).
- **The client library's own `ReadRows` retry is the loop; the connector adds only a stop**
  (`docs/adr/0084`). It resumes a broken call at `originalOffset + rowsProcessed`, so a
  connector-level reopen would be the same thing less precisely — **do not add one**, and do not
  widen `setRetryableCodes` either: the vendor excludes a bare `INTERNAL` and a bare
  `RESOURCE_EXHAUSTED` with a stated reason, and there is no evidence here against it.
  `retryMaxAttempts` sets `maxAttempts` and nothing else, and **`totalTimeout` is not an
  alternative** — gax resets the attempt count on progress but carries the first attempt's start
  time forward, so one bounds a stuck stream and the other would cut off a healthy long one.
- **A progressing-but-retrying stream trips no bound**, which is exactly why `readRetries` exists;
  it is a `ThreadSafeSimpleCounter` because the client's retry scheduler increments it. It is
  registered through `RowStreamOpener.setRetryListener`, once per subtask **before any fetcher
  starts** — the client captures it when it is built, so a later registration reports nothing.
  **Count at the resume request, never through the SDK's `setReadRowsRetryAttemptListener`**
  (`docs/adr/0084`, revision for #2301): `BigQueryReadClients` wraps the client's own resumption
  strategy and counts each non-null `getResumeRequest`, once per re-issued attempt. The listener misses a
  plain `UNAVAILABLE` retry and counts the attempt `maxAttempts` refuses (both measured), and a gax
  tracer factory never reaches `ReadRows` because the client rebuilds its stub settings without it.
- **`ReadClientRowStreamOpener`'s client lifecycle is monitor-only, deliberately**
  (`docs/adr/0131`, refined by #1046). Every read and write of its `client` and `closed` fields
  happens inside `synchronized (this)`, so unlike the Bigtable and Spanner seams there is no
  `volatile` and no double-checked fast path — they would guard reads that do not exist, and
  opening a stream is a per-split rarity for which taking the monitor costs nothing. Only
  `onRetry` is volatile, because its write does not take the monitor. Credentials arrive by pull —
  the key file remains a path in the job graph and each component loads its own — not through a
  push seam, and a `LazyBigtableDataClient`-style holder stays declined: a holder with one user is
  a rename.
- **Session expiry is explained, never pre-empted** (`docs/adr/0084`): the split carries the
  session's expiry so a failure past it says a restart cannot help, and **nothing refuses to read
  on a local clock** — not the reader, not the enumerator's restore check, which stays a warning.
  Nothing claims what status BigQuery answers an expired session with; that is unmeasured, and
  keeping the message clear of it is what makes it testable without a six-hour wait.
- **Multi-stream coverage reads a public dataset**, because that removes the storage cost ADR-0079
  priced rather than the read cost. Measured 2026-08-10: BigQuery splits somewhere between 195 MB
  (one stream) and 264 MB (four), and **a projection lowers the count** — it follows the bytes
  selected, not the table's size — so the fixture reads every column, deliberately.
- **Avro is the only wire format, and Arrow was measured and declined** (`docs/adr/0090`). **Do not
  re-propose an Arrow deserializer without engaging that record**: "Arrow is faster" is what it
  confirms, not what it refutes, so a re-proposal has to exhibit a consumer that takes a batch
  without materialising a row from it — a faster decode number is not that. The same run measured
  this module's own Avro path: **the stream decoder allocates a fresh 8 KiB buffer on every
  `configure`**, so `AvroRowCursor` pays one per response block.
- **A fetch is bounded independently by 10,000 rows and an 8 MiB serialized-Avro target** (#1136;
  `docs/adr/0079`).
  The cursor measures bytes actually consumed by each row without disabling Avro's buffered decoder.
  A row that would cross the byte target is decoded once and held for the next fetch; one row larger
  than the target is emitted alone.
  That target bounds neither the retained response block nor decoded-object heap, and Flink may hold
  `(source.reader.element.queue.capacity + 2)` batches per reader.

## OpenTelemetry tracing (`docs/adr/0222`, `docs/adr/0214`, #2457, #2553, #2558)

- REST tracing is the client library's: set `setEnableOpenTelemetryTracing(true)` and
  `setOpenTelemetryTracer` together, through `BigQueryTableAdmin`'s option factories, never the
  flag alone, which records nothing silently. A client derived through
  `BigQueryOptions#toBuilder()` loses both; copy them back, as `conditionedOn` does.
- Resolve the sink's supplier through `BigQueryTracing.TRACING.resolve` once per Storage Write writer
  (inside the failure-handler guard) and once per `FILE_LOADS` committer, outside the lazy worker
  factory. The `FILE_LOADS` writer makes no REST call and must not resolve it.
- The table key is `sink.opentelemetry-tracing.enabled`, direction-prefixed because the source's
  REST calls run on the JobManager. Do not trace the query runner from the sink's setting.
- The query source's switch is `enableQueryOpenTelemetryTracing` and
  `scan.query-opentelemetry-tracing.enabled`, for `query(...)` and `materializeViews()` only; a
  direct table read refuses it in `build()`. Resolve its supplier in `BigQueryQueryRunner.client()`
  under the guard, never in the builder or when an enumerator is created: an enumerator restored
  after planning makes no REST call. Keep one `BigQueryTracing.TRACING` and widen its components string rather
  than adding a constant.
- The CDC conditional label update bypasses the library and stays untraced.
- The connector offers no tracing option for Storage Read or Write: the clients it uses record no
  span that covers a session creation as the connector makes it, a `ReadRows` stream or an
  append. A session creation through the generated read client and the unary Write calls could be
  traced; no option is designed (`docs/adr/0222`, #2553). When `BigQueryStorageTracingTest` fails
  on a client release, re-examine the ADR instead of adjusting the test. It does not cover pooled
  connections.
- Traced, a `FILE_LOADS` submission that finds its job already there fails instead of attaching
  (googleapis/google-cloud-java#15650: the library's span reads the status its statistics-only
  re-fetch omits). Do not work around it in the runner (owner, 2026-12-20); the DataStream page
  documents the restart, and `BigQueryLoadJobRunnerTracingTest` fails once a release fixes it.
  The query runner meets the same defect on a lost-response retry and under
  `reuseQueryResultWithin`; it is documented, not worked around either, and
  `BigQueryQueryRunnerTracingTest` holds both paths (#2561).

## Metrics (`docs/adr/0034`; conventions in the base module's detailed guidance)

- Three writer metrics classes so no writer registers a metric it cannot increment;
  `numRecordsSend` counts at first hand-off to the client; error-class counters count every
  task-thread-classified failed append, nothing from a gRPC callback thread; gauges' backing
  collections are cleared in `close()`; `loadJobsSubmitted` counts load jobs only.
  FILE_LOADS commit concurrency adds only aggregate queued, active, current-duration and
  last-duration gauges; never add destination labels to them.
- The Storage Write client's health-check `WARNING` line is documented, not bridged into metrics
  (`docs/adr/0034`, #2004). The DataStream page's § Storage Write client health-check warnings
  states the client's fixed window, thresholds, field names, `MULTIPLEXING` value and logger name,
  none of which a test holds; reread them in `ConnectionWorker` on a BOM bump that moves
  `google-cloud-bigquerystorage`.
