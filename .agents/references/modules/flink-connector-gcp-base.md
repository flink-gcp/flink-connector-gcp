# Detailed guidance — flink-connector-gcp-base

Rules for the shared main-code module (#61). Read before adding anything here; each decision's
record — context, evidence, declined alternatives — is the named ADR under `docs/adr/`.

## Scope and dependencies

- **Main-code shared infrastructure only** — test-support code stays in
  `flink-connector-gcp-test-utils`, whose detailed guidance records the mirror-image rule. Everything
  here is `@Internal` **except `base.lineage`'s two listener values** (ADR-0160), **`base.failure`** (a user-implemented SPI cannot be internal —
  `docs/adr/0036`), `base.source.StartPosition` (the user-configured value shared by the
  Bigtable and Spanner change-stream sources — `docs/adr/0094`) and
  `base.tracing.OpenTelemetrySupplier` (named by `@Public` connector builders, ADR-0141's closure —
  `docs/adr/0214`). **A type only moves in once it has multiple consumers.**
- Lineage is the explicit shared-prerequisite exception to the multiple-consumer rule (ADR-0160).
  `base.catalog` is the second: it moved in with the BigQuery catalog as its only merged consumer,
  ahead of the Spanner catalog that was designed on it (ADR-0168's "Shared code", #1582).
  `base.tracing` is the third: it moved in with Pub/Sub as its only consumer, so that v1.6.0 would
  not release the `@Public` supplier from a connector package, ahead of the adopters planned under
  #2453 (ADR-0214, #2452).
  Keep factories and vertices internal; only the two immutable listener values stay unrelocated
  in SQL jars. No connector builder gains a manual lineage setter.
- `TableLineageSource` and `TableLineageSink` are the shared Table wrappers for a connector whose
  runtime Source or Sink does not carry its catalog name (Spanner, Firestore; ADR-0160). Do not
  copy them back into a module. The sink adapter forwards `createWriter` only, so it refuses a
  `SupportsWriterState`, `SupportsCommitter` or `SupportsPreWriteTopology` delegate; a sink with
  state, commits or a pre-write topology threads the logical name into its own runtime object
  instead. The source adapter also forwards Flink 2.x generalized watermark declarations through
  its compat seam. Its public `delegate()` supports this delegation and connector factory tests;
  the sink's public `@VisibleForTesting` `delegate()` serves those tests.
- `LineageMetadata` holds the optional logical Table name and selects DataStream/Table reporting
  through the existing `Lineage` vertex helpers (ADR-0160, #1660). Use it in concrete runtimes and
  the base Table adapters; keep namespace and physical identity construction in the connector.
  It stores no resources, vertices or callbacks. Share this value without replacing runtime
  interfaces that expose state, committers or topologies.
- Dependencies are `flink-core`, `flink-runtime`, `flink-streaming-java` and `flink-table-common`
  (provided) plus `gax`/`gax-grpc`/`grpc-api`/`grpc-netty-shaded` (for `GrpcEventLoops`)/`protobuf-java`/`google-auth-library-oauth2-http`
  (BOM-managed) and `opentelemetry-api` (managed by the root `opentelemetry-bom` import,
  **optional**: a connector adopting `ClientMetrics` or `base.tracing` declares it itself, and base
  adds it to no other connector's SQL jar, though a client may bring it; `docs/adr/0186`,
  `docs/adr/0214`). **No OpenTelemetry SDK**: `ClientMetrics` implements
  the API. `flink-table-common` serves `base.catalog` and `base.table`; base has no other
  table-layer type.
  Consumers depend on this module at **compile** scope, so it is bundled into the
  `flink-sql-connector-gcp-*` uber-jars and must be relocated there (`docs/adr/0015`), and it is
  on the justfile `binary-compat`/`e2e` install lists for the reactor-resolution reason
  test-utils is (#181).
- The lineage graph/planner tests use `src/test/java-flink2` (ADR-0160).
  The two production compat files are `base.lineage.internal`'s package-private `CrossVersionSink`
  and `CrossVersionSource` in `src/main/java-flink1`/`java-flink2`, implemented only by their Table
  adapters (ADR-0160, #1635). Do not make them public as a side effect of another change.
  `base.catalog` meets the 1.x/2.x gaps it touches (`listMaterializedTables`, `dropModel`,
  `renameModel`) by declaring them without `@Override`. Nothing else here touches a 1.x/2.x
  API gap — **not only the `Sink` one**, since the roots hold whatever differs across the majors
  (BigQuery's `CrossVersionCheckpointId` is a `CommittableMessage` accessor, #404).
  `DefaultFailureHandlerContext.of(WriterInitContext)` is not a counter-example — the type and
  both methods it reads exist identically in 1.20 and 2.x.

## `base.auth` (`docs/adr/0174`)

- Every connector loads a configured service-account key file through
  `ServiceAccountKeys.load(path, scopes, product)`; do not copy the loader into a new module.
  The connector's `*Credentials` entry point chooses the scopes and, where its client builder
  takes a gax provider, wraps the returned `GoogleCredentials` in a `FixedCredentialsProvider`.
  Base returns credentials, not a provider, because Spanner, Firestore and BigQuery's REST and
  Cloud Storage clients take credentials and would unwrap one.
- A load failure carries the caller's product name and nothing else: no path, no cause, no
  suppressed exception. A path can expose a mounted secret's name and a parser exception can echo
  key material. `ServiceAccountKeysTest` holds the rule, including the `RuntimeException` arm,
  and each `*Credentials` class's Javadoc points at the helper rather than restating it. A
  connector test checks its scopes, its wrapping, and that a failure is the helper's message
  naming its product.

## `base.failure` (`docs/adr/0036`)

- Handler `flush()` runs after each writer's write-path drain; the guarantee is at-least-once
  for failures that recur on replay; `open()` grows only for a real consumer. Which failures are
  row-level stays per-connector. `getConnector()` values are lower-case module words (or
  package-root words where one module holds two connectors, as `datastore` does) and are API.
  The policy semantics every writer shares live in the `FailureHandler` javadoc.

## `base.metrics` and metric naming (`docs/adr/0037`, `0038`)

- `MetricValues.elapsedMillis` clamps equal or future values to zero and saturates subtraction
  overflow at `Long.MAX_VALUE`, so connector lag and health gauges share one boundary policy.
- `ErrorClassCounters` and `DestinationMetrics` default to plain `SimpleCounter`s, valid on the
  task thread only; a connector counting from a callback thread passes the `Supplier<Counter>`
  overload a `ThreadSafeSimpleCounter` (the Bigtable single-row async function; ADR-0148). Entries
  are never removed — Flink cannot unregister a metric.
- **`numRecordsSend` counts each record once, at the first hand-off**, inside the send call
  under a first-attempt flag (`docs/adr/0037`).
- Every connector declares its names in one `<Product>MetricNames` inventory at its module root;
  counters name events, gauges name states, and **no name takes Flink's `num` prefix**
  (`docs/adr/0038`; the mechanical half is `just check-metric-docs`).

## `base.metrics` (`docs/adr/0186`)

- `ClientMetrics` implements the narrow part of the OpenTelemetry Metrics API that client
  libraries record through (long counters, double and long histograms, `MeterBuilder`, the
  `Context` overloads) and adds each value straight into a `LongAdder`/`DoubleAdder` behind a
  read-only Flink counter. **No OpenTelemetry SDK, no collection step, no thread.** Every other
  instrument kind goes to the no-op meter with one `WARN`; extend `ClientMetrics` only for an adopter
  that records through such a kind. `ignore(instrument)` silences an instrument the adapter
  deliberately leaves out (Bigtable's mis-recorded `throttling_latencies`), and its caller says why. Negative and non-finite values are dropped, so counters stay
  monotonic. It never touches `GlobalOpenTelemetry`.
- One histogram must stay one class per API interface: `DoubleHistogram` and `LongHistogram` declare
  the same default methods, which one class cannot inherit from both.
- Adapters register every series at component open. A registration from a client thread would race
  a reporter's iteration (`Slf4jReporter` loses that report). The per-connector adapter
  (`BigtableClientMetrics`, `CloudTasksClientMetrics`, `SpannerClientMetrics`) carries the leaf
  names and is a `[[subgroups]]` source of `scripts/config/metric-docs.toml`; leaf constants stay in
  the adapter, never in base.
- A group that outlives the component gets one registration, not one per component. An
  enumerator's `ClientMetrics` is a `shared` value of `EnumeratorMetrics` (the adapters'
  `registerForEnumerators`); see `base.source` below. `ClientMetrics.close()`
  only freezes the counters; a component whose group ends with it need not call it.

## `base.tracing` (`docs/adr/0214`)

- A connector that enables its client library's OpenTelemetry tracing takes the instance through
  `OpenTelemetrySupplier` and checks it through one `ClientTracing`, configured once in the
  connector (`PubSubTracing.TRACING`): `checkAvailable(supplier)` in each builder's `build()`,
  `optionRefusal(enabled, option)` in the table factory, which raises the message as a
  `ValidationException` ahead of the factory's endpoint parse (it refuses an option outright; see
  `base.retry` and `base.rpc` below), and `resolve` where the supplier is called. Do not copy the
  checks into a module. `ClientTracing` names no table-layer type: the builders load it on a DataStream classpath
  without `flink-table-common`, where such a type fails the class (`ClientTracingClassLoadingTest`). Name the builder methods
  `enableOpenTelemetryTracing` (ADR-0137), which the builder refusal names, and declare
  `opentelemetry-api` in the connector, because base's copy is optional. A method family whose
  name must say what it traces (BigQuery's `enableQueryOpenTelemetryTracing`, ADR-0222) passes its
  name to `checkAvailable(supplier, method)`.
- The shared contract covers components on either process: `OpenTelemetrySupplier`'s Javadoc and
  `ClientTracing`'s messages say "the Flink processes that run the job's" components. Keep them
  process-neutral, and put which components resolve the supplier in the `components` string, one
  `ClientTracing` per module even when its components run on the TaskManagers and the JobManager.
- `ClientTracing.of`'s module word is the artifact's (`pubsub`, `firestore` for Datastore mode
  too), because the SQL jar relocates `io.opentelemetry` under
  `io.github.flink.gcp.connector.<module>.shaded`. Never derive that prefix from a class: a SQL jar
  relocates base itself, and one jar can hold two connector roots. Never compare against a literal
  that starts with a relocated package; the shade plugin rewrites it.
- Applying the instance to a client's settings, which components resolve the supplier, the builder
  methods and the table option stay in the connector, and each adopter keeps a test against its
  packaged SQL jar for the refusal. The user's instance is never the OpenTelemetry view of
  `ClientMetrics`, whose tracer provider is the no-op one, and base adds no OpenTelemetry SDK.

## `base.source` enumerator metrics (`docs/adr/0188`)

- **Every enumerator registers its metrics through `EnumeratorMetrics`, never on
  `context.metricGroup()` directly.** Flink keeps one enumerator metric group per source operator
  for as long as the JobMaster leads the job, under both schedulers, and drops a second
  registration of a name; the enumerator a
  failover or restart builds would count into series nobody reports. Open the view with
  `EnumeratorMetrics.of(context.metricGroup())` where the enumerator registers (initialise the field
  with `unregistered()`), close it in the enumerator's `close()` after setting the closed flag, and
  hold it in a `volatile` field: Flink may close an enumerator on its closer thread before the
  queued `start()` runs, so the registration closes its new view again when it finds the flag set.
- Counters are shared and continue across resets (owner's choice); gauges re-bind to the current
  enumerator and freeze at close; `unassignedSplitsGauge` replaces `setUnassignedSplitsGauge`.
  Registrations are keyed weakly by the identity of the `sharedRegistrations` subgroup, never by
  the source object (the adaptive scheduler deserializes a new one per restart) or a scope string
  (it outlives a closed group).
- A shared value's key names what it registers, never only who asks: a `HybridSource`'s
  sub-sources share one enumerator group, so the client adapters key the client metrics and each RPC
  method's series separately.
- `PullAssignmentSplitEnumerator#registerCounters(EnumeratorMetrics)` hands the view to the
  subclass; take counters from `metrics.counter(<Product>MetricNames.X)`, which is also the shape
  `check-metric-docs` reads.

## `base.catalog` (`docs/adr/0168`)

- `AbstractReadOnlyCatalog` is the read-only part of every connector catalog: offline `open()`, the
  lazily opened client, the empty view, partition, function and procedure answers, `UNKNOWN`
  statistics and every refused mutation. Those methods are **`final`**, so a connector cannot answer
  Flink's contract differently from its siblings; only the two table-statistics getters stay open,
  for ADR-0168's reopen condition. A subclass reaches the client only through `withClient`, whose
  request must finish with the client inside it (a lazily paged listing included): `close()` waits
  for requests in flight under a read-write lock, and a client kept past the request may be closed.
  A subclass supplies listing and resolution, its table factory,
  and its database-name grammar in `databaseExists`. `AbstractReadOnlyCatalogTest` holds both the
  `final` set and the refused mutators reflectively, so a mutator a later Flink adds shows up there.
- Service-specific inputs (service name, read-only message, client opener and closer) are
  constructor arguments, never overridable hooks the constructor would call. `listMaterializedTables`
  stays without `@Override`: Flink 1.20 has no such method.
- `ReadOnlyCatalogDatabase` is the one `CatalogDatabase` value; Flink's `CatalogDatabaseImpl` is
  `@Internal`.

## `base.table` (`docs/adr/0133`, `0039`)

- `OptionSetters` is the one helper every connector's table layer uses to apply an option value to
  a builder setter, renaming the setter's `IllegalArgumentException` to a `ValidationException`
  that names the option key. Do not copy it back into a module: the per-module copies it replaced
  were never identical, and nothing reported it (#1623). It renames `IllegalArgumentException`
  only, so cross-field `build()` checks pass through unrenamed. `OptionSettersTest` holds what
  each method renames; each connector's mapper-level rejection tests hold that its mapper lines go
  through it.

- `AsyncLookupRetries` holds the stack-safe asynchronous lookup loop for Spanner, Bigtable and
  Firestore (ADR-0039). A connector supplies a read, a checked-exception-capable row converter, its
  own failure classifier and its validated retry budget. Keep key validation and client lifecycle
  in the connector. Conversion failures are never retried; callbacks run directly, with no owned
  executor. Do not add RPC cancellation: Flink does not propagate cancellation to the lookup result,
  and the three client libraries do not share a cancellation contract.

- `LookupKeyFilter` separates the service addressing key from additional physical equality keys
  for Spanner, Bigtable and Firestore (ADRs 0095, 0098, 0179). Compare converted Flink values before
  returning a result to the partial cache, and cache by the complete tuple. Preserve the delegate's
  cache policy and lifecycle; snapshot async values and normalize nested ROW key representations.
  Spanner and Firestore allow only scalar extra keys; Bigtable also allows family ROWs with scalar
  children in NONE/PARTIAL. Keep service reads, retries and conversion in each connector.

- `FullCacheReloadConfig` reads the standard `lookup.full-cache.*` options, refuses a periodic
  interval under 1 ms and an unparsable timed reload time under their option keys, builds
  Flink's reload trigger while the statement is planned, and carries the five values into
  `equals` (ADRs 0095, 0098; #2042). Bigtable and Spanner hold one only when
  `lookup.cache` is FULL; a new FULL cache holds one too rather than mapping the options again,
  which is how Bigtable once missed the 1 ms floor. Keep the `lookup.async`-with-FULL refusal in
  each connector, since it names the connector's own option, and keep PARTIAL's
  `DefaultLookupCache.fromConfig` mapping per connector.

- `FullCacheLookupKeys` is the planning check of a FULL cache's lookup keys for Spanner, Firestore,
  Datastore and BigQuery (#1847, #1848): at least one key, each top-level, of a type whose
  `GenericRowData.equals` is SQL `=` (BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, DECIMAL, CHAR,
  VARCHAR, BINARY, VARBINARY, DATE, TIME, TIMESTAMP, TIMESTAMP_LTZ; the integer, TIME and TIMESTAMP
  roots came with BigQuery, ADR-0209).
  Each connector passes its own requirement sentence and, optionally, its no-key detail. A new
  key type is accepted here only with the connector that produces it; Bigtable's FULL is
  row-key-only and does not call it.

## `base.source` (`docs/adr/0083`, `0108`)

- The one `AutoCloseable` `PullAssignmentSplitEnumerator` takes is the enumerator's for its
  lifetime, and `close()` ends it. A source therefore mints one per `createEnumerator` and
  `restoreEnumerator` rather than carrying one on its serialized configuration, because under the
  default scheduler the JobManager reuses one `Source` object across every coordinator reset
  (`docs/adr/0128`; the adaptive scheduler deserializes a new one per restart). Do not add a
  `protected` accessor for it here: a subclass that also plans through the seam keeps its own typed
  field, which is what all three subclasses do.
- `close()` logs a failure to close that seam at WARN, an `Error` included, before it throws it:
  `SourceCoordinator.close()` closes an enumerator through `IOUtils.closeQuietly`, which drops what
  `close()` throws, so at job shutdown the log is the failure's only trace (`docs/adr/0208`,
  #2370). The Bigtable Change Streams, Spanner Change Streams (#2358) and Pub/Sub enumerators do
  the same; keep it in any enumerator `close()` that can fail. Release the metrics after that
  seam, in a `finally`: an `Error` from a gauge's last read must not leave it open.
- `SynchronousDeserializationCollector.deserialize` is the one direct adapter for all collector-
  shaped source deserializers. It creates one collector per input, forwards each record immediately,
  returns the successful count, and clears its downstream function in `finally`. Do not add a record
  buffer, monitor, owner-thread field, lifecycle flag or failure latch. Async transport callbacks
  hand records to the task thread before this boundary; a genuinely async deserializer needs a
  separate bounded and checkpoint-aware protocol (`docs/adr/0108`).
- `StartPosition` applies only when no source state is restored; checkpointed per-partition state
  wins. `StartPositionResolver` captures the startup clock once, discovers retention lazily and at
  most once, and owns the one-minute safety margin, clamp-and-WARN behavior, future rejection and
  restore-expiry policy (`docs/adr/0094`). A fresh `latest()` is the only path that needs no
  retention lookup. Keep service error translation and retention discovery in each connector.
- An expired restore fails unless the builder supplied a fallback. A fallback is resolved against
  the same startup instant and retained window, and its warning names the affected partition or
  dependent ledger and lost window. Bigtable restarts each expired range; Spanner must inspect the
  whole unfinished ledger and replace it with one null-token query if any entry expired, because an
  advanced old token can skip the child record that carries its descendants. Never classify expiry
  by vendor error-message text.
- `PullAssignmentSplitEnumerator` is the assignment protocol every **bounded, pull-assigned**
  source shares: the queue, the parked requests, `serve`, the returned splits, the one-shot
  `callAsync` plan with its `closed` guard, and the close of the seam. `start()`, `close()` and the
  three assignment methods are **`final`** — a connector able to override them could lose the guard
  in one module and keep it in the other. A connector supplies five hooks plus its own
  `snapshotState`, and **the checkpointed state type stays per connector** (`StateT`).
- **The first split request starts the plan; `start()` does not** (#2583, `docs/adr/0083`): a source
  restored as finished gets a new enumerator and no request, and must not spend a planning call. A
  reader built on this protocol therefore requests a split when it starts with none. A test makes
  the enumerator plan through `FakeSplitEnumeratorContext#startAndRequestPlan`. A test that a
  restore does not plan again needs that request too: after a bare `start()` it passes even when the
  restored plan was ignored.
- **The counters are registered by the connector, in `registerCounters`, and that is not style**:
  `scripts/check-metric-docs.py` reads a literal `.counter(<Product>MetricNames.X)` out of the
  module's own sources to decide a documented metric is registered, so a name passed in here as a
  string would report as unregistered. Keep the registration call where the name lives; a context
  that offers no metric group gets unreported counters from `EnumeratorMetrics.unregistered()`.
- Logging goes through `LoggerFactory.getLogger(getClass())` — the concrete connector's category,
  so a connector-scoped log configuration keeps matching. **Deliberately the opposite of
  `BoundedShutdown`**, which logs under its own name (`docs/adr/0007`): there the shared class is
  the subject of the message, here the connector is.
- **Nothing continuous belongs here.** This class plans once; a change-streams enumerator
  discovering partitions as it goes is a different shape, and widening this one is an argument to
  make on evidence rather than a hook to add.
- **An enumerator whose start-up work runs through `callAsync` reports a failure through
  `AsyncStartupFailureReporter`** (#2369, `docs/adr/0208`): wrap the work with `observing`; in the
  handler, call `claim(error)` before reading the closed flag and throw what it answers, returning
  on `null`; close the reporter first in `close()`, before the closed flag and before closing what
  the work calls. Flink runs the handler on a closed enumerator, or never after `shutdownNow()`,
  so a handler's `if (closed) return` alone drops the failure without a trace.
  `PullAssignmentSplitEnumerator`, the Bigtable Change Streams and the
  Pub/Sub enumerators use it; Spanner Change Streams keeps its own monitor (#2358), because its
  initialization also releases a client whose failure joins initialization's. Do not move it onto
  the reporter unless another enumerator comes to hold, under its own monitor, a client that both
  its start-up work and its `close()` may release; `docs/adr/0208` records why it was declined
  (#2391).

## `base.retry` and `base.rpc` (`docs/adr/0039`)

- Retry loops stay in the connectors except the asynchronous Table API lookup loop in
  `base.table.AsyncLookupRetries`; do not add a general `Retries.run` executor. Every schedule
  jitters at `RetrySchedule.DEFAULT_JITTER_RATIO` — a literal ratio is a review finding, and the
  ratio is never a knob. Knob-to-schedule mapping lives on the options class that owns the
  knobs (`toRetrySchedule()`), never in the consumer.
- `Retries.sleep` call sites name what is being waited for. `StatusCodes.codeOf` inspects one
  throwable and never walks the cause chain — traversal and classification stay per-connector.
- `EmulatorEndpoint` is the only form an emulator endpoint travels in past the setter; whitespace is
  rejected, never trimmed, and the host splits at the last colon, kept verbatim. Public
  signatures stay `String`. **`parse` takes the setting's name and has no one-argument form**
  (#895): both messages name what the caller was given — the setter for a builder, the option key
  for a table factory — and a defaulted name is exactly how BigQuery's two `emulatorRestEndpoint`
  setters spent their life naming a setter the user may not have called.
- **A production endpoint is a `ServiceEndpoint`, never an `EmulatorEndpoint`** (`docs/adr/0213`):
  TLS with the connector's credentials, `host`, `host:port` or `https://host[:port]` reduced to
  `getTarget()`'s `host:port` with 443 supplied (`getHttpsUrl()` for a client that takes a root URL), IPv6 only in brackets, and `http://`, other
  schemes, paths and user information refused. No host suffix or universe check. A connector's
  choice travels as one `ClientEndpoint` (default, service or emulator, never both); builders refuse
  the pair in `build()` and table factories before either value is parsed, each under its own
  names. The table layer carries the two option strings, as it did the emulator endpoint alone. A further
  host (Bigtable admin, BigQuery REST/GCS) gets a qualified setting and a half-moved
  configuration is refused; never derive one host from another.
- **An HTTP scheme on an endpoint is removed by `EmulatorEndpoint.withoutHttpScheme()`**, the one
  copy both Firestore modes call before they build a gRPC channel (#2343); a `dns:` resolver
  scheme is kept, and the scheme is matched in ASCII letter case only. A client that takes an
  HTTP authority rather than a gRPC target — the Datastore splitter's proto client, and Native
  mode's emulator host, which the library checks as an `http://` URL — takes
  `EmulatorEndpoint.httpAuthority()`, the `host:port` a `dns` target dials. `parse` refuses an
  `http://` or `https://` with no host after it, so the removal always leaves a host, and the
  refusal names the setting or option key at planning. Such an endpoint never reached the address
  it names before: the Datastore clients' own removal re-parsed `:port` and refused it under
  `emulatorEndpoint`; gRPC refuses it with `Invalid DNS name` once the scheme is removed, or finds
  no name resolver for `http` where it is not (measured 2026-11-28); and BigQuery's REST client,
  which prefixes its own `http://`, made `http://http://:port` or `http://https://:port` of it, a
  request to a host named `http` or `https` on port 80, not to the endpoint as written
  (measured 2026-11-28 with google-http-client 2.2.0's `GenericUrl`). A value that is parsed and
  never dialled was accepted before: BigQuery's `emulator-rest-endpoint` on a direct-table scan,
  which opens no REST client, now fails planning when written `http://:port`.
- **The check runs where the value is configured**, which for SQL is the factory — not the runtime,
  and not a builder setter (#1009, #1013, #1019, `docs/adr/0127`). **All seven table factories
  parse**: Firestore, Datastore, Pub/Sub, Cloud Tasks and Spanner through a private
  `validateEndpoints`, which covers `endpoint` too, Bigtable through a public `validateEndpoints`,
  which `BigtableCatalogFactory` also calls and which covers `endpoint` and `admin-endpoint`, and
  BigQuery through a public `validateEndpoints`, which `BigQueryCatalogFactory` also calls and which covers
  `emulator-rest-endpoint` under its own key and the production endpoint options — in every
  direction the factory serves, even on a direct-table source that leaves the value unused (measured:
  before this nothing parsed it there at all). Being on the client is not enough on its own:
  Pub/Sub, BigQuery and Cloud Tasks already failed during plan-to-runtime translation, but through
  the builder setter, so the message named `emulatorEndpoint` to a caller who had written a DDL key.
  The later parse sites all stay — `BigtableDataClientRowLookup`, `BigtableFullCacheInputFormat` and
  `SpannerDatabaseRowLookup` at `open()`, and every builder setter — because they are the checks
  behind `@Internal` constructors and behind the DataStream API, not the ones a SQL caller meets.
- **A factory's endpoint parse goes behind every check that refuses an option outright**, in every
  direction of all five connectors. The option pre-empted need not be `emulator-endpoint` itself:
  Spanner accepts one in every mode, and the call still follows `validateSourceMode` because that
  refuses *other* options. Each ordering carries a test asserting the removal message and asserting
  the shape message is absent, because a wrong order passes every build. It goes behind the
  **required-option** checks too, so a table that has not said where it points hears that first:
  three connectors get that from `helper.validate()`, while Pub/Sub and BigQuery declare their
  destination options conditionally and check them as ordinary statements. **The limit is assembly**:
  an option mapper that refuses an option while a source or sink is being built —
  `TopicCreateOptionsMapper`, `PublisherOptionsMapper`, `SubscriptionCreateOptionsMapper`,
  `TableCreateOptionsMapper` — runs after the parse and is pre-empted by it, which `docs/adr/0127`
  records rather than fixes.
- `EmulatorChannels` opens **caller-owned emulator channels** (`docs/adr/0081`):
  `openLeasedPlaintextChannel` + `fixedProvider`, or `openLeasedClient` for a gax client. An
  emulator arm never hands the target to gax through an instantiating provider: gax cannot dial a
  `dns:///` target and turns TLS under a client certificate (`docs/adr/0208`); the
  `plaintextProvider` that did was removed with its last caller, Datastore's lookup (#2329). An SDK
  with its own emulator entry point that composes with a lease (Bigtable, Spanner) keeps it.
  **Always pass an API's own `defaultGrpcTransportProviderBuilder()`** (or the provider the SDK's
  builder uses), never a bare one: the API's defaults include the inbound message limit, and
  losing it fails only on an emulator and only past 4 MiB.
  `NoCredentialsProvider` stays at each call site — the three builder types share no supertype —
  and `PubSubTestClients` cannot use any of this, since `base` depends on test-utils and not the
  reverse. Every `GrpcEventLoops.Lease.applyTo` reaches the channel through the `@BetaApi`
  `setChannelConfigurator`; the caller-owned emulator channels do not. An internal call,
  tier-irrelevant under `docs/adr/0141`; reread the annotation on a gax bump.
- `GrpcEventLoops` (`docs/adr/0208`, #2237) is the event-loop group every connector gRPC channel
  runs on instead of gRPC's own, whose delayed destroy runs after Flink closes a job jar's class
  loader and exits the TaskManager under `cluster.uncaught-exception-handling: FAIL`. **A client
  that owns its channels is opened with `GrpcEventLoops.open(lease -> create(lease.applyTo(
  settings).build()))`** and closed through the returned `LeasedClient`, which awaits the channels
  before releasing the lease and releases it if creation fails. A bare `acquire()` is only for
  channels something else closes and awaits (the Storage Write API pool). The rules: never build
  a channel while no lease covers it, and never release a lease under a live channel. `applyTo`
  composes after an existing configurator, so the emulator's plaintext one survives, and refuses a
  provider that does not build its own channels (a `fixedProvider`). A gax client on a caller-owned
  emulator channel comes from `EmulatorChannels.openLeasedClient`, whose `LeasedClient` closes the
  client and then the channel, and closes the channel if the client cannot be created; use it
  rather than pairing a channel and a client by hand. The channel alone
  (`openLeasedPlaintextChannel`, a `LeasedClient` around a `GrpcTransportChannel` that
  `fixedProvider(LeasedClient)` hands to clients) is for a client that is not a
  `BackgroundResource`. A client that is not a gax `BackgroundResource` but closes with one
  `close()` (Bigtable's three clients, Spanner's `Spanner`) is opened with
  `GrpcEventLoops.openAutoCloseable` (#2312): its `LeasedClient` calls that `close()` once,
  restores an interrupt it consumed, and then releases the lease; never open a gax client that
  way, which would skip the bounded wait. A client whose own `close()` waits for calls a cancelled
  future does not end passes a closer instead (`openAutoCloseable(factory, closer)`, #2330:
  Firestore's `shutdownNow()` then `close()`, since its `close()` waits for a query stream until
  the stream's deadline). Settings that take a transport provider without
  extending `ClientSettings` (Bigtable's stub settings) use the public
  `Lease.applyTo(TransportChannelProvider)`. A client whose shutdown is a protocol of its own
  (Pub/Sub's `Publisher` and `Subscriber`) cannot be a `LeasedClient`: its owner holds the lease
  or the channel holder beside it and releases it after the client's own bounded shutdown, on the
  give-up path too (`PubSubTransports`). A client whose settings take a channel configurator
  rather than a provider (Spanner's `SpannerOptions`) composes
  `GrpcEventLoops.channelConfigurator(existing)`, which needs no lease to build and reaches the
  group only while it runs (a pinned group runs with no lease open), so its owner opens the lease
  before the client builds a channel
  (`SpannerClients.open`). Apply the lease to a settings *builder*: a gapic `toBuilder()` can drop
  hand-written fields (`BigQueryReadSettings` drops its retry listener). The group is shared by
  every lease on one copy of `GrpcEventLoops` in a class loader (each SQL JAR relocates its own
  copy, so it has its own group) and refcounted, so a test opening leases closes every one in a `finally` (`GrpcEventLoopsTest`
  asserts it after each test). **`GrpcEventLoops.pinTo(UserCodeClassLoader)` (#2268)** keeps the
  group until Flink releases the job's loader, through a release hook, and only when that loader
  defined `GrpcEventLoops` and its parent does not resolve it (not in `lib/` or on the application
  class path of a MiniCluster or a test, where the lease rule stays); a lease records the hook
  generation it was opened in, so a lease the hook stranded never holds up a later group;
  only the BigQuery default-stream writer calls it (why: `docs/adr/0208`). A test of the pinned
  state uses package-private `pin` with test-utils' `FakeUserCodeClassLoader` and runs its
  `release()` in a `finally`; `StubWriterInitContext` hands out an empty child loader, so a
  writer's pin is a no-op there. A module test checks that no group thread remains with test-utils'
  `GrpcEventLoopThreads`. A test of a client it keeps open reads the count below through
  `EventLoopObserver.loopStartsFromNow` before the client opens and `LoopStarts.anyStarted()` while
  it is open (#2354), and a test of a client opened and closed within one call asserts
  `EventLoopObserver.sawGroupDuring` (#2303); both read
  `GrpcEventLoops.loopsStartedWhileRunning()` (#2350): the group's
  thread factory counts, under the lock, a thread started while its own group is the attached
  one, so a shutdown's threads (started after the release detached the group) and an earlier
  group's never count. The count shows nothing for an operation that begins while a group runs,
  and the observer refuses one. A test that must hold a group between its detach and its shutdown
  sets `beforeShutdown` and clears it in a `finally`. The last release waits up to 11 s for the
  group whatever the interrupt says; only a thread inside
  `GrpcEventLoops.interruptibleReleases()` stops after the first
  `GROUP_SHUTDOWN_UNINTERRUPTIBLE_SECONDS` (1 s, #2269; why it is opt-in: `docs/adr/0208`).
  Open that scope only where Flink stops the thread by interrupt with a deadline (the full lookup
  cache load: 10 s), around every call that can release a lease there, and keep the
  uninterruptible part well under the deadline. A quiet-period-0 group terminates in
  milliseconds, so a test of the wait blocks a group thread with a latch (`executeOnGroup`).
  **On the JobManager an enumerator's client must close when its call returns**, not
  when the enumerator closes (a catalog is the exception: it holds its client until it is closed,
  which the SQL Gateway does before the session's class loader, Flink 1.20.5 and 2.2.1): at the end of a job Flink 2.2.1 closes coordinators asynchronously and
  does not wait before releasing the job's class loader, and a client open then can exit a session
  cluster's JobManager under `FAIL`
  (measured 8 of 8 on BigQuery's source before #2237's fix), and its `close()` cancels a call in
  flight through the call's `ApiFuture` before closing the client (a cancellation between two gax
  attempts can miss; the waiter then ends on the interrupt a coordinator's worker gets). **Such a client goes through
  `base.rpc.PerCallClientRunner`** (#2312; BigQuery's session creator, Pub/Sub's subscription
  admin, Bigtable's sampler and coordinator, Datastore's and Firestore Native's planners), never a
  copy of it. An operation
  of several calls is one `session(...)`, each call started through `ClientSession.call` so that
  the call in flight is the one `close()` cancels (#2329), not a client for each of its calls;
  `ClientSession.client()` is for work that makes no call, such as building a Firestore query
  (#2330), never for a call. It builds the
  client outside its monitor and publishes it before its call starts, maps a cancellation to an
  `IOException`, holds
  the thread's interrupt back while an `openAutoCloseable` client closes (only the closing thread;
  an interrupt ends a waiter's wait, and a gax client's bounded close answers it at once), restores
  it before the release, and logs an exception from the close after a successful call. A client whose
  synchronous calls
  expose no `ApiFuture` (Spanner's) cancels through the gRPC `Context` the call runs in. Every
  connector is migrated (Firestore's Native mode in #2330, its emulator clients in #2343).

## `base.sink` (`docs/adr/0187`, `0190`)

- `PerKeyWriteSequencer` is the one type here: it admits one write per key and holds the rest in
  arrival order, and knows nothing of what a write is or when it is answered. Firestore keys it by
  document path, Bigtable by `TableRowKey` (a row key in one table). It renders a key only in its
  invariant failures, so a connector whose keys are user data supplies a key type whose `toString`
  does not render them, as `TableRowKey` does.
- The writer-side rules stay in each writer, and all three writers (Firestore's and Bigtable's
  two) follow them: a turn ends only on a
  write's last answer (a write parked for a re-send keeps it), a completion mail only readies the
  next write and the writer submits it from its own waits, and held writes count against the
  in-flight bounds.

## `base.options` (`docs/adr/0068`, `0180`)

- `OptionChecks` holds `checkPositive`, `checkAtLeastOneMilli`, `checkAtLeastOneMilliOrZero` and
  `checkExpressibleInNanos`; each clears the multiple-consumer bar on its own — `docs/adr/0068`
  carries the dated call-site survey. **A new check owes an argument of that shape** — "it is a
  precondition too" is not one, and this is not a general-purpose precondition library.
- **Every `Duration` positivity message carries the offending value**, which is what settled the
  three shapes the tree had grown for one check. A rejection that names only the knob leaves a
  builder chain setting several durations ambiguous.
- Preserve `toMillis()`'s acceptance boundary in the millisecond checks. Wrap its overflow in an
  `IllegalArgumentException` naming the option and value, with the arithmetic exception as its
  cause (ADR-0180); do not turn the floor into a comparison that admits unconvertible durations.
- `checkExpressibleInNanos` deliberately does **not** check positivity: `BoundedShutdown` accepts
  a spent budget and the first-checkpoint watchdog accepts `Duration.ZERO`, so a caller wanting
  both calls both. Its message names the ceiling **and the year count**, because
  `Duration.toString()` renders it as an hour count that a SQL user is shown verbatim; tests pin
  the year count, so dropping it fails.
- `checkAtLeastOneMilli` is the floor for a `Duration` **the connector converts with
  `toMillis()`**, and that conversion — never the knob's name — is what decides whether a setter
  needs it: the Pub/Sub source's `shutdownTimeout` carries the floor and the sink's knob of the
  same name does not, because only one of them truncates (`docs/adr/0068`). Adding one means
  finding the conversion first, and a sub-millisecond value that is harmless where it lands
  (a warning threshold, an already-`Math.max(1, …)`-floored park) is left alone. It folds
  positivity in rather than composing with `checkPositive`, so zero and negative get the floor's
  message; its parenthetical asserts the granularity, so a site where that is false is a site
  where the check does not belong.
- **A value the vendor SDK itself defines is not the floor's to refuse**, which is what
  `checkAtLeastOneMilliOrZero` is for: **a knob this project only forwards stays settable as the
  vendor defines it**. Twelve knobs across pubsub and bigquery pass `Duration.ZERO` through,
  because gax, the Pub/Sub subscriber and the BigQuery Storage writer each document a meaning for
  it (`docs/adr/0068` carries the table). The floor is what makes that safe rather than what it
  trades against: the vendor reads these with `toMillis()`, so a *positive* sub-millisecond value
  would arrive as the sentinel. A `Duration` this project **spends itself** keeps the plain floor —
  nothing on the other side gives its zero a meaning — so choosing between the two means asking
  who consumes the value, not how the knob reads. **And a forwarded knob the vendor does not
  truncate takes neither**: `maxAckExtensionPeriod` is spent as `now().plus(period)` at nanosecond
  resolution, so it carries a non-negative check at its own setter. The test for which one applies
  is the message — a floor that would promise millisecond granularity where none applies does not
  belong there.
- Numeric (`int`/`long`) positivity checks stay inline in their builders — the helper is
  `Duration`-typed.

## `base.lifecycle` (`docs/adr/0040`, `docs/adr/0007`, `docs/adr/0068`)

- **`BoundedShutdown`**: why it exists, and the decisions inside it, are `docs/adr/0007`; the
  class contract (daemon thread, nullable-`Runnable` release hook, idempotent `close()`,
  one-thread precondition, per-field threading, the caller-supplied `LongAdder`'s ownership
  argument) lives in its own javadoc, published by the API reference. What belongs here: it is
  client-agnostic by construction (two functional values, a `String description`, no gax or gRPC
  import — the module gained no dependency); its warnings log under
  `base.lifecycle.BoundedShutdown`, which a `…connector.pubsub`-scoped log configuration stops
  matching; its give-up message carries **no issue link**, deliberately — a shared class must
  not send one client's operator after another client's defect. `timeout()` is the module's
  first `@VisibleForTesting public` method, public only because a sibling module's tests read
  it; the next seam here should cite this rather than widen by default. The Pub/Sub source's
  subscriber teardown was measured (#325) and is **not** a candidate adopter
  (`docs/adr/0012`). A first draft held an `AtomicLong` here; do not reintroduce it.
  **The budget is a precondition, not just a parameter**: at most
  `Duration.ofNanos(Long.MAX_VALUE)`, rejected by the constructor as well as by every setter that
  feeds one, because a consumer building its budget in code reaches no setter (#334;
  `docs/adr/0068`). At that ceiling `deadlineNanos` overflows and `remainingNanos()` is **still
  correct** — the subtraction wraps back, measured — so leave the arithmetic alone: an
  `Math.addExact` or a clamp added to "harden" it is the change that would break a legal budget,
  and is what `theLargestExpressibleBudgetIsNotSpentTheInstantItStarts` exists to catch.
- **`Closers`**: every `close()`-shaped call site goes through `closeAll` /
  `closeAllSuppressing`; the contract lives in the class javadoc, the written-out-loop decision
  and its `Error`-type reasoning in `docs/adr/0040`. A new call site owes the `Error` test
  beside the exception ones, and creation guards catch `Throwable`, not `Exception`. Do not wrap
  a log call on a close path so that the release after it survives an appender that throws
  (`ignoreExceptions="false"`): Flink's own coordinator close does not survive one that throws
  on the INFO line it logs before closing the enumerator, and the decision and its limit are in
  `docs/adr/0040` (#2369).
