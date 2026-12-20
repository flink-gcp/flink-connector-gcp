# Detailed guidance — flink-connector-gcp-test-utils

Rules for the shared test-utils module (#27). Read before adding anything here; each decision's
record — context, evidence, declined alternatives — is the named ADR under `docs/adr/`.

## Scope (`docs/adr/0050`)

- **Test-support code only, forever** — main-code sharing goes to `flink-connector-gcp-base`.
  **Every dependency is `provided`** (non-transitive, which is what keeps the SQL uber-jars'
  shade-scope mediation undisturbed). A type moves in only once it has multiple consumers; no
  forced unification of emulator container fixtures. When the rule fires, move only the half
  the second consumer can use — a helper naming a connector type cannot compile in a SQL
  module's relocated tests, and `TestReaderMetrics` is that case in every source module. **Where the
  two copies' contracts disagree, take the richer one and rewrite the minority's assertions**
  (#437); a moved double becomes `@Internal public final`.
- `testutils.sql` holds `ShadedJar` and the three abstract SQL test bases; the
  unrelocated-package allow-list split is the **intersection**, never the union.
- **Real-GCP gating annotations never move here** — `scripts/e2e-gated-its.sh` parses the
  annotations on concrete classes; a meta-annotation or shared base would silently defeat it.
- The justfile `binary-compat`/`e2e` install lists name this module; a rename must update them.
- **The bar for a test in this module is narrow**: only behaviour a consumer *cannot* reach
  (`AwaitsTest`, `LogCaptureTest`). Anything covered incidentally by a consumer's ITs stays
  uncovered here.
- `OptionDescriptionAssertions` owns ADR-0139's recorded default-restatement phrases for every
  connector's option tests (#1073; `unset or false` from #2456).
  The callers keep option discovery, `HtmlFormatter`, non-vacuity and their documentation-home
  message; the shared utility takes the formatted string, so this module gains no unannotated
  Flink import.
  Its direct test is justified by the narrow bar above because clean consumer descriptions cannot
  reach the rejection path.
- `CatalogOptionAssertions` guards the required and optional options registered by all six
  Table connector factories through `ResolvedCatalogTable.toProperties()` and
  `CatalogTable.fromProperties(...)` (#1637). Keep `flink-table-common` provided and use the
  public catalog API rather than duplicating Flink's reserved-key rules. Its direct tests hold
  the rejection paths that clean connector option sets cannot exercise; Spanner also uses the
  shared round trip to pin the loss of its deprecated marker spellings. A reserved key in those
  direct tests must be reserved on every Flink version CI runs, including the weekly rows;
  Flink 2.3 stopped reserving `definition-query` (#1754).
- `LineageListenerCapture` is the Flink 2.x listener fixture in `src/main/java-flink2`
  (ADR-0160). It depends on public Flink types, never on base. Runtime/streaming dependencies
  remain provided. This shared-prerequisite fixture precedes the five connector adopters.
  A cross-major sink test-double still belongs in the module that needs it.
- Ordinary SQL lineage packaging assertions inspect only the current module's jar. Never discover
  sibling `target/` artifacts: a scoped reactor does not rebuild them. After a clean full build,
  the simultaneous six-jar measurement passes `-Dgcp.lineage.sql-jar-manifest=/absolute/file` to
  `relocatedLineageHelpersShareTheListenerApiAcrossSqlJars`; that file names exactly the six
  freshly built SQL jars, one absolute path per line. Reuse those floor-built paths for the
  ceiling measurement; do not rebuild them on the ceiling.
- `GrpcEventLoopThreads` and `EventLoopObserver` observe base's gRPC event-loop group
  (ADR-0208) without depending on base: the thread-name prefix is restated, and base's state
  comes from the caller as suppliers, `GrpcEventLoops::isRunning` (which also reads true while a
  pin holds the group; #2268, a no-op on the class path these tests run on) and
  `GrpcEventLoops::loopsStartedWhileRunning`. Releasing the last lease starts a thread for every
  event loop that never ran, to stop it, so finding no thread after an operation that opens and
  closes its own client passes for an unleased client too. Such a test also asserts
  `EventLoopObserver.sawGroupDuring` (#2303), which compares base's count of event-loop threads
  started while their own group ran before and after the operation instead of sampling thread
  names (#2350): a sample could miss a short call, and a thread name cannot tell an earlier group
  still shutting down from the operation's. It throws if a group is already running when the
  operation would start. A test that keeps its client open reads the same count through
  `EventLoopObserver.loopStartsFromNow` before the client opens and `LoopStarts.anyStarted()` (or
  `awaitAnyStarted()`) while it is open, because a bare `alive()` reads any group's thread
  (#2354); `GrpcEventLoopThreads` is left for checks that no group thread remains. `awaitNoGroup`
  misses a pin registered before any lease opened.

## Harnesses (`docs/adr/0051`)

- Emulator image pins remain complete quoted literals in the `IMAGE` declarations of
  `*EmulatorContainers.java`; the monthly Renovate regex reads both String and DockerImageName
  initializers (ADR-0151). If that shape changes, update the manager and verify its extraction.

- `LoopbackPortPublisher` is this module's one `META-INF/services` entry and the only thing here
  that reaches containers no harness constructs — testcontainers loads the SPI per
  `GenericContainer`, so it applies to Ryuk and to the `exposeHostPorts` sshd forwarder as well
  (`docs/adr/0132`). It is therefore **not** a helper a harness calls: nothing imports it, and the
  services file is the whole mechanism, which is why a test asserts `ServiceLoader` resolves it. It
  stands down on a non-loopback Docker host by design, and on an explicit
  `-Dflink.gcp.tests.loopback-publish=false` for the topologies that address test cannot see —
  the property is the only spelling; the environment-variable form was removed (ADR-0132). It publishes on the address the Docker host *resolved*
  to rather than a hard-coded `127.0.0.1` — loopback is all of `127.0.0.0/8`, so
  read the address out of `docker ps` rather than assuming it.
- `ContainerExitCheck` is registered as a static `@RegisterExtension` field after the
  `@Container` field it checks, by the four BigQuery emulator harnesses (#2470); its class javadoc
  holds the mechanism. A harness for another emulator adds it when that emulator is known to exit
  under a test, not by default. Its exit branch is held by the BigQuery module's
  `ContainerExitCheckITCase`, beside an image that module already pulls, and its other branches by
  the offline `ContainerExitCheckTest` here.
- `StubWriterInitContext` answers what a sink reads and throws for everything else — the throws
  are the point. `TestSinkWriterMetricGroup` / `TestSinkCommitterMetricGroup` are the only
  metric-group harnesses; everything asserts **by registered name**, and the committer names are
  the reporter's (`totalCommittables` …), not the accessor names.
- `CollectingSourceOutput` is what a `RecordEmitter` is handed, `CollectingReaderOutput` what
  `pollNext` takes; the second wraps the first and hands every split the same output. Their
  `timestamps()` is **padded, not sparse** — a record emitted without one appears as `null`, so an
  assertion tells "one record, no timestamp" from "no record", which an `isEmpty()` cannot. The
  source-side context fakes split by **assignment direction**: `FakeSplitEnumeratorContext<SplitT>`
  and `FakeSourceReaderContext` here serve the *pull*-assigned sources, and Pub/Sub keeps its own
  because it is push-assigned and its coordinator-facing methods throw. That the shared pair cannot
  serve a push-assigned source is the point (`docs/adr/0050`). The reader context **takes** a metric
  group rather than building one — building it would put flink-runtime's unannotated
  `InternalSourceReaderMetricGroup` into this module's tier audit.
- **An assertion names a metric with a string literal, never the class's constant** — constants
  inline at compile time, so a constant-referencing assertion passes for any value. The same
  inlining means a mutant run leaves poisoned classes in `target/`; `clean` before believing a
  later run.
- `LogCapture` assertions clear a narrow bar: the log is the report, nothing else identifies the
  event — `docs/adr/0051` enumerates the sites that clear it, and a new one joins that list rather
  than being counted silently. Every other warn/error site is unasserted **on purpose**; do not
  re-add the nine reverted assertions. A not-emitted assertion sits beside an emitted one on the same logger.
  Every module ships `log4j2-test.properties`; the four log4j2 traps are in `LogCapture`'s
  javadoc, and `log4j-core` stays undeclared in the pom.
