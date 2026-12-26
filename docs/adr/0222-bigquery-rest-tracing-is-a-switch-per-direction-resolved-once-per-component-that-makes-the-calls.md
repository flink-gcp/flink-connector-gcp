<!--
Copyright 2026 The flink-gcp authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# ADR-0222: BigQuery REST tracing is a switch per direction, resolved once per component that makes the calls

- Status: Accepted
- Date: 2026-12-19; revised by [#2558] (2026-12-20: the query source gains a switch of its own, resolved on the JobManager) and [#2553] (2026-12-26: the Storage Read and Write clients stay untraced, measured)
- Issues: [#2457], [#2553], [#2558]
- Modules: bigquery (`sink`, `sink.storage`, `sink.fileloads.committer`, `sink.tables`, `source`, `source.query`, `table`, `table.sink`, `table.source`), base (`tracing`), `flink-sql-connector-gcp-bigquery`
- Current behavior: `docs/content/docs/connectors/datastream/bigquery.md` § OpenTelemetry tracing;
  `docs/content/docs/connectors/table/bigquery.md` § Source options and § Sink options;
  `docs/content/docs/reference/bigquery.md` § `BigQuerySource.builder()` and § `BigQuerySink.builder()`

## Context

[ADR-0214] let the Pub/Sub connector enable its client library's OpenTelemetry tracing through the shared `OpenTelemetrySupplier` and `ClientTracing` checks, and [#2453] plans the same for every other connector.
The BigQuery REST client (`google-cloud-bigquery`) has its own switch, and the connector builds that client in several places that run in different processes.
The facts below were read from google-cloud-bigquery 2.79.0 (libraries-bom 26.96.0) and measured in `BigQueryRestTracingTest`, `BigQueryLoadJobRunnerTracingTest`, `BigQueryQueryRunnerTracingTest` and, against the emulator, `BigQueryTableTracingITCase` and `BigQueryQuerySourceTracingITCase`.

- **The library records only with both settings.**
  `BigQueryOptions.Builder.setEnableOpenTelemetryTracing(true)` and `setOpenTelemetryTracer(Tracer)` are separate, and every span site checks both, so the flag without a tracer records nothing and says nothing.
- **A call records at least three nested spans.**
  `BigQueryImpl` starts one named after the API method (`com.google.cloud.bigquery.BigQuery.getTable`), `BigQueryRetryHelper.runWithRetries` one around the attempts, and `HttpBigQueryRpc` one of kind `CLIENT` per request (`com.google.cloud.bigquery.BigQueryRpc.getTable`).
  A query, which the CDC table contract runs, adds method spans of its own (`BigQuery.queryWithTimeout`, `BigQuery.queryRpc`) above them.
  A retry inside the library adds a request span under the same retry span.
  `HttpTracingRequestInitializer` starts no span; it adds `url.full` and the other HTTP attributes to the current request span and injects a W3C `traceparent` header whenever the context is valid, which with an `alwaysOff` sampler it still was.
  `url.full` redacts user information and five named query parameters only.
  A request the service answers with an error marks its span as an error and records the service's message and its error reason, or the HTTP status code when it gives none, as attributes, not as an exception event; a request that fails without a response records the exception.
- **The connector polls jobs itself.**
  `BigQueryLoadJobRunner` and the query runner call `getJob` in their own loops, so a load job exports `createJob` and one `getJob` per poll; no `Job.waitFor` span appears and none covers the job's whole run.
- **`BigQueryOptions#toBuilder()` drops both settings.**
  Its builder copies only the generic service options, and `BigQueryTableAdmin.conditionedOn` derives the client of the etag-conditioned schema patch through it.
- **The REST clients run in four places.**
  The Storage Write API sinks' table admin runs in the writer, and the `FILE_LOADS` job client with its table admin in the committer, both on the TaskManager; the `FILE_LOADS` writer only stages files.
  The query source's runner runs in the split enumerator, on the JobManager, and the catalog in the process that plans the statement.
- **One request bypasses the library.**
  The CDC table's conditional label update is built over the library's HTTP transport by `BigQueryCdcTableService`, so no library span is current when it is sent.
- **The query runner names every job it submits.**
  Its random id is chosen by the runner, not by the library, so `BigQueryImpl.create`'s handling of a job that already exists applies on both of its paths: to a retry of a submission whose response was lost, and, under `reuseQueryResultWithin`, to a deterministic id another attempt submitted after this one looked.
- **The shared checks assumed the TaskManager.**
  `ClientTracing`'s refusal messages told the reader to attach an agent to the TaskManagers and named the builder method `enableOpenTelemetryTracing`, and the `@Public` `OpenTelemetrySupplier` documented that it is called on the TaskManager.
  [ADR-0214] declined tracing Pub/Sub's subscription admin from the source's setting because that would resolve the instance on the JobManager, and left a coordinator-side switch with its own refusal open.

- **`BigQueryReadClient`, which the connector uses, records no span that covers the calls the connector makes.**
  `BigQueryReadSettings` has a switch and takes a tracer provider, but `createReadSessionCallable()` and `readRowsCallable()` record spans that end when the callable is built, before the call is sent.
  Only the blocking `createReadSession(...)` records a span that covers its call, and the connector does not use it: `ReadClientSessionCreator` needs the future, to cancel the call when the enumerator closes.
  gax's `OpenTelemetryTracingFactory` on the client's stub settings records nothing, because `EnhancedBigQueryReadStub.create` rebuilds the settings without it.
- **The generated read client does trace them.**
  With gax's factory on its stub settings, `BaseBigQueryReadClient` records an operation span and an attempt span over `CreateReadSession` and over `ReadRows`.
  It lacks the enhanced client's `ReadRows` resumption, which the connector's reading relies on ([ADR-0084]); creating a session does not involve that resumption.
- **gax's factory on a Storage Write client covers a connection, not an append.**
  `StreamWriter.Builder` has no tracing setter; its `setEnableOpenTelemetry` is for metrics.
  With the factory on a `BigQueryWriteClient`'s stub settings, a unary call such as `FlushRows` records an operation span and an attempt span, and `AppendRows` records one span that ends when the connection does.
  The connection pool builds every connection from the first writer's settings ([ADR-0208]), so every pooled append connection is traced into the first writer's instance.

## Decision

**The sink builder gains `enableOpenTelemetryTracing()` and `enableOpenTelemetryTracing(OpenTelemetrySupplier)`, and the table gains `sink.opentelemetry-tracing.enabled`.**
The builder methods keep the name every connector gives them ([ADR-0137]).
The table key is direction-prefixed, unlike Pub/Sub's: [ADR-0214] left its key unprefixed because one setting governs both directions of a Pub/Sub table, and a BigQuery table's source runs its REST calls on another process, so it cannot share the sink's setting.
The module already splits a direction-dependent setting this way (`scan.parent-project`, `sink.parent-project`).
`BigQueryTracing.TRACING` holds the checks, one constant for the module as Pub/Sub's is.
The SQL connector jar refuses the option when the statement is planned and the builder in `build()`, as [ADR-0214] decided for Pub/Sub.

**The query source builder gains `enableQueryOpenTelemetryTracing()` and `enableQueryOpenTelemetryTracing(OpenTelemetrySupplier)`, and the table gains `scan.query-opentelemetry-tracing.enabled`.**
This is the coordinator-side switch [ADR-0214] left open, with the same no-op refusal.
The method name diverges from [ADR-0137]'s to name a real difference: only the query runner's REST calls are traced, not the Storage Read API calls the source reads its rows through, and an unqualified name on the source builder would read as tracing the whole source.
The sink's name stays unqualified although it does not reach the Storage Write API either, because every sink makes REST calls and its switch always traces something; a source that reads a table directly makes none, so the source's switch exists only for the part of the source that runs a query, and its name says so.
The setting applies to `query(...)` and `materializeViews()`; a direct table read makes no REST call, so `build()` refuses it there, and the table layer keeps that cross-field sentence ([ADR-0133]).
The SQL connector jar refuses both, and `ClientTracing.checkAvailable` takes the method name so that the builder's refusal names the method its caller used.

**The query runner resolves the supplier when it opens its client, on the JobManager.**
`BigQueryQueryRunner.client()` calls `ClientTracing.resolve` under the guard that already builds the client lazily.
The runner is built where the job graph is, so resolving it there would run user code on the submitting machine, and an enumerator restored from a checkpoint that recorded the plan runs no query, so resolving it when an enumerator is created would refuse a no-op instance in a job that makes no call.
A supplier that fails, or returns an instance that cannot record, fails the planning call and with it the job; no client is kept, so the next attempt resolves again.
The runner, not the enumerator, keeps the client, so an enumerator rebuilt over the same source object, as the default scheduler rebuilds one after a failover, reuses it and does not call the supplier again; the adaptive scheduler deserializes a new source object at every restart ([ADR-0128]), as a new JobManager does, and that runner calls it again if its enumerator has to plan again.

**One constant still names every component.**
`TRACING`'s components widen to `BigQuery sink writers and committers and source split enumerators`, rather than a second constant for the source.

**The shared contract names the process generically.**
`ClientTracing`'s messages tell the reader to attach an agent to, or register a global instance in, "the Flink processes that run the job's" components, and `OpenTelemetrySupplier`'s Javadoc says it is called in the process that runs the component: a TaskManager for a source reader, a sink writer or a committer, the JobManager for a split enumerator.
`ClientTracing.of` keeps its signature, so the Pub/Sub and Cloud Tasks constants need no change.

**The supplier is resolved once per component that makes REST calls.**
Each Storage Write API writer resolves it while building its table admin, inside the guard that closes the failure handler on a failed start.
A `FILE_LOADS` committer resolves it while building its worker factory, before any worker exists, and its workers share the instance.
The `FILE_LOADS` writer does not resolve it, so a TaskManager that runs only writers needs no instance.
`ClientTracing.resolve` refuses a no-op instance there as everywhere.

**Both library settings are set together, from one instance.**
`BigQueryTableAdmin` sets the flag and a tracer taken from the instance under the scope `com.google.cloud.bigquery`, the package the library names its spans after, on the production and the emulator options alike.
`conditionedOn` copies both settings from the client it derives from, so the schema patch is traced whenever the client's other calls are.

**The CDC label update stays untraced and is documented as such.**
Tracing it would mean starting a connector-made span or depending on the library's `@InternalApi` initializer.

**The Storage Read and Write clients stay untraced, and no option is offered for them.**
No setting on the clients the connector uses records a span for a session creation as the connector makes it, for a `ReadRows` stream or for an append.
Two groups of calls could be traced with gax's factory, and this revision designs no option for them: a session creation, through the generated read client, and the unary Storage Write calls, such as the exactly-once sink's `CreateWriteStream` and `FlushRows`.
`BigQueryStorageTracingTest` holds what the clients record for a session creation, a row stream and an append on a dedicated connection, and fails on the `libraries-bom` bump that changes it.
Both gaps were reported upstream, for the read client ([googleapis/google-cloud-java#15695]) and for a span per append ([googleapis/google-cloud-java#15696]), and [#2607] tracks them.

## Alternatives declined

- **The unprefixed `opentelemetry-tracing.enabled`.**
  On a table used only as a source that reads a table directly it would be accepted and record nothing, which is the outcome `ClientTracing` exists to prevent, and on any other table one key would turn tracing on in two processes, each needing its own instance.
- **Resolving the supplier inside the `FILE_LOADS` worker factory.**
  Workers are created lazily when a commit needs one, on the committer's thread or on the executor's, so user code would run once per worker and a no-op instance would surface only when a checkpoint completes.
- **Tracing the query source from the sink's setting, or in the sink's change.**
  The query runner resolves on the JobManager, where the `@Public` supplier's documented contract and the shared refusal messages assumed the TaskManager, so the source took its own switch once those were generalised ([#2558]).
- **Tracing the catalog.**
  The catalog has no job whose instance it could use.
- **`enableOpenTelemetryTracing` on the source builder.**
  It would read as tracing the source's Storage Read API calls as well, which this switch does not reach.
- **Accepting the source setting on a direct table read.**
  The read makes no REST call, so the setting would be accepted and record nothing.
- **A second `ClientTracing` constant for the source.**
  Its messages would differ from the sink's only in the components they name, and one constant naming both keeps the module's refusals in one place.
- **Naming the TaskManager or the JobManager in each connector's messages.**
  A module whose constant covers components on both, as BigQuery's does, would need both names in every message; the generic phrase covers every connector with its constant unchanged, and the components it names tell the reader which process runs them.
- **Tracing the Storage Read and Write clients through the same switch.**
  Split out as [#2553], which measured what each records.
- **Offering the Storage Read client's own switch.**
  For session creation and row streams it would record only spans of about a millisecond that end before the call is sent.
- **Creating the read session through the blocking method, to get its span.**
  It returns no future, so closing the enumerator could no longer cancel the call, and it would trace one call per planned read while the row streams stayed untraced.
- **Reading rows through the generated client, to get its spans.**
  The connector would have to replace the resumption that [ADR-0084] leaves to the enhanced client.
- **Offering gax's factory on the Storage Write clients to trace appends.**
  One span per connection says nothing about an append and is exported only when the connection ends.
  The default-stream path would also have to open a client of its own, and its pooled writers could not record into different instances.

## Evidence

Measured 2026-12-26 with google-cloud-bigquerystorage 3.42.0 and gax 2.94.0 (libraries-bom 26.97.0) against a local gRPC server that delayed each answer, one run ([measurement](https://github.com/flink-gcp/flink-connector-gcp/issues/2553#issuecomment-8083575466)):

| Client and setting | Call | Spans |
| --- | --- | --- |
| Read, its own switch | `createReadSessionCallable().futureCall(...)`, answered after 300 ms | two, of 0 and 1 ms |
| Read, its own switch | `createReadSession(...)`, answered after 300 ms | one of 308 ms, beside the two above |
| Read, its own switch | `readRowsCallable().call(...)`, three responses over 300 ms | two of 0 ms |
| Read, gax's factory | both calls | none |
| `BaseBigQueryReadClient`, gax's factory (`BigQueryStorageTracingTest`) | both calls | an operation and an attempt each, open while the call runs |
| Write, gax's factory | `GetWriteStream`, `FlushRows` | an operation and an attempt, each as long as the call |
| Write, gax's factory | three appends of 100 ms on one connection | one, as long as the connection |
| Write, gax's factory | two pooled writers whose clients have different instances | all in the first writer's instance |

The emulator path was not run separately.
Its read clients differ in the channel provider, which carries no tracing setting; its default-stream writer opens a client of its own and does not use the pool.

## Consequences

- The DataStream page documents what the spans carry, including the full URL and error messages, and the `traceparent` header sent for an unsampled span.
- A traced job submission that finds its job already there fails where an untraced one attaches: the client library re-fetches the job without its status, and its tracing then dereferences the missing status ([googleapis/google-cloud-java#15650]).
  The commit fails as a failed load does: on recovery the restored committables re-attach to the job by its id if it is running or succeeded and probe past it if it failed, and during a stop-with-savepoint the stop fails.
  The connector does not work around the library; the DataStream page documents the restart, and `BigQueryLoadJobRunnerTracingTest` fails when a release stops dereferencing the status, which is when that passage goes.
- A traced query job submission that finds its job already there fails for the same reason.
  The source's planning fails, and with it the job: with a random id the restarted attempt runs the query again under a new id, as any re-plan does, leaving a first job's result table in a named result dataset without the connector's expiration, and under `reuseQueryResultWithin` it looks for the job and judges it as any re-plan does ([ADR-0089]).
  An untraced submission attaches, since the source requires `queryLocation` and the library's look-up therefore names the job's location (ADR-0087's 2026-12-20 revision).
  The connector does not work around this either; the DataStream page documents it, and `BigQueryQueryRunnerTracingTest` fails on both paths when a release stops dereferencing the status.
- The query source's spans are recorded on the JobManager, and a job restored from a checkpoint that recorded the plan records none, since it runs no query.
- `BigQueryTableTracingITCase` shows that the emulator accepts the extra headers, so table-creation spans are covered offline; load-job spans are covered over a scripted transport, since `FILE_LOADS` has no emulator path.
  `BigQueryQuerySourceTracingITCase` covers a query job's spans against the emulator, through the builder's supplier and through the table option.

[#2453]: https://github.com/flink-gcp/flink-connector-gcp/issues/2453
[#2457]: https://github.com/flink-gcp/flink-connector-gcp/issues/2457
[#2553]: https://github.com/flink-gcp/flink-connector-gcp/issues/2553
[#2558]: https://github.com/flink-gcp/flink-connector-gcp/issues/2558
[#2607]: https://github.com/flink-gcp/flink-connector-gcp/issues/2607
[googleapis/google-cloud-java#15650]: https://github.com/googleapis/google-cloud-java/issues/15650
[googleapis/google-cloud-java#15695]: https://github.com/googleapis/google-cloud-java/issues/15695
[googleapis/google-cloud-java#15696]: https://github.com/googleapis/google-cloud-java/issues/15696
[ADR-0084]: 0084-the-bigquery-read-path-is-bounded-and-explained-and-the-clients-own-resumption-is-the-loop.md
[ADR-0089]: 0089-a-query-job-is-reused-under-a-name-keyed-id-inside-an-opt-in-window.md
[ADR-0128]: 0128-an-enumerators-closeable-seam-is-minted-per-enumerator.md
[ADR-0208]: 0208-grpc-channels-run-on-a-connector-owned-event-loop-group.md
[ADR-0133]: 0133-a-table-option-value-the-builder-rejects-is-renamed-to-its-option-key.md
[ADR-0137]: 0137-a-cross-connector-name-diverges-only-to-name-a-real-difference.md
[ADR-0214]: 0214-pubsub-tracing-records-into-a-taskmanagers-opentelemetry-instance-and-refuses-the-no-op-one.md
