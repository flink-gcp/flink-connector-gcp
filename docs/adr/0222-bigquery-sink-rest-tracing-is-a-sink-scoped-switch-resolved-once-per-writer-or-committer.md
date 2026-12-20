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

# ADR-0222: BigQuery sink REST tracing is a sink-scoped switch resolved once per writer or committer

- Status: Accepted
- Date: 2026-12-19
- Issues: [#2457], [#2553], [#2558]
- Modules: bigquery (`sink`, `sink.storage`, `sink.fileloads.committer`, `sink.tables`, `table`, `table.sink`), `flink-sql-connector-gcp-bigquery`
- Current behavior: `docs/content/docs/connectors/datastream/bigquery.md` § OpenTelemetry tracing;
  `docs/content/docs/connectors/table/bigquery.md` § Sink options;
  `docs/content/docs/reference/bigquery.md` § `BigQuerySink.builder()`

## Context

[ADR-0214] let the Pub/Sub connector enable its client library's OpenTelemetry tracing through the shared `OpenTelemetrySupplier` and `ClientTracing` checks, and [#2453] plans the same for every other connector.
The BigQuery REST client (`google-cloud-bigquery`) has its own switch, and the connector builds that client in several places that run in different processes.
The facts below were read from google-cloud-bigquery 2.79.0 (libraries-bom 26.96.0) and measured in `BigQueryRestTracingTest`, `BigQueryLoadJobRunnerTracingTest` and, against the emulator, `BigQueryTableTracingITCase`.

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

## Decision

**The sink builder gains `enableOpenTelemetryTracing()` and `enableOpenTelemetryTracing(OpenTelemetrySupplier)`, and the table gains `sink.opentelemetry-tracing.enabled`.**
The builder methods keep the name every connector gives them ([ADR-0137]).
The table key is direction-prefixed, unlike Pub/Sub's: [ADR-0214] left its key unprefixed because one setting governs both directions of a Pub/Sub table, and a BigQuery table's source runs its REST calls on another process, so it cannot share the sink's setting.
The module already splits a direction-dependent setting this way (`scan.parent-project`, `sink.parent-project`).
`BigQueryTracing.TRACING` holds the checks, one constant for the module as Pub/Sub's is: when [#2558] adds the query source, it widens the components the constant's messages name rather than adding a second constant.
The SQL connector jar refuses the option when the statement is planned and the builder in `build()`, as [ADR-0214] decided for Pub/Sub.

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

## Alternatives declined

- **The unprefixed `opentelemetry-tracing.enabled`.**
  On a table used only as a source it would be accepted and record nothing, which is the outcome `ClientTracing` exists to prevent.
- **Resolving the supplier inside the `FILE_LOADS` worker factory.**
  Workers are created lazily when a commit needs one, on the committer's thread or on the executor's, so user code would run once per worker and a no-op instance would surface only when a checkpoint completes.
- **Tracing the query source and the catalog in this record.**
  The query runner resolves on the JobManager, where the `@Public` supplier's documented contract and the shared refusal messages assume the TaskManager; a separate source switch for it, with those generalised, is [#2558].
  The catalog has no job whose instance it could use.
- **Tracing the Storage Read and Write clients through the same switch.**
  Their libraries trace differently, and what one span would cover is unmeasured; [#2553] investigates.

## Consequences

- The DataStream page documents what the spans carry, including the full URL and error messages, and the `traceparent` header sent for an unsampled span.
- A traced job submission that finds its job already there fails where an untraced one attaches: the client library re-fetches the job without its status, and its tracing then dereferences the missing status ([googleapis/google-cloud-java#15650]).
  The commit fails as a failed load does: on recovery the restored committables re-attach to the job by its id if it is running or succeeded and probe past it if it failed, and during a stop-with-savepoint the stop fails.
  The connector does not work around the library; the DataStream page documents the restart, and `BigQueryLoadJobRunnerTracingTest` fails when a release stops dereferencing the status, which is when that passage goes.
- `BigQueryTableTracingITCase` shows that the emulator accepts the extra headers, so table-creation spans are covered offline; load-job spans are covered over a scripted transport, since `FILE_LOADS` has no emulator path.

[#2453]: https://github.com/flink-gcp/flink-connector-gcp/issues/2453
[#2457]: https://github.com/flink-gcp/flink-connector-gcp/issues/2457
[#2553]: https://github.com/flink-gcp/flink-connector-gcp/issues/2553
[#2558]: https://github.com/flink-gcp/flink-connector-gcp/issues/2558
[googleapis/google-cloud-java#15650]: https://github.com/googleapis/google-cloud-java/issues/15650
[ADR-0137]: 0137-a-cross-connector-name-diverges-only-to-name-a-real-difference.md
[ADR-0214]: 0214-pubsub-tracing-records-into-a-taskmanagers-opentelemetry-instance-and-refuses-the-no-op-one.md
