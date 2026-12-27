---
title: Flink BigQuery Connector for the DataStream API
linkTitle: BigQuery
description: "Read BigQuery into Apache Flink and write streams back with the DataStream API, through the Storage Write API or batch load jobs, which are free on the shared slot pool."
type: docs
weight: 10
---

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

# BigQuery Connector

The `flink-connector-gcp-bigquery` module provides a bounded [source](#source) and a [sink](#sink) for Apache Flink.
The source reads tables and query results through the Storage Read API.
The sink offers a unified, `BigQueryIO`-style write API over the Storage Write API and GCS-staged load jobs.
Experimental [CDC writes](#change-data-capture) apply upserts and deletes to tables with a BigQuery primary key, using only the at-least-once default-stream write method.
The [Table API / SQL connector]({{< relref "docs/connectors/table/bigquery" >}}) also supports bounded reads, writes, and CDC ingestion.

The sink builder dispatches to a write-method implementation at job-graph construction time:

{{< java-snippet file="BigQueryConnectorOverview.java" tag="bigquery-connector-overview" >}}

Per-feature implementation status is tracked in the
[module README]({{< param BookRepo >}}/blob/main/flink-connector-gcp-bigquery/README.md).

## Lineage

The Source and all three Sink implementations returned by the public builders implement Flink's `LineageVertexProvider`.
A configured table has namespace `bigquery` and name `{project}.{dataset}.{table}`.
Its `gcp` facet retains the configured project, dataset and table components, including decorators and case, with resource kind `bigquery-table`.

A `table(...)` source reports its configured input and boundedness.
With `materializeViews()`, the input remains the explicitly named table or view; lineage does not discover the view's dependencies or report its materialized result.
Projection, row restrictions and snapshot settings do not change the input identity.
A `query(...)` source returns an empty dataset list: SQL text, query location, the billing project and `queryResultDataset(...)` do not establish its input tables.

All write methods report the effective fixed table set with `table(...)`, including default-stream CDC.
A later `destinationResolver(...)` with a user-defined resolver makes the destination unknown, even if the user resolver always returns the same table; a later `table(...)` restores the fixed identity.
Unknown destinations produce an empty dataset list.
Stream names, staging objects, temporary tables and load-job identifiers are not reported as output datasets.

Metadata extraction reads configuration only and performs no authentication, client creation, RPC, serialization, deserialization or destination resolution.
Flink 2.3 and 2.4 extract this metadata into lineage graphs; Flink 1.20 supports direct inspection through the same connector API but does not deliver it automatically to FLIP-314 listeners.
See [Lineage]({{< relref "docs/connectors/lineage" >}}) for the listener API, SQL class loader configuration and coverage limits.

## Credentials

By default every BigQuery and Cloud Storage client uses application-default credentials (ADC).
Set `serviceAccountKeyFile(...)` to use one service-account JSON key file instead:

{{< java-snippet file="BigQueryConnectorCredentials.java" tag="bigquery-connector-credentials-sink" >}}

Only the path enters the job graph.
The key file is read when a writer or committer first creates a client, so the JobManager does not
need to read it while the graph is assembled.
The same path must exist on every TaskManager that can run a sink writer or committer, including
after failover or rescaling.

The configured service account applies to every sink-side client: Storage Write API default and
buffered streams, REST table administration and schema reconciliation, BigQuery load jobs, and GCS
staging under `FILE_LOADS`.
`FILE_LOADS` uses that one identity for both BigQuery and GCS.
Only service-account JSON is accepted; user credentials and other credential JSON types fail when
the runtime first loads the file.
Load failures omit the path and parser cause so mounted-secret names and credential material do not
enter task failures.

`serviceAccountKeyFile(...)` cannot be combined with either emulator endpoint.
Emulator connections remain credential-free.

Sources use the same `serviceAccountKeyFile(...)` spelling:

{{< java-snippet file="BigQueryConnectorCredentials.java" tag="bigquery-connector-credentials-source" >}}

The configured identity applies to the Storage Read clients that create the read session and open
its streams, and to the REST client that runs `query(...)` or `materializeViews()`.
Source planning creates the read session on the JobManager, and query/view materialization runs
there too; assigned streams open on TaskManagers.
The same key file must therefore exist at the configured path on the JobManager and every
TaskManager, including after failover or rescaling.
It is still loaded lazily when each process first opens its client, never while the source graph is
assembled.

API notes:

- `BigQueryProtoSerializationSchema` is an abstract class exposing `getDescriptor(TableDestination)` in
  addition to `serialize`, so the sink can derive table/stream schemas *before* the first record
  of a destination (table auto-creation, write-stream and load-job schemas). Protobuf
  `Descriptor`s are not Java-serializable — obtain them statically or lazily, don't store them in
  instance fields.
- `serialize` returning `null` **skips** the record — it is written nowhere, is not a failure, and
  never reaches the failure handler — which is how a filter that depends on the row being built
  belongs in the serializer rather than upstream of the sink. Every serializer in this connector
  family reads `null` that way, and all three write methods honour it. A skip is counted by
  [`recordsSkipped`](#metrics), the only thing that reports it: a serializer skipping every
  record would otherwise leave an empty table under a green job. The destination is resolved
  *before* the serializer runs, so a record the serializer would skip still needs either a
  `TableDestination` or an explicit `UnroutableRecord` result.
- A custom serializer that builds a protobuf message can also implement
  `ProtoRowMessageProvider`, with the serializer's own type argument, and return that message
  from `serializeToMessage`. `FILE_LOADS` then converts the message directly instead of parsing
  the bytes `serialize` would return. The built-in serializers implement the interface, so a
  serializer that delegates to one of them, for example one picking a
  `ProtoMessageSerializationSchema` per message type, forwards `serializeToMessage` as it forwards
  `serialize`. Which of the two methods the sink calls depends on the write method and on whether
  additional or write-only fields are configured, so both must produce the same row, and `null`
  skips the record from either. The message is used as it is only when its descriptor is the very
  instance `getDescriptor` returns for the destination and it carries no unknown field, so a
  wrapper forwards `getDescriptor` too. Any other message is encoded and its bytes are handled as
  the byte path handles them, which costs the saving. A message that leaves unset a field its
  protobuf descriptor declares `required` is refused as its bytes would be. A serializer that only
  produces bytes keeps the byte path.
- `DestinationResolver.resolve(element, context)` receives the writer context (event timestamp,
  watermark) so time-based routing such as daily tables is expressible. Resolvers run per record:
  cache and reuse `TableDestination` instances. A deterministic record-specific routing failure
  can return `UnroutableRecord.of(payloadBytes, reason)` for the configured failure handler. A
  bare `null` or an unexpected resolver exception is always fatal.
- `ProtoMessageSerializationSchema.of(MyMessage.class)` is the built-in serializer for records that
  already are protobuf messages. The BigQuery schema is derived from the message descriptor; see
  [Protobuf messages](#protobuf-messages) for the type mapping and for `ProtoSchemaOptions`.
- `AvroRecordSerializationSchema.of(schema)` is the built-in serializer for Avro records — both
  `GenericRecord` and generated `SpecificRecord` streams, since it accepts `IndexedRecord`. The
  BigQuery schema is derived from the Avro writer schema; see [Avro records](#avro-records) for
  the type mapping and for `AvroSchemaOptions`.
- `JsonDocumentSerializationSchema.of(schema)` is the built-in serializer for records that are JSON documents, as
  text. JSON carries no schema, so the destination schema is supplied rather than derived; see
  [JSON records](#json-records).
- `TableDestination` is pure table identity (`equals`/`hashCode` over project/dataset/table);
  per-destination creation metadata (partitioning, clustering) is supplied through
  `TableCreateOptionsProvider` so destination identity stays stable as a cache/connection key.

## Regional and private endpoints

Every client reaches its API's global endpoint unless a production endpoint names another one.
BigQuery splits its traffic across three APIs on separate hosts, so the builders take one endpoint per API:

| Setting | API | Clients that follow it |
|---|---|---|
| `endpoint(...)` | BigQuery Storage API (gRPC), such as `bigquerystorage.us-central1.rep.googleapis.com` | The source's read session and read streams, and the sink's Storage Write API connections, default and buffered streams alike |
| `restEndpoint(...)` | BigQuery API (REST), such as `bigquery.us-central1.rep.googleapis.com` | The source's query job and view look-up, and the sink's table creation, schema reconciliation, CDC table contract, and under `FILE_LOADS` its load jobs, location look-ups and temporary tables |
| `FileLoadsOptions.stagingEndpoint(...)` | Cloud Storage (JSON API), such as `storage.us-central1.rep.googleapis.com` | The `FILE_LOADS` staging uploads and their deletion |

The clients reach each endpoint over TLS with the job's credentials, so the endpoint is a regional endpoint or a Private Service Connect endpoint, never an emulator.
It is written as `host`, `host:port`, `https://host` or `https://host:port`, with an IPv6 address in brackets, and a value without a port takes 443.
The setter refuses `http://`, any other scheme, a path, user information, a port outside 1..65535, and a host that is not a host name of ASCII letters, digits, hyphens and dots or an IP address.
No host suffix is required, because a Private Service Connect endpoint's name is the operator's own, and no endpoint is derived from another for the same reason.

{{< java-snippet file="BigQueryConnectorEndpoint.java" tag="bigquery-connector-endpoint-sink" >}}

A configuration that would move only some of the clients a source or sink opens is refused when it is built, because the clients left on the global endpoint would carry part of the job's data outside the region unnoticed:

- **A `table(...)` source** reads through the Storage Read API alone, so `endpoint(...)` is all it takes. It refuses `restEndpoint(...)`, as it refuses `emulatorRestEndpoint(...)`, because it makes no REST call.
- **A `query(...)` source, or one with `materializeViews()`**, requires both `endpoint(...)` and `restEndpoint(...)`.
- **A Storage Write API sink** requires both `endpoint(...)` and `restEndpoint(...)`. It reaches the REST API only for part of its work, such as creating a missing table, reconciling a schema or managing a CDC table, so a sink with one endpoint could pass every test and still send that part to the global endpoint later; one endpoint alone is therefore refused.
- **A `FILE_LOADS` sink** requires `restEndpoint(...)` and `stagingEndpoint(...)` together. It opens no Storage API client, so `endpoint(...)` has no effect there; it is accepted beside the other two, as a catalog carries it into every table, and refused alone.

{{< java-snippet file="BigQueryConnectorEndpoint.java" tag="bigquery-connector-endpoint-file-loads" >}}

A production endpoint is refused beside either emulator endpoint, and `serviceAccountKeyFile(...)` combines with it as it does with the global endpoints.
Whoever sets an endpoint therefore chooses where the job's access token is sent: the clients present the configured or application-default credentials to that host, and any host with a valid certificate for its name receives them, even when the request then fails.
The connector checks the value's form, not who may set it, so an endpoint is a setting for the job's authors, and a SQL deployment that lets untrusted users write `OPTIONS` hints on catalog tables lets them redirect the catalog identity's credentials.
Flink's `table.dynamic-table-options.enabled = false`, set where those users cannot change it in their session, refuses hints only on the tables a statement reads: measured on Flink 1.20.6 and 2.2.1, a hint on an `INSERT` target still reaches the sink whatever the option's value, so such a deployment has to keep those users' hints from setting an endpoint on the tables they write to by other means, such as by checking their statements before they reach Flink.
The endpoint moves the API calls only, not the requests the credentials make to obtain an access token, and not the reads BigQuery itself makes of the staged `gs://` files a load job names; a network that admits only the API endpoints must still let the token requests through.

Google documents BigQuery's regional endpoints for a list of single regions, not for the `US` and `EU` multi-regions, and for operations on resources stored in the endpoint's own location; an endpoint does not restrict creating resources elsewhere.
Cloud Storage's regional endpoints also serve the `US` and `EU` multi-regions.
The connector does not check that the endpoint's region matches the dataset, the query location or the staging bucket, and leaves a mismatch to the service, which answers it differently at each API (measured on 2026-12-12 with `us-east1` endpoints against a `us-central1` dataset and bucket):

- **The Storage Read API and a REST table creation** answer `NOT_FOUND`, naming the dataset.
- **The Storage Write API** answers the same masked `PERMISSION_DENIED` ("... (or it may not exist)") it gives for a missing table. With the REST endpoint in the dataset's region, the sink under `CREATE_IF_NEEDED` takes it for a missing table, attempts a creation that the REST API answers with a conflict, and fails only once its recovery budget is spent, which took 57 to 69 seconds; under `CREATE_NEVER` the default-stream sink fails at its first append and the exactly-once sink when it opens its buffered stream. The sink keeps that repair, which a table another writer has just created needs while it propagates, and with an endpoint configured, a failure of the writers or the exactly-once committer that ends on the masked denial names the endpoint as a possible cause ([A missing table does not say `NOT_FOUND`](#a-missing-table-does-not-say-not_found)); one that ends on a refused table creation names the creation's missing permission instead.
- **The query jobs of `query(...)` and `materializeViews()`**, the CDC jobs and a `FILE_LOADS` load job at another region's REST endpoint were not measured.
- **Cloud Storage** answers `404` naming the endpoint's location.

With a staging endpoint, staged files are deleted one request per object rather than in JSON batch requests.
Cloud Storage's regional endpoints refuse batch requests: measured on 2026-12-12, a batch delete sent to `storage.us-central1.rep.googleapis.com` was answered `404 Invalid batch request URL path` and deleted nothing, while the same request sent to the global endpoint deleted its object.
The connector does not tell a regional endpoint from a Private Service Connect one, so every configured staging endpoint takes the one-request-per-object path, and each of the `maxConcurrentStagingDeleteBatches` slots then sends its objects one after another, which takes longer than one batch request.
An upload opened at a regional endpoint was given a session URL on the same host, so its chunks stay on that endpoint.

The default-stream sink keeps the client library's connection pool with an endpoint set.
The client library keys the pool by endpoint as well as by location and credentials, so writers sent to different endpoints never share a connection, even within one TaskManager ([ADR-0029]({{< param BookRepo >}}/blob/main/docs/adr/0029-the-builder-takes-two-emulator-endpoints-one-per-transport.md), [ADR-0213]({{< param BookRepo >}}/blob/main/docs/adr/0213-connectors-reach-a-configured-production-endpoint-over-tls.md)).

## OpenTelemetry tracing

The BigQuery client library can record OpenTelemetry spans for the calls it makes to the BigQuery API (REST).
`enableOpenTelemetryTracing()` on `BigQuerySink.builder()` turns that on for the sink, and so does `'sink.opentelemetry-tracing.enabled' = 'true'` on a [table]({{< relref "docs/connectors/table/bigquery" >}}#sink-options).
`enableQueryOpenTelemetryTracing()` on `BigQuerySource.builder()` turns it on for a source that runs a query, and so does `'scan.query-opentelemetry-tracing.enabled' = 'true'` on a [table]({{< relref "docs/connectors/table/bigquery" >}}#source-options).
The two are separate because the sink's calls run on the TaskManagers and the source's on the JobManager, each recording into its own process's instance.
Left unset, the client records no spans.

### What the sink traces

The traced calls are the sink's REST calls: table creation, schema look-ups and updates, the CDC table contract, and under `FILE_LOADS` the load, copy and query jobs, their polling, the location look-ups and the temporary tables.
Some of the sink's traffic stays untraced.
The conditional label update that moves a CDC table between states is sent outside the client library, so the library's tracing never sees it.
The Storage Write API connections and the Cloud Storage staging of `FILE_LOADS` belong to other client libraries, which this setting does not reach.
The connector has no tracing setting for the Storage Write API either, because its client library can record a span for a whole connection but none for an append.
A source's calls are traced only by the source's own setting.

### What the query source traces

The traced calls are the REST calls a [`query(...)` or `materializeViews()`](#reading-a-query-or-a-view) source makes to run its query: the view look-up, the query job's submission and its polling, the look-ups of a previous attempt's job under [`reuseQueryResultWithin(...)`](#reusing-the-query-job-across-a-failover), and the look-up and expiration of a result table in a named `queryResultDataset(...)`.
The Storage Read API session and streams that read the rows belong to another client library, which this setting does not reach.
The connector has no tracing setting for them either, because the client the connector reads through records spans that end before the call is sent.
A source reading a `table(...)` without `materializeViews()` makes no REST call, so the builder refuses the method there and the table refuses the option, rather than accepting a setting that would record nothing.

These calls run in the source's split enumerator, so their spans are recorded on the JobManager.
A job restored from a checkpoint that recorded the source's plan reads the session that plan created and runs no query, so it records nothing; one restored from a checkpoint taken before planning finished plans, and records, again.

### Where the instance comes from

Without an argument, the client records into the global OpenTelemetry instance of the process that makes the calls, which `GlobalOpenTelemetry.get()` returns there: each TaskManager for the sink, and the JobManager for the query source.
An [OpenTelemetry Java agent](https://opentelemetry.io/docs/zero-code/java/agent/) attached to those JVMs, for example through `env.java.opts.taskmanager` or `env.java.opts.jobmanager`, provides that instance, and so does code that registers a global SDK in that process before the job's BigQuery sink writers and committers, or its source's split enumerator, start.
Such code must run in the class loader the connector loads the OpenTelemetry API from, which is the job's own when the job jar bundles the API, as the plain artifact's dependencies do.
A global the job's `main()` registers does not reach a TaskManager in another JVM, because `main()` runs on the client or the JobManager.

`enableOpenTelemetryTracing(OpenTelemetrySupplier)` and `enableQueryOpenTelemetryTracing(OpenTelemetrySupplier)` record into an instance the job supplies instead.
`OpenTelemetrySupplier` is in the `io.github.flink.gcp.connector.base.tracing` package of `flink-connector-gcp-base`, which the plain artifact depends on.
The supplier is serialized with the job and called where the calls are made.
On the TaskManager, each Storage Write API writer calls it once as it starts, and under `FILE_LOADS` each committer calls it once as it is created, whose commit workers then share the instance; a `FILE_LOADS` writer only stages files and does not call it.
On the JobManager, the query source calls it when its split enumerator makes its first REST call, and keeps the client built from the instance for as long as the JobManager keeps the source object.
Under the default scheduler, an enumerator rebuilt after a failover reuses that client and does not call the supplier again; the adaptive scheduler deserializes a new source object at every restart, as a new JobManager does, and its enumerator calls the supplier again if it has to plan again, as does the next call after one that the supplier failed.
The source's readers do not call it.
The connector never closes the instance, so the supplier must return one that outlives the writer, committer or enumerator, such as one held in a static field; the [tracing page]({{< relref "docs/connectors/tracing" >}}#an-instance-the-job-supplies) describes what such an SDK needs on a session cluster.

An instance with a no-op tracer provider is refused with a message naming the cause: a writer or committer that receives one fails to start, and a query source's enumerator fails its planning, which fails the job.
That is what the global instance is when no agent is attached and nothing registered one, and tracing that was asked for and then records nothing would otherwise go unnoticed.

The SQL connector jar relocates the OpenTelemetry API, so neither an agent nor an SDK outside the jar can reach the instance its client would record into.
The options and the builder methods are refused there when the job is planned; use the plain `flink-connector-gcp-bigquery` artifact with its dependencies for tracing.

### What the client records

The spans are the client library's, and their names and attributes may change with it.
A call such as table creation records three nested spans: one named after the API method, such as `com.google.cloud.bigquery.BigQuery.createTable`, one for the library's retry helper, and one for the request, of kind `CLIENT`, such as `com.google.cloud.bigquery.BigQueryRpc.createTable`.
A query, which the CDC table contract runs, records further method spans above them.
When the library retries a failed request, each attempt adds a request span under the same two outer spans; a call the connector itself retries records all three again.
The connector polls a job with one `getJob` call at a time, so a `FILE_LOADS` job or a source's query job records a span per poll and no span covers the whole time the job runs.

The spans carry resource names, job ids and locations, and the request span carries the full request URL, with only its user information and five named query parameters, such as signatures, redacted.
A request the service answers with an error marks its span as an error and carries the service's error message and its error reason, or the HTTP status code when it gives none, as attributes rather than as an exception event; a request that fails without a response records the exception.
The library's own documentation advises reviewing these contents before exporting them.

A traced call also sends its span's context to BigQuery in a `traceparent` request header.
It does so whenever the context is valid, which includes a span the sampler does not record.

### A `FILE_LOADS` recovery the tracing breaks

Under `FILE_LOADS`, a job submission can find a job of the same id already there, as when the response to an earlier submission was lost or a previous attempt's committer is still submitting.
Untraced, the client library fetches that job and the committer attaches to it.
Traced, the library's tracing fails on the job it fetches, which carries no status ([googleapis/google-cloud-java#15650](https://github.com/googleapis/google-cloud-java/issues/15650)).
The commit then fails as a failed load does, and the restart is one an untraced sink does not make.
On recovery the restored committables are committed again, as [File loads](#file-loads) describes: they re-attach to the job by its id if it is running or succeeded, and probe past it if it failed. A conflict during a stop-with-savepoint fails the stop, with the consequences described there.

### A query job submission the tracing breaks

The query source names every job it submits, so the client library meets the same conflict there.
It happens when the response to a submission is lost and the library's retry finds the job the first request created, or, under [`reuseQueryResultWithin(...)`](#reusing-the-query-job-across-a-failover), when another attempt submits the same id after this one looked for it.
Untraced, the library fetches the job and the source attaches to it.
Traced, the library's tracing fails on the job it fetches, for the same reason as above.
The source's planning then fails, and with it the job, which an untraced source would not do; the job then restarts as its restart strategy allows.

What a restart costs depends on the job id.
With the default random id, the restarted attempt runs the query again under a new id, as any re-plan does, while the first job runs on in BigQuery; [Reusing the query job across a failover](#reusing-the-query-job-across-a-failover) describes what a repeated query costs.
In a named `queryResultDataset(...)`, the first job's result table is then never given the connector's one-day expiration, and it stays until the dataset's default table expiration, if one is set, or until someone removes it.
Under `reuseQueryResultWithin(...)`, the restarted attempt looks for the job under its id and judges it as that section describes.
The connector does not work around the library in either case.

## Source

`BigQuerySource` reads a table through the **Storage Read API** — the same gRPC service the
`STORAGE_API_*` write methods use, in the other direction. It is a FLIP-27 source and declares
`Boundedness.BOUNDED`, which is not the same as batch-only: it runs inside a STREAMING pipeline and
finishes once the table has been read, which is what a dimension-table broadcast join needs. There
is no runtime-mode guard, unlike `FILE_LOADS` on the sink side.

{{< java-snippet file="BigQueryConnectorSource.java" tag="bigquery-connector-source" >}}

**The public contracts place bytes-read accounting on `ReadRows`, not session creation.**
BigQuery records [`scanned_bytes` on `ReadRows` audit entries](https://cloud.google.com/bigquery/docs/reference/storage#monitor_storage_read_api_use)
and uses that value to calculate the read's analysis cost, while it classifies
[`CreateReadSession` as a control-plane metadata operation](https://cloud.google.com/bigquery/quotas#storage_read_api).
If a `ReadRows` call fails or is cancelled, its
[metered usage includes the data read before it stopped](https://cloud.google.com/bigquery/pricing#storage_read_api_pricing).
This source follows session creation with `ReadRows`, so its use can still incur analysis charges.
Because BigQuery stores columns separately, a job that reads a wide table to use two of its columns
meters the rest as bytes read unless it says so with [`selectedFields`](#push-down).

### Fetch memory

Each fetch stops at the first of two independent limits:

- [`maxRecordsPerFetch`]({{< relref "docs/reference/bigquery" >}}#bigquerysourcebuilder) defaults
  to 10,000 rows and bounds small-row batches and checkpoint cadence;
- [`maxBytesPerFetch`]({{< relref "docs/reference/bigquery" >}}#bigquerysourcebuilder) defaults to
  8 MiB of serialized Avro rows and bounds batches whose rows are wide or variable-width.

The byte value is a target, not a hard heap limit.
The reader decodes the row that determines whether it fits, keeps that one row for the next fetch,
and always emits a row larger than the target by itself so it cannot enter a zero-progress loop.
Serialized bytes are also not the decoded Java object's heap size.

There are two larger scopes around the batch.
`AvroRowCursor` retains the current Storage Read response block, which can carry about 128 MiB,
while it resumes the block between fetches.
Flink can retain up to `(source.reader.element.queue.capacity + 2)` fetched batches around the task
thread; that queue capacity is 2 by default, so the default target represents up to about 32 MiB of
serialized rows per active source reader in those batches, plus one deferred row and the response
block.
An oversized row can raise one batch above that estimate, and decoded objects can occupy more heap
than their serialized form.
Source parallelism multiplies the per-reader envelope, and several source subtasks in one
TaskManager share that JVM's heap.

Use [`selectedFields`](#push-down) to avoid transferring columns the job does not need and
[`rowRestriction`](#push-down) to remove rows before the read session sends them.
Table API projection pushdown maps retained columns, and the fields of a `ROW` column a query reads without a `WHERE` clause, to `selectedFields`.
Table API filter pushdown maps its conservative supported subset to `rowRestriction`, while every
original predicate remains a Flink residual.
`scan.row-restriction` remains the explicit BigQuery-native filter surface and is combined with a
generated restriction using parenthesized `AND`.
No batch-size metric is registered because measuring decoded heap on the per-row path would itself
distort the allocation this guard is meant to contain; the existing `bytesRead` metric reports
response bytes received instead.

### Splits, offsets and recovery

A **split is one `ReadStream` of the read session, plus the number of rows already consumed from it**.
Restoring re-issues `ReadRows` at that offset, which is the API's own resume mechanism rather than
anything this connector invents. Three facts hold it together:

- The **read session is created once per plan**, by the enumerator, guarded by a checkpointed flag
  so a restore of the plan adopts the existing session instead of creating a second one. A second
  session would pin a second snapshot of the table, and a failed-over job would silently read the
  table as of two different instants. `readSessionsCreated` reports the same fact at runtime. The
  guard is the checkpointed flag, so a failover that rebuilds the enumerator from a checkpoint taken
  before planning finished, or from none, plans afresh: at a new snapshot, unless `snapshotTime(...)`
  is set. That is correct because the readers restarted with no splits either and nothing survives
  from the first session.
- The offset advances **once per successfully deserialized row**, after every synchronous output
  has reached the source output.
  It advances by one whether the row emitted zero, one, or many records, because it counts input
  rows consumed rather than output records.
  If deserialization or downstream collection fails, the offset does not advance.
  A retry therefore replays that input row; if an earlier output from the same row had already
  reached downstream before a later output failed, the earlier output can be duplicated.
- A stream's rows arrive in BigQuery's **storage order, not the table's**, and an offset is a
  position in that order (measured 2026-08-09). Nothing downstream should read order into it.

A checkpoint can be taken between the last row of a stream being emitted and the reader recording
the stream as finished, which leaves a restored split at exactly the stream's row count — a position
the proto documents as undefined (*"Requesting a larger offset is undefined"*). Measured
2026-08-09: BigQuery ends such a read with no rows and no error, and that is the whole of the
handling — the restored split is opened like any other and reported finished after one empty call.
Nothing marks such a split in advance, because nothing can: Flink removes a split's state before
telling the reader the split finished.

### Assignment and stream count

Assignment is **pull-based**: a reader holds one stream at a time and asks for the next as soon as it
finishes one, so a subtask that draws a small stream goes back for more work instead of idling. That
is what stands in for the API's `SplitReadStream`, which FLIP-27 has no hook for and this connector
never calls.

The enumerator keeps no record of which subtask holds which stream: every question such a ledger
would answer is answered instead by what the enumerator is handed — a request, or a returned stream.
That is deliberate. The reference implementation this design was drawn from records a *critical data
loss bug in reader split handling* in its own change log, fixed by signalling no-more-splits per
reader and removing completed readers from its queue — assignment and completion is where a
hand-written enumerator goes wrong quietly, and the per-reader half of it is something Flink's
coordinator already does.

Flink keeps one thing the connector does not: its coordinator suppresses a further request from a
subtask it has already told there are no more splits, and clears that flag only when the subtask is
reset. Since a reset is also what returns a failed reader's streams, a returned stream is always
reachable by the subtask that comes back for it — but a *different* subtask that already finished
will not pick it up.

How many streams a session has is **BigQuery's decision**, shaped by two knobs. Measured 2026-08-09:

| Request | 910 GB table | 23 GB table | 6 MB table |
|---|---|---|---|
| neither knob set | 936 streams | 138 | 1 |
| `maxStreamCount(3)` | 3 | 3 | 1 |
| `preferredMinStreamCount(5000)` | 936 | 552 | 1 |

So `maxStreamCount` is a cap that is honoured downwards and **never a floor**: a small table is read
by a single stream however many are asked for, and capping below the job's parallelism leaves
subtasks idle. `preferredMinStreamCount` is a best-effort request for more. Asking for more streams
than there are subtasks is how this source gets its elasticity. A `preferredMinStreamCount` above
`maxStreamCount` is rejected by the builder, because BigQuery rejects it too.

### Push-down

`selectedFields`, `rowRestriction` and `snapshotTime` are fields of the read session, so BigQuery
applies them before anything is transferred. What that saves differs between the two:
`selectedFields` leaves whole columns, or the unnamed fields of a `STRUCT` named by a dotted path such as `address.city`, out of the metered bytes-read usage;
`rowRestriction` always saves the transfer, and saves scanning too where the restriction lands on a
partitioning or clustering column.
The Table API source maps `selectedFields` onto `SupportsProjectionPushDown` and a conservative
predicate subset onto `SupportsFilterPushDown`.

A table that requires a partition filter enforces it on the read session as on a query: BigQuery
refuses a session whose `rowRestriction` does not constrain the partitioning column, and the job
fails when the source starts, in its planning call, with BigQuery's message, which names the column,
as the cause.
Measured on 2026-11-17, a restriction on another column alone was refused, and so was one that joined
the partitioning column to another with `OR`, while one that joined them with `AND` was read.
A table partitioned on ingestion time takes the restriction on `_PARTITIONTIME`, or on
`_PARTITIONDATE`, which BigQuery defines only for daily partitioning: on 2026-11-18 a query naming it
on an hourly table was refused as an unrecognized name.
The restriction should add `OR _PARTITIONTIME IS NULL`: rows the Storage Write API wrote recently can
still have a NULL `_PARTITIONTIME`, and a read restricted to a recent `_PARTITIONDATE` right after a
default-stream write returned none of its two rows, without an error.

Literal comparisons are generated for integer, `DATE`, `DECIMAL`, `FLOAT`, `DOUBLE`, `BYTES` / `VARBINARY`, `BINARY(n)`, `TIME(0..3)`, `TIMESTAMP(0..6)`, and `TIMESTAMP_LTZ(0..6)` columns.
For `BINARY(n)`, the Table source preserves the source array's actual length and translates direct field/literal comparisons and null checks.
Predicates with a remaining cast stay in Flink; a folded literal cast uses its resulting bytes.
The [Table reference]({{< relref "docs/connectors/table/bigquery" >}}#source) describes the fixed-length comparison boundary.
`BOOLEAN` accepts equality and inequality, BigQuery `STRING` accepts equality, and those supported
column types also accept `IS NULL` and `IS NOT NULL`.
An `AND` can contribute a subset of its children as a necessary condition for the whole expression.
An `OR` contributes only when every branch translates.
String inequality and ordered string comparisons are not translated.
Decimal and Flink `FLOAT` restrictions use weaker necessary bounds to cover declared-scale
rounding and BigQuery `FLOAT64`-to-Flink-`FLOAT` narrowing, respectively.
Temporal restrictions cover the source's truncation to the declared precision, while timestamp precision 6 uses the literal directly.
Unaligned or out-of-range temporal literals remain with Flink.
Binary literals preserve arbitrary bytes; ordered binary comparisons use unsigned lexicographic order.
The [Table source reference]({{< relref "docs/connectors/table/bigquery" >}}#source) describes the precision bounds and Flink's version-dependent SQL `TIME` precision.

BigQuery `JSON` and `GEOGRAPHY` string equality is unsupported.
Planning does not fetch the BigQuery schema, so a Flink `STRING` declaration cannot identify an
unsupported `JSON` or `GEOGRAPHY` column before the Storage Read session is created; BigQuery can
reject the generated restriction at that point.
A collated `STRING` equality can admit additional rows, which the Flink residual removes.
Fixed-length character columns, nested fields,
complex types, field-to-field comparisons, casts, and functions are not translated.

Every generated restriction is a necessary condition for the Flink predicate; otherwise BigQuery
could discard a matching row before Flink sees it.
Every pushed predicate also remains a Flink residual, so Flink rejects any returned row that does
not satisfy its own predicate semantics.
Identifiers are derived from the physical schema and quoted as GoogleSQL identifiers, while
literals are emitted by logical type and escaped before they enter the generated expression.
An explicit `rowRestriction` is parenthesized separately and combined with the generated
restriction using `AND`.
The connector admits each generated restriction only while the combined UTF-8 expression remains
within the Storage Read API's 1 MB limit.
Within an `AND`, the connector visits children in their original order, skips unsupported or oversized children, and still tries later children against the remaining budget.
An `OR` contributes only if every branch supplies a necessary condition and their combination fits; an `AND` inside a branch may contribute only its fitting children.
If an `OR` fails, its tentative conditions consume no budget for later filters.
The connector does not retry an earlier branch with fewer conditions to make a later branch fit.
Every original predicate remains with Flink for residual evaluation.

The connector selects the restriction before rendering its large literals, escaped identifiers, or compound text.
It counts UTF-8 bytes, escaping, operators, separators, and wrappers before allocating the final generated-text buffer.
The generated-text buffer uses space proportional to the admitted byte budget.
This does not impose a 1 MB heap limit on Flink's input expressions, traversal metadata, scalar conversion, or residual-filter lists.
`snapshotTime` remains an explicit option rather than a SQL translation.

`snapshotTime` is served from BigQuery's time-travel window, which is seven days by default: an
instant outside it is rejected when the session is created, with `INVALID_ARGUMENT: time travel
timestamp exceeds the maximum time travel duration of 168h` (measured 2026-08-09).

### Reading a query or a view

**The Storage Read API cannot read a view.** Not a logical one and not a materialized one — it reads
storage, and a view has none, so `CreateReadSession` against one answers `INVALID_ARGUMENT: request
failed: non-table entities cannot be read with the storage API` (measured 2026-08-10; a logical view
and a materialized view give the same code and the same words). Pointing `table(...)` at a view fails
with that error, and the connector adds a sentence naming `query(...)` — unless the source asked for
[`materializeViews()`](#reading-a-view-without-writing-the-query), which handles it instead.

`query(...)` is the way round it, and the way to read anything else SQL can express — a join, an
aggregate, a `FOR SYSTEM_TIME AS OF`:

{{< java-snippet file="BigQueryConnectorQueryOrView.java" tag="bigquery-connector-query-or-view" >}}

**`queryLocation(...)` is required**, though BigQuery itself would infer a location from the
tables a query names. The source names every job it submits, and looks a job up by that id in two
cases: the client library does so when the response to a submission is lost and its retry finds the
job already there, and [`reuseQueryResultWithin(...)`](#reusing-the-query-job-across-a-failover)
does so to find a previous attempt's job. BigQuery scopes a job to (project, location, id), and a
look-up that names no location finds a job only in the `US` or `EU` multi-region (measured
against both and against `us-central1`), so without a location both cases would fail anywhere
else. The builder therefore
refuses a `query(...)` or `materializeViews()` source without one.

The query runs as an ordinary query job from the enumerator's planning call, guarded by the same
checkpointed flag that stops a second read session: a restore from a checkpoint that recorded the
plan adopts the session that plan created and does not run the query again. A failover that
rebuilds the enumerator from a checkpoint taken before planning finished, or from none, plans again
and runs the query again unless the source reuses the first attempt's job, as
[Reusing the query job across a failover](#reusing-the-query-job-across-a-failover) describes. A
source that the checkpoint recorded as finished does not: it
[plans only when a reader asks for work]({{< relref "docs/connectors/datastream" >}}#when-a-bounded-source-plans). The
source then reads the table the result landed in; from the split downwards nothing can tell the two
kinds of source apart.

**Cancelling the Flink job does not cancel the query.** By then it is an ordinary BigQuery job, and
BigQuery runs it to completion — or to its own execution limit — and bills for it either way. Cancel
it in BigQuery if that matters: the JobManager logs the job id when it submits the query, and that
is the line that exists while the query is still running. A second line, written once the query
finishes, names the table the result went to.

**It is billed twice**: once for the bytes the query scans, and again for the bytes the read session
scans out of its result. `selectedFields` and `rowRestriction` are applied by BigQuery to the
*result*, so they cannot make the query cheaper — prune inside the query itself. `snapshotTime` is
rejected beside `query(...)` rather than ignored: the result table is created by the query, so there
is no earlier version of it, and the point in time belongs in the query as `FOR SYSTEM_TIME AS OF`.
Table API filter pushdown follows the same boundary: it never rewrites the configured query and
applies its generated row restriction only to the Storage Read session over that result.

#### Reading a view without writing the query

View materialization is **opt-in and never automatic by default**. `materializeViews()` turns it on:
the source then asks BigQuery, each time it plans, what the configured name is, and a view — logical
or materialized — is read by generating `SELECT … FROM the_view` and reading its result. An ordinary
table is read directly, exactly as without it.

{{< java-snippet file="BigQueryConnectorViewMaterialization.java" tag="bigquery-connector-view-materialization" >}}

It requires `queryLocation(...)` for the reason given above, set to the location of the view's
dataset, where a query over the view runs.

Off by default for two reasons, and both are what the opt-in buys back. It costs a metadata call,
and a source pointed at a table should not pay a round trip to be told it is a table — without it
the read path makes no REST call at all. And it bills a query nobody wrote, which is a thing to ask
for rather than to inherit. Spark and the Dataproc connector spell the same switch `viewsEnabled`.

`selectedFields` **is** folded into the generated `SELECT`: a view's `SELECT *` scans every column
and the query is billed for the scan, so leaving the projection to the read session would prune the
transfer after paying for it. A dotted path folds as its top-level column, and the read session over
the result still narrows the transfer to the named field. `rowRestriction` is **not** folded — BigQuery's restriction syntax is
not a SQL `WHERE`, and folding it would give one knob two meanings depending on what the source was
pointed at — so it stays on the read session, where a table source applies it too. The rule behind
both: **this connector folds into SQL it wrote, and never into SQL you wrote.**

`snapshotTime` is rejected beside `materializeViews()`. If the name turns out to be a view, its
result table is created by that job and has no earlier version, so the read would fail at session
creation rather than where the value was typed.

#### Where the result lands

Two choices, and they differ in who owns the result rather than in what is read.

**Unset — BigQuery's anonymous dataset (the default).** The job is submitted with no destination
table, so BigQuery writes the result into a hidden dataset of its own, expires it after about a day
and charges no storage for it. Nothing is created here, so nothing is left to clean up, and an
identical query re-run inside that window is answered from cache — free, and landing on the same
table (measured 2026-08-10), which is what lets a re-plan after the first query has completed cost
nothing while BigQuery keeps the cached result. Its constraints are BigQuery's, not this
connector's:

- access to an anonymous dataset is restricted to the identity that ran the query.
  With `serviceAccountKeyFile(...)`, the deployment must mount the same key at the configured path
  on the JobManager and TaskManagers; with ADC, it must ensure that they resolve to the same
  identity;
- Google advises against depending on a cached results table as the input of another job;
- a result above the maximum response size is not kept as a cached result;
- the result is not shareable and cannot be addressed from outside the job.

**Set — a table in `queryResultDataset`.** The connector creates a table there and sets a one-day
expiration on it. Storage is charged until it expires, and nothing deletes it earlier: teardown also
runs on a JobManager failover, where the restored job is still reading the read session that table
backs, so deleting on teardown would break the recovery it looks like it is tidying up after. The
dataset must already exist, must be in the query's own location, and must live in `parentProject`.

The expiration cannot cut a read short: a read session lasts six hours and a bounded read has to
finish inside that anyway.

`queryResultKmsKeyName(...)` encrypts the result with a Cloud KMS key, in `queryResultDataset` and in
the anonymous dataset alike (measured).
The key must be in the query's location, and BigQuery's encryption service account needs the
`roles/cloudkms.cryptoKeyEncrypterDecrypter` role on it.
BigQuery keys its result cache by the key: a query that states no key is not answered from a keyed
run's cached result, and a re-run with the same key is.
Without it, a result in `queryResultDataset` takes that dataset's default key, and an anonymous result
takes the project's default key if one is set.

`queryPriority(QueryPriority.BATCH)` submits the query job at batch priority instead of interactive.
BigQuery caps how many batch queries a project or reservation runs at once, and once that cap is
reached it starts interactive queries before queued batch ones, so a batch query can wait in the
query queue longer than an interactive one.
A batch query suits a pipeline that can wait for its input while sharing a project or reservation with
interactive work, at the cost of a later start: the source plans no splits until the query has run.
Once a batch query starts, BigQuery runs it the same way as an interactive one.
A query that reads the current version of its tables reads them as they are when it starts, which
can be well after the source submitted it.

The connector sets no bound of its own on the wait.
BigQuery bounds it with the project's batch queue timeout, 24 hours unless the project's
`default_batch_query_queue_timeout_ms` setting says otherwise, after which BigQuery times the query
out.
A bound on this side would either sit above that timeout and never fire, or cut off a query that the
project allows to wait.

A queued query is a BigQuery job like any other, and nothing on the Flink side cancels it, as for a
running one above.
Switching a waiting pipeline back to interactive does not cancel it either; cancel the queued job in
BigQuery, or it may still start later and be billed as well.

#### Reusing the query job across a failover

By default the query job's id is random and a previous attempt is never re-attached to: a
JobManager failover, or any other failover that rebuilds the split enumerator, before a checkpoint
has recorded the plan re-plans the source and runs the query again.
Against the anonymous dataset a completed first query makes that a free cache hit; a first query
still *running* is the expensive case, since the cache serves only completed results and the two
scans run — and bill — concurrently. Against a named dataset every re-run writes a second result
table. `queryJobsSubmitted` reports a repeat while one JobManager leads the job; a JobManager
failover starts it again from zero, so there the repeated query is the new series' first count.

`reuseQueryResultWithin(...)` closes that window ([#477]({{< param BookRepo >}}/issues/477),
recorded in ADR-0089). With it, the job id is derived from the **Flink job name**, a digest of the
query configuration, and the window, so a re-plan finds the first attempt's job under the same id
and adopts it: a running job is waited for, a finished one has its result table checked and read
if it still exists, a failed one is probed past to the next retry id. `queryJobsReattached` reports each reuse. A query BigQuery
refuses as this attempt submits it fails the attempt with BigQuery's error, and the retry probes
past it.

Another attempt can also submit the same id between this attempt's look-up and its submission. The
client library usually returns that attempt's job as if this submission had created it, and it
returns this attempt's own job the same way when the response to the submission was lost and its
retry found the job. To tell the two apart, each job submitted under the deterministic id carries
the job label `flink_gcp_submission`, with a value drawn for that submission alone. Under that id, a
job reporting another value, or none, is another attempt's: it is judged as one the look-up found,
and a result read from it counts in `queryJobsReattached`. A job reporting this submission's value
is its own: it is never probed past, and a result read from it counts in `queryJobsSubmitted`. A job
that falls back to a random id, for want of a job name, carries no label and is always this
attempt's own. The label is visible on the job and in `INFORMATION_SCHEMA.JOBS` (both measured). It does not
stop BigQuery from answering the query from its cache (measured).

Its contract is worth stating precisely: **attempts of the same Flink job name and the same query
configuration inside one window share one query job.** That covers the failover above, and it
equally covers an intentional redeploy under the same name inside the window — the connector
cannot tell the two apart, so a redeployed pipeline reads the previous run's result even if the
source data moved meanwhile. Size the window to how stale a result the pipeline may read, or
rename the job to force a fresh query. Two unrelated pipelines do not collide: the digest covers
the query, project, location, result dataset, result key, priority and window, so ids only meet when
the jobs they name are identical — up to a sixteen-hex digest, the same footing the sink's deterministic load-job ids
stand on. The window is capped at 24 hours to match the nominal retention of a finished query's
result table, in either place it can land. A table can also vanish *early* —
deleted by hand, or a cached-results table Google dropped inside its nominal day — which is why
adopting a finished job spends one `getTable` on the table its metadata names: a table that is
gone is probed past like a failed job ([#485]({{< param BookRepo >}}/issues/485)).

A batch-priority query interacts with the window in two ways.
Because the digest covers the priority, a pipeline switched back to interactive, because its batch
query sat in the queue, never attaches to the queued one.
And the window counts from when a job was submitted, so the time a batch query waits in the queue
uses it up: a failover after the window has passed submits the query again, beside the one still
waiting.

### Deserialization

Rows arrive as Avro and are decoded into a `GenericRecord`, which
`BigQueryRowDeserializationSchema.deserialize(GenericRecord, Collector)` converts into zero or more output
records.
Emitting nothing skips the row, and `recordsSkipped` is the only report of that successful skip.
Every output must be non-null and emitted synchronously during the call; retaining the collector or
using it after the method returns is invalid.
The SPI is a serializable interface shipped inside the job graph.
Avro's `Schema` is itself serializable and an implementation may hold it directly.

A deserializer may declare a **reader schema**, and the shipped `genericRecord(...)` implementation
does. Rows are then resolved from the session's schema into it by Avro's schema-resolution rules, so
the schema you write need not match the table's exactly: naming a subset of the columns with their
natural types is enough, and the records the source produces then carry the schema you declared —
which is also the one its `TypeInformation` is derived from. A schema that cannot be parsed fails
where the job is built, not on a TaskManager once rows flow.

Using `genericRecord(...)` requires **`flink-avro` on the job's classpath**. It is what supplies
Flink's Avro serializer for `GenericRecord`; without it Flink falls back to Kryo, which cannot
serialize one at all (measured 2026-08-09). A deserializer converting to your own type needs none of
this.

Records are emitted **without a timestamp**: a BigQuery row carries no event time the connector could
know about, so assigning one is the job's decision through a `WatermarkStrategy`.

### Reading against the emulator

`emulatorEndpoint(...)` sends the source's read traffic to a local BigQuery emulator over plaintext.
For a source reading a `table(...)` that is **all** of it, where the sink takes two endpoints: the
table's schema comes from the read session, and nothing on that path makes a REST call. A source
reading a [`query(...)`](#reading-a-query-or-a-view), or one that asked for `materializeViews()`,
does make one — the query job, and the view lookup — and takes `emulatorRestEndpoint(...)` as well,
the same split the sink has.

A view materialized into a named `queryResultDataset` is covered against the emulator, by the
Table catalog's integration test. Where the result of a destination-less query lands is BigQuery's
own mechanism rather than an API this connector drives, so the gated real-GCP case is its only
coverage.

The emulator is a convenience, never evidence about the service. Measured against
goccy/bigquery-emulator 0.8.1 (2026-08-09), its read path differs in four ways that matter:

| The emulator | BigQuery |
|---|---|
| rejects `maxStreamCount` above 1 | caps at the requested count, and may return fewer |
| **ignores `ReadRowsRequest.offset`** and answers every call from row zero | resumes at the offset |
| answers a whole table in one response block | blocks of up to about 128 MiB |
| names the Avro schema `<project>.<dataset>`, and expires a session in one hour | `__root__` with no namespace, six hours |

The second is why **no recovery test may be written against the emulator** — a green one would prove
the opposite of what it claims — and the fourth is why the emulator harness uses a project id
without a hyphen: a hyphen is not legal in an Avro namespace, so the schema fails to parse before a
row is decoded. Each deviation is pinned by `BigQueryEmulatorReadDeviationITCase`, so the image bump
that fixes one fails the build rather than leaving a workaround behind.

The emulator can also exit under a job. When a client cancels a read session's creation while the
emulator is still looking up the table's project, goccy/bigquery-emulator 0.8.1 panics and the whole
process ends, so every later call to it is refused. A job closed or cancelled while its source, or a
full-cache lookup table, is creating a session sends exactly that cancellation. A test suite sharing
one emulator across tests then sees every later test fail with `Connection refused`, which names no
cause; the panic is in the emulator's own log. Whether a cancellation lands inside that lookup is a
matter of timing, so no deviation test pins it. The fix is merged upstream; adopting the emulator
release that carries it is tracked in [#419]({{< param BookRepo >}}/issues/419).

### Read failures and retries

**A broken `ReadRows` is resumed by the client library, not by this connector.** The Storage Read
API client tracks how many rows a call has delivered and reissues it at that row, so a stream that
drops mid-read carries on where it stopped — no row is read twice, and none is skipped. It retries
`UNAVAILABLE`, a short list of `INTERNAL` transport faults (`RST_STREAM` and its neighbours), and a
`RESOURCE_EXHAUSTED` that carries a `RetryInfo` delay, honouring that delay. A bare `INTERNAL` and a
bare `RESOURCE_EXHAUSTED` are deliberately not retried by the client; this connector neither widens
that classification nor runs a second retry loop behind it.

What the client does not do is stop. Left alone it retries for **twenty-four hours**, so a stream
that is never coming back would hold a reader for a day while reporting nothing at all.
[`retryMaxAttempts`]({{< relref "docs/reference/bigquery" >}}#bigquerysourcebuilder) is the bound,
and it counts **consecutive attempts that made no progress** — an attempt that delivered rows resets
the count. When the read does fail, Flink's restart strategy restores from the last checkpoint and
each stream resumes at the offset that checkpoint holds rather than being read from the top.

How long twenty-five attempts take depends on which failure it is, and the two ends are far
apart. For `UNAVAILABLE` the client backs off exponentially — nominally 100 ms growing by 1.3 —
and then picks each wait *uniformly between zero and that value*, so the default bounds a stuck
stream at about three minutes and reaches it in about half that on average. For the `INTERNAL`
transport faults the client waits a fixed **one millisecond** and does not back off at all, so
the bound is reached almost at once. A `RESOURCE_EXHAUSTED` waits exactly the delay the server
named.

That reset has a consequence worth knowing for a job that is slow rather than stuck. A stream that
keeps failing and resuming *is* making progress, so it never reaches the bound and never fails
anything — it just reads at a fraction of the speed. **`readRetries` is what reports it**, and it is
the only thing that does at a level anyone watches: the client library logs a retry too, but through
`java.util.logging` at `FINEST`.

A failed read names the gRPC status it carried, so a failure can be looked up rather than guessed
at. Two conditions are worth recognising:

| The read fails | What it means |
|---|---|
| with `FAILED_PRECONDITION`, naming an offset | The restored offset is past the rows the stream holds. A stream restored at exactly its row count is *not* this: that answers empty and no error (measured 2026-08-09) |
| after the read session's expiry | The read outlived its session, and the message says so |

**A read session lives six hours from its creation**, and a read that outlives it cannot be resumed:
restarting restores the same expired session, and creating a second one is exactly what the source
must not do, since it would pin a second snapshot of the table. So such a job has to be started over,
and a read that cannot finish inside six hours needs more parallelism or fewer columns. The connector
recognises the case and says so in the failure, from the expiry each split carries. It does **not**
refuse to read because a local clock says the session is old: the expiry is BigQuery's to apply, and
the machine reading need not agree with it about the time.

### How the source is tested

The offset resume is covered three ways, because no single one of them can carry it: a unit test
drives two readers across a snapshot against a fake that honours offsets; a MiniCluster job fails
once part-way through and is asserted to read every row exactly once, having resumed rather than
started over; and a gated real-GCP case measures that BigQuery resumes where it left off and answers
a read at the row count with an empty stream.

Multi-stream recovery — a subtask dying with a stream in hand, its splits coming back, another
subtask finishing them — is measured against BigQuery as well, over a public dataset so that no table
of ours has to be large enough to split. How large that is: measured 2026-08-10, a 195 MB table
answers with one stream and a 264 MB one with four, and a projection lowers the count further,
because it follows the bytes actually selected rather than the table's size.

The query path is covered against BigQuery and nowhere else, for the reason
[Reading against the emulator](#reading-against-the-emulator) gives: a gated case reads a view
through both landing places and asserts the same rows, and reads the same view as a table to hold
the failure message that names `query(...)` to what BigQuery actually answers. The planning
behaviour around it — the query running once per plan, a restore of the plan running none, the
session being created against the table the result landed in — is the enumerator's unit tests,
which need no service.

## Sink

### Choosing a write method

Choose a write method from the required visibility latency and delivery guarantee first, then check
whether its ingestion price and capacity model fit the workload.

| | `STORAGE_API_AT_LEAST_ONCE` | `STORAGE_API_EXACTLY_ONCE` | `FILE_LOADS` |
|---|---|---|---|
| Best fit | Low-latency streaming where downstream processing can tolerate or remove duplicates | Low-latency streaming or batch jobs that require exactly-once delivery | Streaming or batch jobs that accept minute-level visibility to avoid volume-based Storage Write API ingestion pricing |
| Visibility | Rows are queryable after `AppendRows` succeeds; batching and an in-flight request limit decide the delay | Rows are queryable when the synchronous `FlushRows` commit completes: per checkpoint in streaming, or at end of input in batch | Rows are queryable when the synchronous load, final copy, or `WRITE_TRUNCATE_DATA` terminal query completes: per checkpoint in streaming, or at end of input in batch |
| Delivery | At least once | Exactly once while Flink state is retained | Exactly once through deterministic BigQuery jobs while Flink state and staged objects are retained |
| Ingestion price | Volume-based Storage Write API pricing | Volume-based Storage Write API pricing | Batch loading is free on the shared slot pool; a combined `WRITE_TRUNCATE_DATA` commit adds query processing, and Cloud Storage, cross-region transfer, and dedicated `PIPELINE` reservations can still incur charges |
| Capacity | Per-project Storage Write API throughput and connection quotas | The same throughput quota, plus application-created stream quotas | Free shared slots with no capacity or throughput guarantee; dedicated `PIPELINE` slots are optional |
| Slow-path effect | A full in-flight window slows the writer, and checkpoint flush waits for pending appends | Append backpressure slows the writer, and a slow `FlushRows` commit delays the next checkpoint | Staging I/O slows the writer, and a slow load lengthens checkpoint completion |
| Destinations | Fixed or dynamic | Fixed or dynamic | Fixed or dynamic |
| Column surface | Every type the selected serializer and the Storage Write descriptor can express | The same as at-least-once | Staging additionally rejects `INTERVAL`, `RANGE`, and flexible column names; a `JSON` destination uses Avro even when Parquet is selected |

The two Storage Write API methods use the same volume-based
[ingestion pricing](https://cloud.google.com/bigquery/pricing#data_ingestion_pricing) and published
[write quotas](https://cloud.google.com/bigquery/quotas#write-api-limits).
The default-stream method is the simpler choice when duplicates are acceptable; the buffered-stream
method adds checkpoint-aligned exactly-once visibility and the state-lifetime considerations
described in [Exactly-once](#exactly-once-buffered-streams).

`FILE_LOADS` uses BigQuery's free shared pool for batch loading, whose available capacity and
throughput are not guaranteed.
A deployment that needs predictable load-job capacity can assign paid `PIPELINE` slots instead.
The `WRITE_TRUNCATE_DATA` exception and its query cost are described under
[File loads](#file-loads).
See Google's [batch-loading capacity and pricing](https://cloud.google.com/bigquery/docs/batch-loading-data#load_job_capacity)
and the connector's [File loads](#file-loads) section for its quota guard, staging formats and
recovery contract.

#### Sizing a streaming FILE_LOADS job

Size a streaming `FILE_LOADS` job from **staged bytes per checkpoint**, not from the file-roll
threshold alone.
For one destination with evenly distributed records, the first estimate is:

```text
staged bytes per checkpoint = records/second × staged bytes/record × checkpoint seconds
staged bytes per subtask     = staged bytes per checkpoint ÷ sink parallelism
```

Suppose a job receives 100,000 records/s, each record occupies 150 bytes after conversion and
compression, and the sink runs at parallelism 256.
The 150-byte input is staged size rather than source-message size; measure it from representative
staging objects when compression or schema shape makes the difference material.

| Checkpoint interval | Staged per checkpoint | Staged per subtask | Effect of the default 16 MiB roll threshold |
|---|---:|---:|---|
| 3 minutes | `100,000 × 150 B × 180 = 2.7 GB` | about 10.5 MB (10.1 MiB) | Below the threshold: about one object per subtask, or 256 objects |
| 5 minutes | `100,000 × 150 B × 300 = 4.5 GB` | about 17.6 MB (16.8 MiB) | Just above the threshold: about two objects per subtask, or 512 objects |

Those object counts assume one active destination and balanced partitions.
Encoded row sizes, partition skew, and the unflushed Avro block or Parquet row group can move the
actual count.
Additional destinations create independently rolled files and divide the staged bytes according to
the resolver's traffic distribution.

Rolling a file does not by itself create another load job.
Within the per-job URI and byte limits, the single committer groups all files for one destination
and staging format into one direct load per checkpoint.
The roll threshold primarily changes file-level read parallelism and how soon the overflow path is
needed; the checkpoint interval and active destination count decide the daily direct-load count.

At a 3-minute interval, one active destination normally uses `24 × 60 ÷ 3 = 480` load jobs and
destination-table modifications per day.
Two hundred active destinations therefore use about `480 × 200 = 96,000` of the project's 100,000
daily load jobs, before failed jobs, retries, format transitions, overflow loads, or other workloads
consume the remaining quota.
At a 5-minute interval the corresponding count is 288 per destination per day.

The one-minute mathematical floor gives 1,440 modifications per destination per day, leaving only
60 below the table's 1,500 daily limit and no practical retry allowance.
By default, the connector rejects configured intervals below 2 minutes and warns below 5 minutes;
lowering `minCheckpointInterval(...)` is an explicit opt-in for safe, short-lived jobs.
Google's [batch-loading guidance](https://cloud.google.com/bigquery/docs/batch-loading-data#example_use_case)
recommends a 5-minute
incremental load cadence to retain retry headroom.
A warning at 3 minutes means that the deployment must account for its destination count and retries,
not that the configuration is automatically invalid.

#### Replacing a two-stage load

`FILE_LOADS` can replace a pipeline that first lands source records on Cloud Storage and then runs a
separate job to parse, convert and batch-load them.
When the Flink job performs that parsing and conversion, the sink stages and loads its output in the
same checkpointed job, removing the second scheduler, batch execution path and cross-pipeline
recovery procedure.

This consolidation does not create a raw archive.
Staging objects contain converted BigQuery rows and are deleted best-effort only after every
destination load and temporary-table cleanup complete normally, so they cannot replay source bytes
after a parser or transformation bug is discovered.
Keep an independent sink for the original records when that replay path is required.
The `FailureHandler` handles row-level serialization and conversion failures; it cannot identify a
parser that produced valid but semantically wrong rows.

#### Switching away from FILE_LOADS

Changing from `FILE_LOADS` to a Storage Write API method is not only a `WriteMethod` change:

- **Method options**: remove `FileLoadsOptions`; the default-stream options are optional, while the
  buffered-stream method requires `BufferedStreamOptions`.
- **Delivery**: at-least-once permits duplicates, while buffered streams keep exactly-once delivery
  only with their checkpointed writer and committer state.
- **Checkpoint behavior**: remove the load-job quota floor, then select the checkpoint cadence for
  default-stream flushing or buffered-stream visibility and recovery.
- **Resources and permissions**: remove staging-bucket and temporary-table dependencies, grant the
  Storage Write API permissions, and account for volume-based ingestion charges and write quotas.
- **Write behavior**: Storage Write API methods always append, so `WRITE_TRUNCATE`,
  `WRITE_TRUNCATE_DATA`, `WRITE_EMPTY`, staging formats, cleanup rules and job polling no longer
  apply.

All three methods support fixed and dynamic destinations, so an existing `destinationResolver(...)`
does not need to change solely because the write method changes.

### Additional physical fields

`additionalFields(...)` adds physical BigQuery columns whose values are derived from each record
after its configured serializer emits a protobuf row.
The feature is fully opt-in: omitting this builder call leaves the serializer's table schema,
descriptor and row bytes unchanged and invokes no additional provider unless the existing,
independently configured CDC feature decorates the row with its write-only metadata.

All three built-in serializers reach this common protobuf boundary, so additional fields work with
`ProtoMessageSerializationSchema`, `AvroRecordSerializationSchema` and `JsonDocumentSerializationSchema`, as well as custom
`BigQueryProtoSerializationSchema` implementations.
The value provider receives the original input element: a protobuf message, an `IndexedRecord`, a
JSON `String` or the custom serializer's input type.

{{< java-snippet file="BigQueryConnectorAdditionalPhysicalFields.java" tag="bigquery-connector-additional-physical-fields" >}}

Declarations retain their order in the table schema, protobuf descriptor and emitted row.
The column name must be a protobuf-compatible identifier and must not collide
case-insensitively with the serializer's physical fields or another additional field.
A collision belongs to the destination, so it never reaches the failure policy as a record's
failure: the job fails when a record is serialized under the colliding schema, including a schema a
custom serializer changes to while the job runs, and no record is dropped or dead-lettered for it.
Additional fields are singular scalars; repeated values, records, `RANGE`, `INTERVAL` and BigQuery
flexible column names are not accepted by this API.

| `AdditionalFieldType` | Provider value |
|---|---|
| `BOOL` | `Boolean` |
| `BYTES` | protobuf `ByteString` |
| `DATE` | `LocalDate` |
| `DATETIME` | `LocalDateTime` |
| `DOUBLE` | `Double` |
| `GEOGRAPHY` | WKT `String` |
| `INT64` | `Long` |
| `NUMERIC`, `BIGNUMERIC` | `BigDecimal` within the selected BigQuery type's bounds |
| `STRING` | `String` |
| `TIME` | `LocalTime` |
| `TIMESTAMP` | `Instant`, truncated to microsecond precision |
| `JSON` | JSON text as `String` |

The serializer runs first.
When it returns `null`, the record keeps the ordinary skip behavior and no additional-field provider
runs.
For an emitted row, providers run in declaration order.
A provider returning `null` omits a `NULLABLE` field, which the column then receives as `NULL` or
as its default ([Column default values](#column-default-values)), and fails a `REQUIRED` field; an
exception or a value of the wrong Java type follows the configured failure policy and names the
field.

The same declarations apply to `STORAGE_API_AT_LEAST_ONCE`,
`STORAGE_API_EXACTLY_ONCE` and `FILE_LOADS`.
They extend the physical schema used for table auto-creation, schema reconciliation and file
staging as well as the write descriptor.
For an existing table, `schemaUpdateOptions(...)` still controls additive reconciliation: a new
`REQUIRED` additional field is added as `NULLABLE` because BigQuery cannot add required columns to
an existing table, while its provider continues to reject null values.

CDC metadata below is deliberately different.
BigQuery documents its two CDC names as write-only pseudocolumns, so they extend the default-stream
descriptor without becoming physical columns; arbitrary additional fields never take that path.

### Change data capture

Experimental ([#706]({{< param BookRepo >}}/issues/706)).
The CDC API is still taking shape: the open upstream question of how Debezium Avro source metadata
reaches the providers can reshape what they receive, so this surface may change in any release
until it settles.

The default-stream write method can apply **change data capture (CDC)** mutations to a table that
has a BigQuery primary key.
The sink adds BigQuery's `_CHANGE_TYPE` and `_CHANGE_SEQUENCE_NUMBER` pseudocolumns to each
non-skipped row.
Both are write-only: they travel with the append request and never become table columns, so no
query reads a sequence back.
A `CdcSequenceNumberProvider` returns that sequence as one to four `/`-separated hexadecimal
sections of at most 16 characters each, which BigQuery compares one section at a time as unsigned
numbers, resolving equal values by ingestion order.
Every built-in profile pads each section to 16 digits, as in
`17306D33FB84D440/0000000000000001/0000000000000000`, so the strings sort the same way for BigQuery
and for whoever reads them in a log.
The [BigQuery table CDC contract]({{< relref "docs/connectors/table/bigquery" >}}#what-the-sequence-value-looks-like)
states the format and shows what each profile writes.

{{< java-snippet file="BigQueryCdcTableCreation.java" tag="bigquery-cdc-table-creation" >}}

CDC has the following table and write-path requirements:

- `CdcTableOptions` declares the desired primary key and optional maximum-staleness state.
  A dynamic-destination sink supplies it through `cdcTableOptionsProvider(...)`.
  The primary key is required when `CREATE_IF_NEEDED` encounters a missing table and whenever the
  reconciliation policy is `RECONCILE`.
  An existing table under the default `VERIFY_ONLY` policy may instead supply its nonempty key
  through BigQuery metadata.
- `maxStaleness(...)` manages a duration, while `clearMaxStaleness()` explicitly removes one.
  Leaving both unset means that maximum staleness is unmanaged.
  `INFORMATION_SCHEMA.TABLE_OPTIONS` exposes a never-set value as absent and a value cleared with
  `NULL` as a zero interval; the sink accepts both as disabled.
  BigQuery accepts but silently drops the field through `tables.insert`, `tables.patch`, and
  `tables.update` in the 2026-08-14 service measurement.
  The sink therefore applies a managed value through `ALTER TABLE`, verifies it through
  `INFORMATION_SCHEMA.TABLE_OPTIONS`, and only then writes CDC rows.
  This path additionally needs `bigquery.jobs.create` and table-update permission and submits
  metadata query jobs; leaving both maximum-staleness options unset submits none.
  The jobs run in the destination's project unless `parentProject(...)` names another, which
  then needs the job permission instead.
- `CdcTableReconciliationPolicy.VERIFY_ONLY` is the conservative default for existing tables.
  It detects drift without modifying an unlabeled table.
  `RECONCILE` adopts an unlabeled table and converges only maximum staleness and the connector's
  provisioning label; it never changes the primary key, partitioning, clustering, or schema.
  Managing that label requires table-update permission even when maximum staleness is unmanaged;
  the label-only path submits no query job.
- `CreateDisposition` remains independent of reconciliation.
  `CREATE_NEVER` fails for a missing table, but either policy may verify or reconcile a table that
  already exists.
  Under `CREATE_IF_NEEDED`, a CDC table dropped while the job runs is provisioned again as at its
  first creation, whichever write path finds it missing.
  [ADR-0112]({{< param BookRepo >}}/blob/main/docs/adr/0112-bigquery-cdc-auto-creation-combines-the-tables-api-with-verified-ddl.md)
  records the behavior matrix, recovery protocol, ownership boundary, and reconsideration trigger.
- CDC is valid only with `STORAGE_API_AT_LEAST_ONCE`, which writes through the Storage Write API
  default stream.
  The builder rejects it with buffered exactly-once streams and file loads.

`CreateDisposition` and `CdcTableReconciliationPolicy` combine as follows:

| Create disposition | `VERIFY_ONLY` (default) | `RECONCILE` |
|---|---|---|
| `CREATE_IF_NEEDED` | Create a missing table; verify an existing table | Create a missing table; converge an existing table |
| `CREATE_NEVER` | Fail if the table is missing; verify an existing table | Fail if the table is missing; converge an existing table |

`VERIFY_ONLY` does not start adoption or drift repair.
If a table carries the matching connector-owned pending label, either policy resumes that partial
attempt, which may apply the required maximum-staleness DDL before completing the label.

The sink never changes a table's primary key, so an operator changes one with the job stopped,
because the writer can keep the old key until it restarts ([Commit order](#commit-order)).
The key `CdcTableOptions` declares, if it declares one, changes with it: a declared key that differs
from the table's fails the sink when it opens the table.
A provisioning label on the table names the old key too.
A completed label, which `VERIFY_ONLY` refuses, makes the first start after the change run under
`RECONCILE`, which moves the label to the new key.
A pending label, left by an interrupted provisioning or repair, is refused under either policy, so
the sink completes it, by running the job with the old key, before the key changes.

The configured serializer remains the source of the physical `TableSchema`.
The sink augments only the protobuf descriptor sent to the default stream, so the two CDC
pseudocolumns never become ordinary table columns or participate in schema reconciliation.
A physical field whose name matches either pseudocolumn case-insensitively is a configuration
error raised before a row reaches the failure handler.

Both providers are required: `CdcOptions.builder(...)` takes the change-type provider, and `build()`
rejects options without `sequenceNumberProvider(...)`.
The change-type provider must return `UPSERT` or `DELETE` for every row the serializer emits, and
the sequence provider must return a non-null value for every emitted row.
Each value contains one to four slash-separated hexadecimal sections of at most 16 digits each,
and the connector canonicalizes hexadecimal letters to uppercase.
BigQuery applies one primary key's mutations in sequence order, whatever order they commit in
(an Iceberg managed table has an exception, described under
[Iceberg managed tables](#iceberg-managed-tables)).

The sequence is required because without one BigQuery orders a key's mutations by the time it
ingests them, which the writer under the default ordering mode does not make follow the order it
received them in.
Measured against the service, the first of a key's changes won when they shared an append request,
and in 22 of 30 keys also when they were in two requests sent back to back
([ADR-0193]({{< param BookRepo >}}/blob/main/docs/adr/0193-bigquery-cdc-writes-require-a-change-sequence-number.md));
`OrderingMode.PER_TABLE` orders only what one subtask has in flight, at a round trip per change of
a key, and nothing across a restart or a rescale.
A source without a change-log position supplies a value taken where each change is made that never
repeats for one primary key and grows with each of its changes, such as the source's commit time in
nanoseconds or an increasing ID.
A clock read in the provider, such as `System.currentTimeMillis()` or `System.nanoTime()`, orders
changes by when they reached the writer, repeats within its precision, and restarts with the JVM, so
it is not a sequence.
A value that repeats for one key, a constant above all, orders nothing: BigQuery applies two
mutations of one key with equal sequences in ingestion order, which the writer keeps only per
subtask under `orderingMode(OrderingMode.PER_TABLE)`, and not for an append that timed out on the
client and commits late (see [Commit order](#commit-order)).

The serializer runs before either CDC provider.
Its `null` result therefore keeps the ordinary skip contract and invokes neither provider.
A provider failure, null metadata or invalid sequence is a serialization failure routed through
the configured failure handler.
The providers receive the original element, so this API also works with dynamic destinations and
with serializers that derive different descriptors per destination.

Five built-in providers derive that sequence from a change event's own source metadata, given a
`Map<String, String>` of its source properties: `DebeziumPostgreSqlCdcSequenceNumberProvider` reads
the replication-slot LSNs, `DebeziumMySqlCdcSequenceNumberProvider` reads GTID coordinates against
a configured source-UUID epoch list, `TiCdcSequenceNumberProvider` reads TiCDC's `commit_ts`
against a configured TiCDC cluster ID, `DebeziumSpannerCdcSequenceNumberProvider` reads
Spanner's commit timestamp, record sequence, and mod number, and
`DebeziumBigtableCdcSequenceNumberProvider` reads the commit timestamp and tie breaker of this
repository's [Debezium-compatible Bigtable records]({{< relref "docs/connectors/datastream/bigtable" >}}#debezium-records).
An application reading the native Spanner Change Streams source already holds those three
coordinates as typed values and passes them to `SpannerCdcSequenceNumber.of(...)`, which returns the
same sequence the Debezium route returns for the same change.
The [BigQuery table CDC contract]({{< relref "docs/connectors/table/bigquery" >}}#change-data-capture)
states what each profile requires and rejects.

The connector-neutral Flink SQL changelog mapping is a separate layer built on this API.
The [Kafka-to-BigQuery CDC examples]({{< relref "docs/examples/bigquery" >}}#cdc-examples-by-source-connector)
show a DataStream adapter per source connector and an SQL bridge that retains the source ordering
metadata.

### Column names

A column keeps the name its serializer's schema gives it, upper-case letters included, and BigQuery
matches column names case-insensitively. A row reaches the Storage Write API through a protobuf
descriptor whose field names are lower-cased. The built-in serializers, and the default
`BigQueryProtoSerializationSchema.getDescriptor`, lower-case them the same way under every JVM
default locale. The client library alone lower-cases with that locale, and under Turkish it turns
the column `userId` into `userıd`, which BigQuery rejects as a field the table does not have; a
custom serializer that caches its descriptor should therefore cache what `getDescriptor` returns
rather than call the library itself.

The built-in serializers and the default `getDescriptor` refuse two `STRUCT` or `RANGE` columns
whose paths join to the same name with `__` and whose fields differ, naming both columns, for every
write method. An example is a column `a__b` beside a column `a` holding a `STRUCT` `b`; the paths are
compared lower-case, so `a__B` beside `a.b` is refused too. The client library gives both columns
one protobuf type name. It can then resolve either column to either type, so the descriptor every
write method converts with can give a column the other's fields, and the Storage Write API's writer
schema keeps only one of them. Columns with identical fields share the name harmlessly and are
accepted.

### Column modes

**A derived column is `NULLABLE`. A constraint is something you ask for.** `REPEATED` is the one mode
derived without being asked for, because a repeated field has no nullable form — a BigQuery
`REPEATED` column is empty, never NULL.

| Serializer | Default | To constrain |
|---|---|---|
| [Protobuf messages](#protobuf-messages) | every non-repeated column `NULLABLE` | `ProtoSchemaOptions.builder().deriveRequiredColumns()` — `REQUIRED` where the field has no presence |
| [Avro records](#avro-records) | every non-repeated column `NULLABLE` | `AvroSchemaOptions.builder().deriveRequiredColumns()` — `REQUIRED` where the field is not a `["null", T]` union |
| [JSON records](#json-records) | whatever the schema you supply says; an omitted mode is `NULLABLE` | write the mode you want in that schema. **No option, deliberately** — nothing is derived, so there is nothing to overrule, and the schema is often the destination table's own |

The two derived serializers take **the same option under the same name**; only the signal differs,
which is the point — the same records should reach the same table shape whichever front end carried
them.

Why the policy runs this way:

- **`REQUIRED` is the mode additive schema evolution cannot introduce.** It cannot be added to an
  existing schema, so a reconciled `REQUIRED` column only appears when the connector creates the
  table. Relaxing one afterwards needs `allowFieldRelaxation`, which is off by default. The exception
  is `FILE_LOADS` with `WRITE_TRUNCATE`, which replaces the schema instead of evolving it.
  `WRITE_TRUNCATE_DATA` keeps the existing schema and constraints.
  Defaulting to the irreversible choice is the wrong way round.
- **The protobuf mapping is the normative one**, which is why Avro follows it rather than the other
  way round: every write path goes through a protobuf row — `STORAGE_API_*` writes protobuf
  directly, the Avro and JSON serializers convert into one, and File loads converts that same row
  into the file it stages, so the staging format sits downstream of the mapping. Where a front end
  disagrees, the front end moves.
- **A source schema's "mandatory" is not always a statement about mandatoriness.** On the protobuf
  side especially: a plain proto3 scalar has no way to say "unset", which is a property of the syntax
  rather than a decision its author made, so deriving `REQUIRED` from it would constrain nearly every
  scalar column of an auto-created table on the strength of a default nobody chose. An Avro
  `["null", T]` union *is* deliberate, so this reason does not carry on that side — Avro shares the
  default because of the two above, not this one.

There is deliberately no inverse switch anywhere: with `NULLABLE` as the default, "all columns
nullable" is just not asking for the constraint.

### Column default values

A BigQuery column can declare a default expression, such as `DEFAULT CURRENT_TIMESTAMP()`.
What the column receives depends on whether the serializer's row schema has a field for it, and on
two options of `DefaultStreamOptions` and `BufferedStreamOptions`.
They exist only on the two Storage Write API write methods.

A column absent from the row schema receives its default under either option value.
A table can therefore leave a column such as an ingestion time out of the serializer's schema and
let BigQuery fill it.

A column whose field is in the row schema but has no value in the row receives `NULL` by default, or
no elements in a repeated column.
`missingValueInterpretation(MissingValueInterpretation.DEFAULT_VALUE)` writes the column's default
expression instead, and what `NULL_VALUE` writes where the column declares none.
`missingValueInterpretations(Map)` sets the same choice for named top-level columns and takes
precedence over the table-wide value.
A name matches a column ignoring case, as BigQuery matches column names, and a name that matches no
top-level column of a destination's row schema fails the writer when it opens that destination,
including when it reopens it after the serializer's schema changes.

A serialized row cannot tell an explicit `NULL` from an omitted value, so under `DEFAULT_VALUE`
every value the serializer leaves unset takes the default:

- an unset protobuf field that has presence, and an empty string in a `JSON` or `GEOGRAPHY` field
  without presence, which the converter leaves unset;
- an Avro `null`;
- a JSON document's `null` member or absent key;
- an additional field whose provider returns `null`;
- an unset `STRUCT` field, and a repeated field with no elements, which the row cannot tell from an
  unset one, so an empty array written to an `ARRAY` column with a default becomes the default.

A protobuf field without presence that holds its zero value is written as that value and never
takes a default.
A field the row schema marks `REQUIRED`, which `deriveRequiredColumns()` derives, is refused by the
connector before BigQuery sees the row, so a default fills only a nullable field.
Under `DEFAULT_VALUE` a nullable field over a `REQUIRED` column with a default receives the
default; without it, BigQuery refuses the row.

BigQuery evaluates a default expression such as `CURRENT_TIMESTAMP()` or `GENERATE_UUID()` for
each row it writes, so a row the writer appends again is evaluated again: the duplicate an at-least-once write can leave
differs from the original in such a column, and under exactly-once a restored writer that abandons
its stream replays its rows onto a new one.

Under [change data capture](#change-data-capture), an `UPSERT` replaces the whole row.
Under `DEFAULT_VALUE` a column the change carries no value for therefore takes its default on every
upsert, and a `NULL` in the source becomes the default; the per-column map limits that to columns
such as an update time.
No setting keeps the value an earlier upsert wrote.

The writer names each field that takes its default in its own append request.
It never sets the table-wide interpretation, which BigQuery keeps for a connection until a later
request changes it.
On `STORAGE_API_AT_LEAST_ONCE` the SDK's [connection pool](#tuning) shares connections between
the default-stream writers of a JVM, and measured against the service, a writer that set nothing
received the defaults the previous writer on its connection had asked for.
Another Storage Write API client in the same JVM that sets the table-wide interpretation on a
pooled default-stream writer can therefore still change what this sink's rows receive.

### Protobuf messages

`ProtoMessageSerializationSchema` derives the BigQuery schema from the message descriptor and rewrites each
message into the protobuf row the Storage Write API accepts.

| Protobuf | BigQuery |
|---|---|
| `int32`, `sint32`, `sfixed32`, `int64`, `sint64`, `sfixed64` | `INT64` |
| `uint32`, `fixed32` | `INT64`, widened unsigned; see [Unsigned integers](#unsigned-integers) |
| `uint64`, `fixed64` | `INT64`, the same 64 bits; see [Unsigned integers](#unsigned-integers) |
| `float`, `double` | `DOUBLE` |
| `bool` | `BOOL` |
| `string` | `STRING` |
| `bytes` | `BYTES` |
| enum | `STRING`, the value name |
| `google.protobuf.Timestamp` | `TIMESTAMP`, microsecond precision; anything finer is truncated |
| `google.protobuf.Duration` | `INT64` microseconds, likewise truncated |
| `google.protobuf.FieldMask` | `STRING`, the paths joined by commas |
| `Int32Value`, `UInt32Value`, `Int64Value`, `UInt64Value` | `INT64`, `NULLABLE` |
| `FloatValue`, `DoubleValue` | `DOUBLE`, `NULLABLE` |
| `BoolValue`, `StringValue`, `BytesValue` | `BOOL` / `STRING` / `BYTES`, `NULLABLE` |
| `google.protobuf.Struct`, `Value`, `ListValue` | `JSON`, with no configuration |
| `google.protobuf.Any` | `STRUCT` of its `type_url` and `value` fields, not unpacked |
| message | `STRUCT`, recursively |
| `map<K, V>` | `REPEATED STRUCT<key, value>` |
| message or string marked by `ProtoSchemaOptions` | `JSON`, see [JSON columns](#json-columns) |
| string marked by `ProtoSchemaOptions` | `GEOGRAPHY`, see [Geography columns](#geography-columns) |

Each column takes its field's name as declared, upper-case letters included, so the field `hasNext`
writes the column `hasNext`. BigQuery matches column names case-insensitively, so the field also
writes an existing column spelled in another case, such as `hasnext`, and the column keeps that
spelling unless the write replaces the schema, as `FILE_LOADS` with `WRITE_TRUNCATE` does.
[Columns named by JSON name](#columns-named-by-json-name) describes the option that names a column
by its field's JSON name instead.

A recursive message is rejected, since a BigQuery schema cannot nest without bound, unless
[`dropRecursiveFields()`](#recursive-fields) leaves its recursive fields out. Rejected as well are
sibling fields
whose column names differ only by case, which the Storage API cannot tell apart because it
lowercases descriptor field names, and a message with no fields at all, `google.protobuf.Empty`
among them, since a BigQuery `STRUCT` must have at least one column.

#### Columns named by JSON name

A table first created from JSON or Avro data usually has lowerCamelCase columns, such as
`customerId`.
A `.proto` that follows the protobuf style guide names the same field `customer_id`, and `buf
lint` rejects a lowerCamelCase field name.
`ProtoSchemaOptions.builder().columnNaming(ProtoSchemaOptions.ColumnNaming.JSON_NAME)` names each
column by its field's JSON name, the key protobuf's JSON mapping prints the field under, so the
field `customer_id` writes the column `customerId` and the `.proto` keeps its style.

protoc derives the JSON name by dropping each underscore and upper-casing the letter after it.
It changes no other character, so the field `Customer_id` becomes `CustomerId`, not `customerId`.
A field that declares a `json_name` option takes that value instead, case included.

The naming reaches every column the message derives: nested message fields, map entries and
expanded [well-known types](#well-known-types) are named the same way, so the `type_url` of a
`google.protobuf.Any` becomes the column `typeUrl`.
Types and modes do not change, and neither do the paths `jsonFieldPath` and `geographyFieldPath`
take: a path names fields as the `.proto` declares them, so `shipping_address.postal_code` selects
the column `shippingAddress.postalCode`.

Two fields of one message whose JSON names are equal, or differ only by case, are rejected when the
schema is derived, the error naming both fields.
protobuf-java accepts a descriptor holding two equal JSON names, such as `user_id` beside `userId`,
so the connector does not rely on the descriptor to refuse them.
The connector does not check a `json_name` for characters BigQuery does not accept in a column
name.

Switching an existing pipeline from one naming to the other is a column rename for every field that
maps to a column and whose two names differ by more than case: such a field's values target a
different column afterwards.
The table therefore meets the derived schema as it would after any rename, and
[Schema evolution](#schema-evolution) describes what each write method does with a column the
table lacks.

#### Unsigned integers

BigQuery has no unsigned integer type, so every unsigned protobuf type maps to `INT64`, and the
question is which `INT64` value a field writes.

A `uint32` or `fixed32` value fits in `INT64` as the unsigned number it is, and that is what the
column holds by default: `4294967295` is written as `4294967295`. A `uint64` or `fixed64` value at or
above `2^63` does not fit, so the column holds the signed `long` with the same 64 bits, as
protobuf-java returns it: `18446744073709551615` is written as `-1`. That is the only `INT64` value
that loses nothing, and adding `2^64` to a negative one recovers the unsigned value. A
`UInt32Value` or `UInt64Value`, flattened or [expanded](#well-known-types), follows the type it
wraps.

A table loaded from Avro files that Avro's protobuf support (`ProtobufData`) wrote holds the 32-bit
types differently. `ProtobufData` maps `uint32` and `fixed32` to an Avro `int`, so a load job writes
the 32 bits sign-extended: such a table holds `-1` where this sink would write `4294967295`. Avro
staging alone does not imply this: this sink's own `FILE_LOADS` stages the converted value as an
Avro `long` and keeps `4294967295`, so a table it filled needs no option.
`ProtoSchemaOptions.builder().unsignedIntegersAsSigned()` writes the 32-bit types by their bits
too, so such a column keeps one encoding. The option changes the written values only; the column is
`INT64` either way, and a reader recovers the unsigned value by adding `2^32` to a negative
one. `ProtobufData` maps `uint64` and `fixed64` to an Avro `long` with the same bits, so the 64-bit
types match it without the option.

#### Well-known types

*Well-known types* is protobuf's own term for the messages shipped in `google/protobuf/*.proto` —
see [Protocol Buffers Well-Known Types](https://protobuf.dev/reference/protobuf/google.protobuf/).
The connector recognises them by their fully-qualified names and uses protobuf's own grouping;
nothing here is a name this project invented.

**Wrapper types map to the scalar they wrap**, and stay `NULLABLE` even under
[`deriveRequiredColumns()`](#nullability) — a wrapper is a message field, so it has presence. That
is the point of the type: "unset" stays distinguishable from `0` or `""` all the way to the column,
so an unset `Int64Value` is NULL, or the column's default under
[`DEFAULT_VALUE`](#column-default-values), while one explicitly set to `Int64Value.of(0)` is `0`.
Otherwise a
query would have to say `n.value` against a `STRUCT<value>`. The one exception is a proto2
`required` wrapper, which derives `REQUIRED` — it is mandatory, so that is faithful.

**`Struct`, `Value` and `ListValue` become `JSON` columns automatically.** They exist to carry
arbitrary JSON and they are mutually recursive (`Value` → `Struct` → `map<string, Value>`), so there
is no other shape a BigQuery schema can hold them in — before this they failed the whole job at
schema derivation, with a message pointing at the message tree rather than at the mapping. The value
is the type's canonical protobuf JSON, so a `Value` holding a string comes out as `"abc"` and one
holding `null_value` as the JSON literal `null` — distinct from the field being unset, which leaves
the column NULL, or its default under [`DEFAULT_VALUE`](#column-default-values). `repeated Struct`
gives a `REPEATED JSON` column.

**`Any` is deliberately left as the `STRUCT` of its `type_url` and `value`.** Expanding the payload needs the
descriptor its type URL names, which the connector has no way to obtain; the packed bytes are
preserved as they are. Marking an `Any` field as a JSON column is not a way around this — the
printer then fails on every record with `Cannot find type for url`.

**Explicit configuration wins over all of the above.** A `jsonFieldPath` or field option on a
wrapper or a `Timestamp` field gives a `JSON` column carrying that type's canonical protobuf JSON —
so `Int64Value.of(5)` becomes the quoted string `"5"` — rather than the flattened value. Marking
one [as geography](#geography-columns), by path or by field option, wins in the same way and is then
rejected, none of them being a string: the configured marking is never quietly ignored.

A `Timestamp` or `Duration` that protobuf rejects as invalid is a row-level failure routed to the
configured [`FailureHandler`](#error-handling). Where the field is flattened as above, the error
message names it. A `Timestamp`'s seconds must lie between 0001-01-01 and 9999-12-31, which is also
BigQuery's `TIMESTAMP` range, and its nanos between 0 and 999,999,999. A `Duration`'s seconds must
lie within about 10,000 years either way and its nanos between -999,999,999 and 999,999,999, and
the two must not have opposite signs.

`FieldMask` paths are joined exactly as declared, *not* lowerCamelCased the way protobuf's canonical
JSON form renders them, so they come back as they were written.

**An existing table can keep these types as `STRUCT`s.** Other writers expand them as ordinary
messages. Avro's `ProtobufData` makes each one a record of its fields, so an Avro load gives a
`Duration` the column `STRUCT<seconds INT64, nanos INT64>` and a wrapper `STRUCT<value T>`, with
`REQUIRED` sub-fields. A `Timestamp` is a record too, unless the writer registered Avro's
timestamp conversion. The flat mapping above gives those columns other types, and the sink cannot
write such a table. With [schema updates](#schema-evolution) disabled, the default, the live schema
wins and the write fails on the service. For a `StringValue` field `note`, a `FILE_LOADS` load job
fails with `Field note has incompatible types. Configured schema: record; Avro file: string.`, and
a Storage Write API append with `The proto field mismatched with BigQuery field at root.note`. With
schema updates enabled, a `FILE_LOADS` commit refuses the table before it submits a load:

```text
The serializer schema changes the type of the field note from STRUCT to STRING; a BigQuery schema update cannot change a column's type
```

The Storage Write API writers reconcile only after a schema change or a rejected append (see
[Schema evolution](#schema-evolution)), so their first failure can still be the append error above.
Under `WRITE_TRUNCATE`, a `FILE_LOADS` load skips the union, carries the serializer's schema and
replaces the table's, flattening the columns.

`ProtoSchemaOptions.builder().wellKnownTypesAsMessages(...)` expands the listed types as the
messages they are instead:

| `WellKnownType` | Column when expanded |
|---|---|
| `TIMESTAMP` | `STRUCT<seconds INT64, nanos INT64>` |
| `DURATION` | `STRUCT<seconds INT64, nanos INT64>` |
| `FIELD_MASK` | `STRUCT<paths ARRAY<STRING>>` |
| `WRAPPERS` | `STRUCT<value T>`, with `T` the wrapped scalar's column type above |

An expanded type follows the rules for any other message field. An unset field is a NULL `STRUCT`.
A set field writes its sub-fields, so `Int64Value.of(0)` is `{value: 0}`, and a `Duration` is
written as its raw `seconds` and `nanos`, with no range check. Under
[`deriveRequiredColumns()`](#nullability) the scalar sub-fields have no presence, so they are
derived `REQUIRED` while the field itself stays `NULLABLE`; a `FieldMask`'s `paths` stays
`REPEATED`. An existing table whose sub-fields are `REQUIRED` takes these rows with or without
`deriveRequiredColumns()`, because an unset field is a NULL `STRUCT` and a set one writes every
scalar sub-field. A configured JSON marking still
wins. `Struct`, `Value` and `ListValue` cannot be expanded, since they are mutually recursive. The
option applies to every write method, because `FILE_LOADS` stages Avro from the same derived schema.

#### Nullability

By default every non-repeated column is `NULLABLE`.
`ProtoSchemaOptions.builder().deriveRequiredColumns()` reads each field's presence instead:

{{< java-snippet file="BigQueryConnectorProtoNullability.java" tag="bigquery-connector-proto-nullability" >}}

| Field | Mode |
|---|---|
| `repeated`, including maps | `REPEATED` |
| plain proto3 singular scalar or enum | `REQUIRED` |
| proto3 `optional` | `NULLABLE` |
| `oneof` member | `NULLABLE` |
| singular message field | `NULLABLE` |
| proto2 `required` | `REQUIRED` |
| proto2 `optional` | `NULLABLE` |
| singular `JSON` or `GEOGRAPHY` column | `NULLABLE`, always |
| singular well-known type | `NULLABLE` — a message field, so it has presence; proto2 `required` still gives `REQUIRED` |

A plain proto3 scalar cannot say "unset" — an unset value is indistinguishable from the type
default — so `REQUIRED` is the faithful mode for it, and one the value path already satisfies: such
a field always reaches the column as `0`, `""` or the first enum value, never as NULL. proto2
`required` is listed separately because it *has* presence and is mandatory all the same, so a
presence test alone would map the one unambiguous case to `NULLABLE`.

A **proto3** map entry's `key` and `value` have implicit presence too, so a `map<string, int64>`
becomes `REPEATED STRUCT<key REQUIRED, value REQUIRED>` — which is what the Avro path derives for a
map key under its own [`deriveRequiredColumns()`](#avro-records), the two converging by design. The scope matters: a **message-valued** map follows the message rule instead, so
`map<string, Foo>` keeps a `NULLABLE` value, and in proto2 both entry fields have explicit presence
and stay `NULLABLE`.

Why `NULLABLE` is the default, and why there is no inverse switch, is in
[Column modes](#column-modes).

**A marked column is never `REQUIRED`.** A marked string without presence is left unset when empty
rather than written as `""` (see [JSON columns](#json-columns) and
[Geography columns](#geography-columns)), and "no presence" is precisely the condition that would
otherwise make the column `REQUIRED` — the two together would fail every record that legitimately
omits the field. Note this is the one place a presence-less field is *not* written: elsewhere it
always reaches the column as its type default.

Three things to weigh before enabling it:

- Only the derived schema changes. Values are converted identically either way, and toggling the
  option changes protobuf field labels rather than the encoding of any value, so rows already
  serialized stay valid.
- A record that leaves a `REQUIRED`-derived field unset is a row-level failure routed to the
  configured `FailureHandler` (see [Error handling](#error-handling)). Reaching that needs a
  proto2 `required` field missing from a partially built message; every other `REQUIRED` column is
  one the value path always writes.
- **Turning it back off later is not symmetrical.** Simply removing the option leaves existing rows
  writable, since a presence-less field still carries its default. What bites is the *field* gaining
  presence — adding `optional` to it, or moving it into a `oneof`. The derived mode becomes `NULLABLE`
  and the row then legitimately omits the column, while the table still has it `REQUIRED`. What
  happens to such a record is what [Schema evolution](#schema-evolution) describes for each write
  method; relaxing the column needs `allowFieldRelaxation`, off by default.
- **BigQuery cannot add a `REQUIRED` column to an existing table**, so a column derived this way is
  only ever created together with the table. See
  [Table auto-creation](#table-auto-creation), [Schema evolution](#schema-evolution) and
  [File loads](#file-loads) for what that means afterwards.

#### Recursive fields

A message that reuses a tree-shaped type cannot be written by default.
A node holding its parent, or a list of child nodes, makes the message's fields lead back to a
message already on the path, and the schema derivation rejects it, because a BigQuery schema cannot
nest without bound.

BigQuery itself has a rule for this case.
A load job reading Avro files whose schema refers back to an enclosing record does not fail: it
derives the table schema with the recursive fields left out.
`ProtoSchemaOptions.builder().dropRecursiveFields()` applies the same rule, so the sink leaves out
the fields such a load job leaves out, except a field marked as a `JSON` column, which it keeps (see
below).
The option decides only that.
Every field it keeps becomes the column the rest of this mapping makes of it, so a field whose
mapping differs from the Avro file's, such as a [wrapper](#well-known-types), differs here as it
does without the option.
The modes follow [Nullability](#nullability): a map's `key` and `value` are `NULLABLE` where the load
job made them `REQUIRED`.
With schema updates off, the default, every write method still appends to such a table without
changing it.
With `allowFieldRelaxation()` those map columns are treated as any `REQUIRED` column the derived schema has as
`NULLABLE`; see [Schema evolution](#schema-evolution).
A `FILE_LOADS` write with `WRITE_TRUNCATE` replaces the table's schema with the derived one, as it
does for any table.
For example, these two messages

```proto
message Tree {
  string id = 1;
  repeated Node nodes = 2;
}

message Node {
  string node_id = 1;
  Tree parent = 2;
  repeated Node children = 3;
  bool leaf = 4;
}
```

derive the columns below, which are the columns a load job derives from the Avro form of the same
records:

```text
id                 STRING
nodes              STRUCT, REPEATED
nodes.node_id      STRING
nodes.parent       STRUCT
nodes.parent.id    STRING
nodes.leaf         BOOL
```

A field is left out when its message type is one of the messages enclosing it below the root.
The root message does not count, so `nodes.parent`, whose type is the root's, is expanded once; the
same field inside that expansion, `nodes.parent.nodes`, is left out, as is `nodes.children`.
A map field is not a message of its own in this sense: a map whose value type encloses it keeps its
`key` column and loses only its `value` column.
A field whose type merely repeats a sibling's, or a message elsewhere in the tree, is not recursive
and is kept.

A field left out has no column, and no write method writes its value, even where a record sets it.
The paths left out are logged at `INFO` when the schema is derived.
Three cases interact with the other options:

- A field marked as a [`JSON` column](#json-columns), by path, by field option or automatically as a
  `Struct`, `Value` or `ListValue` is, is not left out.
  A marked message is printed as JSON rather than expanded, so marking a recursive field keeps its
  value as JSON text.
- A `jsonFieldPath` or `geographyFieldPath` under a field left out matches no field and is rejected,
  as any unmatched path is.
- A message every field of which is left out would be a `STRUCT` with no columns and is rejected,
  as `google.protobuf.Empty` is, where the load job adds a placeholder column named
  `string_field_for_empty_message`.

[`AvroSchemaOptions`](#avro-records) has the same option under the same name.

### JSON columns

The Storage Write API carries a `JSON` column as a string, so nothing in the *value* path
distinguishes it from a `STRING` column. What a JSON column needs is a **marker at schema-derivation
time**, so that the schema the connector derives — used for table auto-creation, the write stream
and load jobs — says `JSON` rather than `STRING` or `STRUCT`. `ProtoSchemaOptions` carries that
marker. Two field types can be marked:

| Source field | Written as | Note |
|---|---|---|
| message (not a map) | canonical protobuf JSON | the message is *not* expanded into a `STRUCT` |
| string | the string itself, verbatim | the value is taken to be JSON text already |

There are two ways to designate the fields, and they are unioned — a field marked either way is a
JSON column.

**By dotted field path**, when the mapping is a property of the pipeline:

{{< java-snippet file="BigQueryConnectorJsonColumns.java" tag="bigquery-connector-json-columns-paths" >}}

Paths are the proto declared field names (snake_case, not the JSON names), joined from the root
message. A path matching no field is rejected when the schema is derived, so a typo fails the job
rather than silently producing the wrong column type.

**By protobuf field option**, when the mapping is a property of the schema — the better fit for a
large proto corpus, since it is one line of configuration regardless of how many messages and
fields are involved, it survives fields being renamed or moved deeper, and it stays correct when one
job writes several message types to different destinations:

```proto
// your existing annotations proto — nothing here has to change
extend google.protobuf.FieldOptions {
  optional bool json = 50000;
}

message Event {
  string payload = 1 [(json) = true];
}
```

When the generated extension class is on your classpath, pass it directly:

{{< java-snippet file="BigQueryConnectorJsonColumns.java" tag="bigquery-connector-json-columns-option" >}}

Otherwise — a schema registry hands you descriptors but not the annotations artifact — the extension
number alone works:

{{< java-snippet file="BigQueryConnectorJsonColumns.java" tag="bigquery-connector-json-columns-option-number" >}}

Both are additive, like `jsonFieldPath`, so a job whose messages come from several sources can name
each annotation vocabulary it has to understand. Only one entry is kept per extension number:
registering the same number both ways keeps the one that carries a name — an unnamed entry would
match anything at that number and defeat the check the named one is there for — and if two
extensions claim one number, the last one registered wins.

Either way the option is found whether the descriptor knows it as a registered extension
(descriptors from generated code) or carries it as an unknown field (descriptors built from a
serialized `FileDescriptorSet` — protobuf-java does not resolve custom options against the
descriptor pool, not even for a declared dependency). An existing private extension number can
therefore be adopted as-is: no change to the protobuf sources, and no annotations proto to publish
or register.

**Prefer the extension over the bare number.** Protobuf's private extension range has no registry,
so an unrelated annotation can occupy the same number — and a job that writes several message types
is exactly where protos from different sources meet. The extension supplies the option's full name
as well, so a declaration found under a different name is treated as an unrelated option and the
field is left alone. It also makes the compiler check that the option really is a `bool`.

How much the connector can verify depends on what reaches it, in three steps:

| What is available | Name checked | Type checked |
|---|---|---|
| The generated extension class (option is a resolved extension) | yes | exactly, from the descriptor |
| The annotations proto among the descriptor's transitive dependencies | yes | exactly, from the declaration |
| Neither — the number is all there is | no | from the wire encoding only |

The name rules out a declaration that is *not* yours. It cannot arbitrate between two rival
declarations that are both in the pool: an unresolved option records only its number, so nothing
says which of them it was written against. Passing the generated extension is the only form where
the value itself carries that identity.

The third row is a real case: a `FileDescriptorSet` assembled without the annotations import leaves
nothing to identify the option but its bytes. There the connector requires the encoding of a
singular `bool` — one varint of `0` or `1` — so a string, a repeated, or an integer option outside
that range is rejected with *"is not encoded as a singular bool"* rather than silently marking a
column. An integer option that happens to hold `0` or `1` is indistinguishable from a `bool` and is
accepted; that is why passing the extension, or shipping the annotations proto with the schema, is
worth doing.

Three consequences worth knowing:

- **A field option number that matches nothing is not an error**, unlike a path — a message
  legitimately need not have JSON columns, and the same configuration is meant to serve many message
  types. A mistyped number therefore yields `STRING`/`STRUCT` columns silently, and under
  `CreateDisposition.CREATE_IF_NEEDED` that mistake becomes durable in the auto-created table.
  Check the derived schema with `serializer.getTableSchema(destination)` when adopting a number.
- **JSON-mapped strings are not validated by the connector.** Parsing every record to pre-empt a
  malformed value would defeat the point of a passthrough, so an invalid JSON string is rejected by
  BigQuery as a row-level error and routed through the configured `FailureHandler`
  (see [Error handling](#error-handling)).
- **An unset plain proto3 string leaves the column NULL**, rather than writing `""`, or gives it its
  default under [`DEFAULT_VALUE`](#column-default-values). A plain proto3
  scalar has no presence, so an unset value reaches the sink as the empty string — which is not
  valid JSON, and would fail every record that legitimately omits the field. This applies only to
  fields *without* presence: where the proto can say "unset" (`optional string`, or proto2), an
  explicit `""` is your own statement and is passed through as-is. Repeated elements are likewise
  explicit and passed through. This is also why a JSON column is never `REQUIRED` under
  [`deriveRequiredColumns()`](#nullability) — the condition that leaves the value unset is the
  same one that would make the column mandatory.

Marking a field that is neither a message nor a string — including a proto map, whose BigQuery shape
is `REPEATED STRUCT<key, value>` — is rejected when the schema is derived, through either mechanism.

### Geography columns

The Storage Write API carries a `GEOGRAPHY` column as a string too, so it needs the same
**schema-derivation marker** a [JSON column](#json-columns) does, and for the same reason: nothing in
a protobuf descriptor or an Avro schema says "this string is a geometry", and BigQuery's own
documentation is explicit that schema auto-detection loads WKT as `STRING`.

**By dotted field path**, on both derived serializers, under the same name:

{{< java-snippet file="BigQueryConnectorGeographyColumns.java" tag="bigquery-connector-geography-columns-paths" >}}

**By protobuf field option**, when the mapping is a property of the schema rather than of the
pipeline — the same trade-off as for [JSON columns](#json-columns), and the same mechanism, so a
`bool` extension of `google.protobuf.FieldOptions` marks the fields wherever they appear:

```proto
// your existing annotations proto — nothing here has to change
extend google.protobuf.FieldOptions {
  optional bool geography = 50006;
}

message Site {
  string boundary = 1 [(geography) = true];
}
```

{{< java-snippet file="BigQueryConnectorGeographyColumns.java" tag="bigquery-connector-geography-columns-option" >}}

Everything configured is unioned, so a field selected any of those ways is a `GEOGRAPHY` column. As
with JSON, a field option **number matching no field is deliberately not an error** — one
configuration is meant to serve every message type a job writes — so a mistyped number yields
`STRING` columns silently, and under `CreateDisposition.CREATE_IF_NEEDED` that mistake becomes
durable in the auto-created table. Check the derived schema with
`serializer.getTableSchema(destination)` when adopting a number. `AvroSchemaOptions` has no
annotation-driven form, because Avro has no field-option mechanism to key off.

The value must already be one of the text forms BigQuery accepts for a geography — WKT
(`POINT(1 2)`), hex-encoded WKB, or GeoJSON — and reaches the column verbatim. Everything the JSON
marker says about that passthrough holds unchanged here: the connector does **not** validate the
value, so malformed geometry is a BigQuery row-level error routed to the configured
`FailureHandler` (see [Error handling](#error-handling)); an unset presence-less proto string is
left `NULL`, or its default under [`DEFAULT_VALUE`](#column-default-values), rather than written as
`""`, which is not a valid geometry either; and a marked column is
therefore never `REQUIRED` under [`deriveRequiredColumns()`](#nullability). A repeated marked field
becomes `REPEATED GEOGRAPHY`.

Two differences from the JSON marker, both deliberate:

- **Strings only.** `jsonFieldPath` also accepts a message and writes its canonical protobuf JSON;
  no protobuf message means a geography to BigQuery, so there would be nothing to write. Marking a
  message, a map, or any non-string field is rejected when the schema is derived — including by
  annotation, where you do not choose which fields are selected, so one annotation landing on a
  message field fails the job rather than skipping that field.
- **A field marked both ways is an error**, not a precedence question — a column has one type. One
  extension number registered as *both* a JSON and a geography option is rejected by `build()`, since
  it is broken for every message rather than for some. Every other collision — an option against a
  path, or two different numbers meeting on one field — needs a descriptor and so is rejected when the
  schema is derived. It also covers marking a `Struct`, `Value` or `ListValue` field, which is
  [automatically a `JSON` column](#well-known-types): the configured marking wins, and is then
  rejected for not being a
  string, rather than silently falling back.

Changing an existing `STRING` column to `GEOGRAPHY` by adding the marker to a running pipeline is a
**breaking schema change**. Schema evolution only relaxes modes and adds columns, so the union is
rejected rather than rows being corrupted — see [Schema evolution](#schema-evolution).

`FILE_LOADS` carries a `GEOGRAPHY` column as well: staged files hold the text in a `string`
field and the load job is given an explicit destination schema that types it. That pairing is
verified end to end against real BigQuery by `BigQueryFileLoadsITCase`, BigQuery's documentation
describing WKT loading for CSV and JSON but not for Avro.

`INTERVAL` and `RANGE` stay outside what the two *derived* serializers can produce, **considered and
declined** rather than overlooked. (The [JSON serializer](#json-records) derives nothing, so what its
supplied schema may contain is a separate question — `RANGE` it rejects outright.)

- **`INTERVAL`.** Avro's `duration` logical type is a `fixed(12)` of months, days and milliseconds,
  while BigQuery's `INTERVAL` is a year-month part plus a day-time part at microsecond precision.
  They are not the same value space, so either direction is a lossy re-encode. `TableSchemaToAvroConverter`
  rejects `INTERVAL` outright, so deriving one would also break the FILE_LOADS round trip
  `AvroSchemaRoundTripTest` pins — which is why `google.protobuf.Duration` maps to `INT64`
  microseconds rather than to `INTERVAL`.
- **`RANGE`.** Neither Avro nor protobuf has an equivalent, so supporting it would mean reading a
  two-field record as a range by convention. `TableSchemaToAvroConverter` rejects it too.

### Avro records

`AvroRecordSerializationSchema` writes Avro records without a protobuf definition in sight. It takes
one Avro writer schema for the whole job — as a `Schema` or as its JSON text, for jobs that read it
from a schema registry or a configuration option — derives the BigQuery schema from it, and
rewrites each record into the protobuf row the Storage Write API accepts.

{{< java-snippet file="BigQueryConnectorAvroRecords.java" tag="bigquery-connector-avro-records-sink" >}}

Records are accepted as `IndexedRecord`, so generated `SpecificRecord` classes work too. Values are
read in whichever representation the record carries: a `GenericRecord` decoded without conversions
holds the raw base value (`long`, `int`, `ByteBuffer`), while a `SpecificRecord` generated with
Avro's logical-type conversions holds `Instant`, `LocalDate`, `LocalTime`, `LocalDateTime`,
`BigDecimal` or `UUID`. Both are accepted for every logical type.

**Type mapping.**

| Avro | BigQuery |
|---|---|
| `string`, `string` + `uuid` | `STRING` |
| `enum` | `STRING` (the symbol name) |
| `bytes`, `fixed` | `BYTES` |
| `int`, `long` | `INT64` |
| `float`, `double` | `DOUBLE` |
| `boolean` | `BOOL` |
| `int` + `date` | `DATE` |
| `int` + `time-millis`, `long` + `time-micros` | `TIME` |
| `long` + `timestamp-millis`, `long` + `timestamp-micros` | `TIMESTAMP` (microseconds) |
| `long` + `local-timestamp-millis`, `long` + `local-timestamp-micros` | `DATETIME` |
| `bytes`/`fixed` + `decimal(p, s)` | `NUMERIC` when `s ≤ 9` and `p - s ≤ 29`, else `BIGNUMERIC` (`s ≤ 38`, `p - s ≤ 38`); the precision and scale are carried onto the column |
| `record` | `STRUCT`, recursively |
| `map<string, V>` | `REPEATED STRUCT<key, value>` — the shape a proto map already gets |
| `array<T>` | mode `REPEATED`, whether or not a union around it admitted null — as does a map |
| anything else | mode `NULLABLE`; `REQUIRED` under `deriveRequiredColumns()` when not a `["null", T]` union |

**Nullability.** Every non-repeated column is `NULLABLE` by default, as on every other serializer
(see [Column modes](#column-modes) for why).
`AvroSchemaOptions.builder().deriveRequiredColumns()` reads the Avro schema instead, deriving
`REQUIRED` for any field that is not a `["null", T]` union:

{{< java-snippet file="BigQueryConnectorAvroRecords.java" tag="bigquery-connector-avro-records-required-columns" >}}

This changes the derived schema — the one used for table auto-creation, for the write stream and for
load jobs. `REPEATED` fields are unaffected, since a BigQuery `REPEATED` column cannot be `NULLABLE`;
nested record fields and map entry columns are covered along with the rest, so a map key becomes
`REQUIRED` too — the same shape the protobuf path derives for a proto3 map key under the same option.

The one thing it changes in the value path is what happens to a record that omits a field the Avro
schema declares mandatory: by default the column is left unset, and under `deriveRequiredColumns()`
that record is a row-level failure routed to the configured `FailureHandler`. Records that do carry
the value convert identically either way.

It also changes what staged FILE_LOADS files look like, since `NULLABLE` becomes `["null", T]` on the
way back out: a value costs a union branch index and an unset field is written as an explicit Avro
null. Self-consistent — both staging converters read the same derived schema — but worth knowing when
comparing file sizes across the change.

**Writing into a table that already has `REQUIRED` columns.** Tables an Avro pipeline auto-created
before this default changed have `REQUIRED` scalars, and the derived schema no longer agrees with
them. The disagreement is tolerated silently: the schema union only ever *relaxes*, and relaxing needs
`allowFieldRelaxation`, which is off by default. Rows that carry every value are unaffected. A row
that omits one is not, and where it surfaces depends on the write method:

| Write method | A row omitting a column the table has as `REQUIRED` |
|---|---|
| `STORAGE_API_*` | BigQuery rejects that row unless the column receives a default ([Column default values](#column-default-values)); it is routed to the `FailureHandler` per policy |
| `FILE_LOADS` | the **load job** fails, taking every other row in the same commit with it — there is no row-level policy at load time |

So on a pre-existing table, either keep `deriveRequiredColumns()` on — which reproduces the old
schema and moves the rejection back to the client, where the message names the field — or relax the
table's columns once with `schemaUpdateOptions(SchemaUpdateOptions.builder().allowFieldRelaxation()
.build())`.

**JSON columns.** `AvroSchemaOptions.builder().jsonFieldPath("event.payload")` derives a `string`
field at that dotted path as a [`JSON` column](#json-columns) instead of `STRING`. As on the
protobuf path the value is passed through verbatim and is *not* validated — malformed JSON is a
BigQuery row-level error, routed to the configured `FailureHandler`. A path matching no field, or
matching a field that is not a `string`, is rejected when the schema is derived. A marker is needed
at all because Avro has no standard JSON logical type to infer the column from; there is no
annotation-driven equivalent of `ProtoSchemaOptions`' field options for a different reason, that Avro
has no field-option mechanism to key off.

**Geography columns.** `AvroSchemaOptions.builder().geographyFieldPath("site.boundary")` does the
same for a [`GEOGRAPHY` column](#geography-columns), on the same terms — string fields only, the
value passed through unvalidated, never `REQUIRED`. As with JSON columns there is no
annotation-driven equivalent of `ProtoSchemaOptions`' field options: Avro has no field-option
mechanism to key off, which is the reason for both. A path claimed by both markers is rejected.

**Recursive fields.** `AvroSchemaOptions.builder().dropRecursiveFields()` leaves out each field
whose record type, after an optional `["null", T]` union and an array, is one of the records
enclosing it below the root. This is the rule a BigQuery load job applies to the same Avro schema,
described with an example under [Recursive fields](#recursive-fields).
It decides only which fields are left out; every other field is mapped as it is without the option.
For the shapes
[ADR-0212]({{< param BookRepo >}}/blob/main/docs/adr/0212-recursive-message-fields-can-be-left-out-by-bigquerys-avro-load-rule.md)
measured, with `deriveRequiredColumns()` also set, the derived schema equals
the load job's, modes included, except that a record every field of which is left out is rejected
rather than given the load job's placeholder column.
An array of nullable elements, or of a union with more than one non-null branch, is rejected whether
or not its record encloses it, as it is without the option.
A path marked as a `JSON` or `GEOGRAPHY` column on a recursive record is rejected as a marking on
any record is, rather than disappearing with the field.

**Rejected at job start**, because writing something plausible instead would be worse than failing
early: unions with more than one non-null branch (BigQuery has no union type), a bare `null` field,
arrays of nullable elements and arrays of arrays or maps (a `REPEATED` column holds no NULLs and
does not nest), recursive record types unless `dropRecursiveFields()` is set, sibling fields whose names differ only by case (the Storage
API lowercases descriptor field names), a decimal wider than `BIGNUMERIC`, and the logical types
BigQuery cannot store without losing information — `timestamp-nanos`, `local-timestamp-nanos`,
`duration`, `big-decimal`, and `uuid` on a `fixed`. A logical type Avro itself rejects as invalid is
dropped by its parser, so the field lands on its base type.

"Job start" is literal: the schema is derived when `AvroRecordSerializationSchema.of(...)` is called, so a
mapping problem is thrown where the pipeline is built. Deferring it to the first record would put it
inside the sink's per-record failure handling, where a log-and-drop or DLQ policy would swallow one
misconfiguration once per record instead of failing the job.

**Row-level failures**, routed to the `FailureHandler` (see
[Error handling](#error-handling)): a missing value for a `REQUIRED` column — which for a
derived schema means only under `deriveRequiredColumns()`, since otherwise no derived column is
mandatory (see [Column modes](#column-modes)) — a null element in a
repeated field, a decimal too wide or too precise for its column, and a value whose Java type does
not match the field. A `BigDecimal` carrying more fractional digits than the column declares is one
of these rather than being rounded silently — the byte form of the same field cannot express it
either.

A null array and an empty one are indistinguishable once written: `["null", array<T>]` derives a
`REPEATED` column, and BigQuery has no NULL array to map the difference onto.

**Cost.** Conversion is one pass over each record, reading Avro values and writing protobuf ones.
Note that a protobuf stream is not free either — `ProtoMessageSerializationSchema` also rebuilds every record
into the row descriptor's shape, since the Storage Write API wants BigQuery's column layout rather
than your message's — but it starts from protobuf accessors rather than Avro ones and has no logical
types to convert.

### JSON records

`JsonDocumentSerializationSchema` writes records that are JSON documents, as `String`s. JSON carries no schema of its
own, so unlike the protobuf and Avro serializers this one cannot derive the destination schema — it
is supplied, in whichever form the surrounding code already holds:

{{< java-snippet file="BigQueryConnectorJsonRecords.java" tag="bigquery-connector-json-records-sink" >}}

`of(...)` takes either the Storage API `TableSchema` the sink uses internally or the REST client's
`Schema` — the type a table read back through `BigQuery.getTable(...)` gives you. That schema is the
source of truth for table auto-creation, the write stream and load jobs, and it decides every column
type, [`JSON` columns](#json-columns) included: there is no marker option here, because the schema
already says so. A column type the Storage descriptor conversion cannot express — `RANGE` today — is
rejected when the serializer is created, so it fails where the pipeline is built rather than on the
first record.

**Column modes work the same way, which is why there is no nullability option here either.** The
other two serializers need one because they derive modes from a source schema that may not mean what
it appears to (see [Column modes](#column-modes)); here you wrote the schema, so a `REQUIRED` column
in it is your own statement and is passed through as-is — including when you fetched it from the
destination table, which is the point of the `Schema` overload. A column with no mode set is
`NULLABLE`, so the unconstrained default still holds for anything you did not decide. The
consequence to know: a document omitting a `REQUIRED` column is a row-level failure, reported by the
conversion library and routed through the configured `FailureHandler`.

Conversion is the Storage Write API client's own `JsonToProtoMessage`, the same one
`JsonStreamWriter` uses. What each column type accepts:

| Column | JSON value |
|---|---|
| `STRING` | a string; a number or boolean is stringified |
| `INT64`, `DOUBLE`, `BOOL` | the matching JSON type, or its string form |
| `NUMERIC`, `BIGNUMERIC` | a string (exact) or a number |
| `TIMESTAMP` | an ISO-8601 string, **or a number read as epoch microseconds** |
| `DATE` | a `yyyy-MM-dd` string, or a number read as days since the epoch |
| `DATETIME`, `TIME` | a string |
| `JSON` | the JSON **text**, as a string — not a nested object |
| `GEOGRAPHY` | a string in WKT, hex-encoded WKB or GeoJSON |
| `BYTES` | a JSON array of byte values — not base64 |
| `STRUCT` | an object |
| `REPEATED` | an array |

Three of those rows are traps worth stating plainly, because each is accepted rather than rejected:

- **A bare number in a `TIMESTAMP` column is epoch microseconds.** Epoch seconds and epoch
  milliseconds — the two encodings a JSON document usually carries — are therefore stored as some
  other instant, with no error anywhere. Send an ISO-8601 string, or convert before the sink.
- **A `JSON` column takes the JSON text as a string**, so `{"payload":{"k":1}}` fails and
  `{"payload":"{\"k\":1}"}` is what to write.
- **A `BYTES` column takes a JSON array of byte values**, such as `[104,105]` — not the base64
  string that protobuf's own canonical JSON mapping uses, and that BigQuery's own JSON load path
  requires. A base64 document fails per record, so pre-decode it with a `map` before the sink. The
  gap is in the conversion library rather than here, and is reported there as
  [googleapis/google-cloud-java#13980](https://github.com/googleapis/google-cloud-java/issues/13980);
  [#131]({{< param BookRepo >}}/issues/131) tracks it, and is where to check whether it has landed.

Keys are matched to columns **case-insensitively**, so a key whose spelling differs from the column's
is not an unknown field — and two keys differing only by case are not two fields either: a null is
skipped, a repeated column takes the elements of both, and of two values for a singular column one
wins, which one undefined. The client library lower-cases each key with the JVM's default locale.
Most locales lower-case keys as `Locale.ROOT` does, so by default the serializer hands it the keys as
parsed. Turkish, Azerbaijani and Lithuanian do not, and neither does Thai for a key holding a Greek
capital sigma. Under Turkish, `userId` lower-cases to `userıd` and names no column, so the record
fails, with a message naming such a key and the option below, or, with `ignoreUnknownFields()`,
loses the value; and a key `İD` reaches a column `id`, which it does not name under an English
locale.

Where a task manager may run under such a locale, ask for
`JsonDocumentOptions.builder().normalizeKeysForDefaultLocale()`. The match then does not depend
on the default locale, for the reason [Column names](#column-names) gives: the serializer
normalizes keys by renaming a key such as `userId` before the client library lower-cases it, at
every `STRUCT` level, and leaves the text of a `JSON` column alone. The one exception is a document
holding so many spellings of one column's key that none is left for the renamed key, such as `ID`,
`id` and `iD` together under Turkish: the record fails, where an English locale would accept it.
The renaming costs a lookup per key. Measured on the serializer alone, that was a few percent of
its time per record where no key needed renaming, and under Turkish, where keys were renamed, a
record took 9 to 16% longer than under English without the option.

**Unknown fields.** A document carrying a field the table has no column for fails the record, on the
grounds that discarding data should be asked for. Ask for it when the source is a document stream
nobody controls — a topic whose producers add fields ahead of the table being the usual case:

{{< java-snippet file="BigQueryConnectorJsonRecords.java" tag="bigquery-connector-json-records-ignore-unknown-fields" >}}

A record whose fields are *all* dropped as unknown produces a row with every column NULL rather than
a failure — worth knowing if the destination has no `REQUIRED` column to catch it.

**Row-level failures**, routed to the `FailureHandler` (see
[Error handling](#error-handling)): text that is not a JSON object, a record carrying more than one
JSON value, an empty object, a value that will not convert to its column type, a missing `REQUIRED`
column, and an unknown field unless the option above is set. The client library reports the
conversion failures as unchecked exceptions; the serializer converts them so the sink can route the
row rather than fail the job. The `FailedRow` carries the diagnostic but not the document — the
writer is stateless, as on the other two paths.

The multi-value check is there because parsing stops at the end of the first JSON value: without it
a mis-split newline-delimited record would silently become one row and drop the rest.

**The schema is fixed for the life of the job.** This serializer reports no schema fingerprint, so
the sink never refreshes the stream from it. A table that has to follow its producers means
rebuilding the serializer and restarting.

**Cost.** Conversion is a JSON parse on top of the per-record pass the Avro serializer already
costs. Where the input format is yours to choose and throughput matters, a native protobuf record
avoids both.

### Table auto-creation

Under the default `CreateDisposition.CREATE_IF_NEEDED`, an append failing with a
[missing-table verdict](#a-missing-table-does-not-say-not_found) is
recovered on the task thread: the destination table is created through the BigQuery REST API
(schema from the serializer's `getTableSchema`; partitioning, partition filter requirement,
clustering, description, labels and Cloud KMS key from `tableCreateOptions(...)` or a
per-destination `tableCreateOptionsProvider(...)`), the
destination's stream writer is rebuilt, and the failed batch is re-appended with backoff while
table metadata propagates to the Storage Write API backend. Creation is idempotent across
parallel subtasks (HTTP 409 is treated as success); the credentials need
`bigquery.tables.create` on the destination dataset. Options apply only at creation time —
existing tables are never modified.

For additive writes, creation is the **only** moment a `REQUIRED` column can appear: BigQuery cannot
add one to an existing schema. So the serializer's [column modes](#column-modes) are decided here,
durably, and relaxing a column afterwards is a schema update rather than an edit.
`FILE_LOADS` with `WRITE_TRUNCATE` is different because it replaces the schema wholesale, while
`WRITE_TRUNCATE_DATA` replaces only the data and preserves the existing schema and constraints.

With `CreateDisposition.CREATE_NEVER`, writing to a missing table fails the job immediately.

`TableCreateOptions.requirePartitionFilter(true)` makes BigQuery refuse a query on a created table
that does not filter on its partitioning column, or on the `_PARTITIONTIME` pseudocolumn for a table
partitioned on ingestion time.
A table that a destination resolver opens later is therefore guarded from its creation, with no
`ALTER TABLE` after its first write.
The requirement needs time partitioning: BigQuery creates an unpartitioned table without it and
reports nothing, so `build()` rejects the combination.
The sink's own writes read no rows from the table and need no filter, under every write method,
including the copies and the terminal query that finish a `FILE_LOADS` commit (measured).
The [source](#push-down) is refused the same way unless its row restriction constrains the
partitioning column.

On a table partitioned on ingestion time, rows the two Storage Write API methods wrote had a NULL
`_PARTITIONTIME` right after the write, measured on 2026-11-17, while the rows a load job wrote were
already in the current day's partition.
A query that has to count such rows filters with `_PARTITIONTIME IS NULL` as well, which satisfies
the requirement:

```text
WHERE _PARTITIONTIME >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 DAY)
   OR _PARTITIONTIME IS NULL
```

A CDC sink refuses the requirement for the tables it creates.
A query on a CDC table merges the upserts BigQuery has not applied yet whenever `max_staleness` is
unset or the last background apply is older than it, and that merge prunes no partitions, so
BigQuery refuses the query even when it filters on the partitioning column.
Google's
[change data capture documentation](https://cloud.google.com/bigquery/docs/change-data-capture)
lists the `requirePartitionFilter` table option among what such a table cannot support.
Measured after one write, with a filtered query every 30 seconds: refused throughout without
`max_staleness` (6 minutes observed) and with a 2-minute one (13 minutes), and with a 5-minute one
answered correctly only after the first background apply, about 13 minutes after the write.
Under `CREATE_IF_NEEDED`, `build()` therefore rejects `requirePartitionFilter(true)` together with
`cdcOptions(...)`, and a `tableCreateOptionsProvider(...)` that returns it fails the creation of that
CDC table.
A user who accepts those refusals can add the requirement to an existing table with `ALTER TABLE`,
since the sink never applies creation options to an existing table.

#### Table metadata

A table the sink creates carries the `description` and `labels` of its `TableCreateOptions`.
Column descriptions are not creation options: they travel with the serializer's `TableSchema`, so a
column with a description in that schema has it in a created table and in a column that a schema
update appends.
The protobuf, Avro and `RowData` serializers derive no column descriptions; a schema written by
hand, such as the one a JSON serializer is given, can carry them.
Reconciliation keeps the description of every existing column, and it never adds a description to a
column that already exists without one.
`FILE_LOADS` under `WRITE_TRUNCATE` is the exception: its load replaces the schema, column
descriptions included, with the serializer's, but keeps the table's description and labels, as does
the copy that finishes a commit too large for one load job (both measured).

BigQuery checks a label's key and value, and the number of labels, when it creates the table; the
builder checks only that keys are not blank, that values are not `null`, and that `flink_gcp_cdc` is
not among the keys.
A label BigQuery rejects therefore fails the job when the sink first creates a table with it: as
early as a missing table's first record, or as late as the next commit (the next checkpoint, or the
end of a batch job), depending on the write method and on whether a location is configured.
For a destination resolver that opens a new table later, such as
[a table per day]({{< relref "docs/examples/bigquery" >}}#a-table-per-day), it is only when that
table first receives rows.

A table that already exists keeps the description and labels it has, as it keeps its partitioning,
clustering and encryption: these are creation options, and `TableCreateOptions` never updates an existing
table.
(The CDC contract is separate: under `RECONCILE` it may change an existing CDC table's provisioning
label and maximum staleness, as [Change data capture](#change-data-capture) describes.)

#### Customer-managed encryption keys

A table the sink creates is encrypted with the Cloud KMS key that `TableCreateOptions.kmsKeyName(...)`
names, given as the key's resource name
`projects/<project>/locations/<location>/keyRings/<ring>/cryptoKeys/<key>`.
This covers every path that creates a table: the Storage Write API methods, CDC table
provisioning, and `FILE_LOADS`.
The key must be in the dataset's location, and BigQuery's encryption service account
(`bq-<project number>@bigquery-encryption.iam.gserviceaccount.com`) needs the
`roles/cloudkms.cryptoKeyEncrypterDecrypter` role on it.
BigQuery checks both when it creates the table, so a wrong key fails the job at creation rather than
when the job is built.

Like the rest of `TableCreateOptions`, the key is a creation option: the connector does not change
the encryption of a table that already exists, with the two exceptions `WRITE_TRUNCATE` brings below.
A configured key that differs from an existing table's own key is not an error; the existing key
wins.

`FILE_LOADS` needs more than the created table's key, because two of BigQuery's behaviors meet in
its commit protocol (both measured):

- a job that states a key other than its existing destination's fails with "Existing table
  encryption settings do not match encryption settings specified in the request", unless the job
  replaces the table;
- a `WRITE_TRUNCATE` load, copy or query that states no key replaces its destination's encryption
  with the default, so a table encrypted with a customer-managed key silently loses it.

The commit therefore reads the destination's key with its schema and states it on every
`WRITE_TRUNCATE` job.
Its temporary tables are written only by such jobs, so they are encrypted with the destination's key
too, and under `WriteDisposition.WRITE_TRUNCATE` the destination keeps its key across commits.
Appends, `WRITE_EMPTY` and the `WRITE_TRUNCATE_DATA` query keep the destination's encryption without
a key and state none.
A destination without a key of its own states none, and its temporary tables take the default
encryption described below.

`WRITE_TRUNCATE` has two exceptions to "the connector does not change an existing table's
encryption", both because a replacing job sets the table's encryption whatever it states:

- a destination encrypted with a Google-owned key takes the default encryption, because a job
  cannot state "no customer-managed key", so a dataset or project default key set since the table
  was created applies;
- the key is read when the commit reconciles the destination, so a key an operator changes during
  the commit is set back by that commit's replacing job, and the next commit reads the restored
  key, so the operator's key is lost until it is set again; a key changed between commits is
  kept.

A commit retried after an earlier attempt filled some of its temporary tables re-attaches to those
loads rather than running them again while the tables survive under the same schema, so those
tables keep the encryption they had then.
They are working tables that the commit deletes once it succeeds, on a best-effort basis.
A table whose delete fails stays until its own expiration, `tempTableExpiration`, removes it, if
this version prepared it (see below for those an earlier version left).
The destination's key is decided only by the final job: an append states none, and a
`WRITE_TRUNCATE` copy states the current key.

Without `kmsKeyName(...)`, BigQuery's own defaults apply: the dataset's default key, else the
project's default key (`region-<location>.default_kms_key_name`), else a Google-owned key.
The objects `FILE_LOADS` stages in Cloud Storage are encrypted with the staging bucket's default
key; the connector has no option for them, because they are deleted once their commit succeeds.
A deployment that requires a customer-managed key for staged data sets that key as the bucket's
default.

#### Losing the creation race costs a retry, not the job

HTTP 409 is not the only way to lose the race. Past a handful of concurrent creations of the same
table, BigQuery answers the **per-table metadata-update quota** instead — measured 2026-08-08 by
racing sixteen creations at one absent table, of which five came back:

```text
403  rateLimitExceeded
Exceeded rate limits: too many table update operations for this table.
```

That is not a 409, so it does not count as success, and the client library does not retry it either
(its own retryable set is `500/502/503/504`). The connector retries the creation in place within the
**recovery** budget — the same `recovery*` values the rest of the repair path uses, never the longer
schema-wait one, since a rate limit on table updates clears in seconds. At most one creation budget
is spent per repair, so the worst case is one recovery budget for the creation on top of the one the
enclosing repair already has.

This holds for **every** write method, not only the storage ones: FILE_LOADS creates its destination
tables in the committer, and that creation is retried too — on `schemaReconcile*`, already this
write method's budget for contention on the same per-table metadata quota.

Retried or not, `tablesCreated` counts one creation per table this subtask asked for.
Eager CDC verification of an existing table does not increment it.

A failure that repeating cannot fix — a `bigquery.tables.create` denial, an invalid schema — is not
retried and surfaces immediately. Nor is the neighbouring `quotaExceeded` reason, which BigQuery
attaches to quotas refilling on boundaries longer than any connector budget as well as to rates: it
has not been observed for a creation here, and spending the budget on one would only delay a failure
that already names its own reason.

#### A missing table does not say `NOT_FOUND`

Opening a Storage Write API stream against a table that is not there answers **`PERMISSION_DENIED`**,
not `NOT_FOUND`:

```text
PERMISSION_DENIED: Permission 'TABLES_GET' denied on resource
'projects/p/datasets/d/tables/t' (or it may not exist).
```

BigQuery masks the table's existence, as an API that must not let an unauthorised caller probe for
table names has to. The same masking appears again in the window right after the connector creates
the table, while metadata propagates. Both codes therefore count as "the table may not be there",
under `CREATE_IF_NEEDED` and while a just-created table settles.

**The permission the message names is not worth reading.** Three cases have been observed and none
predicts another: an absent table answers `TABLES_GET` to a default-stream append and
`TABLES_UPDATE_DATA` to the exactly-once path's `CreateWriteStream`, while the propagation window
answers `TABLES_UPDATE_DATA` to that same append. The connector matches the status code and never
the text.

The propagation window is not confined to opening a stream. On the exactly-once path it can also
reach the `FlushRows` that commits a checkpoint, so under `CREATE_IF_NEEDED` the committer waits it
out on the same **recovery** budget rather than failing the checkpoint — it creates nothing itself,
so the wait is its whole repair. Price it before relying on it: with the default `recovery*` values
that budget is **about 55 s**, and a commit fails at the first committable that exhausts it, so a
job whose credentials genuinely lack the write permission reports that much later than it used to.
A restart pays it again, once, because the committer re-commits the restored committables during
task initialization and the task fails at the first one that exhausts the budget.
Shorten it with `recoveryMaxAttempts`/`recoveryMaxBackoff`,
or opt out of both the wait and auto-creation with `CreateDisposition.CREATE_NEVER`, under which the
committer fails immediately since nothing in such a job creates tables.

**Where the window does not reach is measured too.** On the exactly-once path the appends between
the stream and the commit are not covered by any allowance, and that is a result rather than a
gap: over 140 trials — each creating a table, opening a stream on it and appending immediately —
no append was ever denied, while the `FlushRows` taken on the same table right afterwards was
denied eleven times. So the appends were not merely quick enough; the window was open at that
moment and they did not see it. Opening the stream needed the allowance in a quarter of those
trials. The consequence for a job: under `CREATE_IF_NEEDED` a masked denial at an append would
fail the ongoing write rather than be waited out, leaving restart-and-restore as the repair. None
has been seen.

The committer takes only the masked `PERMISSION_DENIED` and not `NOT_FOUND`. That is a
widen-only-what-was-measured rule rather than a claim about `NOT_FOUND`: every observation of a
table the service will not confirm has been the masked code, while `FlushRows` targets a write
stream, and what an [expired stream](#exactly-once-buffered-streams) answers is not documented and
has not been measured here. So a `NOT_FOUND` at commit time stays terminal.

The cost of reading `PERMISSION_DENIED` that way falls on a job whose credentials genuinely lack
the permission. It now attempts one table creation before failing — and fails naming
`bigquery.tables.create`, which says more than the masked permission did. Where that attempt
*succeeds*, including the HTTP 409 the connector treats as success for an existing table, the batch
is then re-appended for the rest of the **recovery** retry budget before the job fails, so the
failure arrives later than it used to. It is never waited out on the fifteen-minute schema budget,
even when the repair was already running there. And a job holding `bigquery.tables.create` but not
the data-write permission leaves behind the empty table it was authorised to create. A failure that
names individual rows is excluded: rows plus a code is a verdict about the data, not about the
table. A Storage API endpoint in a region other than the dataset pays the same cost, and a failure
that ends on the masked denial then names the configured endpoint as a possible cause
([Regional and private endpoints](#regional-and-private-endpoints)).

Measured against the service on 2026-08-06 for the default stream and on 2026-08-08 for the
exactly-once path (the 140-trial append-versus-flush comparison above on the same day, seven runs of
twenty), both with credentials the REST API answers `Not found` for on the same table. The
goccy emulator answers `NOT_FOUND` (and `UNKNOWN` on both the default stream and
`CreateWriteStream`), so emulator tests alone cannot see this — which is why they did not, and why
auto-creation had never once fired against the real service.

### Schema evolution

All three sink write methods support schema evolution, but they do not use one update protocol.
`SchemaUpdateOptions` defines the common widening policy: new fields require `allowNewFields()`, and `REQUIRED` to `NULLABLE` changes require `allowFieldRelaxation()`.
Each write method applies that policy at a boundary that preserves its delivery contract:

| Write method | Reconciliation boundary | Write-path behavior |
|---|---|---|
| `STORAGE_API_AT_LEAST_ONCE` | When the serializer fingerprint changes or an append reports a schema mismatch | Reconcile the live table through the REST API, rebuild the default-stream writer with the current descriptor and re-append; a lost append response can produce a duplicate, as allowed by at-least-once delivery |
| `STORAGE_API_EXACTLY_ONCE` | When the serializer fingerprint changes or an append reports a schema mismatch | Drain rows encoded with the old descriptor, reconcile the live table, then reopen the local appender on the same buffered stream at the same next offset; the remote stream and checkpoint state do not change |
| `FILE_LOADS` | Once per destination before the first load of each batch run or streaming checkpoint | Reconcile the live table and put that schema on every load job; `WRITE_APPEND` and `WRITE_TRUNCATE_DATA` also carry BigQuery's native `ALLOW_FIELD_*` options, `WRITE_EMPTY` uses the connector's pre-load reconciliation, `WRITE_TRUNCATE_DATA` preserves the live schema and constraints, and `WRITE_TRUNCATE` replaces the schema wholesale |

With schema updates disabled, the Storage Write API methods fail a schema-mismatch append.
`FILE_LOADS` instead makes the live table schema win and warns once per destination; a staged field absent from that schema is ignored by BigQuery.

#### Nullability and reconciliation

Column-mode derivation and schema reconciliation are separate decisions.
The serializer first produces the desired schema: every non-repeated column is `NULLABLE` by default, while `ProtoSchemaOptions.builder().deriveRequiredColumns()` and `AvroSchemaOptions.builder().deriveRequiredColumns()` opt into the rules under [Column modes](#column-modes).
For Table API sinks, `sink.derive-required-columns = true` similarly maps a `NOT NULL` column to `REQUIRED`.
JSON serializers use the mode written in their supplied schema.

Reconciliation then compares that desired schema with the live table.
`SchemaUpdateOptions.allowFieldRelaxation()` controls only an existing `REQUIRED` to `NULLABLE` change; it does not derive column modes, and disabling `deriveRequiredColumns()` does not by itself alter an existing table.

| Situation | Result |
|---|---|
| The connector creates a missing table | The desired modes are used unchanged, so an opted-in derived column can be created as `REQUIRED` |
| A new desired field is `REQUIRED` but the table already exists | `allowNewFields()` adds it as `NULLABLE`; BigQuery cannot add a `REQUIRED` field to an existing schema |
| The table field is `REQUIRED` and the desired field is `NULLABLE` | It stays `REQUIRED` unless `allowFieldRelaxation()` is enabled; after relaxation it is `NULLABLE` |
| The table field is `NULLABLE` and the desired field is `REQUIRED` | It stays `NULLABLE`; additive reconciliation never tightens modes |
| `FILE_LOADS` uses `WRITE_TRUNCATE` | Reconciliation is bypassed and the desired schema replaces the table schema, including its modes |
| `FILE_LOADS` uses `WRITE_TRUNCATE_DATA` | The live schema and constraints are preserved; enabled schema-update options may still add fields or relax modes before the data replacement |

The row-level consequence is independent of how the mismatch arose.
A row that omits a field while the live table still declares it `REQUIRED` is rejected by the Storage Write API unless the column receives a default ([Column default values](#column-default-values)), or fails the whole `FILE_LOADS` load job.

#### Storage Write API connections

Schema changes are handled without a job restart on both Storage Write API methods:

- **Server-pushed schema updates on the default stream** — when an append response reports `updated_schema` (the
  table's schema changed, e.g. through DDL), the destination's stream writer is rebuilt with a
  fresh serializer descriptor. A raw Storage Write API `StreamWriter` never refreshes its schema
  by itself, also not under connection-pool multiplexing.
- **Serializer schema changes** — a serializer with an evolving schema overrides
  `getSchemaFingerprint(destination)` to return a cheap token that changes with its schema. The
  writer compares it per record and refreshes the destination's connection *before* appending rows
  serialized under the changed schema.
  The buffered writer first drains rows serialized under the old descriptor, then reopens the same
  remote stream at its unchanged next offset.
- **Stale-stream-writer failures** (`STREAM_FINALIZED`, `STREAM_NOT_FOUND`,
  `INVALID_STREAM_STATE`, writer-closed, the SDK's callback-wait watchdog timeout) rebuild the
  default-stream writer and re-append within the transient retry budget.
  The buffered path repairs only client-side closed-writer failures in place; remote stream-state
  failures remain terminal until restart and restore.

**Connector-driven table schema updates** are opt-in via `schemaUpdateOptions(...)`:

{{< java-snippet file="BigQueryConnectorStorageWriteApiConnections.java" tag="bigquery-connector-storage-write-api-connections" >}}

When enabled and the serializer's schema evolves past the destination table's (detected through
the fingerprint pre-check or a `SCHEMA_MISMATCH_EXTRA_FIELDS` append failure), the sink updates
the table itself: fresh read of the live schema, union with the serializer schema, and a
`tables.patch` that carries only the union schema, with the read's etag sent as an `If-Match`
precondition. The update never writes the table's other attributes, so a concurrent change to its
description, labels or expiration is never reverted. The union is strictly widening — existing
fields are never dropped, reordered or re-typed (a type change fails the job); new fields are appended at the end
— including inside `STRUCT` columns: updates go through the REST API, which unlike SQL
`ALTER TABLE` supports adding nested fields — and forced `NULLABLE` (BigQuery cannot add
`REQUIRED` columns); `REQUIRED`→`NULLABLE` relaxation happens only under `allowFieldRelaxation`
(any mode not explicitly `REQUIRED` counts as nullable); `REPEATED` is never changed. Concurrent updates from
parallel subtasks need no coordination: updates are additive and idempotent, lost races (a failed
`If-Match` precondition, HTTP 409/412, `rateLimitExceeded` — the per-table quota is about five
metadata updates per ten seconds) re-read and re-union with jitter, and unions of concurrent unions converge.
The credentials need `bigquery.tables.get` and `bigquery.tables.update`.

Caveats:

- Rows already handed to the sink are retained as serialized bytes and are never re-encoded, so
  serializer schema evolution must be wire-compatible: append new fields at the end (including
  inside nested types) and relax `REQUIRED`→`NULLABLE`; never remove, reorder or re-type fields.
  Turning a nullability option on or off is wire-compatible in both directions — it changes
  protobuf field labels, not the encoding of any value.
- The additional fields and CDC pseudocolumns the sink adds to each row take protobuf field
  numbers counting down from 262,143, or from just below an extension range that covers that
  number, and keep them across an evolution.
  A schema change that gives a new field one of those numbers, or reserves one, fails the write
  rather than misreading rows serialized before it.
  A message with no free number at or below 262,143 gets numbers above its own highest field
  instead; a new field above its highest one moves them, and the sink fails that evolution.
  The check compares against the numbers each destination was first given in the running task,
  whether or not the sink still holds rows for it, and starts afresh when the task restarts.
- A column the serializer newly derives as `REQUIRED` is added to an existing table as `NULLABLE`,
  after which the derived schema and the table disagree about that column forever. That is
  harmless: the union only ever relaxes, so it reports no change and never tries to tighten. The
  reverse does bite — a table created with `REQUIRED` columns whose schema later relaxes needs
  `allowFieldRelaxation`, which is off by default.
- A schema update typically propagates to the default-stream backend in well under a minute —
  measured against the real service, six instrumented probe runs each had the widened rows
  accepted ~35 s after the instant REST update. The writer keeps re-appending affected batches
  for up to ~15 minutes (flat 30 s waits, ±25 % jitter, 30 attempts) — a schema repair can
  therefore block a checkpoint longer than Flink's default checkpoint timeout of 10 minutes,
  which may need raising on jobs that enable schema updates. The buffered writer uses the same
  schedule; its connector-driven propagation test remains manual until enough service timings are
  available to establish its tail.
- One measured run sat far outside that envelope (a rare tail — one of seven runs to date):
  appends carrying the new column hung ~35 and ~79 minutes before resolving, ~2 h end to end,
  and the hung append that was finally reported as failed had been applied server-side anyway,
  landing its row twice (permitted by at-least-once; queries asserting exact multisets after a
  schema change should de-duplicate). In a checkpointed streaming job the checkpoint timeout is
  what bounds this tail: the hung repair blocks the checkpoint, the timeout fails the task, and
  failover rebuilds fresh stream writers — so its practical cost is a job restart, not an
  indefinite hang. The connector deliberately adds no second per-append timeout below that (it
  would race the SDK's own 5-minute callback watchdog and could tear down slow-but-progressing
  appends into duplicates); the tail's record and open hypotheses are in
  [#174]({{< param BookRepo >}}/issues/174), closed as wait-and-see until it reproduces.
- Schema unionization stays opt-in because BigQuery columns can never be dropped again: one
  malformed record shipping an unexpected field could otherwise poison a table permanently. With
  updates disabled, schema-mismatch appends fail the job (with a hint), and externally driven
  schema changes are still picked up when the serializer fingerprint changes or the service
  rejects the changed descriptor.

### Iceberg managed tables

BigQuery's [Iceberg managed tables](https://cloud.google.com/bigquery/docs/iceberg-tables) keep
their rows as Parquet files and Iceberg metadata in a Cloud Storage bucket, written by BigQuery
through a Cloud resource connection.
The sink writes such a table like any other existing table: it does not detect one, refuse a write
method for it, or create one.
Create the table first, with `CREATE TABLE ... WITH CONNECTION ... OPTIONS (file_format = 'PARQUET',
table_format = 'ICEBERG', storage_uri = ...)`, and point the sink at it.
If the table is missing, auto-creation makes a standard BigQuery table without an error, so set
`CreateDisposition.CREATE_NEVER` (`sink.create-disposition = 'create-never'`) when the destination
must be an Iceberg table.

What BigQuery accepts for these tables was measured on 2026-11-07, and change data capture again on 2026-12-26:

| Write | Result |
|---|---|
| `STORAGE_API_AT_LEAST_ONCE` | Works; the source reads the rows back |
| `STORAGE_API_EXACTLY_ONCE` | Works; the source reads the rows back |
| `FILE_LOADS` with `WRITE_APPEND` | Works when a commit loads directly into the table; the source reads the rows back |
| `FILE_LOADS` with `WRITE_TRUNCATE`, `WRITE_TRUNCATE_DATA` or `WRITE_EMPTY` | Fails: the load job is refused |
| `FILE_LOADS` with schema update options | Fails: a load cannot update the schema of these tables |
| `FILE_LOADS` commit that overflows into temporary tables | Fails: the final copy, or the query under `WRITE_TRUNCATE_DATA`, is refused |
| Change data capture | Works since the 2026-12-26 measurement (refused on 2026-11-07); upserts and deletes in and out of sequence order were applied by sequence number, as on a standard table. Google lists it as a Preview |

Each failure fails the job with BigQuery's own message, which names "BigQuery tables for Apache
Iceberg".
For change data capture, Google documents that these tables keep no delete retention window: a
`DELETE` that arrives before its row is discarded, so an `UPSERT` with a lower sequence number that
arrives after it still writes the row.
The 2026-12-26 measurement observed only the table's state after every change was written, so it
does not show that case.
The overflow row matters for `FILE_LOADS`: a job whose commits load directly can succeed for a long
time and then fail on the first commit large enough to need temporary tables (see
[File loads](#file-loads)).
Schema changes outside a load go through the table API, which accepted both adding a column and
relaxing `REQUIRED` to `NULLABLE` on these tables.
The columns themselves cannot be `JSON`, `RANGE`, `GEOGRAPHY`, `BIGNUMERIC` or `INTERVAL`.

Iceberg tables in the Lakehouse runtime catalog, served through the Apache Iceberg REST catalog,
are a different kind: the Storage Write API does not write them, and the Apache Iceberg Flink
connector does.
[ADR-0202]({{< param BookRepo >}}/blob/main/docs/adr/0202-the-bigquery-sink-writes-iceberg-managed-tables-without-detecting-them.md)
records the measurements and why the sink does not detect these tables.

## Delivery guarantees and state

See [Delivery guarantees]({{< relref "docs/connectors/delivery-guarantees" >}}) for the terms and
cross-connector comparison.

The `STORAGE_API_AT_LEAST_ONCE` writer is **stateless by design**: rows are appended
asynchronously as batches fill, and on **every checkpoint** Flink invokes the writer's `flush()`
(before the barrier is emitted), which appends all pending batches and awaits every in-flight
append with direct response inspection. A successful checkpoint therefore means *all* records up
to the barrier are acknowledged by BigQuery — other than those the serializer skipped by returning
`null`, which are written nowhere by design — and the writer stores nothing in Flink state —
**discarding operator state (savepoint-less redeploys, state resets) can never lose
sink-buffered data**. This is a deliberate decision: the alternative `AsyncSinkWriter`-style
model persists unflushed buffers into writer state instead of flushing at the barrier, which
silently loses those buffers whenever state is dropped.

That guarantee assumes the default `FailureHandler.failJob()` policy. Under `logAndDrop()` or
`sendToDeadLetterQueue(...)` a successful checkpoint means every row up to the barrier was
either acknowledged by BigQuery, skipped by the serializer, or handed to the failure policy — see
[Error handling](#error-handling) for which failures reach it.

Checkpointing must be enabled for the at-least-once guarantee in streaming jobs: without it,
Flink never calls `flush()` mid-stream, so sub-threshold buffers are lost on failure. For jobs
that must run without checkpointing, `DefaultStreamOptions`' `flushInterval` (see
[Tuning](#tuning)) registers a periodic processing-time flush that bounds this window — a
mitigation only, not a replacement for the guarantee. Batch execution is covered
by the end-of-input flush. End-to-end loss behavior additionally depends on the source's own
state handling.

**Discarded operator state.** The two Storage Write API methods differ in *when* rows become
durable relative to when the source advances its position, and that difference decides what a
state-less restart costs:

| | Rows become visible in BigQuery | Source commits offsets / acks |
|---|---|---|
| `STORAGE_API_AT_LEAST_ONCE` | Before the checkpoint barrier (in `flush()`) | After the checkpoint completes |
| `STORAGE_API_EXACTLY_ONCE` | After the checkpoint completes (`FlushRows` in the committer) | After the checkpoint completes |

At-least-once keeps the sink strictly ahead of the source: whatever the source has acked is
already visible in BigQuery, so discarding state can duplicate rows but cannot lose them.
Exactly-once puts both side effects in the same phase with no atomicity between them, so
discarding state opens a loss window of at most one checkpoint — rows appended but not yet
flushed, and committables checkpointed but not yet committed, stay invisible forever while the
source may already have acked past them. This is inherent to two-phase commit (a Kafka
exactly-once producer behaves the same way), not specific to this connector.

**The sink cannot detect this situation** — a writer restored with no state is indistinguishable
from a brand-new job — so the guard belongs in deployment tooling. Redeploy through savepoints
(`stop-with-savepoint`, then `flink run -s`); with the Flink Kubernetes Operator use
`upgradeMode: savepoint` (or `last-state`) and never `stateless`, as for
[connector upgrades]({{< relref "docs/connectors#upgrading-the-connector" >}}). When state has
to be dropped, rewind the source behind the last completed checkpoint so a potential loss becomes a
duplicate, and make duplicates harmless downstream (an idempotent key plus `MERGE` or
`QUALIFY ROW_NUMBER()`).

**Checkpoints on Cloud Storage.** By default Flink's `gs://` file system writes each checkpoint and
savepoint file first as a temporary object under `.inprogress/<bucket>/<object>/` in the same
bucket, then composes it into place, lists the temporaries and deletes them. An IAM grant
conditioned on the checkpoint directory's prefix alone therefore refuses the temporary objects, and
checkpoints fail to finalize with `403` on `storage.objects.create`. A pattern that works: Storage
Object Viewer on the bucket, for listing and reads, and Storage Object User conditioned on both the
checkpoint prefix and `.inprogress/<bucket>/<checkpoint prefix>`, for create, compose and delete.
`gs.writer.temporary.bucket.name` moves the temporaries to another bucket and
`gs.filesink.entropy.enabled` puts a random segment before `.inprogress/`; with either, grant on
the location they produce, or on the whole bucket.

Neither method is uniformly safer — their loss paths are disjoint:

| Loss path | `STORAGE_API_AT_LEAST_ONCE` | `STORAGE_API_EXACTLY_ONCE` |
|---|---|---|
| Discarded operator state | none (duplicates only) | up to one checkpoint |
| Checkpointing disabled | buffered rows lost; window bounded by `flushInterval` when set | impossible — rejected at graph construction |
| Committable outliving its write stream | none (holds no committer state) | possible — see [Exactly-once](#exactly-once-buffered-streams) |
| `FailureHandler` drop policies | by configuration | by configuration |

### Commit order

The `STORAGE_API_AT_LEAST_ONCE` writer does not keep a table's rows in the order a subtask received
them.
It keeps several append requests in flight, and it repairs a failed one on the task thread at the
next `write()` or `flush()`, by re-sending the failed rows on a rebuilt stream writer.
By then later requests may have committed, the repair re-sends several failed requests in no
particular order, and the surviving rows of a row-level rejection are re-sent after the requests
that followed them.
The job keeps running through all three, and the re-sends show only in the writer's metrics, such
as `appendRetries`, and its log.

The difference is visible to a reader that depends on the commit order, and in a
[CDC](#change-data-capture) table only between mutations of one key with equal sequences, or, in an
[Iceberg managed table](#iceberg-managed-tables), where a key's `DELETE` commits before its row:
BigQuery applies a key's mutations by sequence and falls back to ingestion time for equal ones, and
an Iceberg managed table keeps no delete retention window.
Such a reader may read any table: a query over `APPENDS` that keeps the row with the latest
`_CHANGE_TIMESTAMP` per key, a BigQuery continuous query that forwards rows as they commit, or a
reader that resumes after the highest value it has seen and never returns for a row that lands
behind it.

`DefaultStreamOptions.builder().orderingMode(OrderingMode.PER_TABLE)` makes each subtask commit a
table's append requests in the order it sent them, so no row commits ahead of a row the subtask
received earlier and sent in an earlier request.
The writer awaits a table's previous append before it sends the next one, and repairs a failed one
first, so a table has one append in flight at a time while different tables still overlap.
A terminal failure stops the writer before a later append is sent.
The cost is throughput: a table's rate per subtask is one round trip per request of up to
`maxAppendRequestBytes`, so a job that turns the mode on is the case for raising that cap toward the
10 MB request limit.
Measured from a workstation far from the dataset's region, 50 MB into one table took about 24 s at
the default 512 KiB cap against about 3 s without the mode, and about 6 s at an 8 MiB cap.

For a CDC sink the mode also keeps one primary key out of a request twice.
BigQuery falls back to ingestion time for two mutations of a key whose sequences are equal, and,
measured without a sequence, the first of a key's changes in one request won over the later ones
every time.
Equal sequences can come from a source, such as Spanner writes to disjoint columns of one row at one
commit timestamp, or from the pipeline: Flink's `ChangelogNormalize` completes a key-only delete
from the last row it holds, so the delete carries the sequence of the change it deletes.
The writer reads the table's primary key when it opens the table, reads each row's key from the
bytes the serializer wrote, and sends the pending request before a row whose key it already holds.
A key changed in quick succession therefore costs one request per change: from the same
workstation, 200 changes of one key took about 34 s, about 0.17 s per change.
The bytes are compared as written, which is exact for a `string` field in a `STRING` column, a
`bytes` field in a `BYTES` column, a `bool` field in a `BOOL` column, an integer field in an `INT64`,
`DATE`, `DATETIME`, `TIMESTAMP`, `NUMERIC` or `BIGNUMERIC` column, and a `NUMERIC` or `BIGNUMERIC`
column written as the client library's bytes; under a parameterized type such as `NUMERIC(10, 2)`,
a value with more fractional digits than the column keeps is rounded by BigQuery, so its row goes
in a request of its own.
A key column written in a form with several spellings of one value, such as a `TIMESTAMP` or
`NUMERIC` written as text, a floating-point field, or a collated `STRING`, makes every row of the
table its own request, and the writer logs a warning naming the column when it opens the table.
The writer keeps the key it read for as long as the table stays open, and a table the sink creates
again after it was dropped gets the declared key, which is the one the writer holds.
A key changed outside the sink while the job runs can go unseen until the job restarts, and requests
are split by the old key until then; [Change data capture](#change-data-capture) says how to change
one.

The guarantee has three limits.
It is per subtask, so rows whose order matters must reach one subtask, for example by `keyBy` on
the primary key.
An append that timed out on the client can still be committed by the service after a later one,
which the writer cannot observe.
And a restart re-sends the rows written since the last completed checkpoint after the ones that had
already committed, which is the at-least-once duplicate described above; the re-sent rows keep the
order the replay delivers them in, which the mode does not choose.

The other two write methods take no such option, and the builder rejects `DefaultStreamOptions`
with them.
`STORAGE_API_EXACTLY_ONCE` appends with offsets, so an append that failed cannot be overtaken, and
`FILE_LOADS` makes rows visible one checkpoint commit at a time.
[ADR-0192]({{< param BookRepo >}}/blob/main/docs/adr/0192-the-bigquery-default-stream-keeps-arrival-order-per-table-on-opt-in.md)
records the decision.

### Exactly-once (buffered streams)

`WriteMethod.STORAGE_API_EXACTLY_ONCE` writes through application-created Storage Write API
**BUFFERED** streams committed with a two-phase commit protocol on Flink checkpoints: writers
append rows at explicit offsets (invisible while buffered), and when a checkpoint completes the
committer makes exactly that checkpoint's rows visible with `FlushRows`.

That contract assumes the default `FailureHandler.failJob()` policy, as the
[loss-path table](#delivery-guarantees-and-state) records. Under `logAndDrop()` or
`sendToDeadLetterQueue(...)` the commit makes every row up to the barrier visible except those
handed to the failure policy, which are never appended and so never become visible at all — see
[Error handling](#error-handling). A record the serializer skipped is never appended either, under
any policy.

{{< java-snippet file="BigQueryConnectorExactlyOnceBufferedStreams.java" tag="bigquery-connector-exactly-once-buffered-streams" >}}

Method-specific settings live in `BufferedStreamOptions` (required for this write method,
rejected for the others; all knobs are defaulted): `maxAppendRequestBytes` (512 KiB default),
`destinationIdleTimeout` (one hour), and the connector-driven recovery schedule
(`recoveryInitialBackoff` 500 ms, `recoveryMaxBackoff` 10 s, `recoveryMaxAttempts` 10, each backoff
jittered by ±25%) governing stream creation, transient re-appends, the restore probe and the
committer's flush retries.
The SDK's in-stream retries below that budget are configured by the same `retry*` and
`maxRetryDuration` knobs `DefaultStreamOptions` carries, with the same defaults — see
[Tuning](#tuning).
Unlike the default-stream path these appenders never enter the SDK's connection pool: each active
buffered stream gets a dedicated connection, so there is no first-writer-wins caveat and no
pool-sizing knob.

**Stream lifecycle.** Each writer subtask owns **one buffered stream per active destination,
created lazily on that table's first append and reused across checkpoints**.
Per GCP guidance, frequent `CreateWriteStream` churn (for example a new stream per checkpoint ×
parallelism × destinations) is not intended usage of the API.
The destination, stream name and next append offset are Flink writer state.
The SDK connection pool is default-stream-only, so each stream gets a dedicated `StreamWriter`
connection; backpressure comes from the SDK's bounded in-flight window.
`prepareCommit()` emits one committable per changed destination naming the offset the completed
checkpoint may flush up to.
`FlushRows` is naturally idempotent (repeating a stream's last flush, to the same offset,
succeeds, and a flush below the offset the stream is already flushed to answers `ALREADY_EXISTS`,
which the committer takes as already flushed), so re-commits after restarts need no
deterministic-id machinery, no checkpoint stamping, and no global committer routing — the committer
runs at the sink's parallelism.

A checkpoint-clean destination that receives no record for longer than `destinationIdleTimeout`
is evicted after the next successful non-end-of-input flush.
The local appender is closed and its writer state is removed; the remote stream is deliberately
not finalized, and a later row creates a new buffered stream for that table.
The default is one hour.
Use a timeout appropriate to the resolver's destination churn: eviction bounds local state and
connections, but repeated eviction and reactivation consumes the project-and-region
[`CreateWriteStream` quota](https://docs.cloud.google.com/bigquery/quotas#write-api-limits), which is
10,000 requests per hour.

**Restore.** State is grouped by destination, so every restored table independently adopts and
probes its newest stream with the first replayed batch at the restored offset, synchronously.
Success reuses the stream; `OFFSET_ALREADY_EXISTS` (the pre-crash attempt appended past the
restored offset), `OFFSET_OUT_OF_RANGE`, a finalized/unknown stream, or a failure to reopen it
abandon that stream and a fresh one starts at offset zero.
This cannot lose or duplicate data: rows appended past the restored offset were never named by any
committable, so nothing ever flushes them.
Abandoned streams (and streams of closing or evicted writers) are
deliberately **never finalized** — BigQuery rejects `FlushRows` on a finalized stream (verified
against the real service, and the reason batch commits happen after writer close), so finalizing
could permanently break a restored-but-uncommitted committable; an open stream's unflushed tail
stays invisible either way. Commit failures follow the FILE_LOADS model: the committer throws,
the job restarts, and the framework re-commits the restored committables idempotently.

**Stream lifetime.** BigQuery gives a buffered write stream a default TTL of
[seven days with no traffic on the stream](https://docs.cloud.google.com/bigquery/docs/write-api-streaming),
and streams cannot be deleted explicitly — they age out on that TTL, so the streams this write
method abandons need no cleanup. A running writer's own appends keep its stream alive, so the
TTL matters across downtime: a job stopped for longer than the TTL and then restored with
committables still pending references a stream that may no longer exist, and those flushes may
fail permanently. The only escape from a permanently failing commit is to start without state,
which drops those rows — the same class of hazard as an expired FILE_LOADS staging object. A
destination that remains locally cached but receives no traffic past the TTL can hit the same
expiry; the one-hour default idle eviction normally removes it first.
A missing stream is terminal mid-run, so the job restarts and the restore probe starts a fresh
stream.
**What exactly happens at expiry — whether the flush fails, with which error, whether the seven
days is configurable, and whether unflushed buffered rows are billed as storage — is not stated in
the documentation and has not been verified here.**

**Execution modes.** The mode must be explicit (`AUTOMATIC` is rejected at graph construction —
were it to resolve to streaming without checkpointing, buffered rows would never become visible).
Streaming requires checkpointing with `CheckpointingMode.EXACTLY_ONCE` and
checkpoints-after-tasks-finish enabled (the final batch of a bounded job rides the post-finish
checkpoint); a slow flush delays the next checkpoint — that is the backpressure, and `commit()`
returning means the rows are visible.
`BATCH` execution is supported: the end-of-input committables are committed when the job completes.
There is no checkpoint-cadence quota guard, unlike FILE_LOADS' per-table daily load-job limit.
When every flush succeeds at once, a checkpoint's commit makes one `FlushRows` call for each writer
subtask's stream that received rows since the previous checkpoint.
A failed flush can add calls, through the client library's own retries and the committer's
in-place ones on the recovery schedule, and a restore re-commits the restored checkpoint's
committables.

**Scope.** Fixed `table(...)` and per-record `destinationResolver(...)` are both supported.
Each destination has independent batching, offsets, recovery, checkpoint state and committables.
Mid-stream schema evolution drains rows encoded under the old descriptor before reconnecting that
destination's local appender with the current descriptor.
The remote buffered stream, next offset, writer-state format and committable format do not change.
If `schemaUpdateOptions(...)` is enabled, the same additive table reconciliation used by the
default-stream writer runs before the reconnect; otherwise the table must already accept the new
schema, and a schema-mismatch response is terminal with guidance to update the table or enable the
option.
Table auto-creation under `CREATE_IF_NEEDED` is supported: it runs at
stream-creation time — schema from the serializer, partitioning and clustering from
`tableCreateOptions(...)` — with retries while table metadata propagates, and `CREATE_NEVER`
fails immediately. The propagation window also reaches the commit, so the same allowance applies
to the checkpoint's `FlushRows` — but not to the appends in between, which were measured clean (see
[A missing table does not say `NOT_FOUND`](#a-missing-table-does-not-say-not_found)). Every subtask
races to create the same table: the losers get HTTP 409, which the connector treats as success, and
a loser the per-table quota answers instead retries the creation on the same budget (see
[Losing the creation race costs a retry, not the job](#losing-the-creation-race-costs-a-retry-not-the-job)).
Skipping the race entirely is still an option: create the table up front and use
`CreateDisposition.CREATE_NEVER`.

**Error handling.** Serialization failures and oversized rows go to the `FailureHandler` before
any stream exists, as in the at-least-once method. Server-side **row-level rejections are also
routed to the handler** — with more machinery than the at-least-once path needs: an append
request is rejected atomically (the offset never advances), so the writer routes the failing rows
to the handler and replays the surviving rows plus every batch appended behind the rejected one
at recomputed offsets. Transient failures are re-appended at their original offset
(`OFFSET_ALREADY_EXISTS` then means the original landed); a client-side dead `StreamWriter` (the
SDK's closed-writer error, or its callback-wait watchdog timing out a sent append after 5
minutes without a response) is reopened on the same stream before the resend.
With dynamic destinations, that repair closes and replaces only the affected table's local
appender; other destinations keep their connections and offsets.
Stream-state errors mid-run
(`STREAM_FINALIZED`, `STREAM_NOT_FOUND`, `INVALID_STREAM_STATE`) are terminal — the restart +
restore protocol is the repair. Consistency guards (an acknowledged append behind a rejected one,
an offset-echo mismatch, `OFFSET_ALREADY_EXISTS` during an offset-shifting replay) fail the job
rather than risk silent divergence.
With schema updates enabled, a schema mismatch instead reconciles the table, reconnects the same
remote stream with the current descriptor and re-appends the batch at its original offset.
The propagation wait uses the schema schedule rather than the general recovery schedule.

### File loads

`WriteMethod.FILE_LOADS` writes each destination table's rows to files on Cloud Storage and
loads them with BigQuery load jobs — free of streaming-insert cost, and exactly-once when a restart
restores the whole job state from its latest checkpoint or savepoint and keeps the sink's options
and job project (see **Job project** below; a stateless redeploy or a rewind to an older position
is not such a restart, see [Delivery guarantees and state](#delivery-guarantees-and-state)). Batch
execution loads everything at end of input; streaming execution loads each checkpoint's files (the
checkpoint is the trigger, like Beam's streaming FILE_LOADS `triggeringFrequency` model):

{{< java-snippet file="BigQueryConnectorFileLoads.java" tag="bigquery-connector-file-loads" >}}

FILE_LOADS-only settings live in `FileLoadsOptions` (required for this write method, rejected for
the others): `stagingPath` (required), `writeDisposition` (`WRITE_APPEND` default,
`WRITE_TRUNCATE` for batch reloads that replace the table schema, `WRITE_TRUNCATE_DATA` for batch
reloads that preserve schema and constraints, or `WRITE_EMPTY`), `tempDataset`,
`tempTableExpiration`, the streaming guard
`minCheckpointInterval`, the writer-memory bounds (`maxStagingFileBytes`,
`maxOpenDestinations`, `maxPendingFiles`, `destinationIdleTimeout`, `maxSerializedRowBytes`), the
writer's `maxConcurrentCheckpointFinalizations`, the staging upload's `stagingUploadChunkBytes` and
`backgroundStagingUploadEnabled` and `maxInFlightUploadOperations`, the committer-wide `maxConcurrentDestinations`,
the Cloud Storage client's `stagingRetry*` settings for uploads,
and the committer's three backoff schedules
(`loadJobPoll*` for job completion polling, `schemaReconcile*` for the etag-race reconcile,
`stagingDelete*` for retrying a staged file's deletion) — all described below.

**Performance and quota tuning.** FILE_LOADS has two synchronous boundaries.
Each writer subtask must finish its Cloud Storage objects before its checkpoint committables can
leave the writer.
At that checkpoint's completion, the global committer groups every subtask's files and waits for
all load, copy, and terminal query jobs.
A slow writer can extend the current checkpoint, while a slow destination delays the next
checkpoint's completion and backpressures the pipeline.

Use sink parallelism as the first staging-upload concurrency lever when slots are available and
destinations distribute across subtasks.
A bounded real-GCS probe on 2026-08-30 evenly distributed objects across eight serial writer lanes
and compared that shape with eight writer-local full-upload lanes.
The medians were within 7.8% at 10 and 50 destinations for both 32 KiB and 5 MiB objects, while sink
parallelism reduced the serial baseline by 77.5–85.2%.
One destination did not improve because it supplied only one independent upload.
That probe ran from a local client and isolated Cloud Storage upload from serialization and load
jobs.
An in-region run on 2026-10-10 repeated the comparison through real Flink checkpoints, with
destinations partitioned across eight subtasks, and they finalized 50 destinations in about 1 s per
checkpoint.
[ADR-0146]({{< param BookRepo >}}/blob/main/docs/adr/0146-file-loads-bounds-writer-checkpoint-finalization-concurrency.md)
carries every median.

If TaskManager or slot count must remain fixed, `maxConcurrentCheckpointFinalizations` lets one
writer close several open destination files concurrently at a checkpoint or end of input.
The default 1 preserves serial close, and values through 8 are accepted.
At concurrency 8, the same probe reduced finalization-only medians by 27.6–40.7% for the 10- and
50-destination cases.
That arm reproduced the connector's serial-write and bounded-close shape, but it did not invoke the
production finalizer.
A post-implementation real-GCS confirmation directly invoked the production finalizer and staging
storage for concurrency 1, 2, 4, and 8.
At 8 it reduced close medians by 78.8–84.3% and serial-write-plus-close medians by 26.2–44.7%.
A second confirmation through the production Avro writer reduced close medians by 79.5–79.6% and
total medians by 27.2–43.7% at concurrency 8.
The in-region run measured the writer's finalization through real Flink checkpoints, with
destination routing and load jobs.
Concurrency 8 shortened it by 70–76% at 10 destinations and 83–87% at 50, for 64 KiB and 5 MiB
files alike: a writer holding 50 files went from about 6 s per checkpoint to about 1 s, the same as
eight sink subtasks at concurrency 1.
Neither form of concurrency changed the commit that follows; the
[in-region findings]({{< param BookRepo >}}/blob/main/docs/adr/evidence/0146-fileloads-in-region-tuning-1313.md) carry every cell.

The option does not parallelize appends, size rolls, capacity evictions, or idle closes, and one open file
has no work to distribute.
Each active close uses one bounded worker thread and one Cloud Storage finalization request.
It does not keep another queued row buffer because every file was already open, but Parquet close
can encode and compress several already-buffered row groups at once.
Measure close-time heap and CPU before raising the concurrency for Parquet.

Checkpoint finalization does not help a writer with one or two busy destinations, because most of its upload work happens between checkpoints.
Each open file sends a resumable-upload request every time its upload chunk fills, and a destination that reaches `maxStagingFileBytes` finalizes its file at that roll.
The Cloud Storage client retries a transient failure, such as a `503`, of each request that opens, sends or finalizes a staging file within the [staging retry settings](#staging-retries), and the writer opens each file only if no object of its name exists.
With the uploader off both wait on the task thread, so a writer that crosses chunks every few seconds spends part of each one blocked on Cloud Storage rather than encoding records.
The background staging uploader, on by default, is one upload thread per writer: the task thread submits each full chunk, and each size-rolled, evicted or idle file's close together with its last chunk, to that thread as one upload operation and keeps encoding the next chunk.
The thread runs the operations in submission order, so a file's chunks stay in order and its close follows its last chunk, and a committable is released only after its file is finalized.
`maxInFlightUploadOperations`, 2 by default and rejected with the uploader off, counts operations queued or running, closes without a remaining chunk included; once that many are, the task thread blocks until one completes.
One already lets encoding overlap one upload but left the task thread waiting for the permit 9–14% of the time in the measurements below, and a value above 2 only lets more work queue, because the thread never uploads in parallel.
The uploader therefore adds at most that many chunks of upload payload per writer however many destinations are open, on top of the chunk each open file holds, and the connector imposes no upper bound because the value adds no thread or client, only that heap.
A checkpoint or end of input first waits for the thread to finish what it holds, then finalizes the remaining open files on the task thread or through `maxConcurrentCheckpointFinalizations`, as without the uploader.
An upload failure on the thread fails the next write that stages a row, the next idle close, or the checkpoint, whichever comes first, and a JVM-fatal error is rethrown as itself.
When the writer closes before a checkpoint has drained the thread, after a failure or on cancellation, it waits for nothing: queued files are never finalized, and a close already running may finalize an object that no committable references, which is left like a failed attempt's other staging leftovers to the bucket lifecycle rule this page recommends.
The uploader moves the upload wait, not the encoding and compression, off the task thread, so it helps a writer that waits on Cloud Storage and does nothing for one that is CPU-bound.
`backgroundStagingUploadEnabled(false)` turns the uploader off: the writer then starts no thread and keeps every upload on the task thread.
With the uploader on, deployed recovery trials covering a savepoint upgrade, JobManager and TaskManager replacements and rescales in both directions each loaded every record exactly once ([findings]({{< param BookRepo >}}/blob/main/docs/adr/evidence/0195-fileloads-uploader-recovery-2034.md)).

The uploader and checkpoint finalization take different parts of the wait, so which helps depends on where a writer's uploads happen.
A writer with one or two busy destinations rolls files and crosses chunks between checkpoints, so the uploader takes most of its wait.
A writer with many destinations accumulates about a chunk per file between checkpoints, so most of its uploads happen in the checkpoint's own finalization, which the uploader cannot take because the checkpoint waits for every file to be finalized; `maxConcurrentCheckpointFinalizations` shortens that wait, and the uploader then takes what remains between checkpoints.
An in-region probe on 2026-11-04 drove one writer thread with #2019's 9.5 KB nested rows into real Cloud Storage, 512 MiB per run with a checkpoint every 128 MiB, five interleaved runs per cell, and measured the writer's throughput relative to the same destination count with the uploader off and `maxConcurrentCheckpointFinalizations` 1:

| Destinations | `maxConcurrentCheckpointFinalizations` | Uploader off | Uploader on, 2 operations |
|---:|---:|---:|---:|
| 1 | 1 | 1.00 | 1.35 |
| 2 | 1 | 1.00 | 1.27–1.33 |
| 2 | 8 | 1.04 | 1.38 |
| 16 | 1 | 1.00 | 1.07 |
| 16 | 8 | 1.19 | 1.34 |

With both on, the share of writer-thread samples waiting on Cloud Storage fell from 31–42% to 5–13%.
The probe measured the writer alone, not a Flink job, and its VM's CPU left about a third of the writer thread waiting on uploads without the uploader; a writer that waits less gains less.
The [measurements]({{< param BookRepo >}}/blob/main/docs/adr/evidence/0195-fileloads-staging-uploader-2021.md) carry every cell, including the chunk sizes and operation counts not shown here.

`stagingUploadChunkBytes` sets the chunk itself, 4 MiB by default and a multiple of 256 KiB.
With the uploader on at two operations, 4 MiB measured fastest or within about 1% of the fastest chunk in every destination count; without it, a 16 MiB chunk measured 7–10% faster than 4 MiB for 1, 2 and 16 destinations alike.
A larger chunk sends a file in fewer requests and saves their round trips, but the bytes still cross the network on whichever thread sends them, and every open file holds one chunk, so the writer's upload buffers grow with the chunk times `maxOpenDestinations`.
A chunk larger than every file the writer stages defers the whole upload to the file's close; matching `maxStagingFileBytes` is not enough for Avro, whose file finishes only once its bytes reach that size, a block later, while Parquet usually closes within about half a row group of it when its row groups are of similar size (see **Staging format** below).

Higher sink parallelism helps only when records and destinations reach multiple subtasks, while
writer-local checkpoint finalization helps when multiple destination files reach one subtask.
A single hot destination pinned to one subtask retains one open file and therefore cannot use
either form of close concurrency without changing record partitioning.
Higher parallelism can also create one file per destination in every subtask that receives its
records, while the per-subtask open-file, pending-file, upload-buffer, and Parquet row-group bounds
multiply across the job.
Measure subtask distribution, TaskManager heap, checkpoint duration, `openDestinations`,
`pendingFiles`, and `capacityEvictions` before and after changing it.

The following sequence keeps upload, load, and quota tuning separate.

| Observed shape | First adjustment | Cost or boundary to watch |
|---|---|---|
| Writer-side checkpoint time grows with destinations and slots are available | Raise sink parallelism and verify that destinations distribute across subtasks | More subtasks can create more files and multiply writer memory bounds |
| Several destination files reach one writer and TaskManager or slot count must stay fixed | Raise `maxConcurrentCheckpointFinalizations` from 1 toward 8 | Each active close adds a worker thread and Cloud Storage finalization request; Parquet can concurrently encode and compress buffered row groups; one open file does not benefit |
| A writer with one or two busy destinations is busy while its task thread waits on Cloud Storage uploads | Keep the default uploader on and `maxInFlightUploadOperations` at 2 | One upload thread and up to two chunks of upload payload per writer, multiplied across writers; encoding and compression stay on the task thread |
| A writer with many destinations waits on Cloud Storage at every checkpoint | Raise `maxConcurrentCheckpointFinalizations` toward 8, keeping the uploader on | The finalization workers' threads and requests, plus the uploader's thread and two chunks |
| `capacityEvictions` grows while heap has measured headroom | Raise `maxOpenDestinations` | Each Avro destination adds a `stagingUploadChunkBytes` upload chunk baseline, 4 MiB by default; Parquet also adds a row group |
| `pendingFiles` approaches `maxPendingFiles` | Reduce destination churn or per-checkpoint volume; raise the bound only with heap headroom | Every finished and open file stays in the checkpoint committable set |
| Size-based rolls push one destination toward 10,000 staged files in a commit | Raise `maxStagingFileBytes` or reduce commit volume | Overflow adds partition loads, temporary tables, and copy jobs |
| One destination's load job dominates the checkpoint, and a backlog makes each commit larger | Lower `maxLoadJobBytes` toward a few GiB per job | Each commit over it creates temporary tables, runs one more copy job (more above 1,200 partitions), and uses more load jobs from the project's daily quota |
| Checkpoints, destination churn, or multiple subtasks produce many files below 8 MiB | Lengthen the checkpoint interval, reduce churn, or reduce sink parallelism as the cause permits | Raising `maxStagingFileBytes` alone cannot prevent these closes |
| Size-based rolls produce files outside the measured 8–32 MiB band | Move `maxStagingFileBytes` toward the band and remeasure | Smaller is not monotonic; 16 MiB is the default trade-off; a Parquet file usually closes within about half a row group of the threshold |
| One destination clearly exceeds 256 MiB per commit and has no `JSON` column | Measure opt-in Parquet against Avro on the deployment's own rows | Parquet needs provided dependencies; it was slower below the measured 256 MiB step, and for payload-dominated rows it gained little above it |
| Daily table operations approach their quota | Lengthen the checkpoint interval or use a Storage Write API method | A checkpoint that commits files consumes at least one destination-table modification |
| Committer time grows with independent destinations | Tune `maxConcurrentDestinations` from its default 8 | Each active destination adds a worker, BigQuery client, and pending jobs |
| A commit notices its loads or copies finish seconds after BigQuery reports them done | Lower `loadJobPollMaxBackoff` from its default 5 s | More `jobs.get` calls while long jobs run |

The connector names every staged object as an exact source URI rather than using a wildcard.
BigQuery currently permits 10,000 source URIs in a load-job configuration and up to 15 TB of
ordinary input, while the connector partitions at 10,000 files or at `maxLoadJobBytes`, a
conservative 11 TiB by default.
The service's separate 10,000,000-file limit includes files matched by wildcard URIs and therefore
does not raise this connector's exact-URI ceiling.
An overflow destination loads partitions into temporary tables and performs one final copy or query
against the user table, so extra partition loads consume project load-job quota without each
consuming another user-table modification.

Failed jobs also count toward BigQuery's current load-job quotas: 100,000 load jobs per project per
day and 1,500 per destination table per day.
A standard destination table separately permits 1,500 daily modifications from load, copy, and
query jobs combined.
The [BigQuery quotas page](https://docs.cloud.google.com/bigquery/quotas#load_jobs) is authoritative
because service limits can change.
The connector's lower planning bounds remain deliberate even if a project has unused quota.

**Splitting one destination's load.** One load job per destination caps a streaming job's
throughput into one table at that job's speed.
The committer runs a checkpoint's loads synchronously, so the next checkpoint waits for them, and a
backlog makes each commit larger and each checkpoint longer.
Lowering `maxLoadJobBytes` sends a destination whose files of one staging format then take more than
one load job through the overflow path:
partition loads into temporary tables, submitted together so they run concurrently, and one final
copy, or under `WRITE_TRUNCATE_DATA` one query, into the destination, which still counts as one
modification of that table.
The budget groups whole files, so a staged file larger than it still loads alone.
BigQuery gave concurrent load jobs more slots than one job.
Measured against real BigQuery on 2026-12-10
([#2429]({{< param BookRepo >}}/issues/2429)) with 32 GiB of Avro staged as the writer stages
it, in 16 MiB files:

| Jobs (GiB each) | Shared slot pool | 100-slot Standard reservation |
|---|---|---|
| 1 (32) | 69 s | 109 s |
| 2 (16) | 46 s | 78 s |
| 4 (8) | 29 s | 63 s |
| 8 (4) | 24 s | 59 s |
| 16 (2) | 38 s | not measured |
| 32 (1) | 44 s | not measured |

Each time covers the temporary tables' preparation, the loads, and the copy, but not the schema
reconciliation or the cleanup that follows.
The values are medians of five rounds in the shared pool and three in the reservation, with the
order shuffled in every round.
Smaller budgets gained less, because the commit creates every temporary table and submits every
load one after another, at about 0.3 s and 0.4 s each, and even the fastest 1 GiB load of a commit
still took 8-12 s.
That floor is why `maxLoadJobBytes` accepts no less than 1 GiB.
Jobs of 4 to 8 GiB did best here, so a budget that splits a destination's usual commit into about
4 to 8 jobs is a starting point to measure from, not a rule.
The committer's `lastCommitDurationMillis` shows the commit time the budget is meant to shorten, and
`loadJobsSubmitted` counts the extra load jobs it costs.

A reservation does not replace the option, and a larger reservation did not commit faster than the
shared pool.
Measured on 2026-12-11 ([#2439]({{< param BookRepo >}}/issues/2439)) with a commit of the same
shape in the `US` multi-region, on Standard-edition reservations autoscaling from no baseline,
as medians of five rounds in the shared pool and three at each reservation size:

| Jobs (GiB each) | Shared slot pool | 100 slots | 200 slots | 400 slots | 500 slots |
|---|---|---|---|---|---|
| 1 (32) | 72 s | 111 s | 84 s | 83 s | 78 s |
| 2 (16) | 45 s | 89 s | 65 s | 61 s | 58 s |
| 4 (8) | 28 s | 79 s | 75 s | 52 s | 45 s |
| 8 (4) | 24 s | 82 s | 68 s | 46 s | 40 s |
| 16 (2) | 49 s | 93 s | 67 s | 56 s | 58 s |

The shared pool matched the 2026-12-10 times for 1 to 8 jobs, but the 100-slot reservation was
slower: 8 jobs took 82 s in `US` on 2026-12-11 against 59 s in `us-central1` on 2026-12-10.
Both runs scaled the reservation to its 100 slots, but the same loads consumed more slot-seconds in
the second, so even the slots a reservation provides do not fix the commit time.
The two runs cannot tell whether the location or the day explains that, so compare sizes within one
table.
One load job spent its first 40-50 s on a few slots whatever the reservation's size, so a
reservation larger than 200 slots barely shortened an unsplit commit, while 8 jobs went from 68 s
on 200 slots to 40 s on 500.
A larger reservation therefore pays off mostly together with a budget that splits the commit.
No size up to 500 slots reached the shared pool's median times, but the shared pool gives no
capacity or throughput guarantee, so its times can differ by project and time.
A reservation buys capacity, not a faster commit than an uncontended shared pool: its baseline slots
stay available to it, while BigQuery adds autoscaled slots as its capacity allows, so
[scaling up can be delayed](https://cloud.google.com/bigquery/docs/slots) at times of
high demand.
Load jobs run on a reservation through a `PIPELINE` assignment of the project the sink's jobs run
in, which `parentProject` selects.

Each commit is planned with the budget its files were staged under, which travels in the committable
as the job project and the temporary dataset do.
The budget decides the partitions, and the partitions decide every temporary table name and job id,
so a restored commit planned with another budget would miss the jobs its earlier attempt ran.
It would then load files that attempt had already loaded, or fail on files that attempt had deleted.
A changed value therefore applies to files staged after the change.

**Topology.** Parallel writers encode records (serializer proto bytes → Avro `GenericRecord`) and
stream them straight to per-destination GCS objects.
The writer does not retain all rows until a checkpoint; the bounded active file set and the
staging format's buffers determine writer heap, and in streaming the inter-checkpoint buffer *is*
GCS.
Files roll at `maxStagingFileBytes` (16 MiB, discussed below).
The pre-commit
topology routes every subtask's
committables to a single committer subtask (in streaming through a stage that stamps each
committable with its checkpoint id), and that committer — the actual commit — groups the staged
files by destination table *and staging format*.
A destination with one format group that fits one job uses a direct load.
Append and empty dispositions retain that direct behavior for multiple fitting format groups.
Replacement dispositions combine multiple formats through temporary tables even when every group
fits, so a transitional format change cannot expose a partially replaced table.
If any group overflows, every group for that destination uses partition loads followed by one
combined final action.
More than 1,200 partition tables are first reduced through deterministic intermediate copy levels.
The final action is a copy for ordinary dispositions and `WRITE_TRUNCATE`; for
`WRITE_TRUNCATE_DATA`, it is an aggregate temporary-table copy followed by one terminal query that
atomically replaces only the destination data.
Up to `maxConcurrentDestinations` destination actions execute concurrently (8 by default, at most
64), while every load, copy level and final action for one destination retains its deterministic
order.
Each worker owns one BigQuery REST client.
Before the worker pool has been needed, a singleton action uses the calling thread; after pool
initialization, singleton phases reuse a pooled worker and the committer retains at most the
configured number of clients.
Every load, copy and query wave is submitted across all destinations before its jobs are awaited.
This preserves the previous server-side job parallelism while bounding concurrent client calls.
When an ordinary destination action fails, no new action is dispatched; every job already submitted
in the wave is awaited, then the lowest destination in plan order is reported as the primary failure
and the others are suppressed.
A JVM-fatal failure aborts the current worker action immediately; the coordinator interrupts its
peers, drains them for at most 30 seconds and then propagates the fatal failure as primary so an
unbounded peer cannot hide it from Flink.
Temporary tables and staged objects are cleaned only after every destination succeeds.
Load and copy waves hold at most 50,000 pending jobs across all destinations.
Each copy level completes before the next begins: once at end of input in batch, once per completed
checkpoint in streaming.
Batch-only interactive terminal-query waves hold at most 1,000 pending jobs.

The default of 8 is the resource-conscious starting point for dynamic destinations rather than a
promise that more threads cannot be faster.
On 2026-08-29, seven-sample local runs of the destination executor measured 50 destinations with a
5 ms fake service delay at 359 ms serial and 48 ms with 8 workers; 200 destinations measured
1,411 ms and 179 ms, and 50 destinations with a 50 ms delay measured 2,796 ms and 390 ms.
One destination remained on the inline path at a 7 ms median for every configured bound.
A bounded real-GCP acceptance run on the same date used two writer subtasks and two default
Avro/Zstandard files per destination, each carrying a native `JSON` column.
It exercised 10 destinations at concurrency 1, 4, the unset default 8 and 16, then 50 destinations
at the unset default 8 and 16: 140 load jobs and 280 staged files in total.
Every destination contained its two distinct rows and matching JSON payload, and the post-run
sweep found no target table or staging object.
The end-to-end arm times were 49.917, 26.537, 22.295 and 23.464 seconds for the four 10-destination
arms, then 84.194 and 80.574 seconds for the two 50-destination arms.
Those single observations include MiniCluster startup, uploads, the validation query and resource
deletion, so they validate bounded service operation and the default rather than promising a
throughput ratio or service SLA.
Raise the option only after measuring commit duration and the active/queued destination gauges:
each additional active destination can add a worker thread, a REST client and pending BigQuery
jobs, while the project and region quotas remain shared with other workloads.
Before its first load of a run, each destination is
**reconciled against the live table** through the REST API — a missing table is created (schema
from the serializer, partitioning/clustering from `tableCreateOptions(...)`; `CREATE_NEVER` fails
with a client-side error instead), and the schema the load jobs then carry explicitly
(`useAvroLogicalTypes`) is the live table's, unioned with the serializer's when
schema updates are enabled (under `WRITE_TRUNCATE` it is the serializer's as-is — the load
replaces the table schema wholesale; `WRITE_TRUNCATE_DATA` instead keeps the live schema and
constraints). One reconciliation per destination per run,
whatever the partition count; the credentials therefore need `bigquery.tables.get` (plus
`bigquery.tables.create` / `bigquery.tables.update` for what the final-table configuration
enables).
The jobs that write the destination never create it; only the reconciliation does, with the
creation options under `CREATE_IF_NEEDED`. A destination dropped while a commit runs is therefore
created again by a later reconciliation, not by a load from the load's own configuration without
those options.
Under `WRITE_TRUNCATE` the credentials also need `bigquery.tables.update` on the destination: BigQuery
refuses a `WRITE_TRUNCATE` load or copy without it, into a new table as well as an existing one
(measured).
With schema updates enabled, `WRITE_APPEND` and `WRITE_TRUNCATE_DATA` need it there too, whenever
a commit loads the destination directly or, under `WRITE_TRUNCATE_DATA`, runs the terminal query,
not only when the schema changes: those jobs carry whichever of BigQuery's `ALLOW_FIELD_ADDITION`
and `ALLOW_FIELD_RELAXATION` schema update options are enabled.
BigQuery refuses a load or query carrying either option, alone or both, without
`bigquery.tables.update`, even with rows matching the table's schema (measured for every
combination of these jobs and options the connector sends).
Copies carry no schema update options, so a `WRITE_APPEND` or `WRITE_EMPTY` final copy into the
destination succeeds without `bigquery.tables.update` whether schema updates are enabled or not
(measured).
The same holds for a `WRITE_EMPTY` direct load and, with schema updates disabled, for a
`WRITE_APPEND` or `WRITE_TRUNCATE_DATA` direct load and the terminal query (measured, into existing
tables); the reconciliation before them still needs it when it changes the schema.
Every FILE_LOADS execution also needs `bigquery.jobs.create` on the job project (see **Job
project** below) to submit its load, copy and terminal query jobs; as their creator it reads and
polls those jobs without `bigquery.jobs.get`.
Unless the sink sets `location(...)`, the committer also reads each destination dataset's metadata
to find the location its jobs run in, which needs `bigquery.datasets.get` on that dataset.
The read asks for the metadata view alone, so fine-grained dataset access controls add no
`bigquery.datasets.getIamPolicy` to it.
Setting the location removes the read.
Overflow also introduces temporary tables as copy sources, as do a destination's rows spanning
staging formats in a `WRITE_TRUNCATE` or `WRITE_TRUNCATE_DATA` commit.
In addition to the final-destination permissions, their dataset must allow table creation and
writes (`bigquery.tables.create`, `bigquery.tables.updateData`, `bigquery.tables.update`) and copy
or query reads (`bigquery.tables.get`, `bigquery.tables.getData`), even under `CREATE_NEVER`;
eager cleanup also needs `bigquery.tables.delete` instead of leaving expiration to remove the
tables.
`bigquery.tables.update` is not optional there: every leaf load and every copy into a temporary
table truncates it, and BigQuery refuses a `WRITE_TRUNCATE` load or copy without that permission
(measured), so a commit whose credentials lack it from the start fails at its first leaf load, or,
on a retry, at the expiration patch that precedes the loads.
It also covers extending the expiration of every temporary table.
[BigQuery Data Editor](https://docs.cloud.google.com/bigquery/docs/managing-tables#roles_to_copy_tables_and_partitions)
on both the temporary and destination datasets is Google's documented predefined-role route for copy
jobs. Because
the table is created before the load rather than by it, a load failure can leave an empty table
behind — as a schema union applied before a failed load also persists, columns being permanent
either way. Loading in the committer (rather than a post-commit
topology, where the [#14]({{< param BookRepo >}}/issues/14) batch implementation originally ran it) is deliberate: committables ride
in Flink's committer state until their loads succeed, and the final batch of a streaming job is
committed during task shutdown's final-checkpoint wait — records emitted to a post-commit
topology at that point are not guaranteed to be processed before the job terminates.

**Active-destination memory.** Each writer subtask holds at most `maxOpenDestinations` destination
files, 16 by default.
The bound is per subtask, so a sink at parallelism `P` can have up to `16 × P` open files across
the job when records are distributed that way.
Opening destination 17 finishes and evicts the least recently used file; a destination with no
record for `destinationIdleTimeout` (1 minute by default) is also finished and released.
A checkpoint finishes every remaining file and clears the active conversion states.
Returning to an evicted destination transparently rebuilds its descriptor, schema and converter,
and a writer-global sequence keeps the new object URI distinct.
Finished and open files awaiting that checkpoint are together bounded by `maxPendingFiles`
(10,000 by default).
It must be at least `maxOpenDestinations`, because every open file also counts as pending.
If destination churn or size-based rolls reach that limit, the task fails before opening another
file instead of retaining an unbounded committable list.

The default comes from boundary measurements at revision `b8a4eb3`, not from a claim that every
JVM has the same footprint.
With real GCS, Avro/Zstandard, a `JSON` column and one 1 KiB row per destination under `-Xmx512m`,
the open-writer heap delta was 7.7 MiB at one destination, 53.5 MiB at 10, and 257.2 MiB at 50.
An isolated production-writer probe that touched one 4 MiB upload chunk per open object reached
about 255 MiB at 50 and raised `OutOfMemoryError` at 100 under the same heap.
Without the modeled GCS chunk, Avro writer and conversion state measured about 92–93 KiB per active
destination.
The implementation's `-Xmx256m` regression probe sends 1,000 distinct destinations while the
default keeps exactly 16 active and completes all 1,000 files.

Use `(16 + 2) × 4 MiB = 72 MiB` of upload chunks per subtask as the Avro baseline, the open files'
chunks and the default uploader's two, then leave room for Avro blocks, schemas, rows in conversion,
the GCS client and the rest of the task.
Raising the option to 32 makes that baseline about 136 MiB per subtask.
The baseline scales with `stagingUploadChunkBytes`; the uploader's share is
`maxInFlightUploadOperations` chunks per subtask, and none with the uploader off.
With the uploader, closing a file briefly holds one more chunk, because the client copies the last,
partial chunk into a buffer of its own; that happens one file at a time on the upload thread, or
once per file finalizing concurrently at a checkpoint.
These are sizing baselines, not heap guarantees.
Each limit is checked on its own, so a combination that is valid one by one can still be too large
for the TaskManager: when one writer's `maxOpenDestinations` plus, with the uploader on,
`maxInFlightUploadOperations` chunks of `stagingUploadChunkBytes` exceed a quarter of the JVM's maximum heap, that writer logs one
`WARN` naming the three values when it starts, and runs anyway.
The quarter is a round heuristic rather than a measurement, and it is per writer: every FILE_LOADS
writer subtask in a TaskManager holds its own buffers, so multiply by the writers a TaskManager
runs, which is usually its slot count, when sizing.
Parquet additionally buffers a row group sized from `maxStagingFileBytes` per active destination,
so its rough upper planning term is `maxOpenDestinations × maxStagingFileBytes` plus upload chunks
and ordinary task overhead.
Raise the active limit only when `capacityEvictions` shows material churn and the TaskManager has
measured headroom; lower it when heap is tighter.
Use the `pendingFiles` gauge to distinguish harmless active-writer churn from a checkpoint that is
approaching `maxPendingFiles`.
For streaming jobs, a shorter checkpoint interval drains pending files more often; for batch jobs,
raise `maxOpenDestinations` to reduce churn or raise `maxPendingFiles` only with measured heap
headroom.
Finishing an LRU file runs on the task thread, so sustained churn naturally backpressures the
writer and produces smaller staging files.
This writer-side option does not set checkpoint-time destination concurrency.
Committables still enter the single committer, whose separate `maxConcurrentDestinations` bound
controls that work.

**Serialized row memory.** `maxSerializedRowBytes` rejects a serialized protobuf row before Avro
conversion, where a large row would be held in more representations at once.
The limit applies to the row's encoded size, including additional fields, even when a built-in
serializer hands the writer its row without encoding it.
The 15,000,000-byte default leaves 1,000,000 bytes below BigQuery's
[16 MB Avro block limit](https://cloud.google.com/bigquery/quotas#load_jobs), but protobuf and Avro
encodings are not byte-for-byte equivalent.
A schema whose Avro representation expands substantially may need a lower value.
An oversized row follows the configured failure policy and never opens a destination file.

**Execution modes.** The mode must be explicit: `AUTOMATIC` is rejected when the job graph is
built, because were it to resolve to streaming with checkpointing disabled, no trigger would ever
come and files would stage forever. Streaming additionally requires, also checked at graph
construction: checkpointing enabled (the checkpoint is the load trigger),
`WriteDisposition.WRITE_APPEND` (replacing/rejecting per checkpoint is meaningless), and a
checkpoint interval compatible with BigQuery's [daily limits](https://docs.cloud.google.com/bigquery/quotas#load_jobs).
BigQuery permits 1,500 load jobs per table per day, and a standard destination table permits 1,500
modifications from load, copy and query jobs combined.
Each checkpoint consumes at least one destination-table modification: one direct load in the
common case, or one final copy after overflow partition loads and any intermediate copies.
Data-replacement dispositions are batch-only, so terminal queries never contribute to this
streaming calculation:

| Checkpoint interval | Destination-table modifications per day |
|---|---|
| 1 min | 1,440 — too close to the ceiling, not viable |
| 2 min | 720 |
| 5 min | 288 |

Intervals below `minCheckpointInterval` (default 2 minutes) are rejected; intervals below 5
minutes log a warning. Lowering `minCheckpointInterval(...)` is the explicit opt-in for
short-lived jobs whose daily modification count stays safe (the integration tests do this). A runtime
warning also fires when observed checkpoint cadence stays under the configured
`minCheckpointInterval`, catching interval configuration the client-side guard cannot see — so
lowering that option silences this backstop as well. Streaming pipelines that need second-level
latency belong on the Storage Write API methods; checkpoint-triggered file loads trade minutes of
latency for free ingestion.

**Streaming operation.** Each completed checkpoint's committables are committed — loaded — by the
framework at that checkpoint's completion, in checkpoint order. Loads are synchronous: a slow
load delays the next checkpoint's completion, which is the backpressure mechanism (loads of a few
minutes of data typically finish in seconds to tens of seconds, well within the quota-mandated
2-5 minute intervals). Everything not yet loaded rides in Flink's committer state: on recovery
the committables are re-committed and the deterministic job ids re-attach to jobs a previous
attempt already created. A load-job failure fails the ongoing checkpoint (and the job), which
restarts from the last checkpoint with the staged files still in place.

**Stop-with-savepoint.** With or without `--drain`, Flink notifies the savepoint complete before
the job finishes, so the committer loads the savepoint's files during the stop, and a successful
stop reaches `FINISHED` only after those loads complete. Resuming that savepoint commits its
committables again, and, as on any restore, their deterministic job ids re-attach to the jobs the
stop completed rather than loading twice, while BigQuery's job history still holds those jobs in the
project they ran in (see **Job project** below).
If the stop fails after the savepoint completed, for example because one of those loads failed,
Flink 1.20.4 and 2.2.1 fail the job with a non-recoverable `StopWithSavepointStoppingException`.
Resume from the savepoint it names rather than from an older checkpoint: the older checkpoint
replays the savepoint's rows into new staged files, so a destination the stop already loaded
receives them a second time.

**Exactly-once.** Load jobs reference exactly the file URIs emitted by the writers — never a
bucket prefix — so files from failed/restarted attempts (which use unique names: Flink job id,
subtask, attempt, random component) can never leak into a load. Job ids are deterministic hashes
of the destination and its sorted file list (streaming ids additionally carry a visible
`-c<checkpointId>` segment for attribution): a retry after a failure re-attaches to the
already-running/completed BigQuery job instead of loading twice. Committables carry the Flink job
id of the run that staged them, so even a restore under a *new* Flink job id (`flink run -s` on a
savepoint or retained checkpoint) reproduces the original job ids and re-attaches. The jobs that
fill the temporary tables of a destination needing a layout (see below) also carry a hash of that
layout and the creation time of the table they fill, so they re-attach only within one incarnation
of that table, and the final copy into such a destination carries a fixed `-laidout` suffix.
Leaf temporary tables are named from the staged files loaded into them, the id of each job that
fills one hashes that table, and every other temporary table, copy and terminal query derives from
the tables it reads, so every job a commit can re-attach to read its own files.
A commit that repeats an earlier commit's Flink job id and checkpoint id, as a redeploy without
state under a fixed job id, a restore of an older checkpoint, or a second sink into the same table
does, therefore runs its own jobs.
Committables restored from state an earlier connector version wrote keep that version's names,
which depended on those ids alone: such a commit, repeating an earlier commit's ids, can re-attach
to that commit's final copy and lose its own rows without failing.
Such committables record no temporary dataset, and those staged before the job-project option
(see **Job project** below) no job project either, so restore that state under the `tempDataset`
and job project its run used; under others a pending commit can fail on every restart or copy its
rows a second time. Known
residual
risk (shared with the Beam and Dataproc designs): if a failure destroys the persisted
committables *and* re-runs the writer stage after load jobs were already submitted, the retried
run produces new file names — and thus new job ids — while the first run's jobs keep running
server-side, which can duplicate rows under `WRITE_APPEND`.

**Job project.** Every load, copy and terminal query job of a sink runs in one project, the one
`parentProject(...)` names.
The jobs count against that project's quotas, run on a reservation assigned to it when one covers
their job type, and need `bigquery.jobs.create` on it.
BigQuery lists batch loads and copies among its
[free operations](https://cloud.google.com/bigquery/pricing), so outside a reservation the
project is billed only for the terminal query of `WRITE_TRUNCATE_DATA`.
The destination tables, the temporary tables and their storage stay in their own projects.
Without `parentProject(...)`, the jobs run in the project the client library resolves, and the
committer fails when it resolves none.
With `serviceAccountKeyFile(...)` that is the key file's own project, whatever the environment
says; otherwise it is the environment's default, taken from `GOOGLE_CLOUD_PROJECT` first, then
from the metadata server where one answers, and only then from the application-default credentials
file or the gcloud configuration.
On GKE with Workload Identity the metadata server answers with the cluster's project, where the
job's identity often holds no BigQuery permission, so a sink writing into another project can fail
its first commit with a 403 on looking up a job and restart in a loop.
Set `parentProject(...)` there, and wherever two sinks in one JVM must run their jobs in
different projects, which a process-wide `GOOGLE_CLOUD_PROJECT` cannot express.

Each committable records the `parentProject(...)` of the run that staged it, so a commit restored
from a checkpoint looks for its previous attempt's jobs where that attempt created them, and
changing the option is safe for state written while it was set.
State that records none, written while the option was unset or by a version without it, commits
where the restored job is configured.
A job adopting the option should therefore set it to the project its jobs have run in so far: the
key file's project when it sets `serviceAccountKeyFile(...)`, otherwise the one its environment
resolved, usually through `GOOGLE_CLOUD_PROJECT`.
The variable can then be removed.
Change the project only when restoring from a checkpoint or savepoint taken after the option was
set, whose committables record it.
Older state restored under another project sends its commit to look for the previous attempt's
jobs where none were created: it submits them again, which repeats loads whose files remain and
fails on loads whose files were already deleted.

**Compression.** Staging files are Avro containers compressed with **zstandard**, and the reason
is CPU rather than size. Compression runs on the task thread — the same one streaming into the GCS
upload while the job processes records — so it comes straight off throughput. Measured 2026-08-08
with this writer, 2,000,000 rows, five passes on OpenJDK 21: deflate 11,436 ms, zstandard 3,182 ms,
and 2,134 ms with no codec at all, so the compression itself costs 9,302 ms against 1,048 ms. Size
is a wash — zstandard came out 1.8% *larger* here — so it is not a reason to expect smaller staged
objects or a smaller bill.

The codec still trades the writer's CPU against the bytes uploaded to Cloud Storage and read by the
load job, and the right point depends on which a job is short of. `avroCompression(NONE)` turns
compression off, and `zstdLevel(...)` moves zstandard along the line for Avro and Parquet staging
alike. Measured on a nested row of about 9.5 KB with 120 repeated sub-messages and three additional
fields, per record on one writer thread:

| Avro codec | CPU per record | Staged bytes per record |
|---|---:|---:|
| `NONE` | 111-115 µs | 8,745 |
| zstandard, `zstdLevel(-3)` | 122-124 µs | 6,021 |
| zstandard, level 3 (default) | 135-136 µs | 4,778 |
| zstandard, `zstdLevel(6)` | 176-181 µs | 4,752 |

A job whose task threads are busy and whose upload has headroom gains from a negative level or
`NONE`. A job uploading across regions, or short of bandwidth, keeps the default: levels above it
cost much more CPU for almost no size, and every Avro block or Parquet page allocates a larger
native compression context, about 90 MiB at 19, the highest level accepted. Snappy and deflate are not offered, because on that row
zstandard at some level matched or beat each of them on both counts (ADR-0196).

This puts `com.github.luben:zstd-jni` on the connector's runtime classpath. Avro declares it
`optional`, so it is declared here explicitly; a deployment assembling its own dependency set needs
it present, and the SQL uber-jar bundles it with its per-platform native libraries left at the jar
root where the library looks for them.

**Staging format.** `stagingFormat` decides what rows are staged in, and **`AVRO` is the default
and the recommended value**. For one measured row shape `PARQUET` staged 0.785x the bytes, flat
across a 64x range of file sizes, and loaded a large batch faster, but it is opt-in for the reasons
below, all of which should be read before selecting it:

- **It needs dependencies this connector does not ship.** `org.apache.parquet:parquet-avro` must be
  on the cluster's classpath, and — for any compression at all — a Hadoop runtime
  (`org.apache.hadoop:hadoop-common` and its dependencies), because every codec in
  `parquet-hadoop` is resolved through Hadoop's `CompressionCodec` SPI. Both are checked when the
  job graph is built, so a missing one fails on the client with the artifact named rather than on a
  TaskManager. `parquetCompression(NONE)` is the one configuration that needs no Hadoop at all —
  and it stages **1.21x** the bytes of the Avro it would replace, so it is an escape hatch for a
  deployment that cannot place a Hadoop runtime, not a shortcut.
- **It cannot carry a `JSON` column.** A `PARQUET` load is refused at job-configuration level
  whenever the provided schema names one, whatever the file contains. A destination whose schema
  has a `JSON` column therefore stages Avro whatever this option says — an automatic correctness
  override, logged once per destination.
- **It loaded 1.3-3.5x more slowly than Avro below 256 MiB of total input per load job.**
  Measured 2026-08-08: ~150 MiB loaded in 13.4-16.7 s as Parquet against 6.0 s as Avro, ~250 MiB
  in 17.1-23.4 s against 6.7 s, while just above the threshold Parquet drops to 4.7 s. That step
  sat at 256 MiB regardless of file count or file size, but its size depends on the rows.
  Four in-region runs on 2026-10-10 and 2026-10-11, across one 1 KiB `BYTES` column and 32 or 64
  string columns per row, put Parquet's median load at 1.3-2.8x Avro's below 256 MiB; above it,
  measured only for the `BYTES` column, it was 0.8-0.95x with the current roll rule, on two to five
  loads per cell. Parquet staged the same bytes as Avro for the `BYTES` column and about half for 64
  dictionary-friendly columns, which still loaded more than twice as slowly
  ([in-region findings]({{< param BookRepo >}}/blob/main/docs/adr/evidence/0146-fileloads-in-region-tuning-1313.md)).
  A streaming checkpoint's load is normally well under 256 MiB, so **Parquet is a batch choice**:
  reach for it where one destination's per-commit volume clearly clears 256 MiB, and measure it
  against Avro on the deployment's own rows first.

Parquet's row-group size is taken from `maxStagingFileBytes` rather than left at Parquet's 128 MiB
default, which would buffer a whole row group before anything reached Cloud Storage and stop the
roll threshold firing at all. Row-group count was measured not to affect load duration.
A Parquet file rolls at the row-group boundary it expects to be nearest `maxStagingFileBytes`,
taking the next row group to be the size of the last. While successive groups are similar, a file
closes within about half a row group of the threshold: just under it when one row group nearly fills
it, and after several groups when many compressible columns keep each group small. Rows whose
compressibility shifts within a file can carry it further past the threshold.

Neither format changes the column mapping: both are written from the same Avro schema, so
`TableSchemaToAvroConverter`'s rejections — `INTERVAL`, `RANGE` and BigQuery flexible column names —
apply identically. **Parquet does not relax column naming.**

**Staging file size.** `maxStagingFileBytes` decides when an open staging file is finished and the
next one opened, and its default of 16 MiB comes from measuring load duration against file size
rather than from the URI arithmetic below. Measured against BigQuery on 2026-08-08 — 769 MiB
staged as Avro, seven loads per point, configurations interleaved to keep drift in the shared slot
pool off the axis — the curve is a basin with a floor near 8 MiB and steep sides: 2 MiB per file
took 15.0 s, 4 MiB 9.7 s, 8 MiB 8.3 s, 16 MiB 9.3 s, 32 MiB 11.1 s and 128 MiB 16.9 s. **Smaller
is not monotonically better**, which is the half that is easy to guess wrong.

16 MiB rather than the 8 MiB floor because of what the value trades against: a load job takes at
most 10,000 source URIs, so the roll size sets how much of one destination goes through a single
load job before the temporary-table path below is needed — about 156 GiB at this value against
78 GiB at 8 MiB. **Raise it** for a job writing a very large volume to one destination and wanting
to stay on the single-job path; lowering it buys little. And note it does nothing at high
parallelism: a checkpoint's data divided by the subtask count already produces files inside the
band, so the threshold never fires. These numbers are one measurement of a service that is free to
change, not a guarantee.

**One exception to one-job-per-table.** A load job carries exactly one source format, so the
committables of a destination are grouped by format as well.
Normally they all share one and this changes nothing.
The transitional commit after a staging-format change can contain both old and new formats.
Under `WRITE_APPEND` or `WRITE_EMPTY`, fitting groups still use separate direct load jobs; append
retains both groups, while empty keeps BigQuery's existing failure behavior if the first load made
the destination non-empty.
Under `WRITE_TRUNCATE` or `WRITE_TRUNCATE_DATA`, all groups instead load temporary tables and share
one final replacement action, even when no group individually overflows.
This avoids one direct truncate erasing rows loaded by the other format.
Draining the old format first would need the writer to know what is still in committer state, which
it cannot, and refusing the mix would wedge the restart that produced it.
Job ids stay deterministic without help, since they hash the source URI list and the two formats'
files are different objects.

**Per-load-job limits.** In either execution mode, if any format group for a table exceeds one load
job's limits (10,000 source URIs / `maxLoadJobBytes`), all groups for that table are loaded partition-wise
into **leaf temporary tables** (`WRITE_TRUNCATE`, so retries are idempotent); a partition here is
a group of staged files, unrelated to table partitioning. Up to 1,200 leaves
feed the final atomic action directly. A larger set is grouped in deterministic source order into
copy jobs of at most 1,200 sources. Each group of two or more becomes an intermediate temporary
table, while a final singleton is carried to the next level without an unnecessary copy. Every
level completes before a job that reads it is submitted, and only the final copy appends to or
overwrites the destination for ordinary dispositions.
For `WRITE_TRUNCATE_DATA`, the last copy instead fills one aggregate temporary table and a
standard-SQL `SELECT *` query writes that aggregate to the existing destination with BigQuery's
`WRITE_TRUNCATE_DATA` disposition.
Streaming names include the checkpoint id, every leaf name hashes the staged files it is loaded
from, and every intermediate name and job id also includes deterministic level, group and source
identity, so a retry reconstructs the same hierarchy for an unchanged destination layout.

The connector builds and validates the complete plan before it reconciles a destination table or
submits a job. Reconciliation then creates or extends each destination's temporary tables, after
renaming a laid-out destination's tables and the jobs that fill them, or drops the loads and copies
into temporary tables of one whose final copy or terminal query already succeeded, and those below
an intermediate or aggregate copy that already succeeded, so it never raises a count. One commit may
plan at most 100,000 load jobs and 100,000 copy jobs, matching BigQuery's project-wide daily quotas.
Each destination retains deterministic load and copy order; commit-wide waves keep their combined
pending jobs at or below 50,000, matching the
per-project, per-region limit.
Interactive `WRITE_TRUNCATE_DATA` terminal queries use a commit-wide 1,000-job wave bound,
matching their per-project, per-region queued-query limit.
These checks prove that the plan
alone fits the published bounds; they cannot reserve quota already consumed by other workloads or
failed attempts. Increase `maxStagingFileBytes`, reduce the volume per batch/checkpoint, or lengthen
the checkpoint interval when a plan approaches either ceiling.

Temporary tables go to the destination's dataset by default, or to `tempDataset(...)`. Each staged
file records the dataset its run resolved, and a commit uses the recorded one, so a restore under
another `tempDataset` finishes its pending commits where their earlier attempts left them, and the
new dataset applies to files staged after the restore (files that an earlier connector version
staged record none and use the configured dataset). The
temporary and final datasets must be in the same BigQuery location. Every temporary table carries
its own expiration (below), so one a hard failure orphans is removed without a default table
expiration on its dataset. Copy jobs support no schema update options and require matching
schemas, so all leaves are loaded with the same reconciled schema and intermediate copies inherit
it. The final table stays unchanged if a leaf load, intermediate copy, aggregate copy, or terminal
query fails.

Copy jobs also constrain partitioning and clustering ([ADR-0183]({{< param BookRepo >}}/blob/main/docs/adr/0183-file-loads-temporary-tables-take-the-destinations-live-layout.md)).
BigQuery refuses to copy a non-partitioned table into a column- or integer-range-partitioned table,
and into a clustered table whose clustering differs.
When the destination is partitioned by a column or an integer range, or clustered, every leaf is
therefore loaded with the destination's partitioning and clustering, read from the live table
during reconciliation, and intermediate tables are created with them too.
This applies to a table the sink did not create as well as to one it created from
`tableCreateOptions(...)`.
The leaves do not take the destination's partition expiration or partition filter requirement: a
copy does not need them, and the destination keeps its own.
A time-partitioned leaf instead gets a partition expiration of 10,000 years, so it does not inherit
its dataset's default partition expiration and drop rows the destination keeps.
A destination partitioned by ingestion time alone accepts unpartitioned leaves, and
`WRITE_TRUNCATE_DATA` finishes with a query that accepts them, so both keep unpartitioned,
unclustered leaves.
The laid-out temporary tables carry a hash of the layout in their names, and so do the jobs that
fill them, so a retry after an upgrade or a change of the destination's clustering neither
re-attaches to earlier work nor loads into a table an earlier attempt left with another layout.
The copy into a laid-out destination takes the id the unchanged plan's copy has, plus a fixed
`-laidout` suffix, whatever the layout.
Before it runs, each of the two copies looks for a job that has not failed under the other's id,
and re-attaches to one it finds, so a copy that already succeeded is not repeated when clustering
is added or removed between attempts.
That lookup costs at least one more job read per copy into the destination, plus one for each
earlier attempt whose copy failed under the other's id; before its loads, a destination on this
path also reads its own and the equivalent id's jobs in the same way to learn whether its final copy
already succeeded.
`WRITE_TRUNCATE_DATA`, whose last copy fills a temporary table, does neither.
Before its loads it reads its terminal query's job instead, one read plus one for each earlier
attempt whose query failed, to learn whether that query already succeeded.
A destination with an intermediate level or an aggregate table also reads at least one job for each
table a copy fills, except those below a copy that already succeeded, as described next.
A final copy or terminal query that an earlier attempt left pending or running is waited for before
the destination prepares anything: it may read a temporary table that expired, and would then copy
the empty table a preparation created in its place and succeed with those rows missing.
If it succeeds, the destination re-attaches to it; if it fails, the destination fills its tables
again as described below.
The connector sets no limit on that wait; it logs "Waiting for BigQuery job ..., left running by a
previous attempt, to finish" at INFO when it starts.
The same holds one level down: the tables that copies fill are prepared first, from those the last
copy reads down to the leaves, and an intermediate copy or the copy into the aggregate table that an
earlier attempt left unfinished is waited for before any table it reads is prepared, since its id
names the table it fills, not the incarnation of those it reads.
When such a copy already succeeded, the tables it read and everything below them are only extended
where they survive, not created, loaded or copied again: the table it filled holds their rows, so a
commit whose aggregate copy succeeded finishes from the aggregate, as long as the aggregate
survives, even if its leaves expired and their staged files are gone.

Every temporary table is created before the job that fills it, with a table expiration of
`tempTableExpiration` (1 day by default).
A load job cannot set an expiration, so a table the load created took its dataset's default table
expiration, and kept none in a dataset without one, such as the destination's own dataset used by
default; BigQuery also does not give a partitioned table that default when the dataset sets a
default partition expiration as well.
A laid-out table is created with the destination's layout, and every other one unpartitioned and
unclustered.
Every attempt of the commit extends the expiration again when it prepares the destination, so a
table the commit still needs is removed only if no attempt prepares it again within that time, for
example while the job is stopped or when one attempt outlasts it.
Set it above the longest commit attempt, reconciliation of every destination included: an attempt
that outlasts it before its first load finds its first tables gone, and so does every restart.
The jobs that fill a temporary table also carry the time the table was created, so a retry that
finds the table expired creates it anew and fills it again from the staged files instead of
re-attaching to the job that filled its predecessor.
They carry a hash of the schema reconciliation gave the destination as well: a copy refuses sources
whose schemas differ, so a retry under a changed schema fills every table again rather than leaving
the copy surviving tables of the earlier schema beside one created anew under the new one.
Since every attempt extends the surviving tables, they would otherwise never expire to resolve it.
Those jobs never create a table themselves: one that vanished after its preparation fails the
attempt, and the next attempt creates it with its expiration.
A commit left pending for longer than `tempTableExpiration` therefore loads its staged files again,
and needs them still in the staging bucket, as the lifecycle rule sizing under **Staging cleanup**
below already requires.
A destination whose final copy already succeeded under either id in an earlier attempt, or, under
`WRITE_TRUNCATE_DATA`, whose terminal query did, is neither prepared nor loaded again, whether it
needs a layout now or not; its final job re-attaches to that job.
Without that check, every restore after a successful commit, which commits its last checkpoint's
files again, would recreate the tables the commit deleted and load the staged files it deleted too.
A temporary table this version prepared and a hard failure or an earlier layout orphaned therefore
expires on its own wherever it lives.
A commit an earlier connector version left unfinished keeps its temporary tables' names, and its
first attempt after the upgrade extends them and fills them again from its staged files, because
the ids of the jobs that fill them now carry a hash of the schema and, for tables without a layout,
each table's incarnation.
Tables an earlier version created without an expiration and this version never prepares keep none:
those left under other names, for example the unpartitioned tables of a commit it could not finish
into a destination that is now laid out, and those of a commit whose final job had succeeded but
whose cleanup did not finish; they are left to the temporary dataset's default table expiration,
or to be deleted by hand.
If an earlier attempt's job under another schema is still running when the destination's schema
changed, it can finish after the retry and write its table back in the earlier schema, and a schema
that changes and changes back between attempts can leave a table the same way; the copy reading
it is then refused on every restart, naming incompatible schemata.
Deleting the named temporary table before the next restart gives it a new incarnation, which the
commit fills again; do not discard the job's state for it.

A load, copy, or query failure before every destination succeeds retains all temporary tables and
staged objects for retry.
After every destination succeeds, best-effort temporary-table cleanup begins; interruption can
leave only a partial set of those tables.
Staged objects are deleted only after that cleanup completes normally.

Overflow up to 1,200 leaves adds one copy job for an ordinary disposition.
A larger hierarchy adds one copy for each combined group at each level, plus the final copy, and
keeps both the leaf data and the intermediate copies until success.
`WRITE_TRUNCATE_DATA` adds an aggregate copy and one terminal query instead of copying directly to
the destination.
With schema updates disabled, the permissions the commit's loads and copies already need cover
that query, which succeeds without `bigquery.tables.update` (measured).
With schema updates enabled, the query carries the same schema update options as a direct load, and
then needs `bigquery.tables.update` on the destination, as a direct load does.
It needs no grant beyond the documented FILE_LOADS permissions either way.
Every intermediate and aggregate consumes one modification of its own temporary table, while only
the final copy or query consumes a modification of the user destination.
Copy jobs count toward BigQuery's project-wide 100,000-copy-job daily quota, and the final action
counts toward the same 1,500 daily modifications for a standard destination table.

A direct `WRITE_TRUNCATE_DATA` load uses no query processing.
The combined path's terminal `SELECT *` scans every column of the aggregate temporary table.
On-demand query pricing charges the logical bytes processed, with BigQuery's 10 MB minimum per
query and per referenced table; capacity-based projects consume assigned slots instead.
Measured against real BigQuery on 2026-08-14, a terminal query over two `INT64` rows reported 16
bytes processed, 10,485,760 bytes billed, no cache hit and 1,300 slot-ms.
That tiny-table observation proves the query is billable work and the minimum applies; it is not a
throughput or slot-sizing estimate.
The connector does not set `maximumBytesBilled`, so project custom quotas and BigQuery's default
200 TiB per-project daily on-demand query quota remain the spending boundary; administrators can
change that quota.
Monitor load, copy, query, and destination-table modification usage, size `tempTableExpiration`
and a staging-bucket lifecycle rule, and prefer larger staging files or smaller commits before
operating near these service boundaries.

**Schema evolution.** The `schemaUpdateOptions(...)` flags drive the pre-load reconciliation:
when they allow it, the live schema is unioned with the serializer's and the table updated via
the REST API before any load — the same union rules as [Schema evolution](#schema-evolution) on
the Storage Write API path (new columns arrive `NULLABLE`, relaxation needs
`allowFieldRelaxation()`, retried etag-conditioned updates). The load jobs then carry the already
reconciled schema; on `WRITE_APPEND` and `WRITE_TRUNCATE_DATA` jobs the native
`ALLOW_FIELD_ADDITION`/`ALLOW_FIELD_RELAXATION` options are still set as belt-and-braces against
schema changes made externally mid-run.
The `WRITE_TRUNCATE_DATA` terminal query carries the same enabled native options and preserves the
destination schema and constraints.
With `WRITE_TRUNCATE` there is nothing to reconcile — the loaded schema replaces the table schema
wholesale. With updates **disabled**, the live table's
schema wins outright: the serializer's differences are not applied, and — measured against real
BigQuery — a staged field the table lacks is then **silently ignored by the load**, the
remaining columns loading normally (the committer logs a warning naming the field, once per
destination per run; before [#142]({{< param BookRepo >}}/issues/142) the same configuration
failed the whole job at submission with *"Cannot add fields"* whenever the run fit one load job).

**`REQUIRED` columns and load jobs.** A load job carries a schema of its own, so what BigQuery does
when that schema disagrees with the destination table matters here in a way it does not for the
Storage Write API. Measured against real BigQuery:

| Provided schema vs. the table | Outcome |
|---|---|
| an existing column declared `REQUIRED` where the table has it `NULLABLE` | accepted; the tightening is silently ignored and the column stays `NULLABLE` |
| a **new** column declared `REQUIRED`, with `allowNewFields()` | the job is **rejected at submission** — *"Cannot add required fields to an existing schema"* |

The second row is why no load is submitted with an unreconciled schema. It used to be reachable —
a direct load once built its schema from the serializer alone, so a job asking for `REQUIRED`
columns (either serializer under `deriveRequiredColumns()`) failed outright when its schema grew a
new column against a pre-existing table, but only when the run fit a single load job; fixed in
[#142]({{< param BookRepo >}}/issues/142) by giving direct loads the reconciliation the temp-table
path always had. Now a new `REQUIRED` column reaches a pre-existing table as `NULLABLE` under
`allowNewFields()` — the union's demotion, applied to the table before the job is submitted — and
whether a run fits one partition no longer decides whether its records load
(`BigQueryFileLoadsSchemaEvolutionITCase` pins both this and the updates-disabled row above
against real BigQuery). The first row never comes up anymore for the same reason: with updates
disabled the provided schema *is* the table's, so no tightening is ever sent.

**Staging cleanup.** Staged files are deleted only after every destination load and
temporary-table cleanup complete normally — best-effort; on destination execution failure or
cleanup interruption they are deliberately kept so a Flink restart retries deterministically.
Files the sink could not delete are logged at WARN as `Failed to delete N of M staging objects`,
with one failed file's error as the cause, such as a 403 from a missing
`storage.objects.delete` permission, or a transient error that outlasted the retries described
under [Staging retries](#staging-retries). A commit interrupted, as on cancellation, while it waits
for the previous commit's background deletion (`backgroundStagingDeleteEnabled`, below) deletes
none of its files and logs them at WARN as `Did not delete N staging objects` instead.
A batch request that fails as a whole is logged separately as
`Could not complete a batched delete`, with its own error, each time it fails, and any of its files
left without an answer, and not retried, are counted in N. With a [staging endpoint](#regional-and-private-endpoints) no batch is
sent, and the files deleted one request at a time are counted as a batch's files would be. A file Cloud Storage reports as not found (404) is not counted and is
logged only at DEBUG: a commit restored onto loads an earlier attempt completed may find that
attempt's files deleted.
Point `stagingPath` at a
**dedicated bucket (separate from checkpoint/savepoint storage) with a lifecycle rule** (for
example: delete objects after 1–7 days) so orphans from hard failures expire on their own.
Disable soft delete on that bucket: Cloud Storage keeps a deleted object for seven days by default
and charges for it as stored, so each staged file would be billed for a week after its deletion.
Size
the rule's age above the longest a staged file can wait for the last load that may read it. The
age counts from the file's creation. In streaming that wait lasts at least until the checkpoint
carrying the file completes, and across a failure it also takes in the outage you intend to
recover from and the restored job's time to load the file; in batch it is the whole run, because
every file loads at end of input. Staged files referenced by a checkpoint *are* the data, and
restoring a streaming job after the rule already expired them leaves every pending load that still
has to read one of them failing on every retry while that file is missing. Starting without state
drops those committables. Restoring an earlier retained checkpoint or savepoint can also get past
them, when the BigQuery jobs its commits need already completed successfully and the restored job
can still find them, except a commit through temporary tables left pending longer than
`tempTableExpiration`, whose loads run again: re-attaching to a job reads no staged file, but
BigQuery keeps job history
for six months, and the restored job must look in the project those jobs ran in (see **Job
project** above). A run restored under the old Flink job id numbers its checkpoints as the old run
did, which is safe: the commits it makes name their temporary tables after their own files, and
the restored committables keep the job id they were staged under, whatever id the restore assigns.
If the source can still replay from that checkpoint, the job processes everything after it again
and appends what it emits on top of what later checkpoints already loaded. A
file the writer discards before it starts finalizing that file (on cancellation, failover or a
JVM-fatal failure) leaves no orphan: no object appears, and Cloud Storage expires the unfinalized
upload within a week.

**Deleting staged files.** Without a [staging endpoint](#regional-and-private-endpoints), a commit
deletes its staged files in Cloud Storage batch requests of at most 100 files, with
`maxConcurrentStagingDeleteBatches` of them in flight at once (8 by default); with one, each of
those slots sends its files one request at a time.
A batch request of 100 files took Cloud Storage 3 to 8 seconds however many were in flight, so
the time a commit spends deleting follows the number of batches in flight rather than their size.
The committer therefore splits a commit's files into as many batches as keep every slot busy, down
to 10 files a batch.
Measured on 2026-12-11 from a workstation against 1,000 staged files of 16 MiB, one batch at a
time deleted them in 61 to 71 seconds, and the default's 16 batches of 62 or 63 files, 8 in flight,
in 9 to 10 seconds; 16 batches of 25 files in flight took 6 seconds.
Every deletion counts as one object write against the bucket's request rate, which Cloud Storage
initially supports at about 1,000 writes a second and raises gradually, and which the writers'
uploads share.
At about 15 to 25 deletions a second per batch in flight, a setting above about 32 can approach
that rate.
A deletion that fails transiently, with an error the Cloud Storage client marks retryable, such as
a `503` or a `429` throttle, or with no HTTP answer at all, such as a reset connection, is sent
again on the committer's [deletion budget](#staging-retries), as is every file of a batch
request that fails as a whole that way.
A deletion the service refuses, or one still failing when that budget is spent, is counted in
`stagingFilesNotDeleted` and left to the lifecycle rule above; it never fails the commit.

With `backgroundStagingDeleteEnabled`, a commit returns once its jobs have succeeded and its
temporary-table cleanup has returned, and its files are deleted in the background.
The deletion starts at the same point a synchronous one does, so no file that a restored commit
could still read is deleted earlier than before.
At most one commit's deletion is outstanding: the next commit waits for it after its own jobs
have finished, so a deletion that cannot keep up delays checkpoints rather than queueing, and
`pendingStagingFileDeletions` shows the files still waiting.
When the committer closes, at the end of a bounded input, on stop-with-savepoint or on
cancellation, it waits up to 30 seconds for an outstanding deletion and leaves the rest to the
lifecycle rule, so a final commit whose deletion takes longer leaves files that a synchronous
deletion would have removed.
The option is off by default; the commit time it saves is the deletion's own, which the batches in
flight already shorten.

**Errors.** `FailureHandler` covers serialization/Avro-conversion failures (row-level, before
staging). A load job itself is all-or-nothing: there is no per-row policy at load time, and a
failed load fails the Flink job.

**Type mapping.** `TIMESTAMP`/`DATE`/`TIME`/`DATETIME` use Avro logical types
(`timestamp-micros`, `date`, `time-micros`, `local-timestamp-micros`), `NUMERIC`/`BIGNUMERIC`
travel as Avro decimals (parameterized precision/scale respected), `JSON`/`GEOGRAPHY` as strings,
`STRUCT`/`REPEATED` nest naturally. `INTERVAL` and `RANGE` columns are not supported by this write
method. Every mapping above is covered end to end against the service, described
[below](#testing).

The integration tests (`BigQueryFileLoadsITCase` for batch, `BigQueryFileLoadsStreamingITCase`
for checkpoint-triggered streaming loads, `BigQueryFileLoadsSchemaEvolutionITCase` for loads
against a pre-existing table whose schema the serializer's extends,
`BigQueryFileLoadsTempTableLayoutRealGcpITCase` for the temporary-table path, its layouts and its
retries) run real jobs against
BigQuery and GCS and are gated on
`BQ_IT_PROJECT`, `BQ_IT_DATASET` and `BQ_IT_GCS_BUCKET` (application-default credentials); they
are skipped when the variables are unset, keeping `./mvnw verify` credential-free. They also carry
`@Tag("gated")`, which the build excludes by default, so a shell that has the variables set does not
run them either — the build never selects them, and running them is opt-in per command, through
`just e2e` ([#245]({{< param BookRepo >}}/issues/245)). For local
runs, put the variables (plus `GOOGLE_APPLICATION_CREDENTIALS` if not using the default ADC
location) in an uncommitted `.env` at the repository root — mise loads it automatically. In a git
worktree, run `just worktree-env` once to make the repository root's `.env` reachable there. The
tests leave `parentProject(...)` unset, so FILE_LOADS runs its jobs in the environment's default
project, which the environment must therefore resolve (`GOOGLE_CLOUD_PROJECT`, or a gcloud config
the client library can see) — with only the `BQ_IT_*` variables set, the load-job committer fails
to build its BigQuery client. `just e2e` runs every gated ITCase and fails loudly if the
variables are missing or a gated class did not actually execute. In CI the same recipe runs
weekly in the E2E workflow, authenticating via Workload Identity Federation
([#28]({{< param BookRepo >}}/issues/28)).

## Error handling

Append failures are classified on the task thread and routed by class:

| Class | Examples | Behavior |
|---|---|---|
| Transient | `UNAVAILABLE`, `ABORTED`, `INTERNAL`, `CANCELLED`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, `UNKNOWN` | Retried by the SDK's in-stream retries first (by default 500 ms initial delay, ×2 up to 30 s, 5 attempts); failures that still surface are re-appended by the writer on a rebuilt stream writer with backoff (by default 500 ms initial, doubled up to 10 s, 10 attempts, ±25% jitter). They do not fail the job unless the retry budget is exhausted |
| Stale stream writer | `STREAM_FINALIZED`, `STREAM_NOT_FOUND`, `INVALID_STREAM_STATE`, writer closed, the SDK's callback-wait watchdog timeout (a sent append got no response within the SDK's hardcoded 5 minutes; the raw exception carries no status code) | Repaired like transient failures: the destination's stream writer is rebuilt and the batch re-appended within the retry budget |
| Schema mismatch | `SCHEMA_MISMATCH_EXTRA_FIELDS` (rows carry fields the table does not have) | With `schemaUpdateOptions(...)` enabled: the table schema is reconciled and the batch re-appended while the update propagates (see [Schema evolution](#schema-evolution)). Otherwise terminal |
| Missing table | `NOT_FOUND`, and the `PERMISSION_DENIED` the service [masks a missing table behind](#a-missing-table-does-not-say-not_found) | Under `CREATE_IF_NEEDED`: the table is created and the batch re-appended while metadata propagates, within the **recovery** retry budget — never the schema one, whatever the repair was already running on (see [Table auto-creation](#table-auto-creation)). On the exactly-once path the committer's `FlushRows` waits the same window out — but on the `PERMISSION_DENIED` **only**, since it creates nothing itself and a `NOT_FOUND` there names a write stream. That path's **appends** wait for nothing and are terminal here, which is measured rather than missing: 140 trials produced no denied append beside eleven denied flushes. Under `CREATE_NEVER`: terminal |
| Rate-limited creation | The REST creation itself answering HTTP 429, or 403 with reason `rateLimitExceeded` — the per-table metadata-update quota a creation race can exceed | The creation is repeated within the **recovery** budget (see [Losing the creation race costs a retry, not the job](#losing-the-creation-race-costs-a-retry-not-the-job)). HTTP 409 is not in this class: it means the table is already there and counts as success |
| Terminal | `INVALID_ARGUMENT`, the two codes above under `CREATE_NEVER`, `NOT_FOUND` from the exactly-once committer's `FlushRows` under any disposition, a creation failure repeating cannot fix (`bigquery.tables.create` denied, an invalid schema, the unobserved `quotaExceeded` reason), retry-budget exhaustion, failures without a status code (other than the callback-wait timeout above) | Fail the ongoing write or checkpoint immediately |
| Record-specific routing | The resolver explicitly returns `UnroutableRecord` because data in one record cannot name a destination | Routed to the configured failure handler before serialization and before any per-destination state is created. The resolver supplies the payload because no destination schema exists yet |
| Row-level | Rows rejected with per-row error details (`AppendSerializationError`, response row errors), serialization failures, rows over the per-row size limit | Routed row by row to the configured failure handler; surviving rows of the batch are re-appended. A row-detailed error whose own status code is transient is classified transient, not row-level: outage-shaped failures never reach the handler |

A record the serializer *skips* by returning `null` is in none of those classes: it is not a
failure, so it never reaches the handler and is counted by [`recordsSkipped`](#metrics) rather
than `numRecordsSendErrors`.

The record-failure policy is pluggable via `failureHandler(...)`, taking the shared
`FailureHandler<BigQueryFailure>` SPI from `flink-connector-gcp-base`
([#37]({{< param BookRepo >}}/issues/37) standardizes it across the connectors in this
repository):

{{< java-snippet file="BigQueryConnectorErrorHandling.java" tag="bigquery-connector-error-handling" >}}

- `FailureHandler.failJob()` (default) — every explicit routing or row-level failure fails the ongoing write or checkpoint
- `FailureHandler.logAndDrop()` — logs each failed record at WARN and drops it
- `FailureHandler.sendToDeadLetterQueue(...)` — forwards each failed record to a
  `DeadLetterQueue` (experimental), whose implementation the sink drives through a lifecycle:
  `open(context)` once when the writer is created (the context carries the subtask index and
  the writer's metric group), `offer(element)` per failed record — buffering is allowed —
  `flush()` at every checkpoint barrier and at end of input — and at every `flushInterval`
  tick when that option is set — always after the sink's own write path has drained (on
  return everything offered must be durable, throwing fails the checkpoint),
  and `close()` when the writer closes, which must not be relied on for persistence
- Custom handlers implement `FailureHandler<BigQueryFailure>` — or `FailureHandler<FailedElement>`,
  which `failureHandler(...)` accepts as-is (the parameter is contravariant), so one handler
  written against the shared contract serves every connector in this repository. Throwing from
  `handle` fails the ongoing write or checkpoint; returning drops the record. `FailedRow` carries
  the serialized protobuf bytes (the writer is stateless, so the original record object is gone by
  the time server-side row errors arrive), or `null` bytes when serialization itself failed. Under
  the shared `FailedElement` contract it also reports `getConnector()` (`"bigquery"`) and
  `describeDestination()` (the `project.dataset.table` string), so one `DeadLetterQueue`
  implementation can serve every connector in this repository. `UnroutableRecord` instead carries
  the resolver-supplied payload and reason, reports `describeDestination()` as `unresolved`, and has
  no cause

Only an explicit `UnroutableRecord` enters this policy from destination resolution.
Returning `null` or throwing an unexpected exception remains fatal and cannot be hidden by a
drop or dead-letter policy.

Dead-letter output is **at-least-once, for failures that recur on replay**: failures are offered
before the checkpoint covering their originating records completes, so a restart replays those
records and a deterministic failure (malformed data, an oversized row) is offered again —
consume the dead-letter destination idempotently or deduplicate by key. A failure that does
*not* recur on replay is preserved only if a completed checkpoint already flushed it (or the
queue writes through synchronously). Exactly-once dead-letter output is deliberately not
offered: it would require the dead-letter write to join the sink's own commit protocol, which
no external destination can be enrolled in.

### Dead-lettering to a Pub/Sub topic

`PubSubDeadLetterQueue` is this repository's one shipped `DeadLetterQueue` implementation
(experimental, [#211]({{< param BookRepo >}}/issues/211)). It publishes each failed element to a
Pub/Sub topic, and it sees failures through the shared `FailedElement` contract — so **one instance
serves every connector here**, including this one. It lives in the Pub/Sub module, so a BigQuery job
dead-lettering this way adds `flink-connector-gcp-pubsub` as a dependency:

{{< java-snippet file="BigQueryConnectorDeadLettering.java" tag="bigquery-connector-dead-lettering" >}}

`PubSubDeadLetterQueue.builder().serviceAccountKeyFile(path)` selects credentials for the dead-letter
publisher independently of this BigQuery sink's credentials.
Each sink writer reads the file when it opens the queue, so the path must be readable on every
TaskManager that can run the sink.
If the setting is absent, the queue uses application-default credentials.
The Pub/Sub [credential file deployment]({{< relref "docs/connectors/datastream/pubsub" >}}#credential-file-deployment)
note covers Kubernetes Secret mounts, session clusters and rotation.

| Attribute | Value |
|---|---|
| `dlq-connector` | `bigquery`, `bigtable`, `cloudtasks`, `datastore`, `firestore`, `pubsub` or `spanner` |
| `dlq-destination` | the resource the element was bound for, or `unresolved` for an explicit BigQuery routing failure |
| `dlq-error` | the failure description, truncated to Pub/Sub's 1024-byte attribute-value limit and marked with `...` |
| `dlq-timestamp` | when the element was offered, ISO-8601 |
| `dlq-subtask` | the offering sink subtask's index |

The message **data** is the element's payload bytes.
A `FailedRow` whose serialization failed has empty data because no payload was produced;
an `UnroutableRecord` uses exactly the resolver-supplied bytes, which may also be empty.
Use `dlq-destination=unresolved`, not data length, to identify an explicit routing failure.
The failure's cause chain is not in the envelope (it has no bounded string form); enable `DEBUG`
logging on `PubSubDeadLetterQueue` to see untruncated errors in the job logs.

Publishes are batched and awaited in `flush()`, so a rare failure costs no round trip of its own.
`maxInFlightMessages` bounds what one checkpoint interval can accumulate when *every* record
fails — the default is 1000, `0` publishes each element synchronously (the narrowest loss window,
one round trip per element) and `-1` buffers until the flush. The topic must already exist: this
queue never creates one, because a dead-letter destination created on the fly is one nothing is
consuming. `flushTimeout` (60 s by default) bounds each wait a running job makes for those publishes
— at a checkpoint barrier, at this write method's periodic flush, and whenever the in-flight bound
fills — as one deadline covering all of that wait's publishes. It bounds one wait, not what an
interval spends. On expiry the wait throws and the job fails, dropping nothing; the records behind
the unpublished dead letters are replayed from the last completed checkpoint. A Pub/Sub disturbance
longer than the budget therefore fails the job where the SDK's 600 s retry would have absorbed it,
which is the trade the bound buys. `shutdownTimeout` (30 s by default) bounds the queue's
wait for its publisher when it closes; letting go of the connector's gRPC event-loop group afterwards
can add up to 10 s against an emulator, for its channel, and up to 11 s more when the release leaves
the group with no client. All of it adds to the sink's own teardown — so a sink that
dead-letters should budget for the sum against Flink's `task.cancellation.timeout`. Full description on the
[Pub/Sub page]({{< relref "docs/connectors/datastream/pubsub" >}}#dead-lettering-to-a-pubsub-topic).

The queue reports what it published, what it still holds and how long its waits take, on
**this sink's** writer group — documented once, with the queue, under
[Dead-letter metrics]({{< relref "docs/connectors/datastream/pubsub" >}}#dead-letter-metrics). How
many records reached the dead-letter policy in the first place is
[`numRecordsSendErrors`](#metrics) here.

Retries preserve the at-least-once contract: a batch whose append outcome was lost may be
re-appended in full, so duplicates are possible (as with any retry in this write method). Worst
case, a single repair can take about a minute of SDK retries plus a minute of writer re-appends
before surfacing as terminal (with the default schedules). Both schedules are configurable on both
Storage Write API paths — via `DefaultStreamOptions` and via `BufferedStreamOptions`, which
[Tuning](#tuning) states carry the same knobs with the same defaults.

## Metrics

Registered on the sink writer's metric group, one set per subtask. The three write methods report
different sets, because they are three different topologies — but the names they share mean the
same thing in each.

**`STORAGE_API_AT_LEAST_ONCE`** (default stream):

| Metric | Type | Meaning |
|---|---|---|
| `numRecordsSend` | counter (Flink standard) | rows handed to the client library in an append |
| `numBytesSend` | counter (Flink standard) | their serialized row bytes |
| `numRecordsSendErrors` | counter (Flink standard) | explicit routing failures and rows routed to the failure handler |
| `recordsSkipped` | counter | records the serializer skipped by returning `null` — neither sent nor failed, and not broken down per table |
| `inFlightBatches` | gauge | appends the service has not answered |
| `openDestinations` | gauge | destinations holding a live stream writer, after eviction |
| `appendRetries` | counter | appends re-issued while repairing a destination |
| `tablesCreated` | counter | table creations this subtask asked for under `CREATE_IF_NEEDED`; a creation another subtask won counts here too, while eager CDC verification of an existing table does not |
| `schemaReconciliations` | counter | table schema updates applied under `schemaUpdateOptions(...)` |
| `errorClass.CODE.errors` | counter | failed appends by status code, `CODE` being a gRPC status name or `UNCLASSIFIED` |
| `destination.TABLE.recordsSend`, `destination.TABLE.sendErrors` | counter | the same two counts per table, **only** with `perDestinationMetrics(true)` |

**`STORAGE_API_EXACTLY_ONCE`** (buffered stream) reports `numRecordsSend`, `numBytesSend`,
`numRecordsSendErrors`, `recordsSkipped`, `appendRetries`, `schemaReconciliations` and
`errorClass.CODE.errors` with the
same meanings, plus one of its own:

| Metric | Type | Meaning |
|---|---|---|
| `inFlightAppends` | gauge | appends the service has not acknowledged |

It has no `openDestinations`, `tablesCreated` or per-destination counters.
Its aggregate counters and in-flight gauge cover all destinations, while checkpoint state records
the exact active set and `destinationIdleTimeout` bounds it; cardinality-bearing metrics are not
part of this write method's surface.

**`FILE_LOADS`**:

| Metric | Type | Meaning |
|---|---|---|
| `numRecordsSend` | counter (Flink standard) | records written to a staging file |
| `numBytesSend` | counter (Flink standard) | bytes of the staging files finished so far |
| `numRecordsSendErrors` | counter (Flink standard) | explicit routing failures and records routed to the failure handler |
| `recordsSkipped` | counter | records the serializer skipped by returning `null` — neither sent nor failed, and not broken down per table |
| `openDestinations` | gauge | destination files currently open; bounded per writer subtask by `maxOpenDestinations` |
| `pendingFiles` | gauge | finished and open staging files retained for the next commit; bounded per writer subtask by `maxPendingFiles` |
| `filesStaged` | counter | staging files finished (rolled at `maxStagingFileBytes`, and at every commit) |
| `destinationActivations` | counter | transitions from an inactive destination to an open staging file, including reopen after eviction or checkpoint |
| `capacityEvictions` | counter | least-recently-used files finished to enforce `maxOpenDestinations` |
| `idleEvictions` | counter | files finished after `destinationIdleTimeout` without a record |
| `destination.TABLE.recordsSend`, `destination.TABLE.sendErrors` | counter | the same two counts per table, **only** with `perDestinationMetrics(true)` |

There is deliberately **no `errorClass` on the FILE_LOADS writer**: it makes no per-record request,
so a record either reaches the staging file, is skipped by the serializer, or is rejected by the
serializer or the Avro conversion, and neither failure carries a service status. Its `numBytesSend` is also the only one that is not
payload volume — it is what was staged, Avro-encoded and compressed, which is the number that
predicts what the load job reads. Because a file's encoded size is only known when it is closed,
that counter advances in file-sized steps and lags `numRecordsSend` by the currently open files.

**`numRecordsSend` counts records, not append attempts.** A batch re-appended while repairing a
destination — a missing table, a schema update, a transient failure past the SDK's own retries — is
counted once, when the client first accepted it, so a job working through an incident does not
report itself as a busier one. Every connector in this repository counts the same way, which is what
makes the number comparable across them. The consequence: `numBytesSend` on the two Storage Write
API paths is payload volume, not wire volume.

**`errorClass` counts every failed append**, first attempts and re-appends alike — the deliberate
asymmetry with `numRecordsSend`. It is a failure classification, not retry volume: first and
terminal failures count, and a repair for a missing table, schema mismatch or surviving rows can
re-append under a non-transient status. `appendRetries` is the exact number of connector-issued
re-appends, without a status breakdown. Two exclusions on the buffered-stream path: an
`OFFSET_ALREADY_EXISTS` outside a replay is a *success* (the original append landed), and the
appends stranded behind a rejected offset are not counted either — they fail because of that
rejection, which is itself counted, and counting them would multiply one incident by the depth of
the pipeline. A terminal failure that fails the job is counted once, under its own status, before
the exception is thrown.

**`numRecordsSendErrors` is the counter to watch when the handler is not `failJob()`.** It counts
exactly what reached `failureHandler(...)`: an explicit record-specific routing failure, a record
the serializer rejected, a row over the per-row limit, a row the service rejected by index, and —
on FILE_LOADS — a row the Avro conversion could not encode. Routing failures have no table, so
they increment only this global counter and never create per-destination counters. A serializer
bug that makes *every* row invalid is dropped one at a time under a
dropping policy, and this counter is what shows it while the job stays green.

**`perDestinationMetrics` is off by default, and should stay off with a per-record
`destinationResolver`.** Flink cannot unregister a metric, so every table the job has ever written
to keeps its counters for the lifetime of the task — which is exactly the growth
`destinationIdleTimeout` evicts the writer's own state to avoid. For the same reason the counters
survive eviction: a table seen again resumes its own totals rather than restarting at zero. The
switch is on [`DefaultStreamOptions`]({{< relref "docs/reference/bigquery" >}}#defaultstreamoptions)
and [`FileLoadsOptions`]({{< relref "docs/reference/bigquery" >}}#fileloadsoptions).

**The gauges drop to zero when the writer closes**, on the failure path too: a reporter can still
sample them between the writer's teardown and its metric group's, and a writer that will never wait
for an append again must not go on reporting one as in flight.

`currentSendTime` is deliberately **not** set: an append may be re-issued across several backoffs, a
table creation and a schema update, so the interval this writer could measure would describe its own
repair budget rather than the service's response time. A missing number beats a wrong one.

### Storage Write client health-check warnings

The Storage Write API client behind `STORAGE_API_AT_LEAST_ONCE` and `STORAGE_API_EXACTLY_ONCE`
checks each of its connections in 15-second windows.
When a window crosses one of the thresholds below, the client logs a one-line JSON summary of
that window at `WARNING`.
The thresholds are fixed inside the client, and no public setting changes them.

| The window | Threshold |
|---|---|
| opened a connection | 1 |
| saw a connection close | 1 |
| waited for the response to a sent append | 5 s or more |
| saw an append's latency | 5 s or more |
| held appends queued or in flight | 100 or more at once |
| held bytes not yet acknowledged | 50 MiB or more at once |
| had peak retries against its peak of queued appends | 25 % or more |
| received error responses | 10 % or more of its responses |

**A healthy job logs one of these whenever it opens a connection.**
The connection-opened threshold is 1, so the window in which a connection opens crosses it,
whether the connection is a pooled one on the default stream or a buffered stream's own.
A connection opens with the first append it has to send, so a job opens them as it starts
writing, and can open more later, as the client's connection pool grows under load or the
connector rebuilds a stream writer for a schema change or a repaired append.
A connection the client closes before its first check logs no summary.
Measured on 2026-12-11 from a workstation against BigQuery in `us-central1`, one run per write
method of a ten-minute streaming job at parallelism 2, writing 20 rows a second with a checkpoint
every 10 seconds, logged one warning per connection, in that connection's first window, and none
in the windows after it.
Those first windows reported a largest latency under half a second.
A warning from a connection's first window is therefore routine when its other fields stay
below the thresholds; the same window can also carry a slow or failed first append.

Three more behaviours were read from the client's source rather than measured:

- **Inactivity**: the service closes a connection that stays idle, and the client counts the close
  and, at the next append, the reconnect. That logs one warning, or two when the two fall in
  different windows.
- **Rejected appends**: every response that carries an error status counts, so appends the
  service rejects cross the error threshold once they reach a tenth of the connection's responses
  in the window.
- **Closing**: a connection the client closes at the connector's request, as when the task stops,
  logs nothing for the close, because the checks run in the connection's send loop, which ends
  before the close is counted.

The client logs through `java.util.logging`, under the logger
`com.google.cloud.bigquery.storage.v1.StreamWriter`.
In the `flink-sql-connector-gcp-bigquery` uber-jar the client's classes are relocated, and the
logger is `io.github.flink.gcp.connector.bigquery.shaded.com.google.cloud.bigquery.storage.v1.StreamWriter`.
A Flink distribution logs through Log4j 2 and installs no bridge from `java.util.logging`, so these
records go to the TaskManager's standard error, which a standalone TaskManager writes to its
`.out` file, and not to its log.
To route them into the TaskManager log, install a `java.util.logging` bridge: Log4j's `log4j-jul`,
in the version of the distribution's other Log4j jars, goes into `lib/`, and
`-Djava.util.logging.manager=org.apache.logging.log4j.jul.LogManager` into
`env.java.opts.taskmanager`, because the bridge has to be in place before the JVM's first logging
call.
Without a bridge the logger's level is a `java.util.logging` setting, made in the file that
`-Djava.util.logging.config.file` names, and a Log4j configuration does not reach it.
Raising that level above `WARNING` silences the summaries, and with them the other warnings the
client's stream writer and its connections log under the same name.

The summary's values are the client's own counters for its window, sampled where the client
chooses to sample them.
They show which threshold a window crossed and roughly by how much, not exact counts of appends
or bytes:

| Field | What it reports |
|---|---|
| `streamName` | the write stream, or `MULTIPLEXING` for a pooled default-stream connection |
| `writerId` | the client's connection worker, which keeps its identifier across reconnects |
| `windowStartTime` / `windowDuration` | when the window began, and its nominal length (`PT15S`) |
| `isConnected` | whether the connection was up when the window closed |
| `connectionAttemptCount` / `connectionClosedCount` | connections opened and closed |
| `msecMaxLatency` / `msecAvgLatency` / `msecLongestResponseWaitTime` | response latency, and the time spent waiting for a response, in milliseconds |
| `requestsSentCount` / `responseCount` / `sendBps` / `receiveBps` | traffic: appends and responses, and bytes a second over the nominal length |
| `responseCodes` | responses by gRPC status code number; `0` is `OK` |
| `queuedRequestCountMax` / `queuedRetryCountMax` / `inflightBytesMax` | the backlog: appends queued or in flight, the retries among them, and bytes not yet acknowledged |

None of these values becomes a Flink metric.
The writer's own metrics above are what to alert on: `inFlightBatches` and `appendRetries` for
`STORAGE_API_AT_LEAST_ONCE`, `inFlightAppends` and `appendRetries` for `STORAGE_API_EXACTLY_ONCE`.
A summary adds the client's view of one connection in a window that went wrong.

### Committer metrics

The two write methods with a commit phase — `STORAGE_API_EXACTLY_ONCE` and `FILE_LOADS` — get
Flink's own committer metrics for free, on the committer's metric group: `totalCommittables`,
`successfulCommittables`, `alreadyCommittedCommittables`, `failedCommittables`,
`retriedCommittables` and the `pendingCommittables` gauge. The connector registers none of them, and
documents them here because they are what to read for commit health.

**Two of them are always zero, and that is a property of the design rather than of your job.**
Nothing here signals Flink's `CommitRequest` retry hooks: a commit that has to be retried is
retried *inside* `commit()` — including the wait for a just-created table's metadata, above — and a
re-commit of an offset BigQuery has already flushed is treated as success there too. So
`retriedCommittables` and `alreadyCommittedCommittables` never move, and both of those situations
show up as commit duration and as `pendingCommittables` instead. Read the committer's log for the
retry itself; it names the stream, the attempt and the backoff.

`FILE_LOADS` adds aggregate commit metrics of its own:

| Metric | Type | Meaning |
|---|---|---|
| `loadJobsSubmitted` | counter | BigQuery load-job submissions this committer attempted, including one that found its job already existing and re-attached to it, as after a restore |
| `queuedCommitDestinations` | gauge | destination actions in the current commit phase that have not started; zero between commit attempts |
| `activeCommitDestinations` | gauge | destination actions executing in the current commit attempt; bounded by `maxConcurrentDestinations` and cleared when the coordinator returns. Updates from workers belonging to an ended attempt are ignored |
| `currentCommitDurationMillis` | gauge | elapsed milliseconds of the current non-empty commit attempt; zero while idle |
| `lastCommitDurationMillis` | gauge | elapsed milliseconds of the most recently completed or failed non-empty commit attempt |
| `stagingFilesDeleted` | counter | staged files a commit's deletion removed; a file that was already gone is not counted |
| `stagingFilesNotDeleted` | counter | staged files whose deletion was refused, kept failing until the [deletion budget](#staging-retries) was spent, went unconfirmed, or was abandoned when the committer closed or was interrupted. They are left to the staging bucket's lifecycle rule; a file whose deletion went unconfirmed, as when a batch request's response was cut short, may already be gone |
| `pendingStagingFileDeletions` | gauge | staged files handed to deletion whose outcome is not known yet; nonzero between commits only with `backgroundStagingDeleteEnabled`, or after a commit's wait for its deletion was interrupted |

It is what turns "this checkpoint took a while" into "this checkpoint issued *N* load jobs", against
the daily load-job and destination-table modification limits that shape `minCheckpointInterval`
(see [File loads](#file-loads)). Only load jobs are counted: the overflow path's copy jobs and
`WRITE_TRUNCATE_DATA` terminal queries do not appear in this metric. The FILE_LOADS committer runs
on **one subtask** (its pre-commit
topology ends in `global()`), so this counter is the whole job's load-job rate rather than one
subtask's share. The four gauges are aggregate too: none carries a destination label, so dynamic
routing cannot grow metric cardinality.

### Source metrics

Registered on the reader's metric group, one set per subtask, plus six on the enumerator's — which
is one set for the job, since there is one enumerator at a time.
The enumerator's counters count for as long as the JobManager leads the job: an enumerator that a
failover or a restart builds adds to the counters the first one registered, and the
`unassignedSplits` gauge reads the enumerator now running. A JobManager failover, or a JobManager
that loses and regains leadership, starts the counters again from zero.

| Metric | Type | Meaning |
|---|---|---|
| `numRecordsIn` | counter (Flink standard) | records handed downstream. With a zero-to-many deserializer this may be less than, equal to, or greater than `rowsRead` |
| `rowsRead` | counter | rows decoded from the response blocks this subtask received |
| `bytesRead` | counter | their serialized bytes as they arrived on the wire. Not the billed quantity — BigQuery charges for bytes *scanned from storage*, which a client cannot see — but it is what says whether a job is moving what you expected |
| `recordsSkipped` | counter | input rows whose deserializer call returned successfully without emitting output — neither emitted nor failed |
| `readRetries` | counter | attempts at a read stream the client library started again after the previous one failed with any of the statuses it retries. Rising while the job still progresses is a stream that keeps dropping and resuming — see [Read failures and retries](#read-failures-and-retries) |
| `splitsAssigned` | counter | read streams handed to a reader, on the enumerator |
| `splitsReturned` | counter | read streams a failed reader gave back, on the enumerator |
| `readSessionsCreated` | counter | read sessions created, on the enumerator |
| `queryJobsSubmitted` | counter | query jobs this source's planning created and read, on the enumerator, including one whose submission response was lost and that the client library's retry found. Registered by every source, so, once the source has planned, a `0` beside a `0` of `queryJobsReattached` says this one named a table rather than that nothing registered it |
| `queryJobsReattached` | counter | re-plans that reused a previous attempt's query job under [`reuseQueryResultWithin`]({{< relref "docs/reference/bigquery" >}}) instead of running the query itself, including one another attempt submitted between this one's look-up and its submission — each is a query that did not run again |
| `unassignedSplits` | gauge (Flink standard) | read streams not currently held by a reader |

**`readSessionsCreated` is the one to alert on.** It rises by one each time an enumerator's
planning call completes, and not for an enumerator that restored a session. A checkpoint that starts
after a rise records the session unless the job restarts first, so once such a checkpoint has
completed with no restart in between, a further rise means the restore guard failed and the job is
reading a second snapshot of the table; in a run started from a savepoint or a checkpoint that
recorded the session, any rise does. A rise in `queryJobsSubmitted` at that point is the same failure
seen from the other side, and on a [query source](#reading-a-query-or-a-view) it also means the query
has run again, which on-demand pricing bills unless BigQuery answered it from its cache. Read `queryJobsSubmitted` only beside a `readSessionsCreated` rise: it counts
a query when its result returns, inside the planning call and before the read session is created, so
a planning call cut short by a restart may count in `queryJobsSubmitted` alone, or, while its query
was still running, in neither, even where BigQuery had already accepted, and bills, that query.
Inside a `HybridSource`, each BigQuery sub-source adds its own rise.

Counters rather than an assigned-splits gauge, on the enumerator: a gauge would need a ledger of
which subtask holds what, and not keeping one is the whole design of that enumerator (see
[Assignment and stream count](#assignment-and-stream-count)). The unassigned side is Flink's own
gauge, which reads the queue directly and so cannot disagree with it.

`pendingRecords` is deliberately **not** set. The Storage Read API estimates a row count for a whole
session and reports nothing per stream, so a per-subtask "records behind" figure would be a guess,
and a wrong lag number is worse than none.

## Tuning

Each write method exposes its tuning knobs on its own options class, and every knob with its
default is in the [configuration reference]({{< relref "docs/reference/bigquery" >}}). This section
is why they are what they are, taking them in turn, starting with `STORAGE_API_AT_LEAST_ONCE` on
`DefaultStreamOptions` — optional on the builder, so an unconfigured sink runs on those defaults:

{{< java-snippet file="BigQueryConnectorTuning.java" tag="bigquery-connector-tuning" >}}

The knobs configure three distinct layers.

**Connector batching and recovery budget** (`maxAppendRequestBytes` and `recovery*`) — the
writer's own batching cap and the bounded re-append schedule that sits above the SDK's retries.
`BufferedStreamOptions` exposes the same knobs, with the same defaults, for the exactly-once path.

Every backoff derived from one of the connector's own retry schedules is jittered by ±25%, which
is not configurable: the jitter is mean-preserving (a factor in `[0.75, 1.25]`, so the expected
delay is the configured one) and all it has to do is stop parallel subtasks from retrying against
the same table in lockstep. Two other waits are shaped differently on purpose — the SDK's
in-stream retries below, which the SDK spreads uniformly over `[0, delay)` so that those knobs
are upper bounds rather than means, and the Storage Write API writers' sleep before re-reading a
lost etag race, uniform over 0–500 ms to spread subtasks across BigQuery's per-table metadata-update quota (see
[Schema evolution](#schema-evolution)).

The 512 KiB default favors bounded memory and per-record latency; throughput-oriented jobs have
headroom to raise `maxAppendRequestBytes` to a few megabytes — the Storage Write API caps a
request at 10 MB — amortizing per-request overhead over larger batches at the cost of more
buffered bytes per destination and coarser retry units (a failed request re-appends more rows).

The schedule pacing schema-update propagation waits (flat 30 s, 30 attempts) is deliberately not
configurable: it tracks how long BigQuery metadata takes to propagate — a service property — not
a workload property.

**SDK in-stream retries** (`retry*`, spelled the SDK's way; `BufferedStreamOptions` exposes the
same five knobs with the same defaults) — the schedule the SDK applies to retriable append failures
before they ever reach the writer. Failures that exhaust it surface to the connector's recovery
budget above, so the two schedules compose rather than compete.

**Connection pool (multiplexing)** — the default stream multiplexes appends over a shared
connection pool ([official guidance](https://cloud.google.com/bigquery/docs/write-api-best-practices)
recommends multiplexing beyond ~20 concurrent connections). The pool scales by load: a
connection counts as busy above **20 % of its in-flight limits** (or 3 s without a response),
and a busy pool adds connections up to the ceiling.

`maxInflightRequests` deliberately deviates from the SDK's own default of 1000, following the
[official multiplexing guidance](https://cloud.google.com/bigquery/docs/write-api-streaming#use_multiplexing)
("for automatic scaling up to be more effective, you should consider lowering the
`maxInflightRequests` limit", with 100 in the sample): at 1000, a connection only counts as busy
above 200 queued requests, so load-based scale-up rarely triggers and throughput plateaus on the
starting connections. Set it back to 1000 to restore the SDK's behavior.

Caveats — the pool is JVM-global:

- The pool is **static per (location, credentials, endpoint)** and adopts the settings of whichever stream
  writer is built first in the JVM: the in-flight limits, SDK retry schedule and
  `maxRetryDuration` of later writers are silently ignored by the SDK. All writers of one
  sink carry the same options, so a job is self-consistent — but on a session cluster, or with
  another Storage Write API client in the same JVM, whichever builds first wins.
- `minConnectionsPerRegion`/`maxConnectionsPerRegion` are applied once per JVM
  (`ConnectionWorkerPool.setOptions` is process-wide), before this connector builds its first
  writer. A second sink configuring different pool bounds in the same JVM is ignored with a
  warning. The floor is latched when a pool is constructed; the ceiling is read live.

**Writer housekeeping** — `destinationIdleTimeout` on both Storage Write API option classes, and
`flushInterval` on `DefaultStreamOptions`, are per-subtask behavior of the writer itself.
`orderingMode` is too, and its cost is described under [Commit order](#commit-order).

Cold-destination eviction is memory hygiene for long-lived jobs with dynamic destinations (for
example date-suffixed daily tables), whose per-destination state otherwise grows without bound.
The sweep runs at the end of each successful flush — the point where nothing is pending or in
flight, so closing a stream writer cannot cancel a live append.
On the default-stream path, an evicted destination that receives a record again rebuilds its writer
transparently.
On the buffered exactly-once path, eviction additionally requires that the destination's stream
name and offset still match its latest checkpoint snapshot, then drops that destination from the
next snapshot and creates a new remote stream if records return; it never finalizes the old stream.
To avoid eviction, set a very large duration — up to about 292 years
(`Duration.ofNanos(Long.MAX_VALUE)`), which is as long as the writer's nanosecond clock can express
and therefore the largest value either builder accepts.

`flushInterval` bounds the loss window of streaming jobs running *without* checkpointing, where
Flink only flushes at end of input: every interval, the writer appends all pending batches and
awaits every in-flight append, exactly as the checkpoint flush does (idle eviction runs from it
too). It is a mitigation only — the documented at-least-once guarantee still requires
checkpointing, because only a checkpoint coordinates the sink's flush with the source's
position. With checkpointing enabled the option is redundant; a flush of nothing is cheap, but
each flush blocks the task thread until in-flight appends are acknowledged.

**FILE_LOADS committer schedules** — `FileLoadsOptions` exposes two schedules the committer backs
off on, `loadJobPoll*` and `schemaReconcile*`. Neither affects the Storage Write API paths.

Completion polling covers every temp-table overflow copy level as well as the loads
themselves. It has **no attempt cap to configure**, deliberately: batch load jobs may
legitimately run for hours, and bounding the polling would fail a load that was progressing
normally — overall timeouts are the Flink job's to enforce.

The longer `loadJobPollInitialBackoff` is, the later a commit may notice that a short job it waits
for has finished.
Lowering it can shorten such a commit at the cost of more `jobs.get` calls against your own quota.

`loadJobPollMaxBackoff` decides how late a long job is noticed.
The backoff doubles from `loadJobPollInitialBackoff` until it reaches the cap, so the longer the
cap, the later a commit may notice that a long job it waits for has finished.
A commit waits for its loads, copies, and terminal query one after another, so that delay can recur
at each of those waits: a commit that splits a destination with `maxLoadJobBytes` can pay it after
the partition loads and again after the copy.
The cap defaults to 5 s, raised to `loadJobPollInitialBackoff` when that is longer.
Lowering it can shorten such a commit at the cost of more `jobs.get` calls; raise it if those calls
matter more than commit time.
A wait looks an unfinished job up once before its first backoff, so a job that finished while an
earlier one was awaited is noticed without one.

Only a *lost* etag race consumes a schema-reconcile attempt, and those races do not come from
this job's destination parallelism — FILE_LOADS creates one task per distinct destination, never
two tasks for the same table. They come from
anything else touching the same table at the same time: a second Flink job, a Storage Write API
sink writing the same destination, or external tooling. Raise the budget when that describes your
deployment (BigQuery allows about five metadata updates per table per ten seconds); exhausting it
fails the commit. This is a different wait from the default-stream writer's 0–500 ms etag spread
described under [Tuning](#tuning) above, which is not configurable.

### Staging retries

The five `stagingRetry*` settings of `FileLoadsOptions` are the retry settings of the sink's Cloud
Storage client, and they govern the calls it retries itself: opening, writing and finalizing a
staged file's upload.
Their defaults are the client library's own (1 s first delay, multiplied by 2.0 up to 32 s, at
most 6 attempts and 50 s for one call), pinned in the connector so a library update does not change
them.
The client adds a random jitter to each delay, and it checks the time budget between attempts, so a
request already sent when the budget runs out is still answered, within the client's HTTP
timeouts.
An upload call still failing when they are spent fails the task, as one failing at its first
attempt did before, and the job's restart strategy decides what follows.
Raising `stagingRetryMaxAttempts` and `stagingRetryTotalTimeout` rides out a longer outage, at the
cost of a longer wait before a failure is reported, while an upload on the task thread holds back
the records behind it.
`stagingRetryTotalTimeout` set to zero sets no time limit, so only the attempts end the retries, and
`stagingRetryMaxAttempts` set to 1 turns the retries off.
`stagingRetryInitialDelay` set to zero removes every delay, not only the first, because each later
delay grows from the one before it.

The client does not retry a deletion that fails transiently, because it does not retry the
requests inside a batch and treats a deletion without a generation as unsafe to repeat; it resends
one only after refreshing its credentials.
The committer therefore sends a deletion that failed transiently again, on a budget of its own, the
three `stagingDelete*` settings.
Each attempt is one pass over the files of a delete batch, up to 100, that are still failing: one
batch request or, with a [staging endpoint](#regional-and-private-endpoints), one request per file.
Between passes the committer backs off from `stagingDeleteInitialBackoff`, doubling up to
`stagingDeleteMaxBackoff`, with ±25% jitter, and `stagingDeleteMaxAttempts` bounds the passes, the
first included, so 1 turns the deletion retries off.
With the defaults (1 s, 32 s and 6 attempts) a batch whose files keep failing waits about 31 s in
all, on average, plus the time its requests take, before they are left to the bucket's lifecycle
rule.
Repeating a deletion is safe here because a staged file is uploaded once, only if no object of its
name exists, and never rewritten; a repeat that finds the file gone counts it as not found.

The deletion budget is apart from the client's because the two failures cost different things.
A deletion still failing is only left to the lifecycle rule, but a synchronous deletion holds the
commit back while it retries, so this budget bounds how long a Cloud Storage outage can delay a
commit.
Lower `stagingDeleteMaxAttempts` or `stagingDeleteMaxBackoff` to keep commits short during an
outage, or raise them to leave fewer files to the lifecycle rule.
With `backgroundStagingDeleteEnabled` the retries run off the commit's path, but the next commit
still waits for them after its own jobs have finished.

## Testing

The module is tested at three levels; `./mvnw verify` runs the first two and needs no GCP
credentials.

**Unit tests** cover the builder/facade dispatch, serializers, schema converters, error
classification and the writer/committer state machines against in-memory fakes. The Avro
serializer additionally carries a round-trip test (`AvroSchemaRoundTripTest`) that pins
`AvroToTableSchemaConverter` against the `TableSchemaToAvroConverter` FILE_LOADS stages files with.
Without it the two could drift apart and corrupt staged files with nothing going red. The protobuf
mode mapping is pinned against real `.proto` fixtures compiled at build time — every proto3
presence shape and the proto2 `required`/`optional` pair, both by default and under
`deriveRequiredColumns()` — and `ProtoRowConverterTest` pins the value side of the same
question: an unselected `oneof` branch is left unset, while a presence-less field is written as its
type default. FILE_LOADS' deterministic job ids are pinned at the level below the committer too
(`BigQueryLoadJobRunnerTest`): which id a restarted attempt probes, which existing job it attaches
to instead of submitting, and what a load that fails while being polled reports.

**Emulator integration tests** run [goccy/bigquery-emulator](https://github.com/goccy/bigquery-emulator)
in a testcontainer and exercise the Storage Write API gRPC endpoint plus the REST
table-metadata path end to end: plain at-least-once appends across checkpoint-style flushes
through the `BigQuerySink` facade (`BigQueryDefaultStreamWriterITCase`), dynamic multi-table
destinations (`BigQueryDynamicDestinationsITCase`), table auto-creation with create dispositions
(`BigQueryTableAutoCreationITCase` — note the emulator answers `NOT_FOUND` for a missing table where
the real service answers a masked `PERMISSION_DENIED`, so this class cannot see whether auto-creation
would fire at all; the gated `BigQueryTableCreationFidelityITCase` below is what measures that),
default-stream schema evolution (`BigQuerySchemaEvolutionITCase`), Avro records written through the facade into a table created
from the serializer's own derived schema (`BigQueryAvroRecordSerializationSchemaITCase` — run under
`deriveRequiredColumns()` and asserting the created table's modes, so the option is verified rather
than merely exercised: `REQUIRED`/`NULLABLE`
scalars, `TIMESTAMP`, `DATE`, `BYTES`, an enum, a `REPEATED` field, a nested `STRUCT`, a map as
`REPEATED STRUCT<key, value>` and both marked column types, `JSON` and `GEOGRAPHY`; `TIME`,
`DATETIME` and `NUMERIC` are excluded
because the emulator implements neither the packed civil-time encoding nor the decimal byte
encoding and reads those columns back as unrelated values whatever is written), the same for JSON
documents including the `ignoreUnknownFields` option (`BigQueryJsonDocumentSerializationSchemaITCase`),
protobuf messages under `deriveRequiredColumns()` (`BigQueryProtoPresenceITCase` — the table is
created with the derived `REQUIRED` columns and the values read back as presence says they should:
presence-less columns carry `""`/`0`, `optional` and the unselected `oneof` branch come back NULL;
the query works around two emulator deviations around an *empty* repeated column, where
`ARRAY_TO_STRING` panics the emulator and `ARRAY_LENGTH` returns NULL instead of 0), and a
buffered-stream smoke test of the production
exactly-once client wiring and two dynamic destinations (`BigQueryBufferedStreamSmokeITCase` —
single flush per stream only: the
emulator keeps no flush cursor, every `FlushRows` re-inserts all rows up to the offset, and
buffered appends neither honor the request offset nor raise `OFFSET_ALREADY_EXISTS`
([goccy/bigquery-emulator#505](https://github.com/goccy/bigquery-emulator/issues/505)), so the
exactly-once semantics are verified against real BigQuery instead). The tests connect through the
production `StreamWriterRowAppenderFactory`, pointed at the emulator by the builder's emulator
endpoints ([#308]({{< param BookRepo >}}/issues/308) — the test-only `EmulatorAppenderFactory`
that predated them was deleted with that change, so the emulator ITs measure production code).
That emulator branch papers over two goccy deviations: the default-stream name form
([goccy/bigquery-emulator#342](https://github.com/goccy/bigquery-emulator/issues/342), fixed
upstream but unreleased) and `UNKNOWN` instead of `NOT_FOUND` for a missing table
([goccy/bigquery-emulator#504](https://github.com/goccy/bigquery-emulator/issues/504), which the
former's fix does not cover — `BigQueryEmulatorMissingTableDeviationITCase` pins that deviation).
One further deviation: on a connection opened after an earlier connection to
the emulator has closed, only the first `AppendRows` request is durably applied — a follow-up
request carries no stream name, and 0.8.1 resolves the empty name to an arbitrary registered
stream, so follow-ups are acknowledged but never become queryable. Fixed upstream by the same
unreleased change as the name forms
([goccy/bigquery-emulator#491](https://github.com/goccy/bigquery-emulator/pull/491), which binds
follow-ups to the connection's first-named stream). The multi-flush scenario therefore runs in
its own test class, whose connection is guaranteed to be its container's first — the
testcontainers lifecycle keeps one fresh container per `*ITCase` class, even with the classes
sharing forked JVMs ([#243]({{< param BookRepo >}}/issues/243)). Real BigQuery applies every
acknowledged default-stream append.

**Real-GCP tests** cover what the emulator cannot faithfully reproduce, and stay out of
credential-less CI:

- the SDK connection pool under real flow control: MiniCluster streaming jobs running the
  production `StreamWriterRowAppenderFactory` — multiplexed fan-out to eight tables over one
  connection pool, and an induced mid-run restart with dynamic destinations showing the
  at-least-once contract, no gaps with duplicates permitted
  (`BigQueryDefaultStreamAtLeastOnceITCase`). Quota and retry behavior is covered implicitly by
  that production path; `RESOURCE_EXHAUSTED` is deliberately not synthesized, because reliably
  tripping a quota means sustained abusive load against the shared free-tier project, and the
  connector's handling of quota responses stays pinned by unit tests against fakes
- default-stream schema evolution against the real service is a **manual probe**
  (`BigQueryDefaultStreamSchemaEvolutionITCase`), deliberately outside the weekly suite: the
  connector widens the table itself and the evolved column's values are queried back — the half
  the emulator cannot show, since it applies `tables.update` to table metadata only. Propagation
  typically completes in well under a minute, but one measured run took ~2 hours end to end (the
  Storage Write API kept rejecting, then hanging, appends carrying the new column for ~1 h 56 m
  after the instant REST update) — a tail that would consume the whole weekly runner budget if
  the probe joined the suite. The probe is gated on `BQ_IT_SCHEMA_EVOLUTION` and instrumented to
  capture the next tail occurrence end to end (SDK-level connection logs, both schema views
  polled over time, a non-pooled canary writer); the hang's record and open hypotheses are in
  [#174]({{< param BookRepo >}}/issues/174), closed as wait-and-see — a captured reproduction
  gets a new issue referencing it
- the conditional schema update itself, in the weekly suite
  (`BigQueryTableAdminSchemaUpdateRealGcpITCase`): two writers read one table and add different
  columns, the stale one loses on its `If-Match` precondition with HTTP 412 and converges from a
  fresh read; and an update whose read predates a change to the table's description and labels
  leaves both as the other party set them. The emulator returns no table etag, so it never sees the
  precondition and cannot reproduce either race
- buffered-stream schema evolution has two real-service tests: the normal gated
  `BigQueryBufferedStreamSchemaEvolutionITCase` pre-creates the widened table, changes descriptors
  mid-writer and verifies both values while retaining the stream name and offsets; the connector-
  driven propagation variant is the manual `BigQueryBufferedStreamSchemaPropagationITCase`, gated
  separately on `BQ_IT_BUFFERED_SCHEMA_EVOLUTION` so the service-controlled tail cannot consume the
  weekly suite's budget
- **table creation itself** (`BigQueryTableCreationFidelityITCase`): does BigQuery *accept* the
  create request the connector builds? The emulator stores partitioning and clustering verbatim and
  validates nothing, so it answers a different question — and until this class existed, nothing
  did: every other partitioning assertion in the tree is against a locally built `TableInfo` or a
  recording fake. Both of its cases `INSERT INTO` a table that does not exist yet, so
  auto-creation has to fire for them to pass at all, which is what makes them the check on the
  masked-`PERMISSION_DENIED` recovery above. Driven through SQL because that is where the options
  are configured; the `TableAdmin` path underneath is the one the DataStream API takes, so the
  answer covers `tableCreateOptions(...)` too
- **what a missing table answers on the exactly-once path**
  (`BigQueryBufferedStreamMissingTableITCase`): `CreateWriteStream` driven straight at a table that
  is not there, because a job's own recovery swallows the very response being measured — a job can
  only show you that auto-creation worked, never what the service said. Its last case is that job,
  writing into a table it has to create first. This is where the `TABLES_UPDATE_DATA` wording above
  and the committer's propagation-window allowance were measured; the emulator cannot stand in,
  since it answers `UNKNOWN` to `CreateWriteStream`
- **which of that path's RPCs the propagation window reaches** (same class): the append case
  creates a table, opens a stream on it, appends and flushes without pausing, twenty times per
  run. A denial at the stream or the flush is recorded and expected; a denied **append** fails the
  run, because the connector's transient-only handling of appends rests on that not happening. The
  flush in each trial is what keeps a quiet run interpretable: no denied append beside no denied
  flush would mean only that nothing propagated slowly, so all three counts are logged together
- serializer column-type fidelity (`BigQuerySerializerFidelityITCase`): the encodings an
  emulator divergence would silently corrupt — `NUMERIC`/`BIGNUMERIC` (decimal byte encoding)
  and `TIME`/`DATETIME` (packed civil-time encoding), which the emulator reads back as unrelated
  values and the emulator ITs therefore exclude, plus `TIMESTAMP` microsecond precision, `BYTES`,
  `JSON` including the `REPEATED JSON` the emulator rejects outright, and `GEOGRAPHY` — written
  per serializer (the full protobuf well-known-type fixture, an Avro schema, JSON documents) and
  read back with typed accessors
- load jobs: goccy/bigquery-emulator supports neither `gs://` load jobs nor a Cloud Storage
  endpoint, so the whole `FILE_LOADS` path runs against real services
  (`BigQueryFileLoadsITCase` and `BigQueryFileLoadsStreamingITCase`, env-gated as described
  [above](#file-loads)). `BigQueryFileLoadsTempTableLayoutRealGcpITCase` forces the
  temporary-table path into partitioned and clustered destinations under every write
  disposition, and replays four retries: after an upgrade, within one incarnation of the
  temporary tables, after one of them expired, and after the final copy succeeded. For an
  unpartitioned destination it retries a commit whose temporary tables all expired and one that
  already succeeded, under `WRITE_APPEND` and `WRITE_TRUNCATE_DATA`, one after a partial expiry
  and a schema change, and one whose aggregate copy succeeded after its leaves and staged files
  were deleted; it also drops a destination just before its direct load and retries that
  commit. `BigQueryFileLoadsITCase` also carries the staging-format fidelity
  suite — every column type this write method supports, loaded and read back with typed
  accessors, which is the only way a staged encoding the service refuses can be caught
  ([#282]({{< param BookRepo >}}/issues/282))
- buffered-stream exactly-once semantics: idempotent re-flush, the restore probe, and the
  [issue #30]({{< param BookRepo >}}/issues/30) acceptance criterion — a MiniCluster streaming job
  with an induced mid-run restart showing no duplicates and no gaps — plus the same restart across
  two dynamic destinations, a clean streaming run and batch execution
  (`BigQueryBufferedStreamExactlyOnceITCase`, gated on `BQ_IT_PROJECT`/`BQ_IT_DATASET` only;
  no bucket needed)
- Iceberg managed tables: each write method that works writes into a table created beforehand and
  the source reads it back, change data capture applies upserts and deletes by sequence number,
  and a truncating load fails with the service's message (`BigQueryIcebergManagedTableRealGcpITCase`, also gated on `BQ_IT_ICEBERG_CONNECTION`
  and `BQ_IT_ICEBERG_BUCKET`, which name the connection as `project.location.connection` and the
  bucket that holds the tables' files)
- customer-managed encryption keys: a `FILE_LOADS` commit under every write disposition keeps an
  existing destination's key and encrypts its temporary tables with it, a created destination and
  its temporary tables take the configured key, a truncating load keeps the destination's key, a
  table the Storage Write API sink creates takes the configured key, and a query result in the
  anonymous dataset takes `queryResultKmsKeyName(...)` (`BigQueryFileLoadsEncryptionRealGcpITCase`
  and `BigQueryEncryptionRealGcpITCase`, also gated on `BQ_IT_KMS_KEY`, the key's resource name)

These gated ITCases run weekly in the E2E workflow via Workload Identity Federation
([#28]({{< param BookRepo >}}/issues/28)); `just e2e` is the local equivalent.

**Deployed recovery trials** exercise the sink the way it runs in production: as a
FlinkDeployment of the Flink Kubernetes Operator on GKE Autopilot, writing through dynamic
destinations to real tables while a state-preserving upgrade (`upgradeMode: savepoint`) and a
JobManager failover happen under load. On 2026-09-25 both `STORAGE_API_AT_LEAST_ONCE` and
`STORAGE_API_EXACTLY_ONCE`, each at 10 and 50 destinations, passed both recoveries, and a query
oracle found every expected sequence exactly once and in its own table. The
[findings]({{< param BookRepo >}}/blob/main/docs/adr/evidence/0165-bigquery-trial-findings-1312.md)
record every attempt and the memory, GC, back-pressure, checkpoint and writer metrics each run
reported. On 2026-10-10 `FILE_LOADS` at 10 destinations passed the same two recoveries with the
same result; its JobManager failover interrupted a commit, and the restored committer completed
it by re-attaching to the load jobs already submitted rather than loading the files again. Its
[findings]({{< param BookRepo >}}/blob/main/docs/adr/evidence/0165-bigquery-fileloads-findings-1313.md)
record the finalization and commit timings. On 2026-10-12 a second `FILE_LOADS` trial deleted the
JobManager while all ten load jobs of a commit were running: the jobs finished after the committer
tasks' cancellation had begun, and the restored committer re-attached to them and completed the
commit without submitting them again, with the same query result. Its
[findings]({{< param BookRepo >}}/blob/main/docs/adr/evidence/0165-bigquery-fileloads-inflight-findings-1685.md)
give the timeline. On 2026-10-14 `STORAGE_API_EXACTLY_ONCE` at 10 destinations passed three more
trials, one each: a TaskManager deleted under load, a savepoint upgrade that rescaled the sink
from one writer to two, and one from two writers to one. Each wrote every sequence exactly once
in its own table; the
[findings]({{< param BookRepo >}}/blob/main/docs/adr/evidence/0165-bigquery-fault-trials-findings-1779.md)
give each recovery's timing. Those figures were taken at one fixed input rate, one run per configuration;
they describe these runs, not a throughput limit or a sizing target.

## Scope and provenance

The [module README]({{< param BookRepo >}}/blob/main/flink-connector-gcp-bigquery/README.md) records implementation status and provenance.
The connector-specific design decisions on this page link to their durable ADRs.

### Not here yet

**Avro is the only wire format. The Arrow alternative was measured against it and declined, so
there is nothing here to wait for** ([#393]({{< param BookRepo >}}/issues/393)). The Storage Read
API serves either format, but Flink hands a job one record at a time, and all of Arrow's advantage
lies in not doing that. Measured 2026-08-10 against a public BigQuery table read over a single
stream: building one record per row out of Arrow ran 34% *slower* than decoding Avro into that
record directly, over two million rows a pass; and separately, Arrow's rows were 84% larger on the
wire. Arrow is faster only for a reader that never asks for a row, which Flink is not.

There is no unbounded or CDC read. BigQuery's change-history reads are the `APPENDS` and `CHANGES`
table functions, and each call is a bounded query over a time range, so an unbounded source over
them would have to poll inside the table's time-travel window and track the ranges it has read.
[#2001]({{< param BookRepo >}}/issues/2001) decides whether to build such a source;
[#64]({{< param BookRepo >}}/issues/64) records why this one stays bounded.
