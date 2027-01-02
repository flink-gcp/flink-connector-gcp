---
title: Flink Spanner Connector for the DataStream API
linkTitle: Spanner
description: "Read snapshots and change streams of Google Cloud Spanner tables into Apache Flink and write mutations with the DataStream API."
type: docs
weight: 50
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

# Spanner connector

An at-least-once sink applies one Spanner `Mutation` per record.
The module also provides a bounded snapshot source and a Change Streams source, which is unbounded unless it is bounded at a commit timestamp.
The source and sink support both GoogleSQL and PostgreSQL databases. Set the dialect explicitly on the [envelope adapter](#debezium-envelopes) for PostgreSQL because it converts records without contacting the database.

Every option is listed on the [Spanner options]({{< relref "docs/reference/spanner" >}}) page.

## Credentials

The bounded source, Change Streams source, and sink use Application Default Credentials when neither `serviceAccountKeyFile(...)` nor `emulatorEndpoint(...)` is set.
Set it only when the job must select a service-account JSON key that the runtime environment cannot supply through ADC.

{{< java-snippet file="SpannerConnectorCredentials.java" tag="spanner-connector-credentials" >}}

The connector serializes only the path into the job graph and reads the file in each process that creates a client.
The sink reads it on each TaskManager when a writer starts.
The bounded source reads it on the JobManager when a fresh or restored enumerator starts and on each TaskManager when a reader starts.
The Change Streams source reads it on the JobManager when its coordinator initializes and on each TaskManager when a reader opens.
Table lookup functions read it on their TaskManager when the synchronous or asynchronous lookup function opens, including lookup providers with a partial cache; a full lookup cache reads it on the TaskManager at the start of every load.
A SQL `TRUNCATE TABLE`, `DELETE` or `UPDATE` statement also reads it in the process that submits the statement, such as a SQL client or gateway.
A deployment must therefore mount the same configured path in every applicable JobManager and TaskManager container, and in that process.
Restart and restore load the mounted file again instead of retaining credential material in checkpointed state.

`serviceAccountKeyFile(...)` and `emulatorEndpoint(...)` are mutually exclusive because the emulator channel deliberately uses no credentials.
Prefer an attached service account or Workload Identity over a long-lived key where the deployment supports one.
The option accepts service-account JSON only, and a loading failure is sanitized so neither the path nor credential contents enter the exception.

## Regional and private endpoints

When neither `endpoint(...)` nor `emulatorEndpoint(...)` is set, the bounded source, the Change Streams source and the sink leave the endpoint to the client library, whose default is Spanner's global endpoint `spanner.googleapis.com` in Google's default universe.
Google also offers regional endpoints, `spanner.REGION.rep.googleapis.com`, which keep the data a request stores and processes in the regional instance configuration the instance resides in, and which a workload with residency or jurisdictional requirements must use ([Spanner global and regional service endpoints](https://cloud.google.com/spanner/docs/endpoints)).
The endpoint the builder takes is a production endpoint, which the clients reach over TLS with the job's credentials: a regional endpoint such as `spanner.us-central1.rep.googleapis.com`, or a Private Service Connect endpoint.
The value is written as `host`, `host:port`, `https://host` or `https://host:port`, with an IPv6 address in brackets, and a value without a port takes 443.
The setter refuses `http://`, any other scheme, a path, user information, a port outside 1..65535, and a value that does not parse as a host.

{{< java-snippet file="SpannerConnectorEndpoint.java" tag="spanner-connector-endpoint" >}}

Every client a component opens follows its endpoint: the bounded source's planner on the JobManager and its readers, the Change Streams coordinator and its query readers, the sink's writers, the Table API lookups and full lookup cache, the calls a `TRUNCATE TABLE`, `DELETE` or `UPDATE` statement makes from the submitting process, and the catalog's metadata requests, subject to the client-library settings listed below.
A regional endpoint serves only an instance in the matching regional instance configuration: Google's page lists the regions that have one, says that an instance in a dual-region or multi-region configuration must be reached through the global endpoint, and that moving the instance to another configuration affects every request sent through the regional endpoint.
The connector checks the value's form, not whether the endpoint serves the database, so a mismatch fails as the service answers it, on the first call a component makes.
The endpoint moves the API calls only, not the requests the credentials make to obtain an access token, so a network that admits only the API endpoint must still let those through.

`endpoint(...)` and `emulatorEndpoint(...)` are mutually exclusive, and `serviceAccountKeyFile(...)` combines with an endpoint as it does with the global one.
Whoever sets an endpoint chooses the host the job's access token is sent to; in SQL, an `OPTIONS` hint on a catalog table can set one, and `table.dynamic-table-options.enabled` refuses hints only on the tables a statement reads, not on an `INSERT` target, so a deployment that lets statements set options must keep them from setting an endpoint by other means ([ADR-0213]({{< param BookRepo >}}/blob/main/docs/adr/0213-connectors-reach-a-configured-production-endpoint-over-tls.md)).

Four settings of the client libraries interact with an endpoint:

- The client library reads `SPANNER_EMULATOR_HOST` when it builds a client's settings, and a configured endpoint replaces it, so the variable never redirects a client that has an endpoint.
- DirectPath, which `GOOGLE_SPANNER_ENABLE_DIRECT_ACCESS` turns on, is turned off for a client with an endpoint. On Compute Engine it would dial a host containing `googleapis.com`, a Private Service Connect name among them, through Google's xDS control plane and without the configured port, instead of the configured address; a regional endpoint therefore runs without DirectPath.
- The experimental location API, which `GOOGLE_SPANNER_EXPERIMENTAL_LOCATION_API` turns on, also sends calls to addresses the service returns, not only to the endpoint, and the client library offers no setting to turn it off again; a client with an endpoint refuses to start while the variable turns it on.
- gax's experimental S2A transport, which `EXPERIMENTAL_GOOGLE_API_USE_S2A_JAVA` turns on, can dial `spanner.mtls.googleapis.com` instead of an endpoint that `spanner.googleapis.com:443` contains, such as the default host itself; an endpoint whose name the default does not contain, such as a regional one, is not affected.

The client library keeps its built-in export of client metrics to Cloud Monitoring beside an endpoint only when the endpoint is the service's default host or a monitoring host is configured, which `SPANNER_MONITORING_HOST` can do; otherwise it turns the export off for that client and logs a `WARNING` each time a component opens one.
The connector leaves that decision to the library; `exportClientMetricsToCloudMonitoring(false)` turns the export off without the `WARNING` ([Client-library metrics](#client-library-metrics)).

## Lineage

The batch source, Change Streams source, and mutations sink implement Flink's `LineageVertexProvider`.
Extraction reads configured identities without loading credentials, opening clients, issuing RPCs, inspecting records, or invoking a serializer, deserializer, or read resolver.
Source vertices retain their actual boundedness.

| DataStream path | Physical dataset |
| --- | --- |
| Explicit table read or index read | The configured base table; the index is not another dataset |
| Arbitrary SQL | Empty dataset list |
| Change Streams | The configured Change Stream, not its watched tables |
| Mutations sink | Empty dataset list; each serialized mutation chooses its own table |

The namespace is `spanner://{project}:{instance}`.
A table's name is `{database}.{native-table-name}`, preserving any schema qualification and case already present in the native API name.
DataStream batch reads carry no dialect setting, so lineage does not infer a PostgreSQL default schema.
A Change Stream's name is `{database}/changeStreams/{stream}`.
Its `gcp` facet uses resource kind `spanner-change-stream`; table include/exclude regexes do not establish a complete watched-table set.
Unknown physical resources do not prevent a job from running.

Flink 2.x automatically extracts Source/Sink lineage; Flink 1.20 supports the connector interfaces and direct metadata inspection but does not deliver this metadata through a native FLIP-314 listener.
See [Lineage]({{< relref "docs/connectors/lineage" >}}) for the `gcp` facet, listener integration, and SQL jar class loader requirements.

## Source

The source reads a Spanner database at one snapshot and finishes.

{{< java-snippet file="SpannerConnectorSource.java" tag="spanner-connector-source" >}}

Bounded is not the same as batch-only: a bounded source runs inside a streaming pipeline and simply
ends, which is what makes reading a Spanner table and joining it against an unbounded stream work.

The options are in [the reference]({{< relref "docs/reference/spanner" >}}#spannersourcebuilder).

### Fetch hand-off bounds

Each fetch hands at most `maxRowsPerFetch` input rows and targets at most `maxBytesPerFetch` of decoded logical field content before returning control to Flink.
The default bounds are 1,000 rows and 12 MiB.
Whichever bound is reached first ends the fetch.
The row bound preserves the source's established narrow-row hand-off, while the byte target ends wide-row batches much earlier.

The byte estimate counts UTF-8 bytes for text and JSON, byte payloads for `BYTES` and `PROTO`, natural widths for fixed-width values, and recursively counts arrays and structs.
Field content of a type newer than the estimator is counted as 64 bytes rather than failing a read.
It is deliberately not an estimate of retained JVM heap because object layouts and client internals are not a stable connector contract.
Measuring variable fields can force a value that the Spanner client held lazily to decode.

The reader looks ahead by one row to decide whether adding it would take a non-empty batch over the byte target.
That row stays with the same open partition for the next fetch.
A single row larger than the target is handed over alone so the source always makes progress.
If a wake-up cancels the read while a look-ahead row is pending, the row is discarded with the stream and the whole partition is reopened from its start, preserving the recovery behavior below.

These are TaskManager hand-off bounds.
They do not configure Spanner transport paging, `maxPartitions`, or `partitionSizeBytes`.
SDK transport buffers, the one look-ahead row, the element queue's own overhead and capacity for multiple batches, records produced by the deserializer, and downstream operators remain outside the byte target.

Each active source subtask queues batches independently, so source parallelism can multiply retained input.
Tune the per-fetch bounds together with the planned split count and the TaskManager memory budget.

### Splits, partitions and recovery

**Spanner decides how the read is divided, not the job.** The enumerator opens one batch read-only
transaction, asks the service to partition it, and turns each partition into one split. Every
subtask then rejoins that same transaction and streams the partitions it is given, so every row the
job sees comes from one consistent snapshot — across every subtask, with no column to split on and
no bounds to supply.

`maxPartitions` and `partitionSizeBytes` are **hints**, which is Google's own word for them. The
service may return more partitions or fewer, and a job that plans for a particular parallelism has
to cope with getting a different one. The enumerator logs the count it received, and warns when it
is smaller than the parallelism — the subtasks left without a partition finish immediately.

**A partition is the unit of progress, and the unit of re-reading.** There is no position inside a
partition to resume at: `execute` replays the whole thing, and a partitioned query's row order is
not contractual — a query is partitionable only when the first operator of its execution plan is a
distributed union, which rules out the top-level `ORDER BY` that would fix an order — so a count of
rows already read would not mean the same thing on a second execution. A checkpoint therefore records which partitions a reader still holds, and recovery
re-reads each of them from the start.

That makes the delivery guarantee **at-least-once, with a duplicate window of one partition**. It
applies in two places, and the second one is the surprising one:

- a job that fails and restarts re-reads the partitions that were in flight;
- a partition **cancelled mid-read while the job is running** — which is what Flink does to a
  reader it needs to interrupt — is opened again at its start, so the rows it had already emitted
  are emitted again. It is logged at `WARN` and counted by `partitionsReread`, which is the metric
  that explains duplicate output from a run that never failed.

If your pipeline cannot tolerate that, deduplicate on the primary key downstream. The alternative —
reading on rather than interrupting — would hold a subtask until the client's own read deadline
whenever the service went quiet, including while a job was being cancelled.

### The snapshot, and how long it lasts

The default is a **strong** read: the latest committed data at the moment the read is planned.
`ofReadTimestamp` and `ofExactStaleness` are the other two bounds a batch read can take, and a
stale read is cheaper for the service to serve because any replica can answer it.

`ofMaxStaleness` and `ofMinReadTimestamp` are **rejected by the builder**. Spanner allows those two
only on a single-use transaction, and a batch read is by construction a multi-use one — every
partition rejoins the transaction the plan was made in.

What bounds how long a read may take is the database's **`version_retention_period`** (one hour by
default, up to a week). A batch read holds a snapshot at a fixed timestamp, and once that timestamp
falls outside the retention window the data behind it is gone: a long backfill either finishes
inside the window or runs against a database whose retention was raised first. The same applies to a
savepoint — resuming a read whose snapshot has expired is not possible, whatever the state file
holds.

### Read shapes and push-down

A read is either a query or a table read, never both:

- `SpannerReadOperation.query(Statement)` — any root-partitionable query. Predicates and projections
  are pushed to the service, and a parameterised `Statement` carries its bindings.
- `SpannerReadOperation.read(table, keySet, columns)` — a key set and a column list, which is the
  cheapest shape for reading a table or a key range whole.
- `SpannerReadOperation.readUsingIndex(table, index, keySet, columns)` — the same through a
  secondary index, with the key set interpreted in the index's key space. A column the index does
  not store is read back from the base table, which costs a lookup per row.

**Not every query can be read this way.** Spanner partitions a query only when its execution plan
begins with a distributed union — in practice a scan of one table, with predicates and projections
but no aggregate, no `ORDER BY` and no `LIMIT`. A query that is not root-partitionable is refused
when the source plans, and the service's own message says which part it could not distribute; the
connector surfaces it rather than wrapping it, because that message is the only thing that tells you
what to change. Reading a non-partitionable query on a single subtask is deliberately not offered
([#36]({{< param BookRepo >}}/issues/36) holds the deferral).

### Deserialization

`SpannerStructDeserializationSchema` turns one `Struct` into zero or more records through a Flink
`Collector`, and declares its own `TypeInformation` so a job needs no `returns(...)` after the
source.
Emitting nothing **skips** the row: it is emitted nowhere, is not a failure, and `recordsSkipped`
is the only thing that reports it.
Every output must be non-null and emitted synchronously during the call; retaining the collector or
using it after the method returns is invalid.
A row you could not read is a failure and should be thrown, not skipped.

### Serverless reads with Data Boost

`dataBoostEnabled(true)` runs the read on compute that is not the instance's, so a large scan does
not contend with the workload the instance is serving. Three things come with it:

- the caller needs `spanner.databases.useDataBoost` on the database, which
  `roles/spanner.databaseReader` does **not** carry — `roles/spanner.databaseReaderWithDataBoost`
  is the role that does;
- the read is billed separately;
- its concurrency has a quota of its own, so `RESOURCE_EXHAUSTED` is a shape a boosted read can meet
  that an ordinary one does not.

`rpcPriority` is the cheaper lever, and a different one: `LOW` keeps the read on the instance's own
compute but tells Spanner to shed it first when that instance is at capacity, so a backfill yields
to serving traffic instead of competing with it. It costs nothing extra, where Data Boost is billed
separately; it also does not remove the read from the instance, where Data Boost does. The priority
applies to the reads that move the rows — the partition the service plans carries it and the read
replays it — and not to the one call that plans the partitions.

Data Boost has been exercised end to end against the service, by the gated real-GCP suite
([#224]({{< param BookRepo >}}/issues/224), measured 2026-08-10): a boosted read of a 5,000-row
table returned every row, both through `partitionQuery` directly and through a job built with
`dataBoostEnabled(true)`. Two things that measurement settles. It needs **no edition upgrade** —
Google lists Data Boost from `STANDARD` up, and the suite's instance is a 100-processing-unit
`STANDARD` one — and a read succeeding at all is the `spanner.databases.useDataBoost` permission
being honoured. What it does not reach is Data Boost's concurrency quota or its billing; a suite
this size touches neither, so the `RESOURCE_EXHAUSTED` a boosted read can meet is still described
here rather than demonstrated.

### Directed reads

`directedReadOptions(DirectedReadOptions)` routes the source's reads to chosen replicas or regions, so a large read stays off the replicas that serve the database's transactional work, or runs in the region the job runs in.
It takes the client library's `com.google.spanner.v1.DirectedReadOptions` and needs a dual-region or multi-region instance configuration, or a regional one with read-only replicas.
`includeReplicas` lists the replicas to try, in order; `excludeReplicas` lists the ones never to use.

The options become the default of every client the source opens, so they reach every read the enumerator and the readers make: the reads that move the rows, and the queries a Table API scan resolves its index or key order through.
They do not reach the call that plans the partitions, which has no field for them.
Because they are not part of the checkpointed partitions, a job restored from a checkpoint or savepoint reads its remaining partitions by the options it is restored with, which is how an operator moves a long read off a failed region.

When every included replica is unavailable, Spanner serves the read from another replica.
With `autoFailoverDisabled` set it does not: the read waits for an included replica and fails if none returns in time, which fails the job.
A location or replica type the instance configuration does not have is **not rejected**, even with `autoFailoverDisabled`: Spanner serves the read elsewhere without an error, which the connector cannot detect, so check each region against the instance configuration.
The builder refuses a value that selects no replica (neither list set, or an empty list), because Spanner would accept it and route nothing.

Measured against the service on 2026-12-11 ([#2012]({{< param BookRepo >}}/issues/2012)): Spanner accepts the options on a partition's read, with and without Data Boost, and a boosted read still ran on Data Boost, billed the same processing units as without the options.
Where it serves a partition's read is **not observable**, though: its serving-location metrics leave that location empty, with or without the options.
Lookups and change-stream queries, which those metrics do report, were served in the selected region.

### Reading against the emulator

The emulator is a convenience, never evidence about the service, and on the read path it deviates in
one direction that is easy to get backwards. Measured against `emulator:1.5.56` on 2026-08-10:

| Deviation | Consequence | What the service does |
|---|---|---|
| It planned exactly two partitions, one of them empty, for every table measured (500 and 4,000 rows) | Split planning has no emulator coverage. What the emulator *does* give is real coverage of an empty partition, which a reader must finish without complaint | Planned **one** partition over 5,000 rows on a 100-processing-unit instance — a table that small is one split. Neither count is evidence about a large table |
| It ignores `maxPartitions` and `partitionSizeBytes` | Neither hint can be shown to have any effect here | Neither hint changed the count either, at that scale. A hint cannot manufacture parallelism the data's layout does not offer |
| Its partitionability check is **stricter** than the service's | It refuses aggregates, `ORDER BY` and `LIMIT` with "not able to determine whether this query is partitionable" — a query it rejects may be one Spanner would plan. A test needing such a shape prefixes the statement with `@{spanner_emulator.disable_query_partitionability_check=true}`, which works only *before* the `SELECT` | Refused the same three shapes, so the difference did not show on any shape tried — but with a different and far more useful message: `Query is not root partitionable since it does not have a DistributedUnion at the root`, and a link to the documented conditions |
| It accepts `dataBoostEnabled` and does nothing with it | The IAM permission, the quota and the billing are the gated suite's to show | Served the read: every row came back, on a `STANDARD`-edition instance. Quota and billing remain unmeasured |
| It accepts `directedReadOptions` and has no replicas to route to | Emulator tests show only that a client configured with them is not refused | Routed lookups and change-stream queries to the selected region; where a partition's read was served is not reported (see [Directed reads](#directed-reads)) |
| No IAM | `PERMISSION_DENIED` on a read is never exercised | Still not exercised: the E2E account holds `roles/spanner.editor`, which carries every permission the suite uses, so there is no unauthorized identity in it to refuse |
| It accepts extra DDL in a `CreateDatabase` request for a PostgreSQL-dialect database | A harness that creates its schema in one call works here | Refuses it — "DDL statements other than &lt;CREATE DATABASE&gt; are not allowed in database creation request for PostgreSQL-enabled databases" — so the gated harness issues a separate `updateDatabaseDdl` for that dialect |

## Change Streams source

The Change Streams source continuously reads data-change records from the generated Spanner read function.
The change-stream API is `@PublicEvolving` rather than `@Public`: it is expected to change at a
minor release, announced in the release notes.
It uses the checkpointed partition lineage described in [ADR-0099]({{< param BookRepo >}}/blob/main/docs/adr/0099-the-spanner-change-stream-coordinator-checkpoints-partition-lineage.md) and the bounded asynchronous reader in [ADR-0101]({{< param BookRepo >}}/blob/main/docs/adr/0101-the-spanner-change-stream-reader-bounds-asynchronous-partition-queries.md).

{{< java-snippet file="SpannerConnectorChangeStreamSource.java" tag="spanner-connector-change-stream-source" >}}

The complete builder surface is in [the reference]({{< relref "docs/reference/spanner" >}}#spannerchangestreamsourcebuilder).
In this example the configured query capacity is 32: four subtasks multiplied by eight concurrent queries per subtask.
That product is a connector bound, not a published Spanner quota.
TaskManagers and slots must provide resources for that parallelism, but they do not distribute partition queries by themselves.
Changing source parallelism redistributes checkpointed split ownership only when the job restarts from a checkpoint or savepoint with the new parallelism.

### Records and schema changes

After output filtering, the deserializer receives each data-change record that was not table-filtered or skipped by `skipMessagesWithoutChange` as one `DataChangeRecord` and emits zero or more output records through a Flink `Collector`.
It includes the commit timestamp, transaction and partition counts, record sequence, transaction tag, table, modification type, value-capture type, watched column descriptors, and row modifications.
Every output collected from the same data-change record carries that record's commit timestamp as its Flink event timestamp.
The collector is valid only during that deserializer call; emit synchronously and do not retain it.

When constructing a `DataChangeRecord`, the `columnTypes` and `mods` builder methods accept empty lists and immutable lists such as those returned by `List.of(...)` and `List.copyOf(...)`.
A null list throws `NullPointerException`; a null element throws `IllegalArgumentException`.
Both methods defensively copy their inputs while preserving order and duplicates, so subsequent changes to the supplied lists or reuse of the builder do not alter a built record.
The record exposes unmodifiable list views.

Each `Mod` exposes keys, new values, and old values as normalized JSON with object members sorted recursively.
An empty optional means that Spanner omitted that member, while a present `"null"` means that the member was present as JSON `null`.
This distinction matters because value-capture modes deliberately omit different halves of a change.

Each column keeps the complete recursive type descriptor as normalized JSON with object members sorted recursively rather than reducing it to the client library's current type enum.
Nested array descriptors, annotations, `TOKENLIST`, and service codes added before a client-library release therefore survive deserialization and Java serialization.
The record's own `valueCaptureType` and `columnTypes` describe the configuration and schema in effect when that change was captured, so a running job can cross both kinds of change without rebuilding the source.

`TypeInformation.of(DataChangeRecord.class)` selects the connector's field serializer rather than reflective Kryo.
The serializer preserves the immutable record, its collection order, and absent values across network and state boundaries without requiring access to JDK implementation fields.
If a transformation erases a stream that still emits `DataChangeRecord`, declare the same type information with `.returns(TypeInformation.of(DataChangeRecord.class))`.

Returning successfully without emitting output skips that data-change record and increments `recordsSkipped` once.
If deserialization fails, the split progress does not advance, so recovery can replay the data-change record under the source's at-least-once contract.
Heartbeats and child-partitions records do not call the user deserializer.

### Debezium envelopes

Use `SpannerChangeStreamDeserializationSchema.identity()` to read raw records once.
Attach a `DebeziumEnvelopeFunction` from `source.changestream.debezium` to each branch of that stream.
Each adapter matches one native table name under the configured dialect and skips other tables.
For a matching record, the function requires the same set of key fields as `primaryKey(...)` and a compatible type for every `imageType` column the record lists.
Every record except an update under `OLD_AND_NEW_VALUES` or `NEW_VALUES` must also list every `imageType` column, so a misspelled field fails inserts and deletes.
The values it requires are those the capture type includes: a new value for each listed column of an insert or update, an old value for each listed column of an update under `OLD_AND_NEW_VALUES`, and an old value for each listed column of a delete under `OLD_AND_NEW_VALUES` or `NEW_ROW_AND_OLD_VALUES`.
Under `NEW_ROW_AND_OLD_VALUES` an update's `before` is its old values laid over the complete new row, so it needs no old value for a column the update did not change.
A violation fails the task. Restoring from the last checkpoint replays the same record.
The function accepts every value capture type, and the images hold the key and the values the record sends, so what an update or a delete carries depends on the capture type that record carries.
[Images by capture type]({{< relref "docs/connectors/table/spanner" >}}#images-by-capture-type) gives the shape for each, including the partial `after` that an upsert consumer turns into NULL columns and the key-only `before` that cannot retract an aggregation.
It also says what happens when `ALTER CHANGE STREAM` changes the capture type while the job runs: processing continues under the new type, so stop the job first for a change that a consumer does not accept.
A null image field outside the key can mean that the record did not send the value, so the function makes every `imageType` field outside `primaryKey(...)` nullable; the key fields keep their declared nullability.

The example uses one GoogleSQL stream watching both `orders` and `items`.
Supply the source's database and stream name to both functions so the values identify their origin.
Start a new builder for each table to keep its dialect, type markers and generated columns independent.

In addition to the [Quickstart dependencies]({{< relref "docs/quickstart" >}}#getting-the-connector-onto-the-classpath), add `org.apache.flink:flink-table-runtime`, `org.apache.flink:flink-connector-kafka` and `org.apache.flink:flink-json`.
Use `compile` scope for `flink-table-runtime` when running in an IDE or on the embedded MiniCluster.
Use `provided` when the cluster ships it in `lib/`.
If `flink-table-runtime` is missing from the classpath, the job fails with a `NoClassDefFoundError` for a Flink table class.

{{< java-snippet file="SpannerDebeziumKafka.java" tag="split-stream" >}}

The adapter emits one insert per modification. `getValueType()` returns `before`, `after`, `op`, the complete [source row]({{< relref "docs/connectors/table/spanner" >}}#source-fields), then `ts_ms`, `ts_us` and `ts_ns`.
The outer timestamps share one processing instant per record and can change on replay. The nested timestamps preserve commit time.
Supply all key parts in serialization order. `getKeyType()` returns those fields with their original names.
`keySerializationSchema(...)` returns a `DebeziumEnvelopeKeySerializationSchema`. It opens the supplied Flink serializer and projects its input from `after` for creates and updates or `before` for deletes.
Returning null from that serializer fails the write. A delete produces a keyed value, without a Kafka tombstone.

`AT_LEAST_ONCE` makes each Kafka sink flush pending writes before an aligned checkpoint completes, so failover cannot skip those writes and [partition hand-off](#one-keys-changes-across-a-partition-split-or-merge) waits for the parent's writes to reach Kafka.
Recovery can repeat writes.
The sink writes ordinary JSON with `TimestampFormat.SQL`, the default timestamp format of the downstream `debezium-json` reader.

{{< java-snippet file="SpannerDebeziumKafka.java" tag="json-sink" >}}

For registry Avro, also add `org.apache.flink:flink-avro` and `org.apache.flink:flink-avro-confluent-registry` and set `registryUrl` to the Schema Registry endpoint.
Replace the two `json` calls with `avro(table.getKeyType(), topic + "-key", registryUrl)` and `avro(table.getValueType(), topic + "-value", registryUrl)`.
Choose fresh subjects and topics. Use JSON if the image contains a Spanner TIMESTAMP.
Flink's `debezium-avro-confluent` reader does not expose `source` metadata.
For BigQuery ordering, read the full Avro envelope as a `GenericRecord` and copy `connector`, `ts_ns`, `sequence` and `mod_number` from its nested `source` record, as in the [BigQuery envelope adapter]({{< relref "docs/examples/bigquery" >}}#debezium-spanner-envelope-adapter).
See [consumer compatibility]({{< relref "docs/connectors/table/spanner" >}}#consumer-compatibility) for the image, metadata and replay differences and [adapter options]({{< relref "docs/reference/spanner" >}}#debeziumenvelopefunctionbuilder) for type markers.

{{< java-snippet file="SpannerDebeziumKafka.java" tag="avro-sink" >}}

### Output filters

The source can filter tables and project columns after decoding a data-change record and before calling the user deserializer.
Each entry in the four filter lists is a Java regular expression matched against the complete identifier, not a substring.
Table expressions see the record's Spanner-reported `tableName`.
Column expressions see `tableName + "." + columnName`, so `orders\.status` does not select a same-named column from `audit_orders`.
The connector does not fold case or interpret quoting, so patterns must use the exact table and column names carried by the decoded record.

When all four filter lists are empty, the reader passes the original decoded `DataChangeRecord` directly to the deserializer without evaluating the filter or creating a filter result.
The reader determines this once when it is constructed, so `skipMessagesWithoutChange(true)` alone does not add per-record filter work.
That option affects records only when a configured column filter can remove reported values.
An active column filter that retains every column in the record's metadata returns the original record before parsing or rebuilding its mod value JSON.

An include list retains an identifier when any expression matches, while an exclude list removes an identifier when any expression matches.
The builder rejects setting both lists for the same table or column scope.
Primary-key columns and their type metadata are always retained, even when a column expression matches them.
For every other column, projection removes the same member from `columnTypes` and from every mod's old and new value objects.
Absent values and explicit JSON `null` remain distinct.

{{< java-snippet file="SpannerConnectorChangeStreamOutputFilters.java" tag="spanner-connector-change-stream-output-filters" >}}

If projection removes every reported non-key value, the default still calls the deserializer with empty projected value objects.
This preserves transaction activity that a downstream consumer might need.
Setting `skipMessagesWithoutChange(true)` instead skips that record before deserialization.

Filters are evaluated from each record's own table and column metadata, so a later schema addition does not require an `INFORMATION_SCHEMA` lookup or a source restart.
Changing the filter configuration on a restored job leaves the checkpointed split positions unchanged and applies the new filters to records processed from those positions.
The filter change does not itself move or replay a position, but the source's normal inclusive restore can repeat records at the checkpoint boundary.

These options are connector-side output filters.
Spanner still returns the complete record to the source process, so they do not reduce partition-query concurrency, Spanner processing, or traffic between Spanner and Flink, and they do not prevent an excluded value from entering the TaskManager process.
Use the Change Stream DDL watch definition when the service must exclude tables or columns before producing records.

### Partition queries and capacity

The coordinator begins with the null partition token and schedules children only after every parent they name has finished and, by default, a checkpoint taken after that has completed ([One key's changes across a partition split or merge](#one-keys-changes-across-a-partition-split-or-merge)).
Each reader subtask opens several scheduled partition queries concurrently, up to `maxConcurrentQueriesPerSubtask`, and keeps excess restored splits in a checkpointed FIFO until capacity returns.

Before releasing readers, the coordinator reads the database dialect and the stream's `CHANGE_STREAMS`, `CHANGE_STREAM_TABLES`, and `CHANGE_STREAM_OPTIONS` metadata.
It logs the watch scope, effective retention, partition mode, value-capture type, and every exclusion option.
It warns when the stream watches an explicit column list because columns added later are not watched automatically; alter the Change Stream when its intended schema changes.
This startup check also rejects an unsupported partition mode before any query is assigned.

Each query uses `executeQueryAsync` on a strong single-use read-only transaction.
The callback hands the reader one undrained record and pauses; the Flink mailbox emits or processes it before resuming that query.
This keeps callback threads out of Flink output and bounds buffered query results to one per active query.
A query failure fails the task and retains its split, while only successful end-of-query reports the partition finished.
A reader keeps a finished partition in its checkpointed state until the coordinator acknowledges the finish, and a restored reader reports it again, so a restore from a checkpoint taken while a partition finished still starts that partition's children.

Change Streams queries do not use Data Boost.
The builder's `rpcPriority` applies to every query in both dialects.
Its `directedReadOptions` routes every query the coordinator and the readers make, the partition queries and the coordinator's metadata queries alike, to chosen replicas or regions, which is how Google suggests isolating change-stream reads from transactional work.
With `autoFailoverDisabled`, a query waits for an included replica and fails if none returns in time, which fails the job. A restored job queries by the options it is restored with.
What a value can select, and what Spanner does with one it cannot serve, is under [Directed reads](#directed-reads); measured on 2026-12-11, the queries were served in the selected region.

### One key's changes across a partition split or merge

Spanner keeps one key's changes in a parent-to-child partition lineage, and the coordinator schedules a child only after every parent it names has finished.
A parent's last records can still be on their way downstream when its query ends, in a network buffer or a sink writer's batch.
If another subtask reads the child, the child's records take a different path and can reach a keyed operator or a sink first.
One key's changes then arrive out of commit order, and an upsert keeps the older value until the key changes again.

`partitionHandoff(PartitionHandoff.AFTER_CHECKPOINT)`, the default, starts a child only after a checkpoint taken after its parents finished has completed.
The parents' readers emitted their last records before that checkpoint's barrier.
Once an aligned checkpoint completes, every operator that handles its input before the barrier has therefore processed those records, and every sink that flushes on the barrier has written them.
Each split or merge delays its children until the next checkpoint completes, up to one checkpoint interval plus that checkpoint's own duration, and the source watermark holds at the children's start meanwhile.
Once a checkpoint has completed, the children do not start while later checkpoints keep failing; before the first completes, the timeout described below applies.
The coordinator sends a reader anything, a child or the watermark included, only once that reader has been polled after the coordinator's latest checkpoint snapshot, which normally happens while the checkpoint completes.
A stop-with-savepoint stops each source before its task takes the savepoint's snapshot and never polls it again, so the coordinator sends nothing to a task that is about to finish; what waits goes out when a poll report from that reader names the coordinator's latest checkpoint snapshot that was not aborted, or a later one, or when aborted snapshots stop holding it back, so a reader that is not being polled, under backpressure for example, or whose reports keep naming an older snapshot, waits longer.
Under a `HybridSource` that switches to this source, the switch itself is outside this protection, and so is a reader restarted by a failover, while it catches up through the earlier sources: an event sent then can reach a task that a stop-with-savepoint has stopped and fail the stop.
If the savepoint was already created, Flink fails the job with a non-recoverable `StopWithSavepointStoppingException` that names the savepoint, and the job can be started again from it.
Schedule a planned stop-with-savepoint after the switch, and not while a restarted reader is catching up.
Nothing waits at source parallelism 1, where every record takes one path, or after a parent whose reader emitted no record, such as the initial query, since nothing of it is downstream to overtake.

The order this buys has three limits.

- **Unaligned checkpoints**: an unaligned checkpoint, including one that an aligned-checkpoint timeout switches to, stores records in flight without processing them. It covers a sink chained to the source, but not an operator behind a shuffle.
- **Operators that store pending elements**: an operator that keeps elements in its state instead of finishing them before the barrier, such as asynchronous I/O or an asynchronous sink's buffered requests, can still emit a parent's last records after the child's.
- **Failover**: order holds between failures. A failover restores the last completed checkpoint and replays from it, at least once, so a parent replayed by a restarted subtask can deliver its last changes after its children's.

`PartitionHandoff.IMMEDIATE` starts a child as soon as its parents finish.
It suits a consumer that orders each key's changes by their commit coordinates, such as a BigQuery CDC table with a change sequence number, when the delay is unwanted.

A job without checkpointing never completes the checkpoint a child waits for, and the coordinator cannot read the job's checkpoint configuration.
The source therefore measures the wait: when no checkpoint has completed and a child has waited `firstCheckpointTimeout`, 10 minutes by default, it logs a warning and starts children as soon as their parents finish until a checkpoint completes.
A savepoint taken while the job runs does not count, because Flink reports completion to the source only for a checkpoint or a savepoint that stops the job.
The wait counts from when children were first held rather than from the start, and it applies until the first checkpoint completes, so a job whose first checkpoint completes more than the timeout, plus the time to the next check, after a hold begins, as a long checkpoint interval can make it, also starts children at once until then; raise the timeout above the checkpoint interval plus a checkpoint's duration.
Zero waits indefinitely, which suits only a job with checkpointing: without it, held children never start and the source watermark does not advance before the source ends.
A bounded run without checkpointing therefore holds the children of every parent that emitted a record until about the timeout after the first such hold (the check runs up to 30 seconds after it), while partitions already running keep reading, and then starts children at once; a parent that emitted nothing, as the initial query normally does, holds nothing.
Its source watermark stays at the start position until the timeout has passed since the source started.
Enable checkpointing, or set `IMMEDIATE` when the run's consumer does not need the order.
[ADR-0099]({{< param BookRepo >}}/blob/main/docs/adr/0099-the-spanner-change-stream-coordinator-checkpoints-partition-lineage.md) records the measurement behind this behavior.

### Checkpoints and delivery

A reader checkpoint contains every active and queued split with its greatest consumed record timestamp and watermark, both of which stop before a partition's first child-partitions record, and every finished split whose finish the coordinator has not acknowledged.
Recovery starts the partition query at that timestamp inclusively because several records can share one commit timestamp.
A region failover, Flink's default, restarts the failed tasks from the last completed checkpoint but keeps the coordinator: every partition the failed subtasks were given since that checkpoint restarts where it was assigned, including one that finished since, and a finished partition a restored reader holds again makes its scheduled children wait for its next finish, while a child a reader already reads keeps running.
While no checkpoint has completed within `firstCheckpointTimeout`, a finished partition is final at once and a region failover does not read it again.
The boundary can therefore be delivered again; advancing past it could skip another record from the same timestamp.

The coordinator checkpoint contains only unfinished partition entries.
When an already-discovered child is still waiting for another parent, a completed parent remains only as a compact split-id proof until that child becomes schedulable.
The proof then leaves the checkpoint too, so partition-lineage state follows the unfinished topology rather than all historical transitions.
Enumerator-state versions 1 to 4 remain restorable, and versions 1 and 2 are compacted when read; new checkpoints use version 5.
Version 4 added the bound of a bounded source, and version 5 the ledger generation described below.
Reader splits use format version 3: version 2 added finished splits, and version 3 the ledger generation.
Rolling a job back to an earlier connector release needs a checkpoint taken before the upgrade, because no release reads a format newer than the ones it writes.

The source is **at least once**.
Downstream state that requires uniqueness should deduplicate with a domain key that includes enough of the Spanner record identity, such as the server transaction id and record sequence, rather than assuming the commit timestamp is unique.

The start position is resolved once on the coordinator.
A valid restored partition ledger takes precedence over the configured fresh start.
The coordinator's positions are those the previous completed checkpoint recorded, so a restore within about one checkpoint interval of the stream's retention limit can be judged expired although its readers could still resume.
If any unfinished restored position has expired, the default is to fail; configuring `resumeFallback` permits discarding the whole stale ledger and starting one new null-token query, which loses the unavailable interval and can repeat records at or after the fallback.
The fallback starts a new generation of the ledger, every split carries the generation of the ledger it belongs to, and readers drop each restored split of a discarded generation instead of opening it.
A checkpoint that a release before 1.5.0 took after such a fallback on Flink 2.1 or later with unaligned checkpoints can still hold the discarded ledger's reader splits, and it records no generation to tell them apart.
An absent explicit retention row uses `absentRetentionFallback`, seven days by default.
Readers do not open restored queries until this retention check finishes.
That ordering prevents an expired token from reaching Spanner before the coordinator can fail the restore or replace the whole ledger with the explicit fallback.

The source requires database read access for both the generated Change Stream read function and its startup `INFORMATION_SCHEMA` queries.
In particular, the workload principal needs `spanner.databases.select` plus the session permissions needed by the Spanner client.
The connector does not create a metadata table and needs no write permission for its partition ledger; Flink checkpoints own that state.

### Bounded reads

`boundedTimestamp(...)` bounds the source at a commit timestamp; without it the source is unbounded.
The bound is inclusive, as Spanner's read function treats its end timestamp: each partition query returns the records committed at or before the bound and then ends.
A child partition the service reports during a query starts within that query's range, so it reads to the same bound, and the source finishes once every partition in the lineage has finished.
The Table API sets the same bound in epoch milliseconds through `scan.bounded.timestamp-millis`.

A start position that resolves after the bound fails the source when the coordinator starts, because the stream holds nothing to read; `latest()` combined with a bound in the past is the usual cause.
A resume fallback that resolves after the bound fails in the same way.

The bound belongs to the checkpointed partition ledger, since every partition carries it and a child inherits its parent's.
A restore must therefore configure the checkpointed bound, or none for a ledger checkpointed without one.
The checkpoint records the bound itself, so this holds even after every partition has finished.
A restore configured differently fails rather than reading to the checkpointed bound and ignoring the configured one; to read to another bound, start the job without its state.
The one restore that takes the configured bound is one whose expired ledger the resume fallback discards, because it starts a new lineage.
Restored positions remain subject to the stream's retention, as for an unbounded source.

### Event time

Data records carry their Spanner commit timestamp as the Flink event timestamp.
Heartbeat records advance their partition's safe progress, which each reader reports to the coordinator when a checkpoint completes.
The source watermark is one coordinator-owned minimum across every partition a completed checkpoint has not yet seen finish, including discovered, scheduled, reader-queued, and running partitions.
Because it follows the positions of completed checkpoints, it trails the newest changes by about one checkpoint interval; while checkpoints complete, a failover therefore never re-reads a record behind it, except after a period on the readers' current positions described next, from which a running coordinator's watermark does not move back.
Before the first checkpoint completes it stays at the start until `firstCheckpointTimeout` (10 minutes by default) has passed since the source started, and from then on until one completes it follows the readers' current positions, which is what a job without checkpointing sees; with a zero timeout it stays at the start until a checkpoint completes or the source ends.
The coordinator broadcasts that frontier to every source reader, including readers with no assigned split, so failover and rescaling do not omit temporarily unowned work; each reader receives it once it has been polled after the latest checkpoint snapshot, as described above.
The conversion subtracts one millisecond from the heartbeat instant after truncation because a later nanosecond timestamp can occupy the same Flink millisecond; this prevents an on-time record from being classified as late.
Quiet partitions are not marked idle because doing so would remove them from the safety minimum.
The default two-second heartbeat can be configured from one second through five minutes.

`WatermarkStrategy.noWatermarks()` in the example prevents downstream timestamp assignment from replacing these source watermarks.
A job that supplies another strategy is choosing that strategy's timestamp and watermark behavior instead.

### Table API CDC

The Table API can map one physical DDL to this source and emit full retractions, keyed upserts or insert-only envelopes.
Its value-capture constraints, row reconstruction, and DDL options are documented under [Change Streams scan behavior]({{< relref "docs/connectors/table/spanner" >}}#change-streams-scan-behavior).

## Sink

### The destination is a database, not a table

The sink is configured with a `DatabaseDestination`. Which *table* a record goes to is not configured
at all: the serializer returns a `Mutation`, and a mutation names its own table. One sink therefore
writes to as many tables of that database as its serializer produces.

That is a shape of its own among the connectors here. The BigQuery, Pub/Sub, Cloud Tasks and
Bigtable sinks resolve a destination per record, through a resolver the builder is given; this one
fixes the database and leaves the table to the mutation, so there is no resolver to configure.

{{< java-snippet file="SpannerConnectorDatabaseDestination.java" tag="spanner-connector-database-destination" >}}

### How the sink writes

The sink buffers mutations and applies them with `DatabaseClient.batchWriteAtLeastOnce`, **one
mutation per mutation group**. The group is the unit Spanner reports a status for, so a refusal
names exactly the record it is about — which is what makes per-record failure routing possible at
all. A plain commit would fail the whole batch over one bad row.

The writer is synchronous: there is no mailbox, no callback thread and no in-flight bookkeeping,
because this RPC has no asynchronous or self-batching form to wrap. It is one streaming call the
writer makes and consumes to completion on the task thread. The decision, and the facts behind it,
are in [ADR-0075]({{< param BookRepo >}}/blob/main/docs/adr/0075-the-spanner-sink-batch-writes-and-owns-the-whole-retry-loop.md).

### Skipping records

Returning `null` from the serializer **skips** the record: it is written nowhere, is not a failure,
never reaches the failure handler, and is counted by `recordsSkipped`. Throwing marks the record as
failed and routes it instead. This is the same contract every connector here follows.

### Supported mutation operations

The sink writes tables only, so the serializer's mutation must be an `insert`, `update`, `insertOrUpdate`, `replace` or `delete`.
The queue operations `SEND` and `ACK`, built with `Mutation.newSendBuilder` and `Mutation.newAckBuilder`, are refused: the sink has never been run against a queue, and their mutations carry no table, columns or values for the writer's batch limits to measure.
The writer refuses such a mutation before it reaches a request and routes it to the failure handler, with a message that names the operation and the queue.
An operation a later client library adds is refused the same way.

### Change streams and transaction tags

A job that reads a Spanner change stream and writes back into the same database sees its own writes come back as change records, and so does a backfill into a table a change stream watches.
`SpannerWriterOptions.Builder#excludeTxnFromChangeStreams(true)`, or `sink.exclude-txn-from-change-streams` in a `WITH` clause, keeps the sink's writes out of such a stream.
The exclusion is the change stream's to honour: Spanner applies it only to a change stream whose `allow_txn_exclusion` option is true, and every other change stream watching the written columns still records the writes.
`CREATE CHANGE STREAM` sets it in `OPTIONS (...)` in GoogleSQL and `WITH (...)` in PostgreSQL, and `ALTER CHANGE STREAM` turns it on for an existing stream with `SET OPTIONS (...)` and `SET (...)` respectively ([Spanner's change stream management](https://cloud.google.com/spanner/docs/change-streams/manage)).
The [Change Streams source](#change-streams-source) logs whether the stream it reads allows the exclusion when it starts.

`transactionTag(String)`, or `sink.transaction-tag`, attaches a tag to the sink's writes.
A SQL statement that runs as [partitioned DML]({{< relref "docs/connectors/table/spanner" >}}#how-partitioned-dml-deletes-the-rows) sends it as a request tag instead.
The tag excludes nothing by itself.
Spanner reports it in each data record, where the Change Streams source exposes it as `DataChangeRecord#getTransactionTag()` (the `transaction-tag` metadata column in the Table API), and in its transaction and lock statistics tables, which is where a write that contends with serving traffic can be traced back to this job.
The builder refuses a tag that Spanner would otherwise change without an error: one longer than 50 characters, which Spanner truncates, one with a character outside ASCII 32 to 126, which Spanner replaces with an underscore, and one starting with `_`, which Spanner strips ([Spanner's tag limitations](https://cloud.google.com/spanner/docs/introspection/troubleshooting-with-tags#limitations)).

Both settings travel on every `BatchWrite` request, and the service honours them for a batch write as it does for a commit.
The gated real-GCP suite asserts both in both dialects: an excluded write is missing from a stream that allows the exclusion and present in one that does not, and a tagged write carries its tag into the change record.

## Delivery guarantee, and why the mutation operation is your decision

See [Write and key-collision semantics]({{< relref "docs/connectors/delivery-guarantees" >}}#write-and-key-collision-semantics)
for the Table and DataStream API comparison.

The sink is **at-least-once** and stateless: it keeps nothing across checkpoints, because it empties
its batch before the barrier passes. A completed checkpoint means every record up to it was
applied, skipped by the serializer, or handed to the failure handler.

Spanner's batch write has **no replay protection** — the service's own documentation says a mutation
may be applied more than once. A record can therefore reach the database twice: after a job
restart, and also within one attempt, when a request whose outcome never arrived is re-sent.

Which mutation operation the serializer builds is what decides whether that matters:

| Operation | Same mutation replayed |
|---|---|
| `insertOrUpdate`, `replace` | Idempotent for that mutation |
| `delete` | Idempotent, and a delete of a row that is not there is simply applied |
| `insert` | Refused with `ALREADY_EXISTS`, routed to the failure handler |
| `update` | Idempotent — but if the row was deleted in between, Spanner answers `NOT_FOUND`, which **fails the job**. See below |

This per-mutation idempotence is not a latest-value ordering guarantee.
The writer sends records as separate `BatchWrite` mutation groups, and the client library documents that Spanner applies the groups of one request "in an unspecified order and thus, they must be independent of each other".
By default, two records for the same row in one request can therefore finish out of input order even without a replay.
Requests themselves keep their order, because the writer sends one at a time and retries a request's undecided mutations before it sends the next.

### Order per row

`SpannerWriterOptions.builder().orderingMode(OrderingMode.PER_KEY)`, passed to the sink builder's `writerOptions`, makes each subtask apply mutations of one row in the order it received them.
`OrderingMode` is experimental.
The writer then sends its batch before a mutation whose row the batch already holds, so no request carries a row twice.
Mutations of other rows still share requests.
The order is only as good as the input's: it is the order one subtask received, so the stream must already be ordered per row and keyed by primary key before the sink.

A row is a table and its primary-key values.
A `Mutation` names its columns but not which of them form the key, so the writer reads every table's primary key, with each key column's type, from the database's `INFORMATION_SCHEMA` when it opens, in this mode only; the sink's identity needs `SELECT` on that view in both modes already, for the [cell weights](#batching).
A key value is compared as its column's type reads it, in the client library's representation of that type: `Key.of(7L)` in a delete matches `Value.int64(7)` in a write, and a `NUMERIC` compares by value whatever its scale.
A mutation whose row the writer cannot name is ordered against every mutation of its table instead, which costs an earlier flush but never the order:

- a delete of a key range or of `KeySet.all()`;
- a write without a value for every key column, such as an insert into a table whose key column is generated, which Spanner computes from the row's other columns;
- a key value in another representation than its column's type, such as a `UUID` key given as a string, or a value with no type at all.

A GoogleSQL table declared with `PRIMARY KEY ()` is ordered the same way, and for it the answer is exact rather than cautious: the table has no key column and holds one row at most, so every mutation of it addresses that row.

A mutation of a table the primary keys do not list makes the writer send its batch and read them again, once per table name, because the table may have been created after the writer opened.
If the new read lists the table, its rows are named from then on like any other table's.
A name the new read does not list either is ordered against every mutation of the batch, whatever its table, and does not trigger another read: it is a synonym, which addresses another table's rows under a second name, or a table the writer's database role cannot see.
If such a name later becomes a table the writer can read, a read made for another name, or a restart, lists it.
A failed read is retried under the `recovery*` options when the batch write would retry its status, and fails the job otherwise or once they are spent.

Table names compare without case in both dialects, so `Orders` and `orders` in two mutations name one table; Spanner does not let two tables' names differ only by case.
Rows related by an interleaved parent's `ON DELETE CASCADE`, by a foreign key or by a `UNIQUE` index are different rows, so the mode does not order a mutation of one against a mutation of the other.
Two things are out of the writer's reach.
An attempt that timed out on the client can still be applied by the service after the writer has moved on.
And the writer cannot detect a changed primary key: a table dropped and created again with another key while the job runs is still compared by its old key, so two mutations of one row can share a request.

> **Restart a `per-key` job after changing a primary key.**
> If a table the job writes is dropped and created again with another primary key, restart the job; the restarted writer reads the primary keys when it opens.

The mode costs a request per repeated row.
A row written n times in a row takes n requests, one after another, where the default would send them in one; `batchesSent` rises against `numRecordsSend` by that much.
Measured against the service from one writer outside Google Cloud, on a 100-processing-unit instance (2026-10-29), 100 writes to one row took 20 to 23 seconds in `per-key` against 0.3 to 2.9 seconds without it, while 2,000 writes to distinct rows and 200 rows changed five times each took times within the run-to-run spread of the default.
Those runs did not show a reordering without the mode either: the row written 100 times in one request ended at its last write in four of four runs.
That is evidence about one small table, not a promise, which is why the mode follows the client library's contract rather than the measurement.

## Error handling

Every refusal Spanner reports comes back per mutation group, so the sink can act per record. It
sorts them three ways.

**Routed to the `failedMutationHandler`** — the service refused this one mutation and would refuse
it again:

- `ALREADY_EXISTS` — a replayed `insert`, or a collision on a `UNIQUE` index.
- `INVALID_ARGUMENT` — a malformed argument.

**Retried** on the sink's own budget — the service, not the mutation: `ABORTED`, `UNAVAILABLE`,
`DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`.

**Fails the job** — everything else, and every failure of the *request* whatever its status. A
request-level failure names no mutation, and the mutations it carried have no reported outcome, so
dropping them would discard records the service may not have looked at yet.

### What does not reach the failure handler, and why

This is the part worth reading before configuring a dead-letter queue. Measured against the
emulator, one run, 2026-08-09:

| What you did wrong | Status | What the sink does |
|---|---|---|
| `insert` of a key that already exists | `ALREADY_EXISTS` | Routed |
| `insert` colliding on a `UNIQUE` index | `ALREADY_EXISTS` | Routed |
| `NULL` in a `NOT NULL` column | `FAILED_PRECONDITION` | **Fails the job** by default |
| A value longer than the column allows | `FAILED_PRECONDITION` | **Fails the job** by default |
| A foreign-key violation | `FAILED_PRECONDITION` | **Fails the job** by default |
| A `CHECK` constraint violation | `OUT_OF_RANGE` | **Fails the job** by default |
| A column the table does not have | `NOT_FOUND` | Fails the job |
| A table the database does not have | `NOT_FOUND` | Fails the job |
| An `update` whose row is not there | `NOT_FOUND` | Fails the job |
| A `delete` whose row is not there | *applied* | — |

So the ordinary schema violations are not routed **by default** — and that default is a choice you
can change.

`constraintViolationPolicy(ROUTE_TO_FAILURE_HANDLER)` moves both of those statuses into the failure
handler, which then decides between failing, dropping and dead-lettering like it does for every
other per-record refusal. The default is `FAIL_JOB` for two reasons:

- A constraint violation usually says the **mapping** from records to columns is wrong, not that one
  record is anomalous. Every record of that shape will be refused, so shedding them one at a time
  hides a systematic problem behind a green job.
- `FAILED_PRECONDITION` has one documented cause that is neither data nor permanent: while a
  database's [CMEK key](https://cloud.google.com/spanner/docs/cmek) is disabled, destroyed or
  unreachable, **every** write is refused with it, and service is restored automatically when the
  key comes back. A job routing that status into a dropping handler would shed its whole stream
  through a key incident rather than waiting it out.

Failing the job loses nothing: the records are replayed from the source on restart. What it costs is
progress, which is the trade the opt-in exists to let you make differently.

Two things that are *not* covered by that policy, because they are not constraint violations: a
duplicate key or unique-index collision is `ALREADY_EXISTS` and is always routed, and a schema
change in progress is `ABORTED`, which the sink retries.

`NOT_FOUND` is not routed either: a missing table or column fails every record alike, so it is a
configuration error rather than a bad row. **This sink creates nothing** — no database, no table, no
column.

The last row of that table is the uncomfortable one. An `update` whose row has since been deleted
is *data*, and it still fails the job, because `NOT_FOUND` does not say whether the table or the
row is the thing that is missing — and routing it would mean dropping every record of a job that
merely has a table name wrong. If your stream can legitimately update rows that may be gone,
`insertOrUpdate` is the operation that says so.

The reasoning, the full measurement and the reopen condition are in
[ADR-0076]({{< param BookRepo >}}/blob/main/docs/adr/0076-two-spanner-statuses-are-routed-and-a-request-failure-never-is.md).

### Retries belong to the sink

Unlike every other Google client this project builds on, the Spanner client library does **not**
retry the RPC this sink writes with — its generated settings give batch write an empty
retryable-code set.
So the retry loop is the sink's: Spanner's recovery knobs budget the write retry loop itself,
whereas Bigtable's recovery knobs budget only table auto-creation repair.

A retry re-sends exactly what is still undecided: the mutations whose group came back transient,
plus the mutations whose group the service never reported on, which is what a stream failing
part-way through leaves behind. Mutations already applied are never re-sent, so a retry does not
multiply the duplicates an at-least-once sink can produce. Exhausting `recoveryMaxAttempts` fails the
job.

`batchWriteTimeout` bounds one complete attempt, including a response stream that reports some
groups and then stalls.
The 30-second default replaces the client library's one-hour timeout only for the data client's
`BatchWrite` RPC; reads and administration keep their client-library settings.
A deadline is a transient failure, so the connector retries only the mutations whose outcome is
still undecided and increments `errorClass.DEADLINE_EXCEEDED.errors` and `mutationsRetried`.

The maximum time spent in the write loop is bounded by the attempts, the per-attempt timeout, and
the jittered backoffs:

```text
A × T + (1 + j) × Σ(i=1..A-1) min(Bmax, B0 × 2^(i-1))
```

With the defaults, the upper bound is 369.375 seconds: 300 seconds in ten attempts and up to
69.375 seconds in nine backoffs.
This is the bound for one invocation of the write loop, not for a checkpoint.
A record-triggered synchronous flush may already be running when a checkpoint barrier reaches the
sink, and the checkpoint flush may then invoke the loop again.
Choose the attempt timeout and recovery schedule so that this work, processing, alignment, other
operators, and checkpoint transport fit within the checkpoint timeout.
If larger batches or service load make valid attempts approach the configured timeout, raise
`batchWriteTimeout` and recompute the combined budget.

### Dead-letter payloads

`FailedMutation.getPayloadBytes()` is the **Java-serialized** `Mutation`, not a protobuf. That is
not a preference: the client library exposes no public route from a `Mutation` to its wire form,
and its debug rendering truncates every string value at 36 characters, so it cannot stand in. A
handler that wants the mutation itself should take `FailureHandler<FailedMutation>` and read
`getMutation()`; the bytes exist for the cross-connector dead-letter queue, which sees only the
shared `FailedElement` view.

## Batch limits and metrics

This section covers write-batch correctness bounds first, then the metrics that show which limit
binds and how the source and sink behave.

### Batching

A request Spanner refuses is refused as a whole, taking every mutation in it with it, so a sink that
accumulates mutations has to bound the request it builds. That is what the three batch limits are
for, and it makes them correctness rather than tuning.

**Which limit each one defends is narrower than three knobs make it look.** Spanner's quotas page
documents "mutations per commit (including indexes)" of 80,000 and a "commit size" of 100 MiB — both
about `Commit`, which this sink does not use. The one row that names batch write is "mutations per
*mutation group* in a batch write request", also 80,000. The batch write page adds a single sentence,
about size only: *"the maximum size for a batch write request is the same as the limit for a commit
request"*. So:

- **No per-request mutation count is documented for batch write at all.** `maxBatchCells` and
  `maxBatchMutations` bound the request as a proxy for its size, and keep a batch far below the
  per-mutation-group 80,000 — which this sink, putting one mutation in each group, reaches only
  through a single mutation that breaches it alone: a range delete over a table with secondary
  indexes, which costs one mutation for the table plus one per index for every row the range
  matches. On a table with no secondary index a range delete costs one however many rows it hits.
- **`maxBatchBytes` is the one defending a documented request-level limit**, and how large that
  limit is could be read two ways: 100 MiB by the sentence above, or 10 MiB by the quotas page's
  "request size other than for commits". The gated real-GCP suite measured it
  ([#441]({{< param BookRepo >}}/issues/441)): the service accepts a request of roughly 12 MiB and
  refuses one of roughly 110 MiB, naming `104857600` bytes — 100 MiB exactly. Note what the refusal
  is: a transport-level `RESOURCE_EXHAUSTED`, which this sink treats as transient and retries, not
  a fail-fast rejection.

**All three are bounded at the setter**, so a value a request could not carry fails the job at
submission rather than on a task manager:

- `maxBatchBytes` at 100 MiB — the figure the service was measured to enforce. This is the ceiling
  that defends a refusal Spanner documents.
- `maxBatchCells` at 80,000. Precautionary rather than a refusal anyone has seen: Spanner documents
  no request-level mutation count either way, so the cap holds a batch to the only mutation figure
  it does publish.
- `maxBatchMutations` at 80,000 too — and *derived* from the cell ceiling rather than repeated,
  because every mutation costs at least one cell, so a batch never holds more mutations than cells.

**The three limits are ANDed** — a batch flushes on whichever binds first — so raising one alone
usually changes nothing: `maxBatchCells` of 500,000 against the default 1 MiB and 500 mutations
produces exactly the batches the defaults did. `maxBatchCells` and `maxBatchBytes` are the pair to
reach for; lower `maxBatchMutations` to cap a batch by count regardless of how wide the rows are.

That ANDing has one case worth naming, because nothing else would tell you: **`maxBatchMutations`
set above the configured `maxBatchCells` can never take effect**, since the cell cap is reached
first however cheap the mutations are. The configuration works, so it is not refused — building the
options **logs a warning** instead, naming both values. It is written wherever the job's `main`
runs: the client log under `flink run`, the JobManager log in application mode, the console in an
IDE. The warning suggests no remedy, because neither obvious one is safe — lowering
`maxBatchMutations` below `maxBatchCells` does not make the count cap bind (what each mutation costs
in cells decides that), and raising `maxBatchCells` spends the headroom above.

`maxBatchCells` is counted the way Spanner counts a mutation. A written column costs one cell for
the table plus one for every secondary index that contains it — as a key column or as a `STORING`
column, since both rewrite an index entry — and a delete costs one plus the table's index entries.
The index part is a property of the schema, so the sink reads it from the database's `INFORMATION_SCHEMA` once, when the writer opens.
The read covers every visible user schema and keeps the schema in each table's identity, so equal short table names in different schemas receive independent weights.
GoogleSQL names match case-insensitively, while PostgreSQL catalog names preserve the distinction created by quoted identifiers.
`Mutation.getTable()` carries a native data-API name rather than SQL syntax, so a named-schema serializer supplies the decoded `schema.table` catalog name without backticks or double quotes.
That read needs `spanner.databases.select` as well as write access.
On a wide row that count is a better proxy for the request's size than a mutation count is, which is why the sink keeps it rather than counting mutations alone.

Two consequences worth knowing:

- **A table the sink did not see is counted without its index entries** — one created after the job started, or one hidden from the writer's database role.
  That undercounts, and the default `maxBatchCells` of 5,000 is deliberately 16 times under the 80,000 ceiling so the undercount has room.
  Raising the limit toward 80,000 removes that room.
- **The byte limit is an estimate.** The client library exposes no public way to size a `Mutation`
  as it goes on the wire, so the sink adds up the values it can see and ignores framing — about
  sixty bytes a mutation, measured — and so it reads low. The default of 1 MiB sits 100 times under
  the 100 MiB limit, which is the room the estimate is allowed to be wrong in.
  One value type is *not* counted as itself: a `BYTES` column is counted at its **base64** length,
  because a Spanner value travels inside a `google.protobuf.Value`, which has no bytes kind. That
  was measured, not assumed — 83,886,080 raw bytes arrived as 111,852,884, four thirds of
  themselves. Counting the raw length made the estimate read a quarter low for a `BYTES`-heavy
  batch, which is more than the room above once `maxBatchBytes` is raised toward its ceiling.

The defaults are Apache Beam's, and Beam batches for `Commit` rather than for batch write — which is
where the commit-shaped 80,000 entered this connector. They sit far under every reading of every
limit all the same.

There is no primary-key sorted batching. Apache Beam defaults its grouping factor to 1 — which
skips its sort — for unbounded input, and a streaming sink's per-checkpoint batches do not amortize
one.

[ADR-0077]({{< param BookRepo >}}/blob/main/docs/adr/0077-batch-limits-are-counted-in-index-aware-cells-read-once-at-open.md)
carries the measurements and the declined alternatives.

### Sink metrics

Registered on the sink writer's metric group.

| Metric | Type | Meaning |
|---|---|---|
| `numRecordsSend` | counter (Flink standard) | Records handed to the service. Counted once per record, never again on a retry |
| `numBytesSend` | counter (Flink standard) | Their estimated size |
| `numRecordsSendErrors` | counter (Flink standard) | Records routed to the failure handler, whether the serializer rejected them or the service refused the mutation |
| `recordsSkipped` | counter | Records the serializer returned `null` for |
| `mutationsRetried` | counter | Mutations re-sent after a transient failure, one per mutation per re-send. This is the sink's retry volume, and it exists here because the retry loop does |
| `batchesSent` | counter | Batch write requests, first attempts and re-sends alike |
| `bufferedMutations` | gauge | Mutations held for the next flush |
| `bufferedCells` | gauge | Their cost in the cells `maxBatchCells` counts, index entries included |
| `bufferedBytes` | gauge | Their estimated size |
| `errorClass.CODE.errors` | counter | Failed writes by status code, `CODE` being a gRPC status name or `UNCLASSIFIED` |

Two of these mean something here that they cannot mean on the sibling sinks. `mutationsRetried` and
the transient half of `errorClass.CODE.errors` are visible because this connector performs its own
retries — on the connectors whose SDK retries internally, the same work happens out of sight and
only the give-ups are counted. Read `bufferedCells` beside `bufferedBytes` to see which of the three
batch limits is actually firing, and therefore which knob to move.

There are no per-destination counters. The sink writes one database but any number of its tables, so
the meaningful cut would be per table — and its cardinality is the serializer's to decide, not a
bill the connector should sign on your behalf.

`currentSendTime` is deliberately unset: a batch write's latency covers a whole request of unrelated
mutations, so attributing it to records would say nothing an operator can act on.

### Batch source metrics

Registered on the split enumerator's group, on the coordinator, and on the source reader's group, on
each subtask.
The enumerator's counters count for as long as the JobManager leads the job: an enumerator that a failover or a restart builds adds to the counters the first one registered, and the enumerator's gauges read the enumerator now running.
A JobManager failover, or a JobManager that loses and regains leadership, starts the counters again from zero.

| Metric | Type | Meaning |
|---|---|---|
| `readsPlanned` | counter | Planning calls that completed: one each time an enumerator's planning call completes, none for one that restored the plan, so a restore shows as the counter not moving. A checkpoint that starts after a rise records the plan unless the job restarts first, so once such a checkpoint has completed with no restart in between, a further rise means the plan was recomputed; in a run started from a savepoint or a checkpoint that recorded the plan, any rise does. Inside a `HybridSource`, each sub-source that plans adds its own rise |
| `splitsAssigned` | counter | Partition splits handed to a reader |
| `splitsReturned` | counter | Partition splits a failed reader gave back, to be handed out again |
| `unassignedSplits` | gauge (Flink standard) | Partition splits nobody holds yet |
| `numRecordsIn` | counter (Flink standard) | Records handed downstream |
| `rowsRead` | counter | Input rows accepted from a partition into fetch batches, including rows whose deserializer emitted no output. A look-ahead row deferred or discarded before batch acceptance is not counted |
| `recordsSkipped` | counter | Input rows whose deserializer call returned successfully without emitting output |
| `partitionsReread` | counter | Partitions opened again from their start after a wake-up cancelled them part-way. Non-zero means some rows were delivered twice by a run that never failed |

There is no bytes-read counter and no rows-remaining gauge. The client hands over a decoded `Struct`
and says nothing about what it cost on the wire, so any byte figure would be this connector's
arithmetic wearing the look of the quantity Spanner bills for; and a partition is an opaque token, so
nothing knows how many rows are left inside one.

### Change Streams source metrics

Registered on the split enumerator's coordinator group and on each source reader's group.
The enumerator's counters count for as long as the JobManager leads the job: an enumerator that a failover or a restart builds adds to the counters the first one registered, and the enumerator's gauges read the enumerator now running.
A JobManager failover, or a JobManager that loses and regains leadership, starts the counters again from zero.

| Metric | Type | Meaning |
|---|---|---|
| `splitsAssigned` | counter | Change Stream partition queries handed to readers |
| `splitsReturned` | counter | Partitions returned by failed readers for reassignment |
| `unassignedSplits` | gauge (Flink standard) | Scheduled partitions no reader holds yet |
| `changeStreamPartitionsDiscovered` | counter | Child partition tokens first accepted into the coordinator ledger; an enumerator that rebuilds its ledger after a restart, from scratch or from an older checkpoint, counts the tokens it accepts again |
| `unassignedChangeStreamPartitionLagMillis` | gauge | Wall-clock lag of the oldest scheduled partition no reader owns, or zero when none are scheduled |
| `changeStreamPartitionLedgerEntries` | gauge | Unfinished partition entries retained by the coordinator |
| `changeStreamFinishedParentProofs` | gauge | Finished-parent split-id proofs still needed by created children |
| `numRecordsIn` | counter (Flink standard) | Output records the deserializer handed downstream |
| `recordsSkipped` | counter | Data-change records for which the deserializer returned successfully without emitting output |
| `changeStreamRecordsFilteredByTable` | counter | Data-change records removed by table filters before deserialization |
| `changeStreamRecordsSkippedWithoutChange` | counter | Data-change records skipped because column projection left no reported non-key values |
| `changeStreamColumnOccurrencesFiltered` | counter | Column metadata and old/new value members removed from records passed to the deserializer |
| `changeStreamQueriesStarted` | counter | TVF partition queries opened in this reader subtask, including restored reopens |
| `activeChangeStreamQueries` | gauge | TVF partition queries currently open in this reader subtask |
| `queuedChangeStreamPartitions` | gauge | Assigned partitions waiting for a query slot in this reader subtask |
| `queuedChangeStreamPartitionLagMillis` | gauge | Wall-clock lag of the oldest assigned but unopened partition, or zero when none are queued |
| `missedHeartbeatIntervals` | gauge | Maximum whole heartbeat intervals since any active non-initial partition query last returned a record |
| `lastChangeStreamRecordWaitMillis` | gauge | Wall-clock time spent waiting for the most recently returned non-heartbeat result |
| `longestChangeStreamRecordWaitMillis` | gauge | Longest wall-clock wait for a returned non-heartbeat result in this reader task attempt; starts at zero after each restart and never decreases within the attempt |
| `currentEmitEventTimeLag` | gauge (Flink standard) | Time between the latest emitted record's commit timestamp and now, frozen at the idle-start time while the subtask is idle |
| `watermarkLag` | gauge (Flink standard) | Time between the current source watermark and now, frozen at the idle-start time while the subtask is idle |
| `sourceIdleTime` | gauge (Flink standard) | Time since this source subtask last became idle, or zero while active |

Heartbeats move the coordinator-owned source watermark without incrementing `numRecordsIn`.
Child-partitions records and query-completion signals are coordinator events, so neither counter treats them as user records.
Table-filtered records and records skipped without a projected change advance partition progress but do not increment `numRecordsIn` or `recordsSkipped`.
`changeStreamColumnOccurrencesFiltered` counts one occurrence for removed `columnTypes` metadata and one for each removed member in each old or new value object, and counts only records passed to the deserializer.
The connector does not register its own copies of the standard metrics: the Flink source runtime derives the metrics available in that Flink version from the commit timestamps and source watermarks the reader emits.
No metric uses a partition token as a label, because split and merge would make those labels unbounded.

Read the query and lag metrics together:

- If aggregate `activeChangeStreamQueries` reaches `source parallelism * maxConcurrentQueriesPerSubtask` while queued or unassigned lag grows, increase source parallelism or the per-subtask bound after checking subtask resources.
- If active query counts remain uneven after restoring at a new parallelism, check split redistribution and stalled readers before adding capacity.
- Queued partitions beside a free query slot indicate an unhealthy reader scheduling or backpressure path.
- Unassigned partitions beside free reader query slots indicate an unhealthy split-request or coordinator assignment path.
- The partition-ledger gauge should follow current unfinished topology rather than job age; growth without corresponding active, queued, or unassigned work points to partitions that are not completing.
- Finished-parent proofs are transient fan-in dependencies; a sustained count means created children are still waiting for other parents to finish or, with `PartitionHandoff.AFTER_CHECKPOINT`, for a checkpoint taken after them to complete.
- Alert before either partition-lag gauge approaches the configured Change Streams retention period.

Changing `maxConcurrentQueriesPerSubtask` changes the capacity of each running reader.
Changing source parallelism requires a restart from a checkpoint or savepoint so Flink can redistribute split ownership.
TaskManager slots supply resources for that parallelism but do not redistribute queries themselves.
The connector exposes these capacity signals but does not change operator parallelism automatically.

### Client-library metrics

The Spanner client measures its own RPCs, and by default it exports those measurements only to Cloud Monitoring.
With `exportClientMetricsToFlink(true)` on any of the three builders (`client-metrics.export-to-flink` in SQL), each component that builds a client also reports them on its own metric group, so every configured Flink metric reporter sees them.
The client records them into an OpenTelemetry instance the connector supplies, which adds each value straight into a Flink counter; the connector sends nothing to Cloud Monitoring or any other service on their behalf.

Each RPC method gets a `rpcMethod.METHOD` subgroup, where `METHOD` is the method name without its `Spanner.` prefix.
A reporter that reads group variables as tags (Prometheus, Datadog, OTLP) sees the method as a tag on one metric name, as it sees `CODE` under `errorClass`.
Each component registers the methods its client calls when it opens, so a method it has not used yet reads zero; the enumerators register once per enumerator metric group, as the paragraph after the tables explains:

| Component | Methods |
|---|---|
| Sink writer | `CreateSession` (the database handle's session), `ExecuteStreamingSql` (the dialect and the schema the cell weights read), `BatchWrite` |
| Batch source split enumerator, on the coordinator | `CreateSession`, `BeginTransaction` (the snapshot), `ExecuteStreamingSql` (the index and key columns a Table index scan resolves), `PartitionQuery`, `PartitionRead` |
| Batch source reader, on each subtask | `ExecuteStreamingSql` (a query partition), `StreamingRead` (a table-read partition) |
| Change Streams split enumerator, on the coordinator | `CreateSession`, `ExecuteStreamingSql` (the dialect and the stream's metadata) |
| Change Streams reader, on each subtask | `CreateSession`, `ExecuteStreamingSql` (the dialect and each partition query) |
| Table lookup, synchronous or asynchronous | `CreateSession`, `StreamingRead` (each key), `ExecuteStreamingSql` (once when it opens, for a [coarse timestamp key]({{< relref "docs/connectors/table/spanner" >}}#lookup-behavior)) |

| Metric | Type | Meaning |
|---|---|---|
| `rpcMethod.METHOD.operations` | counter | RPC calls the client completed, successful or not; a call spans the retries the client makes within it, and a stream the client resumes is a new call |
| `rpcMethod.METHOD.operationTimeMillis` | counter | their total duration in milliseconds, the retries and backoff within a call included |
| `rpcMethod.METHOD.attempts` | counter | RPC attempts the client sent, retries included |
| `rpcMethod.METHOD.attemptTimeMillis` | counter | their total duration in milliseconds, as the client observed it |
| `rpcMethod.METHOD.attemptsWithGfeTiming` | counter | attempts whose response carried the Google front end's server timing; the denominator of `gfeTimeMillis` |
| `rpcMethod.METHOD.gfeTimeMillis` | counter | their total time from the Google front end receiving the RPC to reading the first byte of the response, in milliseconds |
| `rpcMethod.METHOD.gfeConnectivityErrors` | counter | attempts whose response carried no Google front end timing, which the client counts as not having reached the Google network. Not recorded on a DirectPath connection |
| `rpcMethod.METHOD.attemptsWithAfeTiming` | counter | attempts whose response carried the Spanner API front end's server timing; the denominator of `afeTimeMillis` |
| `rpcMethod.METHOD.afeTimeMillis` | counter | their total time from the Spanner API front end receiving the RPC to starting its response, in milliseconds |
| `rpcMethod.METHOD.afeConnectivityErrors` | counter | attempts whose response carried no Spanner API front end timing. The client records neither AFE series when `SPANNER_DISABLE_AFE_SERVER_TIMING` is `true` |

Latencies arrive as a count and a millisecond sum, so a backend divides the rate of the sum by the rate of the count for the mean over any window.
Only those two are kept, not percentiles, buckets or extremes, which keeps every series a monotonic counter that any reporter can rate.
The operation and attempt counts are the client's own counters; the client records each operation and attempt latency at the same point, so those histograms' counts are not reported again.

Every attribute the client attaches other than the method (status, client id, DirectPath use) is ignored, so a component reports ten series per method whatever it reads or writes.
Failures by status are what `errorClass.CODE.errors` already counts on the sink.
The client makes no retry within a `BatchWrite`, `ExecuteStreamingSql` or `StreamingRead` call, so their `attempts` equal their `operations`.
That does not mean nothing is retried: a batch the sink re-sends is a new operation, and when one of the two streaming reads fails with a retryable status at a point it can safely resume from, the client waits and resumes the stream, from the last resume token it received if there is one, as a new operation, so the wait is in no series.
A Change Streams partition query is therefore one operation per stream it opens, and adds to `operationTimeMillis` only when that stream ends.

The client adds to the counters as it records, so a report reads the totals up to that moment: the attempt series move as each RPC attempt ends, and the operation series as each operation ends.
A count and its sum are added separately, so a report taken while the client records can see one value more in one of them; over a rate window the difference vanishes.
A method the client reports and the component did not register is logged once by that component, at `WARN`, and is not reported.
An enumerator's metric group outlives the enumerator: a failover or a restart builds the next enumerator on the same group, where a second registration of a name would be refused.
So the series are registered once per group and every later enumerator records into them, and they keep counting across such a reset, under the default and the adaptive scheduler alike, as the [source's other enumerator metrics](#batch-source-metrics) do.
The client's gRPC-layer metrics record only into an OpenTelemetry SDK instance, so they go to Cloud Monitoring alone.

**Against the emulator the client records nothing**, whatever its metrics provider: the emulator endpoint puts it in its emulator mode, so the series are registered and stay at zero.

**Exporting to Flink does not stop the export to Cloud Monitoring.**
The client keeps its built-in Cloud Monitoring tracer beside the one this option adds.
`exportClientMetricsToCloudMonitoring(false)` (`client-metrics.export-to-cloud-monitoring = 'false'`) removes it from the components' clients, whether or not anything is exported to Flink.
Each client that takes part runs an exporter of its own, and closing the client stops it after a final export, waiting at most 10 seconds for it; turning the option off keeps the components' clients out of the export.
The option only ever turns the export off, so the client's own `SPANNER_DISABLE_BUILTIN_METRICS` environment variable still applies when the option is left alone.

## OpenTelemetry tracing

The Spanner client can record OpenTelemetry spans for the calls the connector makes through it.
`enableOpenTelemetryTracing()` on `SpannerSink.builder()`, `SpannerSource.builder()` or `SpannerChangeStreamSource.builder()` turns that on for that sink or source, and `'opentelemetry-tracing.enabled' = 'true'` on a [`spanner` table]({{< relref "docs/connectors/table/spanner" >}}) turns it on for every direction the table is used in.
Left unset, the client records nothing into an OpenTelemetry instance, even when an OpenTelemetry Java agent is attached: the connector hands it the no-op one.
An agent's own instrumentation of gRPC channels is outside this setting, and the connector does not govern it.

### Where the instance comes from

Without an argument, the client records into the global OpenTelemetry instance of each TaskManager, which `GlobalOpenTelemetry.get()` returns there.
An [OpenTelemetry Java agent](https://opentelemetry.io/docs/zero-code/java/agent/) attached to the TaskManager JVMs provides that instance, and so does code that registers a global SDK on the TaskManager before the job's Spanner components start.
`enableOpenTelemetryTracing(OpenTelemetrySupplier)` records into an instance the job supplies instead; `OpenTelemetrySupplier` is in the `io.github.flink.gcp.connector.base.tracing` package of `flink-connector-gcp-base`.
The tracing page describes [what either choice requires]({{< relref "docs/connectors/tracing" >}}#where-the-instance-comes-from) of the job, which is the same for every connector.

Each component that opens a client on the TaskManager calls the supplier once, as it starts, and fails to start if the instance has a no-op tracer provider, which is what the global instance is when no agent is attached and nothing registered one.
Those components are the sink's writer, the reader of either source and the table's lookup function, and a `FULL` lookup cache, which calls it when the lookup opens and once more for each load.

The connector traces nothing on the JobManager.
The bounded source plans its read there and the Change Streams source coordinates its partitions there, where the instance the job configures for its TaskManagers need not exist, so their clients are given the no-op instance whether or not tracing is enabled, and neither calls the supplier.

The SQL connector jar relocates the OpenTelemetry API, so neither an agent nor an SDK outside the jar can reach the instance its client would record into.
The option and the builder methods are refused there when the job is planned; use the plain `flink-connector-gcp-spanner` artifact with its dependencies for tracing.
A [Pub/Sub dead-letter queue]({{< relref "docs/connectors/datastream/pubsub" >}}#dead-lettering-to-a-pubsub-topic) set as the sink's failure handler does not follow the sink's setting; it has a switch of its own.

### Other Spanner clients in the same class loader

The client library sends its spans either to OpenCensus or to OpenTelemetry.
It holds that choice in a static field, so every Spanner client whose `SpannerOptions` class comes from the same class loader shares it, and once made it does not change.
Building a plain `SpannerOptions` makes the choice, and makes it OpenCensus unless the library's own Cloud Trace export, described below, is on.

The connector chooses OpenTelemetry before it builds any client, whether or not tracing is enabled, so that a job without tracing cannot leave a later one unable to use it.
That affects a job whose own code also uses the Spanner client, and jobs that share a class loader because the client is in Flink's `lib/` directory:

- **Spanner clients the job opens itself** record into OpenTelemetry once the connector has opened a client, into the instance set on their options or else the global one, and no longer into OpenCensus.
- **A job that built `SpannerOptions` first** has made the choice OpenCensus.
  A component with tracing enabled then fails to start and says so, before it calls the supplier; call `SpannerOptions.enableOpenTelemetryTraces()` before that code builds its options.
  With tracing off the connector works under either choice; under OpenCensus its clients' spans go there, as they did before the connector had this option.

### The spans the client records

The spans are the client library's, and their names and attributes may change with it.
It records `CloudSpannerOperation.BatchWrite` for a writer's batch, `CloudSpannerOperation.ExecuteStreamingRead` for a table or index read, a lookup's included, `CloudSpannerOperation.ExecuteStreamingQuery` for a query, a Change Streams partition's and the connector's own metadata queries included, and `CloudSpannerOperation.CreateMultiplexedSession` for the session a client creates.
Some of them are children of a `CloudSpanner.ReadOnlyTransaction` or `CloudSpanner.ReadWriteTransaction` span.
It records none for the calls that partition a read, so planning a `FULL` cache's load shows its session and not its partitioning.
A Change Streams query stays open for as long as its partition is read, and its span ends with it.

The library's environment variables still apply to the connector's clients.
`SPANNER_ENABLE_API_TRACING=true` adds a span for each RPC the client sends, `SPANNER_ENABLE_EXTENDED_TRACING=true` adds the SQL text of queries to their spans, and `SPANNER_ENABLE_END_TO_END_TRACING=true` asks Spanner for server-side spans.
`SPANNER_ENABLE_BUILTIN_TRACING=true` makes the library export to Cloud Trace by itself the spans of a client whose OpenTelemetry instance has tracing disabled, and ask Spanner for server-side spans.
Every connector client without tracing is such a client, those on the JobManager included, and a global instance the job registered receives no spans from it.
The library applies the variable only where it can use it, so not to a client without credentials or with an `endpoint` or an `emulatorEndpoint`.
The library turns this export off by itself where it cannot make its own spans current, and names an attached OpenTelemetry Java agent as an example; it logs a warning then, and the spans go nowhere.
Enable the connector's tracing to send them to the agent.
The connector sets none of these and has no option for them.

The sampler of the instance decides which spans are recorded and exported, and the spans carry resource names, so review what an exporter sends before pointing it at a shared backend.
The connector adds no spans of its own.

The same instance also receives the metrics the library records through it when code in the job calls `SpannerOptions.enableOpenTelemetryMetrics()`, and the gRPC channel-pool metrics.
With tracing off, the no-op instance drops both for the connector's clients, where the library would otherwise send them to the global instance.
The [client-library metrics](#client-library-metrics) above do not use it and are unaffected.

## Testing

Coordinator-event unit tests reject null child entries at construction, accept immutable child lists, and verify that defensive copying preserves child order and duplicates.

Functional coverage runs against the [Cloud Spanner emulator](https://github.com/GoogleCloudPlatform/cloud-spanner-emulator) in testcontainers over both dialects.
The sink tests drive the production writer-creation path, so the client, schema read, and batch write are the real ones.
The Change Streams tests run the production source through a MiniCluster across schema and value-capture changes, and separate failover jobs require complete at-least-once output after recovery in both dialects.
The gated real-GCP class adds the service-only acceptance: both physical result shapes, metadata and retention discovery, explicit-column warnings, exclusion-option logging, a start before stream creation, checkpoint restart, savepoint restore, heartbeat watermarks, service-created child partitions, expired-state failure, and explicit fallback.

The emulator image is pinned separately from the other connectors' `google-cloud-cli` bundle: the
Spanner emulator implements the `BatchWrite` RPC only from v1.5.31, and the bundled one predates it,
so this sink's entire write path would answer `UNIMPLEMENTED` against it.

### Emulator deviations

An emulator is a convenience for fast feedback, never evidence about the service. Where the two
disagree, the service decides. Known deviations, and what covers them instead:

| Deviation | Consequence |
|---|---|
| One read-write transaction at a time | Tests that write concurrently serialize. The `ABORTED` the emulator answers with is classified transient, so the sink retries through it |
| No IAM | Neither `PERMISSION_DENIED` nor the `spanner.databases.select` requirement of the schema read is exercised. The gated real-GCP suite ([#224]({{< param BookRepo >}}/issues/224)) reads the schema over real credentials, but holds `roles/spanner.editor`, so a refusal is still not exercised anywhere |
| Rejection statuses are the emulator's | The table above was measured against the emulator, and **every row of it is now confirmed against the service** (2026-08-10) — same status, same per-group reporting. The gated suite asserts each row, so a change on either side has to be declared |
| `FLOAT64` / PostgreSQL `FLOAT8` keys accept `NaN` in the emulator | The real service rejects these values in primary and secondary key columns. The float-key emulator test records acceptance in both dialects; the gated float-key read suite checks rejection separately from its numeric-range matrix. PostgreSQL's [type contract](https://cloud.google.com/spanner/docs/reference/postgresql/data-types) states the restriction explicitly |
| The client records no client metrics in its emulator mode | An emulator job reports every `rpcMethod` series at zero. `SpannerClientMetricsITCase` reaches the emulator outside that mode through a test-only switch, so a reporter observes the real client's series for every component; the emulator sends no front-end timing, so both connectivity-error series equal the attempts there. The gated suite observes the front-end timing the service sends |
| A client opened while no emulator listens leaves part of itself open | The open fails with an `IOException`, whose cause says no running emulator was found when the connection is refused, but the client library keeps what it built before its check that an emulator is listening: with default settings, 24 gRPC channels and one `Cloud-Spanner-WatchdogProvider` thread per failed open. A test that keeps opening clients against a stopped emulator, such as a job restarting against it, accumulates them in its JVM. While another client of these connectors keeps the event-loop group they share running in that JVM, the channels keep trying the emulator's address and connect to it once it listens again; once the group has stopped, gRPC can log a `RejectedExecutionException` from them at `SEVERE` as "Uncaught exception in the SynchronizationContext. Panic!", which gRPC catches, so it does not fail the job. Reported upstream as [googleapis/google-cloud-java#15240](https://github.com/googleapis/google-cloud-java/issues/15240) ([#2352]({{< param BookRepo >}}/issues/2352)) |
| The emulator records no transaction tag in a change stream | A tag the sink sets, or a commit's, reads back empty from the emulator (measured 2026-11-07). The emulator does honour the change-stream exclusion, so the emulator test asserts the exclusion and the gated suite asserts the tag |
| The emulator moves a key between partitions outside their lineage | A sequential read of an emulator change stream found 16 of 20 moves of one key going to a partition that does not descend from the previous one (emulator 1.5.59, 2026-11-18); the service keeps a key in its lineage. Per-key order across partitions is therefore measured on the emulator only by classifying each move by lineage, as [#2193]({{< param BookRepo >}}/issues/2193) did |
| A live partition query on the emulator can miss a record | A query reading at the head of the stream occasionally misses a record that a later read returns: a plain client without Flink missed one in 1 of 4 one-minute runs (2026-11-18). An emulator test that asserts completeness while writes race the read can fail for the emulator's reason |
| Change Stream timing and topology are local approximations | Emulator tests prove both dialect adapters and deterministic failover, but do not establish the service's retention boundary, stream-creation boundary, partition topology, or heartbeat timing. The gated suite verifies those boundaries and restore behavior in both dialects; it observed two service-created child partitions at its 5,000-row scale, which is evidence for that run rather than a guaranteed partition count |

### The gated real-GCP suite

Everything above runs in an ordinary build. What only the service can answer runs in a separate,
opt-in suite ([#224]({{< param BookRepo >}}/issues/224)): the rejection statuses and their per-group
reporting, the mutation-cell weights read from the service's own `INFORMATION_SCHEMA` in both
dialects, how many partitions Spanner plans and for which query shapes, and Data Boost end to end.
The source class also verifies named-schema Table API writes, bounded index scans, and synchronous and asynchronous lookups in both dialects without creating another billed instance.
It now verifies Change Streams in both dialects on the same ephemeral instance.
The measured recovery run delivered all 5,000 unique mutation ids after an intentional post-checkpoint failure, with 500 repeated deliveries at the inclusive checkpoint boundary, then restored a savepoint and consumed a mutation written while the job was stopped.
It also verifies that restored readers wait for retention validation, so expired state fails in the coordinator unless an explicit fallback replaces it.
It is also the only place the connector's clients reach the real service.
The suite authenticates those clients through ADC; configured key-file coverage instead verifies runtime loading and the exact non-emulator client settings without opening a service connection.

The suite is opt-in per command rather than per shell: each class carries `@Tag("gated")`, which
every ordinary build excludes, and `just e2e` is the one thing that clears the exclusion. Each class
creates a 100-processing-unit regional Spanner instance in the `STANDARD` edition, uses it, and
deletes it — nothing persistent is provisioned, because an instance bills for as long as it exists.
`STANDARD` is enough, and the suite shows it rather than citing it: the Data Boost tests run on that
instance and read every row, so exercising Data Boost needs no edition upgrade. Instance names carry their creation time, so a run that dies before its teardown
is reclaimed both by the next run and by a scheduled sweep.

## Scope and provenance

The [module README]({{< param BookRepo >}}/blob/main/flink-connector-gcp-spanner/README.md) records implementation status and provenance.
The connector-specific design decisions on this page link to their durable ADRs.

### Not here yet

- `MUTABLE_KEY_RANGE` partition-event records; the Change Streams source supports
  `IMMUTABLE_KEY_RANGE` and rejects another mode at startup.
