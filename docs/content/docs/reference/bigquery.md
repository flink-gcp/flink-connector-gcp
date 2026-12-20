---
title: Flink BigQuery Connector Options
linkTitle: BigQuery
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

# BigQuery options

Every option the BigQuery sink and source take. What each one is *for* is on the
[BigQuery connector]({{< relref "docs/connectors/datastream/bigquery" >}}) page, linked from each
section; the three forms of the Default column are explained
[here]({{< relref "docs/reference" >}}#what-a-default-means).

## `BigQuerySink.builder()`

| Option | Default | What it does |
|---|---|---|
| `writeMethod` | `STORAGE_API_AT_LEAST_ONCE` | Which write path the sink dispatches to at graph construction |
| `table` | **required**, unless `destinationResolver` is set | Writes every record to one fixed table |
| `destinationResolver` | — | Resolves the table per record for every write method |
| `serializer` | **required** | Converts each record into the protobuf row the Storage Write API accepts, or into `null` to skip it |
| `createDisposition` | `CREATE_IF_NEEDED` | Whether a missing destination table is created or fails the job. It does not authorize or deny reconciliation of an existing CDC table. `CREATE_IF_NEEDED` also lets `STORAGE_API_EXACTLY_ONCE` wait out the post-creation propagation window at commit time, so `CREATE_NEVER` opts out of both on that write path |
| `tableCreateOptions` | plain tables | [Creation settings](#tablecreateoptions) for every table the sink creates |
| `tableCreateOptionsProvider` | — | The same, resolved per destination. Overrides `tableCreateOptions` |
| `schemaUpdateOptions` | updates disabled | [What the sink may change](#schemaupdateoptions) about a destination table's schema |
| `failureHandler` | `FailureHandler.failJob()` | What happens to an explicit record-specific routing failure or a row that terminally fails — fail, drop, or dead-letter. The queue behind `sendToDeadLetterQueue(...)` has [options of its own]({{< relref "docs/reference/pubsub" >}}#pubsubdeadletterqueuebuilder) |
| `location` | — | The BigQuery location shared by the destination tables. Setting it avoids the metadata lookup the client library otherwise makes for the destination dataset each time the sink opens a default-stream writer against the service rather than an emulator (a result is reused for ten minutes), a lookup that, when it fails, leaves the client library's short-lived lookup client open, and it locates CDC maximum-staleness jobs; under `FILE_LOADS` it is the location every load job runs in and is recovered under, derived from each job's destination dataset when unset, which needs `bigquery.datasets.get` there — which is what a sink routing to datasets in several regions should rely on |
| `parentProject` | each destination's for CDC; under `FILE_LOADS` *unset ⇒ the project the client library resolves* | The project every BigQuery job of the sink runs in and is billed to: the `FILE_LOADS` load, copy and terminal query jobs, and the statements that manage a CDC table's maximum staleness. Accepted under every write method; Storage Write API writes create no jobs, so it has no effect on them. A restored `FILE_LOADS` commit looks for its previous attempt's jobs in the project its state records ([File loads]({{< relref "docs/connectors/datastream/bigquery" >}}#file-loads)) |
| `serviceAccountKeyFile` | *unset → ADC* | Uses the service account in this JSON key file for every BigQuery client and for GCS staging under `FILE_LOADS`. The file is loaded at runtime and must exist on each TaskManager; rejected with either emulator endpoint |
| `additionalFields` | no additional fields | Appends ordered [additional physical fields]({{< relref "docs/connectors/datastream/bigquery" >}}#additional-physical-fields) after serialization for every write method |
| `cdcOptions` | CDC disabled | Adds [CDC metadata]({{< relref "docs/connectors/datastream/bigquery" >}}#change-data-capture) to non-skipped rows. Requires `STORAGE_API_AT_LEAST_ONCE` and a BigQuery primary key |
| `cdcTableOptions` | primary key undeclared; maximum staleness unmanaged | Applies one [CDC table contract](#cdctableoptions) to every destination. Required with a primary key when a missing table must be created or the reconciliation policy is `RECONCILE` |
| `cdcTableOptionsProvider` | — | The same contract, resolved per destination. Overrides `cdcTableOptions` |
| `cdcTableReconciliationPolicy` | `VERIFY_ONLY` | Verifies without starting adoption or drift repair, or opts into convergence through `RECONCILE`. Either policy resumes a matching pending attempt. Independent of `createDisposition` |
| `defaultStreamOptions` | [defaults](#defaultstreamoptions) | Tuning for `STORAGE_API_AT_LEAST_ONCE`; rejected for the other two |
| `bufferedStreamOptions` | **required** for `STORAGE_API_EXACTLY_ONCE` | [Tuning](#bufferedstreamoptions) for that method; rejected for the other two |
| `fileLoadsOptions` | **required** for `FILE_LOADS` | [Settings](#fileloadsoptions) for that method; rejected for the other two |
| `endpoint` | *unset ⇒ `bigquerystorage.googleapis.com`* | Production endpoint for the Storage Write API connections, reached over TLS with the sink's credentials: a regional or Private Service Connect endpoint, as `host`, `host:port`, `https://host` or `https://host:port`, with port 443 when it is left out. A Storage Write API sink requires `restEndpoint` beside it; under `FILE_LOADS` it has no effect and is accepted only beside `restEndpoint` and `stagingEndpoint`. Rejected with either emulator endpoint. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/bigquery" >}}#regional-and-private-endpoints) |
| `restEndpoint` | *unset ⇒ `bigquery.googleapis.com`* | Production endpoint for the BigQuery API (REST): table creation, schema updates, the CDC table contract, and under `FILE_LOADS` the load jobs and temporary tables. Written as `endpoint` is; required beside `endpoint` under a Storage Write API method and beside `stagingEndpoint` under `FILE_LOADS`. Rejected with either emulator endpoint |
| `enableOpenTelemetryTracing` | *unset ⇒ no spans* | The client library records [OpenTelemetry spans]({{< relref "docs/connectors/datastream/bigquery" >}}#opentelemetry-tracing) for the sink's REST calls into the TaskManager's global instance, or into the one an `OpenTelemetrySupplier` returns. Each Storage Write API writer and each `FILE_LOADS` committer calls the supplier once and fails to start if its instance has a no-op tracer provider. Refused in the SQL connector jar |
| `emulatorEndpoint` | — | Sends the Storage Write API traffic to a BigQuery emulator at `host:port`, over plaintext and without credentials. Rejected under `FILE_LOADS` |
| `emulatorRestEndpoint` | — | The same for table creation, schema updates and the CDC table contract, which go over REST — a transport BigQuery serves on a different port, so the two endpoints are separate |

The two emulator endpoints are for testing against a local emulator and nothing else: both use
plaintext and no credentials, and both are rejected under `FILE_LOADS`, which stages files to Cloud
Storage that no emulator here stands in for. A malformed `host:port` fails in the setter, on the
client, rather than as a connection error after the job is deployed.

Each write method's options object is required by exactly one method and rejected by the others, so
a misplaced one fails when the job graph is built rather than being ignored. See
[Delivery guarantees]({{< relref "docs/connectors/datastream/bigquery" >}}#delivery-guarantees-and-state)
for how the three methods differ, and
[Error handling]({{< relref "docs/connectors/datastream/bigquery" >}}#error-handling) for the
record-failure policies.

## `AdditionalFields`

Ordered physical fields appended after serialization for every write method, set through
`additionalFields(...)`.
The builder call is optional; omitting it adds no physical fields or provider calls.
If CDC is also unconfigured, the configured serializer's schema, descriptor and row bytes remain
unchanged.
Supported types, Java values and row-failure behavior are under
[Additional physical fields]({{< relref "docs/connectors/datastream/bigquery" >}}#additional-physical-fields).

| Option | Default | What it does |
|---|---|---|
| `field` | at least one field is **required** when `AdditionalFields` is built | Appends one named, typed `AdditionalField` in declaration order |

## `CdcOptions`

Experimental ([#706]({{< param BookRepo >}}/issues/706)); the whole CDC surface may change in any
release until the upstream question settles.
CDC metadata for `STORAGE_API_AT_LEAST_ONCE`, set through `cdcOptions(...)`.
The destination table prerequisites, pseudocolumn behavior and configuration example are under
[Change data capture]({{< relref "docs/connectors/datastream/bigquery" >}}#change-data-capture).

| Option | Default | What it does |
|---|---|---|
| `changeTypeProvider` | **required** by `builder(...)` | Returns `UPSERT` or `DELETE` for each non-skipped record |
| `sequenceNumberProvider` | **required** | Returns one to four slash-separated hexadecimal sections, each at most 16 digits, for every non-skipped record |

## `DefaultStreamOptions`

Tuning for `STORAGE_API_AT_LEAST_ONCE`, set through `defaultStreamOptions(...)`. Every knob is
defaulted, so an unconfigured sink uses this table. The three groups configure three distinct
layers — the reasoning, including why `maxInflightRequests` departs from the SDK's own default and
why the pool's caveats are JVM-global, is under
[Tuning]({{< relref "docs/connectors/datastream/bigquery" >}}#tuning).

**Connector batching and recovery budget.**

| Option | Default | What it does |
|---|---|---|
| `maxAppendRequestBytes` | 512 KiB | Serialized-row bytes buffered per destination before an append is issued |
| `recoveryInitialBackoff` | 500 ms | First backoff of the connector's own re-append schedule |
| `recoveryMaxBackoff` | 10 s | Cap that schedule doubles up to, before jitter |
| `recoveryMaxAttempts` | 10 | Attempt cap of that schedule |

**SDK in-stream retries**, applied to retriable append failures before they reach the writer.

| Option | Default | What it does |
|---|---|---|
| `retryInitialDelay` | 500 ms | First retry delay; `0` (gax's own default) means none |
| `retryDelayMultiplier` | 2.0 | Delay multiplier |
| `retryMaxDelay` | 30 s | Delay cap; `0` clamps every retry delay to none |
| `retryMaxAttempts` | 5 | Attempt cap |
| `maxRetryDuration` | 5 min *(the SDK's own)* | Ceiling on retrying one failure across attempts; `0` is the SDK's own value for *no* time limit |

**Connection pool (multiplexing).** JVM-global: the pool is static per (location, credentials,
endpoint) and adopts whichever stream writer is built first.

| Option | Default | What it does |
|---|---|---|
| `maxInflightRequests` | 100 | In-flight append requests per pooled connection. Deliberately not the SDK's 1000 |
| `maxInflightBytes` | 100 MiB *(the SDK's own)* | In-flight append bytes per pooled connection |
| `minConnectionsPerRegion` | 2 *(the SDK's own)* | Starting connection count per pool |
| `maxConnectionsPerRegion` | 20 *(the SDK's own)* | Connection ceiling per pool |

**Writer housekeeping.**

| Option | Default | What it does |
|---|---|---|
| `destinationIdleTimeout` | 1 h | How long a destination may go without records before its stream writer is closed and dropped. Set a very large duration to never evict — up to about 292 years (`Duration.ofNanos(Long.MAX_VALUE)`), the largest the builder accepts |
| `flushInterval` | disabled | Periodic processing-time flush, for streaming jobs running without checkpointing. A mitigation, not a substitute for the guarantee |
| `perDestinationMetrics` | `false` | Register `recordsSend`/`sendErrors` counters per destination table. Off by default because Flink cannot unregister a metric — see [Metrics]({{< relref "docs/connectors/datastream/bigquery" >}}#metrics) |

**Commit order.**

| Option | Default | What it does |
|---|---|---|
| `orderingMode` | `NONE` | `PER_TABLE` commits a table's append requests in the order the subtask sent them, by sending the table's next append only after the previous one has committed or been repaired. A table then has one append in flight at a time, so its throughput is one round trip per `maxAppendRequestBytes` request. For a CDC sink, a request also ends before a row whose primary key it already holds. See [Commit order]({{< relref "docs/connectors/datastream/bigquery" >}}#commit-order) |

**Missing values.**

| Option | Default | What it does |
|---|---|---|
| `missingValueInterpretation` | `NULL_VALUE` | What BigQuery writes into a column whose field is in the row schema but has no value in the row. `DEFAULT_VALUE` writes the column's default expression, or what `NULL_VALUE` writes where it declares none. See [Column default values]({{< relref "docs/connectors/datastream/bigquery" >}}#column-default-values) |
| `missingValueInterpretations` | no overrides | Per-column overrides of `missingValueInterpretation`, keyed by top-level column name |

## `BufferedStreamOptions`

Required by `STORAGE_API_EXACTLY_ONCE` and rejected by the other two methods; every knob is
defaulted, so `builder().build()` means "the defaults". The recovery schedule governs stream
creation, transient re-appends, the restore probe and the committer's flush retries — see
[Exactly-once]({{< relref "docs/connectors/datastream/bigquery" >}}#exactly-once-buffered-streams).

| Option | Default | What it does |
|---|---|---|
| `maxAppendRequestBytes` | 512 KiB | Serialized-row bytes per append request |
| `destinationIdleTimeout` | 1 h | How long a checkpoint-clean destination may go without records before its local appender and writer state are dropped. A later record creates a new buffered stream; the old remote stream is never finalized. Set a very large duration to avoid eviction — up to about 292 years (`Duration.ofNanos(Long.MAX_VALUE)`) |
| `recoveryInitialBackoff` | 500 ms | First backoff of the connector-driven recovery schedule |
| `recoveryMaxBackoff` | 10 s | Cap that schedule doubles up to, before jitter |
| `recoveryMaxAttempts` | 10 | Attempt cap of that schedule |
| `retryInitialDelay` | 500 ms | First delay of the SDK's in-stream retries; `0` (gax's own default) means none |
| `retryDelayMultiplier` | 2.0 | Delay multiplier of that schedule |
| `retryMaxDelay` | 30 s | Delay cap of that schedule; `0` clamps every retry delay to none |
| `retryMaxAttempts` | 5 | Attempt cap of that schedule |
| `maxRetryDuration` | 5 min *(the SDK's own)* | Ceiling on retrying one failure across attempts; `0` is the SDK's own value for *no* time limit |

Unlike the default-stream path these appenders never enter the SDK's connection pool, so there is no
pool-sizing knob here.

**Missing values.**

| Option | Default | What it does |
|---|---|---|
| `missingValueInterpretation` | `NULL_VALUE` | What BigQuery writes into a column whose field is in the row schema but has no value in the row. `DEFAULT_VALUE` writes the column's default expression, or what `NULL_VALUE` writes where it declares none. See [Column default values]({{< relref "docs/connectors/datastream/bigquery" >}}#column-default-values) |
| `missingValueInterpretations` | no overrides | Per-column overrides of `missingValueInterpretation`, keyed by top-level column name |

## `FileLoadsOptions`

Required by `FILE_LOADS` and rejected by the other two methods. Only `stagingPath` has no default —
see [File loads]({{< relref "docs/connectors/datastream/bigquery" >}}#file-loads), which is also
where the daily job and destination-table limits that shape `minCheckpointInterval` are set out.

| Option | Default | What it does |
|---|---|---|
| `stagingPath` | **required** | The `gs://` prefix staged files are written to |
| `stagingEndpoint` | *unset ⇒ `storage.googleapis.com`* | Production Cloud Storage endpoint the staged files are uploaded to and deleted through, reached over TLS with the sink's credentials, written as the builder's `endpoint` is. Requires the builder's `restEndpoint`. With it set, staged files are deleted one request per object, because regional endpoints refuse batch requests. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/bigquery" >}}#regional-and-private-endpoints) |
| `writeDisposition` | `WRITE_APPEND` | How loaded rows land in a table that already holds data: `WRITE_APPEND`, `WRITE_TRUNCATE`, `WRITE_TRUNCATE_DATA`, or `WRITE_EMPTY`. `WRITE_TRUNCATE_DATA` preserves the existing table schema and constraints. Streaming requires `WRITE_APPEND` |
| `tempDataset` | the destination's own dataset | Where leaf, intermediate and aggregate temporary tables go when a table's staged files exceed one load job's limits or replacement rows span staging formats. It must share the final destination's BigQuery location |
| `tempTableExpiration` | 1 day | How long a temporary table lives after a commit attempt creates or extends it; at least 1 hour. A commit left pending longer loads its staged files again. See [File loads]({{< relref "docs/connectors/datastream/bigquery" >}}#file-loads) for how temporary tables are prepared and what a short value costs |
| `minCheckpointInterval` | 2 min | Smallest checkpoint interval accepted in streaming; a shorter one is rejected when the graph is built |
| `maxStagingFileBytes` | 16 MiB | Size at which an open staging file is finished and the next one opened. [File loads]({{< relref "docs/connectors/datastream/bigquery" >}}#file-loads) carries the measurement it comes from and when raising it is worthwhile |
| `maxLoadJobBytes` | 11 TiB | Most staged bytes a commit groups into one load job, whole files at a time, so a larger file still loads alone; 1 GiB through 11 TiB. A destination whose files of one staging format take more than one load job loads through concurrent temporary-table loads and one final copy (one query under `WRITE_TRUNCATE_DATA`). Each commit is planned with the value its files were staged under. [File loads]({{< relref "docs/connectors/datastream/bigquery" >}}#file-loads) carries the measurement and when lowering it is worthwhile |
| `maxOpenDestinations` | 16 | Maximum destination files held open by each writer subtask. Opening another destination finishes and evicts the least recently used file |
| `maxConcurrentCheckpointFinalizations` | 1 | Maximum open staging files each writer finalizes concurrently at a checkpoint or end of input. Accepted values are 1 through 8. It helps only when one writer holds multiple destination files; size rolls, capacity evictions, and idle closes remain serial |
| `stagingUploadChunkBytes` | 4 MiB | Size of the Cloud Storage upload chunk each open staging file buffers. Every open destination file holds one chunk. It must be a multiple of 256 KiB; a larger chunk saves resumable-upload round trips but not transfer time |
| `backgroundStagingUploadEnabled` | `true` | Whether each writer uploads its staging files on a background staging uploader: one thread that sends full chunks and finalizes size-rolled, evicted and idle files while the task thread keeps encoding. [File loads]({{< relref "docs/connectors/datastream/bigquery" >}}#file-loads) says when it helps and with which other option |
| `maxInFlightUploadOperations` | 2 | Upload operations the background staging uploader may hold, queued or running: one full chunk, or a closing file's finalization with its last chunk. Rejected with `backgroundStagingUploadEnabled` false; adds at most that many chunks of upload payload per writer, with no upper bound. 1 measured slower |
| `maxConcurrentDestinations` | 8 | Maximum destination actions executed concurrently by the single committer. Concurrently dispatched actions use worker threads and BigQuery REST clients. A singleton action uses the committer thread until the worker pool has been initialized; later singleton phases reuse that pool. Accepted values are 1 through 64 |
| `maxConcurrentStagingDeleteBatches` | 8 | Cloud Storage delete batches of at most 100 staged files the committer sends at once when it deletes a commit's files; 1 sends one at a time, on the committer thread unless `backgroundStagingDeleteEnabled` is set. Accepted values are 1 through 64. Every deletion counts against the staging bucket's write rate. [File loads]({{< relref "docs/connectors/datastream/bigquery" >}}#file-loads) carries the measurement and the sizing |
| `backgroundStagingDeleteEnabled` | `false` | Whether a commit returns before its staged files are deleted. The deletion still starts only after the commit's jobs have succeeded; the next commit waits for it, and closing the committer waits up to 30 seconds before leaving the rest to the bucket's lifecycle rule |
| `maxPendingFiles` | 10,000 | Maximum finished and open staging files retained by each writer subtask for the next commit. It must be at least `maxOpenDestinations`; reaching it fails the task before another file is opened |
| `destinationIdleTimeout` | 1 min | Time without a record after which an open destination file is finished and its conversion state released |
| `maxSerializedRowBytes` | 15,000,000 B | Largest serialized protobuf row accepted before Avro conversion. A larger row is routed to the failure handler without opening a destination file |
| `stagingFormat` | `AVRO` | The file format rows are staged in. `PARQUET` is opt-in and needs dependencies this connector does not ship — see [File loads]({{< relref "docs/connectors/datastream/bigquery" >}}#file-loads) before selecting it |
| `parquetCompression` | `ZSTD` | How Parquet staging files are compressed. Rejected under `AVRO`. `NONE` is the only value needing no Hadoop runtime, and stages more bytes than Avro does |
| `avroCompression` | `ZSTD` | How Avro staging files are compressed. Rejected under `PARQUET`. `NONE` spends the least writer CPU and stages the most bytes — see [File loads]({{< relref "docs/connectors/datastream/bigquery" >}}#file-loads) for the measured trade-off |
| `zstdLevel` | 3 | zstandard level of every staging file written with zstandard, Avro or Parquet, from -131,072 to 19 but not 0. Negative levels trade bytes for CPU; higher levels allocate a larger native compression context per Avro block or Parquet page. Rejected when the selected codec is `NONE` |
| `loadJobPollInitialBackoff` | 1 s | First backoff between polls of a submitted load, copy, or terminal query job |
| `loadJobPollMaxBackoff` | 5 s, or `loadJobPollInitialBackoff` when longer | Cap of that backoff, before jitter. The longer it is, the later a commit may notice that a long job it waits for has finished. There is deliberately no attempt cap |
| `schemaReconcileInitialBackoff` | 500 ms | First backoff after losing an etag race while reconciling a table's schema |
| `schemaReconcileMaxBackoff` | 10 s | Cap of that backoff, before jitter |
| `schemaReconcileMaxAttempts` | 10 | Attempt cap of the schema reconcile |
| `stagingRetryInitialDelay` | 1 s | First delay of the Cloud Storage client's retries of the calls that upload a staged file. `0` removes every delay, since each later one grows from it. See [Staging retries]({{< relref "docs/connectors/datastream/bigquery" >}}#staging-retries) |
| `stagingRetryDelayMultiplier` | 2.0 | Factor those delays grow by; at least 1.0 |
| `stagingRetryMaxDelay` | 32 s | Cap of those delays; at least `stagingRetryInitialDelay` |
| `stagingRetryMaxAttempts` | 6 | Attempts at one upload call, the first included; 1 turns retries off |
| `stagingRetryTotalTimeout` | 50 s | Wall-clock budget for retrying one upload call, checked between its attempts. `0` sets no time limit |
| `stagingDeleteInitialBackoff` | 1 s | First backoff before the committer sends again the deletions of staged files that failed transiently. See [Staging retries]({{< relref "docs/connectors/datastream/bigquery" >}}#staging-retries) |
| `stagingDeleteMaxBackoff` | 32 s | Cap of that backoff, which doubles; at least `stagingDeleteInitialBackoff` |
| `stagingDeleteMaxAttempts` | 6 | Attempts at deleting one delete batch of up to 100 files, the first included; 1 turns the deletion retries off |
| `perDestinationMetrics` | `false` | Register `recordsSend`/`sendErrors` counters per destination table. Off by default because Flink cannot unregister a metric — see [Metrics]({{< relref "docs/connectors/datastream/bigquery" >}}#metrics) |

## `TableCreateOptions`

Applied by `tableCreateOptions(...)` or `tableCreateOptionsProvider(...)` only when the sink creates
a missing table under `CREATE_IF_NEEDED`.
Partitioning and clustering are **creation only**.
See
[Table auto-creation]({{< relref "docs/connectors/datastream/bigquery" >}}#table-auto-creation).

| Option | Default | What it does |
|---|---|---|
| `timePartitioning(type)` | unpartitioned | Partitions on the ingestion time at the given granularity |
| `timePartitioning(type, field)` | unpartitioned | Partitions on the given `TIMESTAMP`, `DATE` or `DATETIME` column instead. A `DATE` column takes no `HOUR` granularity — BigQuery refuses that table at creation, and only the SQL layer checks it client-side |
| `timePartitioningExpiration` | partitions never expire | How long BigQuery keeps a partition |
| `requirePartitionFilter` | `false` | Makes BigQuery refuse a query on a created table that does not filter on its partitioning. `true` requires time partitioning, and a CDC sink rejects it for the tables it creates |
| `clusteredFields` | not clustered | Clusters on the given columns in precedence order, at most four |
| `description` | no description | The table description. Column descriptions come from the serializer's `TableSchema` instead; see [Table metadata]({{< relref "docs/connectors/datastream/bigquery" >}}#table-metadata) |
| `labels` | no labels | The table labels. Key and value rules are BigQuery's, checked when the table is created; the key `flink_gcp_cdc` is reserved for CDC table provisioning |
| `kmsKeyName` | the dataset's default encryption | The Cloud KMS key that encrypts a created table, as its resource name. Under `FILE_LOADS`, every `WRITE_TRUNCATE` job, including those that fill temporary tables, states the destination's own key instead; an existing table keeps its encryption apart from the `WRITE_TRUNCATE` cases the DataStream page lists |

## `CdcTableOptions`

Experimental ([#706]({{< param BookRepo >}}/issues/706)), with the rest of the CDC surface.
Applied by `cdcTableOptions(...)` or `cdcTableOptionsProvider(...)` to each CDC destination.
The selected reconciliation policy decides whether an existing table is only verified or has its
managed mutable properties converged.
Primary-key drift is always rejected.

| Option | Default | What it does |
|---|---|---|
| `primaryKeyColumns` | undeclared | Declares the unenforced BigQuery primary key. Required when the sink creates a missing table or uses `RECONCILE`; an existing table under `VERIFY_ONLY` may supply its nonempty key from BigQuery metadata |
| `maxStaleness` | unmanaged | Sets and verifies maximum staleness through DDL and `INFORMATION_SCHEMA`. Adds query-job permission, latency, and metadata-query cost. Overrides an earlier `clearMaxStaleness()` call |
| `clearMaxStaleness` | unmanaged | Explicitly removes maximum staleness. Overrides an earlier `maxStaleness(...)` call; omitting both leaves the property unmanaged |

## `SchemaUpdateOptions`

Both flags are off by default, which is what makes connector-driven schema updates opt-in — see
[Schema evolution]({{< relref "docs/connectors/datastream/bigquery" >}}#schema-evolution) for why.
All three write methods accept an enabled options object. On `STORAGE_API_EXACTLY_ONCE` the
reconciliation crosses no stream boundary: the writer reconciles the table schema and reopens its
local appender on the same buffered stream at the same next offset, so neither the stream nor the
committables naming it change.

| Option | Default | What it does |
|---|---|---|
| `allowNewFields` | off | Lets the sink add columns the serializer's schema has and the table lacks |
| `allowFieldRelaxation` | off | Lets the sink relax a `REQUIRED` column to `NULLABLE` |

## `ProtoSchemaOptions`

Passed to `ProtoMessageSerializationSchema.of(...)`. Everything configured is unioned, so a field selected
any of these ways gets the column type. See [Protobuf
messages]({{< relref "docs/connectors/datastream/bigquery" >}}#protobuf-messages),
[JSON columns]({{< relref "docs/connectors/datastream/bigquery" >}}#json-columns) and
[Geography columns]({{< relref "docs/connectors/datastream/bigquery" >}}#geography-columns) — in
particular for why an unmatched *path* is an error while an unmatched *option number* is not.

| Option | Default | What it does |
|---|---|---|
| `columnNaming` | `FIELD_NAME`, each column named as its field is declared | `JSON_NAME` names each column by its field's JSON name, such as `customerId` for `customer_id`; see [Columns named by JSON name]({{< relref "docs/connectors/datastream/bigquery" >}}#columns-named-by-json-name) |
| `deriveRequiredColumns` | off, every non-repeated column `NULLABLE` | Derives `REQUIRED` from each field's presence instead |
| `dropRecursiveFields` | off, a recursive message is rejected | Leaves out each field whose type encloses it, as a BigQuery Avro load does; see [Recursive fields]({{< relref "docs/connectors/datastream/bigquery" >}}#recursive-fields) |
| `jsonFieldPath` / `jsonFieldPaths` | no JSON columns | Maps the message or string field at a dotted path to a `JSON` column |
| `jsonFieldOption` | no JSON columns | Maps every field carrying the given `bool` extension, wherever it appears |
| `jsonFieldOptionNumber` | no JSON columns | The same by extension number, when the generated class is unavailable |
| `geographyFieldPath` / `geographyFieldPaths` | no geography columns | Maps the string field at a dotted path to a `GEOGRAPHY` column |
| `geographyFieldOption` | no geography columns | Maps every string field carrying the given `bool` extension |
| `geographyFieldOptionNumber` | no geography columns | The same by extension number |
| `unsignedIntegersAsSigned` | off, a `uint32` or `fixed32` is written as its unsigned value | Writes a `uint32` or `fixed32` as the signed `int` with the same bits, to match a table loaded from `ProtobufData`'s Avro files; see [Unsigned integers]({{< relref "docs/connectors/datastream/bigquery" >}}#unsigned-integers) |
| `wellKnownTypesAsMessages` | none, each well-known type is one flat column | Expands the listed `Timestamp`, `Duration`, `FieldMask` or wrapper types as `STRUCT`s, to match an existing table; see [Well-known types]({{< relref "docs/connectors/datastream/bigquery" >}}#well-known-types) |

Prefer the extension over the bare number: protobuf's private extension range has no registry, so
the number alone cannot tell your annotation from an unrelated one at the same number.

## `AvroSchemaOptions`

Passed to `AvroRecordSerializationSchema.of(...)`. The two markers exist because Avro has no standard JSON
logical type and nothing that says "this string is a geometry"; there is no annotation-driven form,
because Avro has no field-option mechanism to key off. See
[Avro records]({{< relref "docs/connectors/datastream/bigquery" >}}#avro-records).

| Option | Default | What it does |
|---|---|---|
| `deriveRequiredColumns` | off, every non-repeated column `NULLABLE` | Derives `REQUIRED` for any field that is not a `["null", T]` union |
| `dropRecursiveFields` | off, a recursive record is rejected | Leaves out each field whose record type encloses it, as a BigQuery Avro load does; see [Recursive fields]({{< relref "docs/connectors/datastream/bigquery" >}}#recursive-fields) |
| `jsonFieldPath` / `jsonFieldPaths` | no JSON columns | Maps the string field at a dotted path to a `JSON` column |
| `geographyFieldPath` / `geographyFieldPaths` | no geography columns | Maps the string field at a dotted path to a `GEOGRAPHY` column |

## `JsonDocumentOptions`

Passed to `JsonDocumentSerializationSchema.of(...)`. There is deliberately no nullability option here —
you supply the schema, so a `REQUIRED` column in it is your own statement. See
[JSON records]({{< relref "docs/connectors/datastream/bigquery" >}}#json-records).

| Option | Default | What it does |
|---|---|---|
| `ignoreUnknownFields` | off, an unknown field fails the record | Drops document fields the schema has no column for |
| `normalizeKeysForDefaultLocale` | off, under a default locale such as Turkish a key like `userId` names no column | Normalizes keys for the JVM's default locale: renames those it lower-cases differently from `Locale.ROOT`, so they match their columns under Turkish, Azerbaijani, Lithuanian, or Thai for a key holding a Greek capital sigma |

## `BigQuerySource.builder()`

The bounded source over the Storage Read API. What each option is *for*, and what BigQuery actually
does with the two stream-count knobs, is under
[Source]({{< relref "docs/connectors/datastream/bigquery" >}}#source).

| Option | Default | What it does |
|---|---|---|
| `table` | **required**, unless `query` is set | The table to read. To read a named view, combine it with `materializeViews`; the Storage Read API cannot read the view directly |
| `query` | **required**, unless `table` is set | The explicit-query route: runs this GoogleSQL query first, then reads its result. It can read a view without naming that view as `table`. Billed twice: the bytes the query scans, then the bytes the read session scans |
| `deserializer` | **required** | Emits zero or more non-null output records from each Avro row through a synchronous Flink `Collector`; emitting nothing skips the row |
| `parentProject` | the table's own project | The project the read session belongs to and is billed to. Set it to read a table in another project, such as a public dataset. **Required with `query`**, which names no table to default from and which is billed to it as well |
| `materializeViews` | off | Reads a `table` that turns out to be a view by materializing it: one metadata call each time the source plans, then `SELECT … FROM the_view` and a read of its result. An ordinary table is read directly. Off by default because it costs that call, and because it bills a query nobody wrote. Spelled `viewsEnabled` in the Spark and Dataproc connectors |
| `queryLocation` | **required** with `query` or `materializeViews` | The location the query job runs in. Required although BigQuery would infer one from the tables a query names: the source looks its job up by id, after a lost submission response and under `reuseQueryResultWithin`, and BigQuery scopes a job to (project, location, id), so a look-up that names no location finds a job only in the `US` or `EU` multi-region. `query` or `materializeViews` only |
| `queryResultDataset` | BigQuery's anonymous dataset | Where the query's (or the materialized view's) result lands. Unset, BigQuery writes it into a hidden dataset of its own, expires it after about a day and charges no storage for it. Set, the connector creates a table in this dataset with a one-day expiration, and storage is charged until it expires. `query` or `materializeViews` only |
| `queryResultKmsKeyName` | the result dataset's default key, or the project's default key in the anonymous dataset | The Cloud KMS key that encrypts the query's result, as its resource name. BigQuery keys its result cache by it. `query` or `materializeViews` only |
| `queryPriority` | `INTERACTIVE` | The priority the query job runs at. At `BATCH` the query may wait in BigQuery's query queue longer than an interactive one, up to the project's batch queue timeout, and the read starts only after the query has run. `query` or `materializeViews` only |
| `reuseQueryResultWithin` | off — every plan runs the query | Lets a re-planned job reuse a previous attempt's query job, for attempts within this window: same Flink job name + same query configuration → one query job, so an attempt that re-plans inside the window, after a failover before a checkpoint had recorded the plan, adopts a reusable job it finds under the deterministic ids instead of billing the query again; when it finds none, it submits the query. A redeploy under the same name inside the window also reuses the result — rename the job to force a fresh one. Positive, at most 24 hours. Its deterministic-id jobs carry the job label `flink_gcp_submission`, one value per submission, which tells another attempt's job from this one's own. `query` or `materializeViews` only |
| `selectedFields` | every column | The columns to read, or dotted paths such as `address.city` to fields of a `STRUCT` column. Applied by BigQuery when the session is created, so the rest are neither transferred nor included in the metered bytes-read usage |
| `rowRestriction` | no filter | A BigQuery filter expression — a `WHERE` clause without the keyword — applied before any row is sent. The Table API combines this with any generated SQL prefilter using parenthesized `AND` |
| `snapshotTime` | the table's current contents | Reads the table as of an instant inside BigQuery's time-travel window, seven days by default; an older instant is rejected when the session is created |
| `maxStreamCount` | `0`, BigQuery decides | An upper bound on the read streams the session gets. A cap and never a floor: a small table is read by one stream however many are asked for |
| `preferredMinStreamCount` | `0`, no request | How many read streams to ask BigQuery for. Best effort; must not exceed `maxStreamCount` when both are set |
| `maxRecordsPerFetch` | 10000 | The most rows one fetch hands to the task thread. This independent count bound controls small-row batches and checkpoint cadence |
| `maxBytesPerFetch` | 8 MiB | The target serialized Avro bytes one fetch hands to the task thread. The reader stops before a row would take a non-empty batch over it; one oversized row is emitted alone so the source makes progress |
| `retryMaxAttempts` | 25 | How many consecutive attempts at a read stream the client library may make **without progress** before the read fails. An attempt that delivered rows resets the count; without a bound the client retries for twenty-four hours |
| `serviceAccountKeyFile` | *unset → ADC* | Uses the service account in this JSON key file for the read-session, stream-reading, query, and view-materialization clients. Loaded at runtime; the same key file must exist at this path on the JobManager and every TaskManager. Rejected with either emulator endpoint |
| `endpoint` | *unset ⇒ `bigquerystorage.googleapis.com`* | Production endpoint for the read session and the read streams, reached over TLS with the source's credentials: a regional or Private Service Connect endpoint, as `host`, `host:port`, `https://host` or `https://host:port`, with port 443 when it is left out. `query` or `materializeViews` requires `restEndpoint` beside it. Rejected with either emulator endpoint. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/bigquery" >}}#regional-and-private-endpoints) |
| `restEndpoint` | *unset ⇒ `bigquery.googleapis.com`* | Production endpoint for the query job and the view look-up, written as `endpoint` is. `query` or `materializeViews` only, and required beside `endpoint` there |
| `emulatorEndpoint` | — | Sends the source's read traffic to a BigQuery emulator at `host:port`, over plaintext and without credentials. The whole of it for a `table` source that does not ask for `materializeViews` |
| `emulatorRestEndpoint` | — | The REST half of `emulatorEndpoint`, for the query job and the view lookup. `query` or `materializeViews` only |
| `enableQueryOpenTelemetryTracing` | *unset ⇒ no spans* | The client library records [OpenTelemetry spans]({{< relref "docs/connectors/datastream/bigquery" >}}#opentelemetry-tracing) for the query job and the view look-up into the JobManager's global instance, or into the one an `OpenTelemetrySupplier` returns. The split enumerator calls the supplier when it makes its first REST call and fails the job if its instance has a no-op tracer provider. `query` or `materializeViews` only; refused in the SQL connector jar |
