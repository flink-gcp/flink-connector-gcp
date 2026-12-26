---
title: Flink Spanner Connector Options
linkTitle: Spanner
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

# Spanner options

Every option the Spanner sink and source take. What each one is *for* is on the
[Spanner connector]({{< relref "docs/connectors/datastream/spanner" >}}) page; the three forms of
the Default column are explained [here]({{< relref "docs/reference" >}}#what-a-default-means).

This sink's recovery knobs budget the write retry loop itself, unlike the
[Bigtable]({{< relref "docs/reference/bigtable" >}}) recovery knobs, which budget only table
auto-creation repair.
They are not decoration: the Spanner client library does not retry the batch write RPC at all, so
the sink owns the whole retry loop.
See
[Retries]({{< relref "docs/connectors/datastream/spanner" >}}#retries-belong-to-the-sink).

## Spanner Table API / SQL

The `spanner` factory requires `project`, `instance`, `database`, and `table`.
Unset sink options inherit the corresponding `SpannerWriterOptions` default documented below.
The complete DDL option table, native UUID and other schema mappings, and primary-key behavior are on the [Spanner SQL page]({{< relref "docs/connectors/table/spanner" >}}).

### Table Change Stream readable metadata

These keys are available only when `scan.mode = 'change-stream'`.
Every native metadata type is non-null because every emitted `DataChangeRecord` supplies the field.

| Metadata key | Native type | What it contains |
|---|---|---|
| `commit-timestamp` | `TIMESTAMP_LTZ(9) NOT NULL` | Spanner commit timestamp, preserving nanosecond precision |
| `sequence` | `STRING NOT NULL` | Record sequence within its partition, commit timestamp, and transaction |
| `server-transaction-id` | `STRING NOT NULL` | Spanner server transaction identifier |
| `is-last-record-in-transaction-in-partition` | `BOOLEAN NOT NULL` | Whether this is the transaction's final record in the originating partition |
| `table` | `STRING NOT NULL` | Dialect-aware native table name reported by Spanner |
| `mod-type` | `STRING NOT NULL` | `INSERT`, `UPDATE`, or `DELETE` from the original data-change record |
| `value-capture-type` | `STRING NOT NULL` | Value-capture type carried by the original data-change record |
| `number-of-records-in-transaction` | `BIGINT NOT NULL` | Number of data-change records in the transaction |
| `number-of-partitions-in-transaction` | `BIGINT NOT NULL` | Number of Change Stream partitions containing the transaction |
| `transaction-tag` | `STRING NOT NULL` | Transaction tag, or an empty string when no tag was supplied |
| `system-transaction` | `BOOLEAN NOT NULL` | Whether Spanner identifies the transaction as a system transaction |
| `mod-number` | `INT NOT NULL` | Zero-based position of the mod in the original data-change record; a full-mode update's before and after rows share it |

Use `TIMESTAMP_LTZ(3) METADATA FROM 'commit-timestamp'` with `WATERMARK FOR ... AS SOURCE_WATERMARK()` because Flink rowtime attributes support precision 0 through 3.
Use the native `TIMESTAMP_LTZ(9)` declaration without a watermark when nanosecond precision is required.

## `SpannerSink.builder()`

| Option | Default | What it does |
|---|---|---|
| `database` | **required** | The database every mutation is written to. Which *table* is not configured here — the mutation the serializer returns names its own |
| `serializer` | **required** | Turns a record into a `Mutation`, or into `null` to skip it |
| `writerOptions` | [defaults](#spannerwriteroptions) | The batch limits, the request scheduling and the recovery budget |
| `failedMutationHandler` | `FailureHandler.failJob()` | What happens to a mutation the service terminally refused. See [Error handling]({{< relref "docs/connectors/datastream/spanner" >}}#error-handling) for the two statuses that reach it |
| `constraintViolationPolicy` | `FAIL_JOB` | What happens to a mutation refused for violating a constraint. `ROUTE_TO_FAILURE_HANDLER` hands it to `failedMutationHandler` instead, so that handler then decides between failing, dropping and dead-lettering. See [Error handling]({{< relref "docs/connectors/datastream/spanner" >}}#error-handling) |
| `serviceAccountKeyFile` | *unset ⇒ ADC for the real service* | Service-account JSON key-file path read by each TaskManager writer at runtime. The job graph contains the path, not the credential contents. Mutually exclusive with `emulatorEndpoint`; see [Credentials]({{< relref "docs/connectors/datastream/spanner" >}}#credentials) |
| `endpoint` | *unset ⇒ the client library's default, `spanner.googleapis.com` in Google's default universe* | Sends the writers' clients to a regional or Private Service Connect endpoint over TLS with the configured credentials. Given as `host`, `host:port`, `https://host` or `https://host:port`, 443 when the port is left out, and rejected at the setter otherwise; rejected beside `emulatorEndpoint`. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/spanner" >}}#regional-and-private-endpoints) |
| `emulatorEndpoint` | *unset ⇒ the real service* | `host:port` of a Spanner emulator. Setting it also stops the client looking for credentials. Rejected beside `endpoint` |
| `exportClientMetricsToFlink` | `false` | Reports the client's own per-method RPC metrics on the writer's metric group as `rpcMethod.METHOD.*`, so Flink's metric reporters see them; see [Client-library metrics]({{< relref "docs/connectors/datastream/spanner" >}}#client-library-metrics). Does not stop the Cloud Monitoring export. Against the emulator they stay at zero |
| `exportClientMetricsToCloudMonitoring` | `true` | Whether the writer's client takes part in the client's built-in export of client-side metrics to Cloud Monitoring, each through an exporter of its own that closing the client stops. `false` keeps the client out of the export. `SPANNER_DISABLE_BUILTIN_METRICS` still applies while this is left alone. Beside an `endpoint` other than the service's default host the client library turns the export off itself unless `SPANNER_MONITORING_HOST` names a monitoring host |
| `enableOpenTelemetryTracing` | *unset ⇒ no spans* | The writer's client records [OpenTelemetry spans]({{< relref "docs/connectors/datastream/spanner" >}}#opentelemetry-tracing) for its batches and metadata queries into the TaskManager's global instance, or into the one an `OpenTelemetrySupplier` returns; unset, every client is given the no-op instance. Each writer fails to start if its instance has a no-op tracer provider or other code in its class loader [made the client library use OpenCensus]({{< relref "docs/connectors/datastream/spanner" >}}#other-spanner-clients-in-the-same-class-loader). A dead-letter queue has [its own setting]({{< relref "docs/reference/pubsub" >}}#pubsubdeadletterqueuebuilder). Refused in the SQL connector jar |

## `SpannerWriterOptions`

Built with `SpannerWriterOptions.builder()`, passed to `writerOptions(...)`. Every knob is
defaulted, so `SpannerWriterOptions.defaults()` is the same as not setting options at all.

### Batch limits

A request Spanner refuses is refused as a whole, so these three bound the request the writer builds.
Each has a ceiling of its own, refused at submission — but only `maxBatchBytes`' ceiling marks a
request the service is documented to refuse; the other two are argued rather than measured, and the
connector page says how. The three are **ANDed** — a batch flushes on whichever binds first — so
raising one alone often changes nothing; **`maxBatchCells` and `maxBatchBytes` are the pair that
decides how large a request grows**. The reasoning is under
[Batching]({{< relref "docs/connectors/datastream/spanner" >}}#batching).

| Option | Default | What it does |
|---|---|---|
| `maxBatchCells` | `5000` | Caps the mutation *cells* in one request, **at most `80000`**. A written column costs one cell for the table plus one for every secondary index containing it, so this is **not** a column count — raising it toward the ceiling removes the headroom that keeps an unread schema safe |
| `maxBatchMutations` | `500` | Caps the mutations in one request, **at most `80000`** — a mutation costs at least one cell, so a batch never holds more mutations than cells, and the ceiling is `maxBatchCells`' ceiling for that reason. Set above the *configured* `maxBatchCells` it cannot take effect either, and building the options **logs a warning** to wherever the job's `main` runs. Whether a lower value binds depends on what each mutation costs in cells, not on the two knobs' order |
| `maxBatchBytes` | `1048576` (1 MiB) | Caps the *estimated* size of one request, **at most `104857600`** (100 MiB). Estimated, not measured: the client library exposes no way to size a `Mutation` as it goes on the wire, so framing is ignored and it reads low — the ceiling is a guard against a misconfiguration, not a value to set. A `BYTES` value counts as its base64 length, which is what the service receives. The ceiling is the service's own figure, measured rather than inferred ([#441]({{< param BookRepo >}}/issues/441)): a larger request is refused at exactly `104857600` bytes |

### Request scheduling

| Option | Default | What it does |
|---|---|---|
| `batchWriteTimeout` | `30s` | Bounds one complete `BatchWrite` RPC attempt, including a response stream that reports some groups and then stalls. At least 1 ms. Raise it when larger batches or service load make valid attempts approach the bound, then recompute the retry budget against the checkpoint timeout. This connector, rather than the client library, decides whether to retry the mutations that remain undecided |
| `rpcPriority` | *unset ⇒ `HIGH`* | `LOW`, `MEDIUM` or `HIGH`. Spanner treats an unspecified priority as `HIGH`, so `MEDIUM` is a step down from the default rather than a restatement of it. `LOW` is what a backfill that must not disturb serving traffic wants |

The sink has no commit-delay option.
It writes through `BatchWrite`, and a `BatchWrite` request has no field for Spanner's `max_commit_delay`, which only a `Commit` request carries.

### Change streams and tags

| Option | Default | What it does |
|---|---|---|
| `excludeTxnFromChangeStreams` | `false` | Excludes the sink's writes from every change stream whose `allow_txn_exclusion` option is true. A change stream without that option still records them. See [Change streams and transaction tags]({{< relref "docs/connectors/datastream/spanner" >}}#change-streams-and-transaction-tags) |
| `transactionTag` | *unset ⇒ no tag* | Tags the sink's writes, which change stream data records and Spanner's transaction and lock statistics report. At most 50 ASCII characters from 32 (space) to 126 (`~`), not blank, and not starting with `_`. Spanner truncates a longer tag, replaces any other character with an underscore and removes leading underscores, all without an error, so the builder refuses each |

### Order per row

| Option | Default | What it does |
|---|---|---|
| `orderingMode` | `NONE` | Experimental. `PER_KEY` applies mutations of one row in the order the subtask received them, sending the batch before a mutation whose row it already holds. Reads every table's primary key from `INFORMATION_SCHEMA` when the writer opens, and reads the keys again, once per name, for a table the first read did not list. A mutation whose row cannot be named, such as a key-range delete, is ordered against its whole table. See [Order per row]({{< relref "docs/connectors/datastream/spanner" >}}#order-per-row) |

### Retry budget

Spent on transient failures only, and on the mutations that are still undecided rather than on the
whole batch.

| Option | Default | What it does |
|---|---|---|
| `recoveryInitialBackoff` | `500ms` | The first backoff, at least 1 ms |
| `recoveryMaxBackoff` | `10s` | The backoff cap, at least `recoveryInitialBackoff` |
| `recoveryMaxAttempts` | `10` | Attempts before the job fails. Exhausting the budget fails the job — a sink cannot drop what the service never refused. `batchWriteTimeout` bounds each attempt; the recovery schedule bounds how many attempts the connector makes and the delays between them |

## `SpannerSource.builder()`

The bounded batch source. What each option is *for*, and what Spanner decides rather than the job,
is under [Source]({{< relref "docs/connectors/datastream/spanner" >}}#source).

| Option | Default | What it does |
|---|---|---|
| `database` | **required** | The database to read |
| `readOperation` | **required** | What to read: `SpannerReadOperation.query(...)`, `.read(...)` or `.readUsingIndex(...)`. A query has to be root-partitionable |
| `deserializer` | **required** | Emits zero or more non-null output records from each `Struct` through a synchronous Flink `Collector`; do not retain the collector. Emitting nothing skips the row |
| `timestampBound` | `TimestampBound.strong()` | The snapshot to read at. Only `strong()`, `ofReadTimestamp` and `ofExactStaleness` are accepted; the other two modes are single-use-only and are rejected here |
| `maxPartitions` | *unset ⇒ the service decides* | How many partitions to ask for. A hint the service may ignore, and the emulator ignores outright |
| `partitionSizeBytes` | *unset ⇒ the service decides* | How much data one partition should cover. A hint, like the one above |
| `maxRowsPerFetch` | `1000` | Maximum input rows one fetch hands to Flink's element queue. The fetch returns when this count or `maxBytesPerFetch` is reached |
| `maxBytesPerFetch` | `12 MiB` | Target maximum decoded logical field bytes one fetch hands to Flink's element queue. One row larger than the target is handed over alone |
| `dataBoostEnabled` | `false` | Runs the read on Data Boost's independent compute. Needs `spanner.databases.useDataBoost`, is billed separately, and has a concurrency quota of its own |
| `rpcPriority` | *unset ⇒ `HIGH`* | `LOW`, `MEDIUM` or `HIGH`, applied to the reads that move the rows. `LOW` is what a backfill that must not disturb serving traffic wants. Spanner treats an unspecified priority as `HIGH`, so `MEDIUM` is a step down from the default rather than a restatement of it |
| `directedReadOptions` | *unset ⇒ Spanner routes the reads* | The client library's `DirectedReadOptions`: the replicas or regions every read of the enumerator and the readers goes to, as their clients' default, so a restored job reads by the options it is restored with. Refused when it selects no replica; a region the instance configuration does not have is served elsewhere rather than rejected. Where Spanner serves a partition's read is unmeasured; see [Directed reads]({{< relref "docs/connectors/datastream/spanner" >}}#directed-reads) |
| `serviceAccountKeyFile` | *unset ⇒ ADC for the real service* | Service-account JSON key-file path read by a fresh or restored JobManager enumerator and by every TaskManager reader. The job graph contains the path, not the credential contents. Mutually exclusive with `emulatorEndpoint`; see [Credentials]({{< relref "docs/connectors/datastream/spanner" >}}#credentials) |
| `endpoint` | *unset ⇒ the client library's default, `spanner.googleapis.com` in Google's default universe* | Sends the enumerator's and readers' clients to a regional or Private Service Connect endpoint over TLS with the configured credentials. Given as `host`, `host:port`, `https://host` or `https://host:port`, 443 when the port is left out, and rejected at the setter otherwise; rejected beside `emulatorEndpoint`. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/spanner" >}}#regional-and-private-endpoints) |
| `emulatorEndpoint` | *unset ⇒ the real service* | `host:port` of a Spanner emulator. Setting it also stops the client looking for credentials. Rejected beside `endpoint` |
| `exportClientMetricsToFlink` | `false` | Reports the client's own per-method RPC metrics on the enumerator's and each reader's metric group as `rpcMethod.METHOD.*`, so Flink's metric reporters see them; see [Client-library metrics]({{< relref "docs/connectors/datastream/spanner" >}}#client-library-metrics). Does not stop the Cloud Monitoring export. Against the emulator they stay at zero |
| `exportClientMetricsToCloudMonitoring` | `true` | Whether the enumerator's and readers' clients take part in the client's built-in export of client-side metrics to Cloud Monitoring, each through an exporter of its own that closing the client stops. `false` keeps them out of the export. `SPANNER_DISABLE_BUILTIN_METRICS` still applies while this is left alone. Beside an `endpoint` other than the service's default host the client library turns the export off itself unless `SPANNER_MONITORING_HOST` names a monitoring host |
| `enableOpenTelemetryTracing` | *unset ⇒ no spans* | The readers' clients record [OpenTelemetry spans]({{< relref "docs/connectors/datastream/spanner" >}}#opentelemetry-tracing) for their partition reads into the TaskManager's global instance, or into the one an `OpenTelemetrySupplier` returns; unset, every client is given the no-op instance. Each reader fails to start if its instance has a no-op tracer provider or other code in its class loader [made the client library use OpenCensus]({{< relref "docs/connectors/datastream/spanner" >}}#other-spanner-clients-in-the-same-class-loader). The setting does not cover planning on the JobManager, which never calls the supplier. Refused in the SQL connector jar |

The two fetch bounds control the TaskManager hand-off rather than Spanner partition planning or transport read-ahead.
The byte estimate counts decoded logical content, not JVM object overhead, and may force lazy client values to decode while the row is measured.

## `SpannerChangeStreamSource.builder()`

`@PublicEvolving`: the change-stream API is expected to change at a minor release, announced in the
release notes.
The Change Streams source, unbounded unless `boundedTimestamp` is set.
Its partition lifecycle, checkpoint recovery, and delivery semantics are under [Change Streams source]({{< relref "docs/connectors/datastream/spanner" >}}#change-streams-source).

| Option | Default | What it does |
|---|---|---|
| `database` | **required** | The database containing the change stream |
| `changeStreamName` | **required** | The change stream whose generated read function each partition query calls |
| `deserializer` | **required** | Emits zero or more non-null output records from each `DataChangeRecord` through a Flink `Collector`. Emit synchronously during the call; do not retain the collector |
| `startPosition` | `StartPosition.latest()` | Where a fresh ledger begins. Absolute, latest, and relative start positions resolve once on the coordinator |
| `resumeFallback` | *unset ⇒ fail an expired restore* | Where to restart after restored partition positions fall outside retention. Setting it permits discarding the whole stale partition ledger and can lose the unavailable interval |
| `boundedTimestamp` | *unset ⇒ unbounded* | The last commit timestamp the source reads, inclusive; the source finishes once every partition has been read to it. A start or resume fallback resolving after it fails the source, and a restore must configure the checkpointed bound; see [Bounded reads]({{< relref "docs/connectors/datastream/spanner" >}}#bounded-reads) |
| `absentRetentionFallback` | `7 days` | Retention to assume when `INFORMATION_SCHEMA.CHANGE_STREAM_OPTIONS` has no explicit retention row. It must be longer than the one-minute safety margin used at the moving retention boundary |
| `heartbeatInterval` | `2 s` | Service heartbeat interval, from 1 second through 5 minutes. Heartbeats advance the coordinator's unfinished-ledger source watermark |
| `rpcPriority` | `HIGH` | `LOW`, `MEDIUM`, or `HIGH`, applied to every partition query |
| `directedReadOptions` | *unset ⇒ Spanner routes the queries* | The client library's `DirectedReadOptions`: the replicas or regions every partition query and every coordinator metadata query goes to. Refused when it selects no replica; a region the instance configuration does not have is served elsewhere rather than rejected. See [Directed reads]({{< relref "docs/connectors/datastream/spanner" >}}#directed-reads) |
| `maxConcurrentQueriesPerSubtask` | `8` | Maximum partition queries one source subtask opens concurrently. Source parallelism multiplied by this value is the job's configured capacity, not a published Spanner quota |
| `partitionHandoff` | `AFTER_CHECKPOINT` | When a child partition starts after its parents finish. `AFTER_CHECKPOINT` waits for a checkpoint taken after they finished, which keeps one key's changes in commit order across a partition split or merge at source parallelism above 1; `IMMEDIATE` starts it at once. See [One key's changes across a partition split or merge]({{< relref "docs/connectors/datastream/spanner" >}}#one-keys-changes-across-a-partition-split-or-merge) |
| `firstCheckpointTimeout` | `10 min` | How long the source waits for a completed checkpoint before it logs a warning: a child partition held this long starts without one, and once this long has passed since the source started, the source watermark follows current reader positions and a finished partition is final at once, until a checkpoint completes. Zero waits indefinitely, so a job without checkpointing then never starts a held child and does not advance its watermark before the source ends; a positive value must be at least 1 ms |
| `serviceAccountKeyFile` | *unset ⇒ ADC for the real service* | Service-account JSON key-file path read by the JobManager coordinator and every TaskManager reader when they open. The job graph contains the path, not credential contents. Mutually exclusive with `emulatorEndpoint`; see [Credentials]({{< relref "docs/connectors/datastream/spanner" >}}#credentials) |
| `tableIncludeList` | empty | Java regular expressions for table names to retain. Each expression must match the complete Spanner-reported table name. Mutually exclusive with `tableExcludeList` |
| `tableExcludeList` | empty | Java regular expressions for table names to remove before deserialization. Each expression must match the complete name. Mutually exclusive with `tableIncludeList` |
| `columnIncludeList` | empty | Java regular expressions for `table.column` identifiers to retain. Primary-key columns are always retained. Mutually exclusive with `columnExcludeList` |
| `columnExcludeList` | empty | Java regular expressions for `table.column` identifiers to remove. Primary-key columns are always retained. Mutually exclusive with `columnIncludeList` |
| `skipMessagesWithoutChange` | `false` | Skips a data-change record when column projection removes every non-key value it reported. The default delivers the record with empty projected value objects |
| `endpoint` | *unset ⇒ the client library's default, `spanner.googleapis.com` in Google's default universe* | Sends the coordinator's and readers' clients to a regional or Private Service Connect endpoint over TLS with the configured credentials. Given as `host`, `host:port`, `https://host` or `https://host:port`, 443 when the port is left out, and rejected at the setter otherwise; rejected beside `emulatorEndpoint`. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/spanner" >}}#regional-and-private-endpoints) |
| `emulatorEndpoint` | *unset ⇒ the real service* | `host:port` of a Spanner emulator. Setting it also stops the client looking for credentials. Rejected beside `endpoint` |
| `exportClientMetricsToFlink` | `false` | Reports the client's own per-method RPC metrics on the coordinator's and each reader's metric group as `rpcMethod.METHOD.*`, so Flink's metric reporters see them; see [Client-library metrics]({{< relref "docs/connectors/datastream/spanner" >}}#client-library-metrics). Does not stop the Cloud Monitoring export. Against the emulator they stay at zero |
| `exportClientMetricsToCloudMonitoring` | `true` | Whether the coordinator's and readers' clients take part in the client's built-in export of client-side metrics to Cloud Monitoring, each through an exporter of its own that closing the client stops. `false` keeps them out of the export. `SPANNER_DISABLE_BUILTIN_METRICS` still applies while this is left alone. Beside an `endpoint` other than the service's default host the client library turns the export off itself unless `SPANNER_MONITORING_HOST` names a monitoring host |
| `enableOpenTelemetryTracing` | *unset ⇒ no spans* | The readers' clients record [OpenTelemetry spans]({{< relref "docs/connectors/datastream/spanner" >}}#opentelemetry-tracing) for their partition queries into the TaskManager's global instance, or into the one an `OpenTelemetrySupplier` returns; unset, every client is given the no-op instance. Each reader fails to start if its instance has a no-op tracer provider or other code in its class loader [made the client library use OpenCensus]({{< relref "docs/connectors/datastream/spanner" >}}#other-spanner-clients-in-the-same-class-loader). The setting does not cover the coordinator on the JobManager, which never calls the supplier. Refused in the SQL connector jar |

## `DebeziumEnvelopeFunction.builder()`

The change-stream API is `@PublicEvolving`. Expect changes at a minor release, announced in the release notes.
Use one [adapter per watched table]({{< relref "docs/connectors/datastream/spanner" >}}#debezium-envelopes) from `source.changestream.debezium`.

| Option | Default | Meaning |
| --- | --- | --- |
| `database` | **required** | The source's `DatabaseDestination` supplies the project, instance and database IDs |
| `changeStreamName` | **required** | The stream name written to the envelope |
| `table` | **required** | Native API table name, including its schema where applicable |
| `dialect` | `GOOGLE_STANDARD_SQL` | Table matching and type mapping |
| `imageType` | **required** | Watched columns as a Flink `RowType`. Fields outside `primaryKey` become nullable |
| `primaryKey` | **required** | All primary-key column names in serialization order |
| `jsonFieldPaths` / `uuidFieldPaths` | Empty lists | STRING image paths carrying JSON or JSONB, or UUID respectively |
| `protoTypeNames` / `enumTypeNames` | Empty maps | Image paths to fully qualified PROTO or ENUM type names |
| `generatedColumns` | Empty list | Generated image columns, which must be key parts |
