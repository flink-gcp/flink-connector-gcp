---
title: Flink Firestore Connector Options
linkTitle: Firestore
type: docs
weight: 60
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

# Firestore options

Every option the Firestore source and sink take, and the Datastore-mode source's and sink's.
What each one is *for* is on the [Firestore connector]({{< relref "docs/connectors/datastream/firestore" >}}) page; the three forms of the Default column are explained [here]({{< relref "docs/reference" >}}#what-a-default-means).

The Native-mode sink has no backoff knobs.
The Firestore client library retries a write itself, and the only part of that loop it lets a caller decide is how many attempts a write gets.
See [Retries]({{< relref "docs/connectors/datastream/firestore" >}}#retries).
The Datastore-mode sink owns its retry loop instead, and [`DatastoreWriterOptions`](#datastorewriteroptions) budgets it.

## `FirestoreSource.builder()`

| Option | Default | What it does |
|---|---|---|
| `database` | **required** | The database to read, as `DatabaseDestination.of(project)` for the `(default)` database or `DatabaseDestination.of(project, databaseId)` |
| `deserializer` | **required** | Turns a `DocumentSnapshot` into zero or more records |
| `collectionGroup` | **required**, unless `query` is set | Reads every document of every collection with this id, at any depth, as a partitioned scan. One path segment: no `/`, no leading or trailing whitespace |
| `query` | **required**, unless `collectionGroup` is set | A `FirestoreQueryFactory` building the query to read, as one split. It runs on the JobManager, with the source's client, when the read is planned |
| `select` | every field | Field paths a collection-group scan reads: dot-separated strings, or `FieldPath`s whose segments are literal names, for a field whose name contains a dot or one of `~`, `*`, `/`, `[` and `]`. Repeatable. A query projects in its factory instead |
| `partitionCount` | the source's parallelism | How many partitions a collection-group scan asks the service for; an upper bound the service may answer below; must be `1` for an Enterprise-edition database, which does not partition. Scan only |
| `readTime` | the service's time when the read is planned | The snapshot time every split reads at, truncated to the microsecond. Within the past hour, or with point-in-time recovery a whole minute within the past seven days; the default is good for an hour, so a longer read sets a whole minute. See [One snapshot for the whole read]({{< relref "docs/connectors/datastream/firestore" >}}#one-snapshot-for-the-whole-read) |
| `pageSize` | `500` | Documents one request asks for. A page is held in memory whole, plus up to one page more for each mid-stream retry the client library makes |
| `serviceAccountKeyFile` | *unset ⇒ ADC for the real service* | Service-account JSON key-file path, read by the JobManager when it creates or restores the enumerator and by each TaskManager reader. The job graph contains the path, not the credential contents. Mutually exclusive with `emulatorEndpoint`; see [Credentials]({{< relref "docs/connectors/datastream/firestore" >}}#credentials) |
| `endpoint` | *unset ⇒ `firestore.googleapis.com`* | Production endpoint the source's clients reach over TLS with its credentials: a regional, multi-regional or Private Service Connect endpoint, as `host`, `host:port`, `https://host` or `https://host:port`, with port 443 when it is left out. Mutually exclusive with `emulatorEndpoint`. A client configured with it fails to start where `FIRESTORE_EMULATOR_HOST` is set. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/firestore" >}}#regional-and-private-endpoints) |
| `emulatorEndpoint` | *unset ⇒ the real service, unless `FIRESTORE_EMULATOR_HOST` names a host* | `host:port` of a Firestore emulator (also as `dns:///host:port` or another gRPC `dns` target, or with an `http://` or `https://` scheme, which is removed), which does not partition: a scan against it needs a partition count of one. Without it or `endpoint`, every request goes to the emulator `FIRESTORE_EMULATOR_HOST` names, as the client library would send it, when that variable names one, and the source warns; with it, the variable is ignored, and a warning names both when the variable is set too. See [Credentials]({{< relref "docs/connectors/datastream/firestore" >}}#credentials) |
| `enableOpenTelemetryTracing` | *unset ⇒ no spans* | The readers' client records [OpenTelemetry spans]({{< relref "docs/connectors/datastream/firestore" >}}#opentelemetry-tracing) for every page into the TaskManager's global instance, or into the one an `OpenTelemetrySupplier` returns; unset, every client is given the no-op instance and the global one is never read. Each reader fails to start if its instance has a no-op tracer provider or `FIRESTORE_ENABLE_TRACING` is `false` or `off`. Planning on the JobManager is not traced and never calls the supplier. Refused in the SQL connector jar |

## `FirestoreSink.builder()`

| Option | Default | What it does |
|---|---|---|
| `database` | **required** | The database every write goes to, as `DatabaseDestination.of(project)` for the `(default)` database or `DatabaseDestination.of(project, databaseId)`. Which document is not configured here; the write the serializer returns names its own path |
| `serializer` | **required** | Turns a record into a `FirestoreWrite`, or into `null` to skip it |
| `writerOptions` | [defaults](#firestorewriteroptions) | The throttle, the retry budget and the writer's in-flight bounds |
| `failedWriteHandler` | `FailureHandler.failJob()` | What happens to a write the service terminally refused, or a record the serializer could not turn into one. See [Error handling]({{< relref "docs/connectors/datastream/firestore" >}}#error-handling) for the statuses that reach it |
| `preconditionFailurePolicy` | `FAIL_JOB` | What happens to a write whose `lastUpdateTime` precondition no longer holds. `ROUTE_TO_FAILURE_HANDLER` hands it to `failedWriteHandler` instead, so that handler then decides between failing, dropping and dead-lettering. A `FAILED_PRECONDITION` answering a write without a precondition always fails the job |
| `serviceAccountKeyFile` | *unset ⇒ ADC for the real service* | Service-account JSON key-file path read by each TaskManager writer at runtime. The job graph contains the path, not the credential contents. Mutually exclusive with `emulatorEndpoint`; see [Credentials]({{< relref "docs/connectors/datastream/firestore" >}}#credentials) |
| `endpoint` | *unset ⇒ `firestore.googleapis.com`* | Production endpoint the sink's clients reach over TLS with its credentials: a regional, multi-regional or Private Service Connect endpoint, as `host`, `host:port`, `https://host` or `https://host:port`, with port 443 when it is left out. Mutually exclusive with `emulatorEndpoint`. A client configured with it fails to start where `FIRESTORE_EMULATOR_HOST` is set. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/firestore" >}}#regional-and-private-endpoints) |
| `emulatorEndpoint` | *unset ⇒ the real service, unless `FIRESTORE_EMULATOR_HOST` names a host* | `host:port` of a Firestore emulator (also as `dns:///host:port` or another gRPC `dns` target, or with an `http://` or `https://` scheme, which is removed). Setting it also stops the client looking for credentials. Without it or `endpoint`, every request goes to the emulator `FIRESTORE_EMULATOR_HOST` names, as the client library would send it, when that variable names one, and a writer warns; with it, the variable is ignored, and a warning names both when the variable is set too. See [Credentials]({{< relref "docs/connectors/datastream/firestore" >}}#credentials) |
| `enableOpenTelemetryTracing` | *unset ⇒ no spans* | The writer's client records [OpenTelemetry spans]({{< relref "docs/connectors/datastream/firestore" >}}#opentelemetry-tracing) for its batches into the TaskManager's global instance, or into the one an `OpenTelemetrySupplier` returns; unset, the client is given the no-op instance and the global one is never read. Each writer fails to start if its instance has a no-op tracer provider or `FIRESTORE_ENABLE_TRACING` is `false` or `off`. A dead-letter queue has [its own setting]({{< relref "docs/reference/pubsub" >}}#pubsubdeadletterqueuebuilder). Refused in the SQL connector jar |

## `FirestoreWriterOptions`

Built with `FirestoreWriterOptions.builder()`, passed to `writerOptions(...)`.
Every knob is defaulted, so `FirestoreWriterOptions.defaults()` is the same as not setting options at all.

### Throttling and retries

The rates are per writer subtask: a sink of parallelism `p` starts at `p` times the initial rate.
The client library refuses a rate set while throttling is disabled, and an initial rate above the ceiling, so building the options refuses both.

| Option | Default | What it does |
|---|---|---|
| `throttlingEnabled` | `true` | Whether the client library ramps the write rate up, by half every five minutes. Without it a subtask sends at up to 20,000 operations per second from the start |
| `initialOpsPerSecond` | *unset ⇒ the client library's `500`* | The rate the throttle starts at, **at least `1`**. Below `20`, the library's batch size, it also becomes the size of the batches the writer sends, for good. Only with throttling enabled |
| `maxOpsPerSecond` | *unset ⇒ `10000`, or the initial rate if that is higher* | The rate the throttle ramps up to, **at least `1`** and at least the initial rate. The higher it is, the shorter the [pause that stalls the sink]({{< relref "docs/connectors/datastream/firestore" >}}#a-long-pause-stalls-the-sink). A low ceiling lengthens checkpoints, which wait for every write in flight. Only with throttling enabled |
| `writeMaxAttempts` | `11` | How many attempts the `BulkWriter` gives a write refused with `RESOURCE_EXHAUSTED`, `UNAVAILABLE` or `ABORTED`, the first included: the client library's own ten retries. `1` disables these retries. Each attempt is one `BatchWrite` call, which the transport retries within the settings below |

### Transport retries

These set the transport's retries of each `BatchWrite` call, as the Pub/Sub sink's knobs of the same names set its publish call's.
An unset knob keeps the client library's value for `BatchWrite`.
The library applies these settings to every call the sink's client makes, and that client makes no other call.
Building the sink refuses a maximum shorter than its initial value, counting an unset one as the library's value, because gax would otherwise refuse it with a message naming no option; a zero cap therefore needs a zero initial value beside it.
It also refuses values that add up exactly to gax's own defaults, because the library would treat them as unset.

| Option | Default | What it does |
|---|---|---|
| `retryTotalTimeout` | *unset ⇒ the library's 60 s* | Total budget for a `BatchWrite` call including its retries; `0` is gax's own value for "bound retries by the attempt count instead", and beside a `0` `retryMaxAttempts` it means no retry at all |
| `retryInitialDelay` | *unset ⇒ the library's 100 ms* | Delay before the first retry, at most `retryMaxDelay`; `0` means none |
| `retryDelayMultiplier` | *unset ⇒ the library's ×1.3* | Factor the retry delay grows by |
| `retryMaxDelay` | *unset ⇒ the library's 60 s* | Cap on the delay between retries, at least `retryInitialDelay`; `0` beside a zero `retryInitialDelay` means no delay at all |
| `retryInitialRpcTimeout` | *unset ⇒ the library's 60 s* | Timeout of the first attempt, at most `retryMaxRpcTimeout`; `0` is gax's own value for "let the call run indefinitely" |
| `retryRpcTimeoutMultiplier` | *unset ⇒ the library's ×1.0* | Factor the per-attempt timeout grows by |
| `retryMaxRpcTimeout` | *unset ⇒ the library's 60 s* | Cap on an attempt's timeout, at least `retryInitialRpcTimeout`; `0` beside a zero `retryInitialRpcTimeout` lets every call run indefinitely |
| `retryMaxAttempts` | *unset ⇒ the library's 5* | Cap on a call's attempts, the first included; `0` bounds them by `retryTotalTimeout` alone, and beside a `0` `retryTotalTimeout` it means no retry at all |

### In-flight bounds

| Option | Default | What it does |
|---|---|---|
| `maxInFlightWrites` | `250` | Caps the writes handed to the client library and not yet answered, **at most `500`**: past that many the library queues further writes without bound instead of sending them. The default leaves half the library's slots for failed writes, which hold theirs until the writer replaces its `BulkWriter` |
| `maxInFlightBytes` | `64 MiB` | Caps their size in the request. This is the bound that actually bounds memory, since a document may be up to 1 MiB |
| `maxConsecutiveRejections` | `100` | How many confirmed refusals in a row, with no write applied between them, fail the job after being routed. `-1` removes the bound. `ALREADY_EXISTS` for a create and a routed `FAILED_PRECONDITION` for a conditional write do not count. Matters only beside a dropping `failedWriteHandler` |

### Order per document

| Option | Default | What it does |
|---|---|---|
| `orderingMode` | `NONE` | `PER_KEY` applies writes to one document in the order the subtask received them, holding a write until the document's earlier write is answered. Held writes count against both in-flight bounds; an `add` is never held. See [Delivery guarantee]({{< relref "docs/connectors/datastream/firestore" >}}#delivery-guarantee) |

## `DatastoreSource.builder()`

| Option | Default | What it does |
|---|---|---|
| `database` | **required** | The database in Datastore mode to read, as the Datastore root's `DatabaseDestination.of(project)` for the default database or `DatabaseDestination.of(project, databaseId)` |
| `deserializer` | **required** | Turns an `Entity` into zero or more records |
| `kind` | **required**: exactly one of `kind`, `query` and `gqlQuery` | Reads every entity of this kind, cut into key ranges. The metadata kinds `__namespace__`, `__kind__` and `__property__` are refused |
| `query` | **required**: exactly one of `kind`, `query` and `gqlQuery` | A `com.google.datastore.v1.Query` to read, the Datastore API's protobuf rather than the client library's `Query`. A nearest-neighbour search and a query of a metadata kind are refused. Cut into key ranges when it names one kind and filters only with `EQUAL` and `HAS_ANCESTOR` under `AND`; any other query is one split. See [Reading in Datastore mode]({{< relref "docs/connectors/datastream/firestore" >}}#reading-in-datastore-mode) |
| `gqlQuery` | **required**: exactly one of `kind`, `query` and `gqlQuery` | A GQL query, with literals and without bindings, which the service parses when the read is planned and which is then read by the rules for `query` |
| `namespace` | the default namespace | The namespace the kind or query reads. Blank is refused; leave it unset for the default namespace |
| `splitCount` | estimated from the kind's statistics: one per 64 MiB, at least `12` and at least the source's parallelism, at most `50000` | How many key ranges to ask the client library's splitter for, from 1 to 50,000; an upper bound the sampling may answer below. Refused for a query that cannot be split. See [Key ranges and the split count]({{< relref "docs/connectors/datastream/firestore" >}}#key-ranges-and-the-split-count) |
| `readTime` | the service's time when the read is planned | The snapshot time every split reads at, truncated to the microsecond and in the same window as the Native-mode source's `readTime` |
| `pageSize` | `500` | Entities one `RunQuery` call asks for. A page is held in memory whole |
| `serviceAccountKeyFile` | *unset ⇒ ADC for the real service* | Service-account JSON key-file path, read by the JobManager when it creates or restores the enumerator and by each TaskManager reader. The job graph contains the path, not the credential contents. Mutually exclusive with `emulatorEndpoint`; see [Credentials]({{< relref "docs/connectors/datastream/firestore" >}}#credentials) |
| `endpoint` | *unset ⇒ `datastore.googleapis.com`* | Production endpoint the source's clients reach over TLS with its credentials: a regional, multi-regional or Private Service Connect endpoint, as `host`, `host:port`, `https://host` or `https://host:port`, with port 443 when it is left out. Mutually exclusive with `emulatorEndpoint`. It moves the query splitter's HTTPS calls too. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/firestore" >}}#regional-and-private-endpoints) |
| `emulatorEndpoint` | *unset ⇒ the real service* | `host:port` of a Firestore emulator started with `--database-mode=datastore-mode` (also as `dns:///host:port` or another gRPC `dns` target, or with an `http://` or `https://` scheme, which is removed), which samples no keys for the splitter, so a read against it is never cut into more than one key range. The only way the source reaches an emulator; `DATASTORE_EMULATOR_HOST` never chooses the endpoint |
| `enableOpenTelemetryTracing` | *unset ⇒ no spans* | The readers' client records [OpenTelemetry spans]({{< relref "docs/connectors/datastream/firestore" >}}#opentelemetry-tracing-in-datastore-mode) for every page into the TaskManager's global instance, or into the one an `OpenTelemetrySupplier` returns. Each reader fails to start if its instance has a no-op tracer provider. Planning on the JobManager is not traced and never calls the supplier. Refused in the SQL connector jar |

## `DatastoreSink.builder()`

| Option | Default | What it does |
|---|---|---|
| `database` | **required** | The database in Datastore mode every write goes to, as the Datastore root's `DatabaseDestination.of(project)` for the default database or `DatabaseDestination.of(project, databaseId)`. Which kind is not configured here; the key of the write the serializer returns names it, and must name this project and database |
| `serializer` | **required** | Turns a record into a `DatastoreMutation`, or into `null` to skip it |
| `writerOptions` | [defaults](#datastorewriteroptions) | The batch bounds, the request timeout, the retry budget, the ramp-up throttle and the rejection bound |
| `failedMutationHandler` | `FailureHandler.failJob()` | What happens to a write the service terminally refused, a write whose key addresses another database, or a record the serializer could not turn into a write. See [Refused writes in Datastore mode]({{< relref "docs/connectors/datastream/firestore" >}}#refused-writes-in-datastore-mode) |
| `serviceAccountKeyFile` | *unset ⇒ ADC for the real service* | Service-account JSON key-file path read by each TaskManager writer at runtime. The job graph contains the path, not the credential contents. Mutually exclusive with `emulatorEndpoint`; see [Credentials]({{< relref "docs/connectors/datastream/firestore" >}}#credentials) |
| `endpoint` | *unset ⇒ `datastore.googleapis.com`* | Production endpoint the sink's clients reach over TLS with its credentials: a regional, multi-regional or Private Service Connect endpoint, as `host`, `host:port`, `https://host` or `https://host:port`, with port 443 when it is left out. Mutually exclusive with `emulatorEndpoint`. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/firestore" >}}#regional-and-private-endpoints) |
| `emulatorEndpoint` | *unset ⇒ the real service* | `host:port` of a Firestore emulator started with `--database-mode=datastore-mode` (also as `dns:///host:port` or another gRPC `dns` target, or with an `http://` or `https://` scheme, which is removed). Setting it also stops the client looking for credentials. The only way the sink reaches an emulator; `DATASTORE_EMULATOR_HOST` never chooses the endpoint |
| `enableOpenTelemetryTracing` | *unset ⇒ no spans* | The writer's client records [OpenTelemetry spans]({{< relref "docs/connectors/datastream/firestore" >}}#opentelemetry-tracing-in-datastore-mode) for its commits, confirming lookups and id allocations into the TaskManager's global instance, or into the one an `OpenTelemetrySupplier` returns. Each writer fails to start if its instance has a no-op tracer provider. A dead-letter queue has [its own setting]({{< relref "docs/reference/pubsub" >}}#pubsubdeadletterqueuebuilder). Refused in the SQL connector jar |

## `DatastoreWriterOptions`

Built with `DatastoreWriterOptions.builder()`, passed to `writerOptions(...)`.
Every knob is defaulted, so `DatastoreWriterOptions.defaults()` is the same as not setting options at all.

| Option | Default | What it does |
|---|---|---|
| `maxBatchMutations` | `500` | Caps the mutations in one commit. Datastore documents no count for a non-transactional commit; the default is Apache Beam's ceiling on its adaptive batch size |
| `maxBatchBytes` | `9,000,000` | Caps the protobuf size of one commit request, its project, database and mode fields included, **at most 10 MiB**, Datastore's request limit. A single larger mutation is still sent, alone. A full buffer's heap is a multiple of it, largest for small values ([How the Datastore sink writes]({{< relref "docs/connectors/datastream/firestore" >}}#how-the-datastore-sink-writes)) |
| `requestTimeout` | `60 s` | Timeout of one commit attempt, and of the lookup that checks a `NOT_FOUND`. The client makes one attempt per call; the `recovery*` options own every retry |
| `recoveryInitialBackoff` | `500 ms` | First backoff of the writer's retry loop |
| `recoveryMaxBackoff` | `10 s` | Cap on the backoff, at least `recoveryInitialBackoff`. Backoffs are jittered by ±25% |
| `recoveryMaxAttempts` | `10` | Attempts per commit, the first included; exhausting them fails the job. A write re-sent alone to confirm a refusal gets a budget of its own |
| `throttlingEnabled` | `true` | Whether each writer subtask paces itself with the 500/50/5 ramp-up guidance |
| `throttlingParallelism` | *unset ⇒ the sink's parallelism* | How many subtasks share the ramp-up's starting 500 operations per second. Each subtask's share is at least one per second |
| `maxConsecutiveRejections` | `100` | How many confirmed `INVALID_ARGUMENT` refusals, keys addressing another database, or routed `NOT_FOUND` refusals of an `update` or `updateProperties` in a row fail the job after being routed. An applied commit, or an insert found holding its own entity, ends the run. `-1` removes the bound. `ALREADY_EXISTS` does not count. Matters only beside a dropping `failedMutationHandler` |
| `idAllocationBatchSize` | `1000` | How many ids one `AllocateIds` call fetches, for the `datastore` table sink's tables without a PRIMARY KEY, which write under service-allocated ids. A call of 20,000 was measured to succeed; past about a thousand, a call takes longer in proportion to its size. Unused by a serializer that returns complete keys |
