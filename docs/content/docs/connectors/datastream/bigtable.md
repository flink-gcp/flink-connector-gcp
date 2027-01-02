---
title: Flink Bigtable Connector for the DataStream API
linkTitle: Bigtable
description: "Write Apache Flink streams to Cloud Bigtable, scan its tables, and read its change streams with the DataStream API."
type: docs
weight: 40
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

# Bigtable Connector

Writes a DataStream into Cloud Bigtable, one row mutation per record, at-least-once by default, into a
fixed table or one each record names. Every
option is in the [Bigtable reference]({{< relref "docs/reference/bigtable" >}}); the runnable job is
the [quickstart]({{< relref "docs/quickstart/bigtable" >}}); implementation status is the table in
the module
[README]({{< param BookRepo >}}/tree/main/flink-connector-gcp-bigtable).

{{< java-snippet file="BigtableConnectorOverview.java" tag="bigtable-connector-overview" >}}

## What this connector is for

Bigtable is a wide-column store keyed by a single row key, and what a streaming pipeline usually
wants from it is a materialized view: the latest state per key, or an append-only history of events
under a key that a serving path reads by prefix. The sink is shaped for that — the record decides
its own row key and cells, and the sink's whole job is to get mutations there in bounded memory and
to make a checkpoint mean something.

Two properties of the service shape the design more than anything else. The mutations inside one
`RowMutationEntry` apply atomically to its row, while different entries do not form one atomic
operation. A `setCell` write also carries a **cell timestamp**: a stable explicit timestamp targets the same version after replay, while a regenerated timestamp can add a version.
Aggregate updates have a separate [replay boundary](#delivery-guarantees-and-state).

**By default, submission order is not a same-key last-write-wins guarantee.** The client batches
entries into `MutateRows`, whose contract permits arbitrary application order even between entries
for the same row; concurrent requests are unordered too. A 2026-08-11 real-service campaign observed
zero reversals in 86,196 mirrored same-row pairs inside one request, but that bounded observation
does not replace the contract, and writes to one row that travel in different requests do come back
reordered: measured on 2026-10-29, 200 rows changed five times each ended at an earlier write for
100 or more of them in three of three runs.
`batchElementCountThreshold(1)` only makes concurrent one-entry requests and does not establish
order.
Upstream aggregation avoids this collision only when it emits at most one mutation per key for the entire write, not merely per window.
ADR-0093 records the measurement behind the default.

`BigtableWriterOptions.builder().orderingMode(OrderingMode.PER_KEY)`, passed to the sink builder's `writerOptions`, makes each subtask apply writes to one row in the order it received them.
A row is a row key in one table.
The writer then holds an entry back while an earlier entry for the same row is unanswered, and hands it to the batcher once that entry is applied or routed to the failure handler.
An entry parked for its [solo verdict](#error-handling) or for the [auto-creation repair](#table-auto-creation) keeps its row's turn until its re-submission is answered.
Writes to other rows are not held back.
The order is only as good as the input's: it is the order one subtask received, so the stream must already be ordered per row and keyed by row key before the sink.
A turn ends when the client answers, so an attempt the client abandoned at its own per-attempt timeout and then retried may in principle still be applied after the row's next write.
The mode costs a round trip per held entry.
Measured against the service from one writer outside Google Cloud (2026-10-29), 100 writes to one row took about 17 seconds in `per-key`, against 0.2 seconds without it; 2,000 writes to distinct rows took the same time in both modes, and 200 rows changed five times each took 1 second instead of 0.2, with every row at its last write.
Held entries count against `maxInFlightEntries` and `maxInFlightBytes`, so a row written faster than one entry per round trip fills the bounds and the subtask's other rows wait behind it.
`bufferedEntries` shows how many entries are held; their bytes are counted against `maxInFlightBytes` but have no gauge of their own, and no log line reports the slowdown, which shows as backpressure with a sustained non-zero `bufferedEntries`.
The round trips are spent where the writer runs: an entry whose turn comes while no record arrives is sent with the next record or at the next checkpoint, not on a timer, so with sparse input a row's held entries advance one per record, and a checkpoint's flush spends one round trip per entry still held for a row.
With checkpointing off and input paused, held entries wait until input resumes or the job ends.
The [single-row sinks](#shared-request-runtime) take the same mode through `BigtableRequestOptions`.
ADR-0190 records the measurements.

## Checkpoint-owned writes

`BigtableDeliveryGuarantee.EXACTLY_ONCE` selects the experimental staged runtime, and the at-least-once path remains the default.

**Why the mode is experimental.**
Its correctness is established: production-service recovery acceptance was recorded on 2026-09-14 under [#1319]({{< param BookRepo >}}/issues/1319).
What is not yet settled is its cost, which has two parts of different kinds.

The first part is the guarantee itself.
A staged mutation reaches Bigtable only after the checkpoint that owns it completes, so a row becomes readable one checkpoint interval later at best.
No implementation removes that wait; choosing this mode means choosing it.

The second part is the drain that follows, and in the assessment the time beyond the interval was the larger share.
Once a checkpoint completes, its staged mutations are applied as conditional writes, one `CheckAndMutateRow` per mutation because Bigtable has no batched conditional write, and a row becomes readable only when its write lands.
Each write is its own request because the marker check and the write must be one atomic operation, and Bigtable offers no conditional write that covers several rows; the at-least-once sink instead sends many rows in each `MutateRows` batch.
A staged write therefore costs a round trip and the client's per-call processor time that a batch spreads across its rows, and a staged job writes fewer rows per second per task manager processor than an at-least-once one; that difference is part of the design, not a setting to tune away.
Each subtask's committer keeps at most `stagedOptions.requestOptions.maxInFlightRequests` of these writes outstanding, 100 by default.
The [Stage 2 assessment]({{< param BookRepo >}}/blob/main/docs/adr/evidence/0163-bigtable-stage2-assessment.md) measured the default in the instance's zone under [#1464]({{< param BookRepo >}}/issues/1464), with 1 KiB rows on distinct keys and a one-second checkpoint interval.
On a four-processor task manager host the staged visibility p95 was 3.5 to 6.6 seconds with one subtask and 7.2 to 7.6 seconds with four, where the subtasks competed for the host's processors.
On a sixteen-processor host it was 2.6 to 3.5 seconds with one subtask and 1.7 to 2.1 seconds with four.
The at-least-once sink's p95 was 23 to 61 milliseconds in the matching cells of the same matrix.
A committer sends every write from its one committing thread, and [#1476]({{< param BookRepo >}}/issues/1476) found what limits it.
Near the instance that thread's processor time is the limit: with the measuring instrument's own overhead removed, one committer on a sixteen-processor host in the instance's zone drained about 10,000 writes per second at the default and about 12,000 with `maxInFlightRequests` at 400, close to what a bare Bigtable client reached from one thread.
There, more subtasks raise a job's rate where the task managers have idle processors, and a four times larger bound added only about a fifth.
Far from the instance the round trip is the limit instead, and the drain grows in proportion to `maxInFlightRequests`: over a round trip of about 170 ms, one committer drained about 390 writes per second at 100 and about 1,500 at 400.
The rate of the staged committer's `requestsCompleted` counter shows how fast a job is draining.
At a ten-second interval a commit could outlast the interval, so an input rate the drain cannot match grows a backlog: visibility rose to tens of seconds within the run, and checkpoints can expire.
Writes concentrated on one row are bounded by Bigtable rather than by the connector: one row accepted about 1,600 to 2,200 conditional writes per second at every concurrency from 16 upwards, so the writes to that row cannot go faster, and a workload that sends a share of its writes to one row drains at most about that rate divided by the share; the measured hot-key workload sent nine writes in ten to one row.

On these figures the [ADR-0104]({{< param BookRepo >}}/blob/main/docs/adr/0104-exactly-once-modes-use-service-native-replay-protection-and-pass-a-performance-gate.md) performance gate was declined on 2026-09-21 under [#1327]({{< param BookRepo >}}/issues/1327), and no supported workload is claimed.
The gate compares against the eager bulk sink, so it charges the checkpoint wait to this mode by construction; read its ratio as the combined cost of the checkpoint wait and the commit drain, not as a measure of either alone.

Choose it when a replayed row effect costs more than a delayed one, and set the checkpoint interval knowing it is the floor on visibility.
For a plain `setCell` the default sink is usually enough, because a stable timestamp targets the same version and a replay overwrites instead of accumulating.
The case this mode answers is the one a timestamp cannot: a repeated aggregate `AddToCell` contributes again at the same timestamp, and the retained marker is what suppresses the second contribution.
Size the interval against the staging capacity below as well: a writer holds every envelope admitted since the last checkpoint, so retained work grows with both the payload size and the interval.

Provision a dedicated raw marker family with no GC rule and an explicit application profile using single-cluster routing with transactional writes enabled.
Grant data mutation permission plus metadata read permission for the application profile and table schema (`bigtable.appProfiles.get` and `bigtable.tables.get`).
The runtime reads these properties before sending to each target, including restored work before operator `open`.
Keep the routing policy and marker family unchanged while the deployment or any supported restore can use them.
The connector never creates the marker family or deletes its markers.

{{< java-snippet file="BigtableStagedWrites.java" tag="bigtable-staged-writes" >}}

The example assumes the table, data family and marker family already exist and the environment is the job's environment.
The graph requires `STREAMING` execution (the default), enabled exactly-once checkpoints and checkpoints after finished tasks; bounded input in streaming mode is allowed, `BATCH` and `AUTOMATIC` are rejected.
The DataStream serializer may return `null` to skip before staging.
Every other result becomes one immutable envelope with its original row key, profile, ordered mutations, timestamps and random identity.
It may contain up to 99,999 user mutations, followed by its replay marker.
Whole-row deletion and any mutation of the reserved family are rejected.

Checkpoint completion authorizes row commits individually; it provides no simultaneous visibility, cross-row transaction, ordering between concurrent envelopes or rollback.
Distinct inputs receive distinct identities even when their content is identical.
An ambiguous RPC failure fails the commit; restoring its checkpoint resends the same bytes, and a retained marker suppresses another application of that envelope.
Custom failure handlers and batch `writerOptions` cannot be used in this mode, and neither can `OrderingMode.PER_KEY`, which needs the at-least-once sink; configure single-attempt RPC deadlines and concurrency through `stagedOptions.requestOptions`.

Restore the latest completed checkpoint with all sink state, or resume a successfully finished stop-with-savepoint from that savepoint.
Discarding committer state can lose writes.
Restoring an older snapshot can replay source inputs with new identities and cannot undo later writes.
If stop-with-savepoint fails after completion notification, resume its completed savepoint explicitly; falling back to the preceding checkpoint is outside the guarantee.
External marker deletion, table/family recreation and concurrent deployments that alter marker cells also invalidate replay protection.

The writer limits one interval to 100,000 entries and 64 MiB of serialized requests plus 256 accounting bytes per entry by default, and `stagedOptions` raises either cap.
Exceeding either cap fails synchronously so the task does not wait for a barrier it is preventing; the writer applies no backpressure, so a source faster than the drain reaches the cap rather than slowing down.
Retained work is roughly the payload size times the admission rate times the checkpoint interval, so a byte cap holds far fewer envelopes as the payload grows: 64 MiB holds at most about a thousand 64 KiB mutations.
The Stage 2 assessment raised the byte cap to 192 MiB per subtask, the most a 10 GiB heap admitted at parallelism 16, and its 64 KiB cells still reached it in 129 of 162 staged runs.
These charges are not a Java heap bound: the committer can retain multiple pending intervals and snapshot copies.
Size the checkpoint interval, heap and timeout for the complete work accumulated before a completion notification, including older checkpoint collections.
Retained markers grow with the number of envelopes, and nothing reclaims them while a job runs: the Stage 2 assessment observed one hot row accumulate 1,445,269 marker cells in thirty minutes, growing linearly throughout ([#1327]({{< param BookRepo >}}/issues/1327)).

## Credential file deployment

> **Authentication recommendation.**
> Google recommends [avoiding service-account keys whenever possible](https://cloud.google.com/iam/docs/best-practices-service-accounts#choose-when-to-use).
> Prefer keyless application-default credentials from an attached service account or Workload Identity.
> Use `serviceAccountKeyFile(path)` only when the job must select an explicit service account that the process environment cannot provide.
>
> On Kubernetes, store the JSON key in a `Secret` and mount it as a read-only volume at the same absolute container path in every pod that may load it.
> A sink needs the path on every eligible TaskManager; either source also needs it on the JobManager.
> This path is inside the container, not a path that merely exists on the Kubernetes node.
> Do not store credential material in a `ConfigMap`, SQL DDL, a savepoint or connector state.
> Mount the Secret directory rather than one file through `subPath` when in-place rotation is expected, because Kubernetes does not update a Secret mounted with `subPath`.
>
> On a session cluster, the same path must remain readable by every eligible JobManager and TaskManager process, including replacements and newly allocated TaskManagers.
> Each writer, reader or enumerator reads the file once when that runtime component starts.
> Replacing the mounted file does not hot-reload credentials in an already running component.
> Wait until a normally projected Secret has updated in every eligible pod before restarting the affected job; with a `subPath` mount, recreate the affected pods or cluster first.
> Replace the key in every workload that uses it and validate those workloads before disabling the replaced key.
> Monitor them after disabling it, then delete it after confirming that they still work, following Google's [service-account key rotation guidance](https://cloud.google.com/iam/docs/key-rotation#process).
>
> Mounting several job-specific keys into one shared session cluster weakens isolation because co-located jobs share the cluster environment.
> Prefer an application or per-job cluster with Workload Identity when jobs require separate identities.

## Regional and private endpoints

When no endpoint is set, the connector leaves its endpoints to the client library: the Data API's global endpoint `bigtable.googleapis.com` and the Admin API's `bigtableadmin.googleapis.com`.
Google also offers regional endpoints for the Data API, written `bigtable.REGION.rep.googleapis.com`, which serve a request only from the instance's clusters in that region ([Regional and global endpoints](https://cloud.google.com/bigtable/docs/regional-endpoints)).
They confine where requests are served, not where the data is replicated: an instance with a cluster in another region still replicates to it, so keeping data in one region also takes creating clusters only there.
There is no regional endpoint for the Admin API, and a regional endpoint serves no Data Boost profile.
It serves only a cluster in its own region, so the application profile has to route to a cluster there: a request through a profile that routes elsewhere fails with `FAILED_PRECONDITION`, and a multi-cluster profile is confined to the endpoint's region.

A Data Boost profile at a regional endpoint is refused differently.
The service answers each call through one `UNAVAILABLE: The service is currently unavailable.`, with nothing that tells it from an outage, and the client library would retry that status for up to ten minutes per `SampleRowKeys` or point read by default: measured on 2026-12-12, a scan's planning failed only after 592 seconds.
So when an endpoint and an application profile are both set, the scan's planning, each lookup and each load of a FULL lookup cache first send a `SampleRowKeys`, which reads no rows, through the profile without retries.
If that is answered `UNAVAILABLE`, one more goes through the instance's default profile, and if the endpoint serves that one, the profile is tried once more; answered `UNAVAILABLE` again, the component fails at once, naming the endpoint and the profile.
A momentary failure of the first call passes on the third, and an outage of the endpoint fails the default profile's call and leaves the client's retries to decide, as before.
The check needs no Admin API permission, since telling which kind a profile is would take the Admin API, which a read job is not expected to be granted; it costs one short-lived client per call, one call for a served profile and three for a refused one.
A FULL cache's refusal surfaces, as any failure of its load does, at a lookup after the load; Flink can let the first lookup see the still empty cache instead.
A scan restored with its plan already taken does not sample again, so its readers, which the client gives up on after ten `ReadRows` attempts, fail with the bare status.

The builders take a production endpoint for each API, which the clients reach over TLS with the job's credentials.
`endpoint(...)` moves the Data API clients: the scan source's readers and row-key sampler, the Change Streams readers and partition listing, every sink's writes, and the Table API lookups and full cache.
`adminEndpoint(...)` moves the Admin API clients: the MutateRows sink's table creation and column-family checks, the exactly-once sink's application profile and table checks, and the Change Streams source's application profile check and retention read.
A value is written as `host`, `host:port`, `https://host` or `https://host:port`, with an IPv6 address in brackets, and a value without a port takes 443.
The setter refuses `http://`, any other scheme, a path, user information, a port outside 1..65535, and a value that does not parse as a host; whether the endpoint serves the instance is the service's answer.

{{< java-snippet file="BigtableConnectorEndpoint.java" tag="bigtable-connector-endpoint-source" >}}

A component that can open clients of both APIs takes the two settings together and refuses one without the other in `build()`, since the unset one would send that API's traffic to its default endpoint while every test of the job passed.
These are the `BigtableSink` builder, under either delivery guarantee and whatever its create disposition, and the Change Streams source.
The connector does not derive the admin host from the data host, because a Private Service Connect endpoint's name is the operator's own, so beside a regional data endpoint the global admin host is written out.
The scan source, the conditional and read-modify-write sinks and their Async I/O builders open Data API clients only, and take `endpoint(...)` alone.

{{< java-snippet file="BigtableConnectorEndpoint.java" tag="bigtable-connector-endpoint-sink" >}}

The endpoint moves the API calls only.
The requests the credentials make to obtain an access token do not follow it, and neither does the client's built-in export of its metrics to Cloud Monitoring; a network that admits only the Bigtable endpoints must let the token requests through.
The client library keeps that export beside a configured endpoint only for a port-443 host under the universe domain that is not regional (`*.rep.`), Private Service Connect (`*.p.`), `private` or `restricted`; otherwise it turns the export off for that client and logs a `WARNING` each time a component opens one.
`exportClientMetricsToCloudMonitoring(false)` turns the export off without the `WARNING`.
The client library can also reach an API by a route of its own, which the connector does not control and which does not dial the endpoint as written.
It attempts DirectPath for an endpoint whose name contains `googleapis.com`, a Private Service Connect name under `p.googleapis.com` included, when its own eligibility checks pass, as it does for the default endpoint.
`GOOGLE_CLOUD_DISABLE_DIRECT_PATH=true` in the process environment turns DirectPath off for every Google Cloud gRPC client in the process, which a deployment whose endpoint's port must be kept, such as a proxy's, sets.
Under the experimental `EXPERIMENTAL_GOOGLE_API_USE_S2A_JAVA=true`, the admin clients may reach the Admin API's mTLS host when `adminEndpoint(...)` is the default target, `bigtableadmin.googleapis.com` on port 443, as they may at the default endpoint.
Whoever sets an endpoint chooses where the job's access token is sent: the clients present the configured or application-default credentials to that host, and any host with a valid certificate for its name receives them, even when the request then fails.
The connector checks the value's form, not who may set it, so an endpoint is a setting for the job's authors, and a SQL deployment that lets untrusted users write `OPTIONS` hints on tables it defines for them lets them redirect those tables' credentials.
Flink's `table.dynamic-table-options.enabled = false` refuses hints only on the tables a statement reads, so such a deployment has to keep those users' hints from setting an endpoint on the tables they write to by other means.
`endpoint(...)` and `adminEndpoint(...)` are refused beside `emulatorEndpoint(...)`, and `serviceAccountKeyFile(...)` combines with them as it does with the default endpoints.
A non-empty `BIGTABLE_EMULATOR_HOST` is refused beside a configured endpoint as beside the default one, because the client library would otherwise build the data client for an emulator, over a plaintext channel ([ADR-0213]({{< param BookRepo >}}/blob/main/docs/adr/0213-connectors-reach-a-configured-production-endpoint-over-tls.md)).

## Lineage

The scan and Change Streams sources report their configured Bigtable table, or the materialized view a scan reads, through Flink's `LineageVertexProvider`.
The MutateRows, Conditional and ReadModifyWrite sinks report the table held by their effective fixed destination resolver.
A dynamic resolver produces an empty dataset list and is never evaluated for lineage; the last destination setter still decides which resolver the sink uses.

The dataset namespace is `bigtable://{project}/{instance}` and its name is `{table}`, following this project's naming convention.
Its `gcp` physical-resource facet contains kind `bigtable-table` and the configured project, instance and table.
A scan or a fixed-destination sink that goes through an [authorized view](#authorized-views) keeps that dataset, because it reads and writes the table's cells, and adds the view to the facet's identity as `authorizedView`.
A scan of a [materialized view](#materialized-views) reports the view as its own dataset, because its cells are its query's output rather than a table's: the namespace is the same, the name is `materializedViews/{view}`, and the facet carries kind `bigtable-materialized-view` and the project, instance and `materializedView`.
App profiles, column families, row ranges, filters and projections do not create additional datasets.
Change Streams reports the data table, with no external metadata table, and retains its actual boundedness: an end timestamp makes the source bounded.
Conditional predicate outcomes and RPC results do not affect the configured identity.

Extraction reads configuration without loading credentials, opening clients, issuing RPCs or calling user serialization/deserialization code.
The supported Flink 2.x versions extract this metadata during graph construction; Flink 1.20 supports direct inspection through the provider without automatic listener delivery.
See [Lineage]({{< relref "docs/connectors/lineage" >}}) for listener setup and SQL class loader configuration.
Lookup joins and the Conditional/ReadModifyWrite Async I/O and Async SQL functions are outside this Source/Sink extraction path.
Runtime resource discovery and manual dataset declarations are not supported.

## Authorized views

An **authorized view** names a subset of one table (row-key prefixes, and per column family the qualifiers or qualifier prefixes) and carries IAM of its own, so a principal can read or write that subset without any permission on the table.
`authorizedViewId(id)` on `BigtableSource`, `BigtableSink`, and the conditional and read-modify-write sink and Async I/O builders makes every request of that component address the view instead of the table.
The table is still set with `table(...)` or a destination resolver, and the id is a bare view id.
A sink applies the one id to every table its resolver names, so each of those tables needs a view of that name.

Every request goes through the view, with no fallback to the table:

- **Scan source**: the enumerator's `SampleRowKeys`, which plans the splits, and each split's `ReadRows`.
- **Sinks and Async I/O**: `MutateRows`, `CheckAndMutateRow` and `ReadModifyWriteRow`.

For the data requests, `roles/bigtable.reader` granted on the view is enough for the source, and `roles/bigtable.user` granted on the view for the sinks; neither needs a grant on the table.
The client's built-in export of its own metrics to Cloud Monitoring, on by default for readers and writers at the default endpoint, is a separate request to the project and needs `monitoring.timeSeries.create` there; a principal granted only the view cannot make it, so either grant that permission or turn the export off with `exportClientMetricsToCloudMonitoring(false)` (`client-metrics.export-to-cloud-monitoring` = `false` in SQL).
Measured on a three-row table, `SampleRowKeys` through a view answered only the end of the view's row range, and nothing of the table past it.

What the view excludes is not returned, and the service refuses a request that would reach it.
Measured on 2026-12-12 against a view of the `a` rows and one of two column families, and against one exposing only some qualifiers of a family, every such refusal was `PERMISSION_DENIED`:

| Request through the view | Answer |
|---|---|
| A mutation of a row outside the view, or of a family or qualifier the view excludes | `PERMISSION_DENIED`, "the mutation contains cells outside the Authorized View" |
| `DeleteFromRow`, whether or not the row holds cells outside the view | The same refusal: a view cannot delete a whole row |
| `DeleteFromFamily` of a family the view exposes in full, or `DeleteFromColumn` of a cell it exposes | Applied; the row's cells outside the view are left |
| A read filter or a `CheckAndMutateRow` condition naming a family the view excludes | `PERMISSION_DENIED`, "Family name … is not present in this Authorized View" |
| A read, sample or write naming a view that does not exist, from a principal granted only views | `PERMISSION_DENIED`, missing `bigtable.authorizedViews.*` on that name, not `NOT_FOUND` |
| A `CheckAndMutateRow` with no condition on a row holding only cells outside the view | No match: the row counts as absent, and the false branch is applied |

The sinks route no service status but `INVALID_ARGUMENT` to the failed-mutation or failed-request handler ([Error handling](#error-handling)), so each of these fails the job rather than dropping the record.
That includes every whole-row delete: the Table API sink turns a `DELETE` change into `DeleteFromRow`, and a conditional request's `ConditionalMutation.deleteRow()` is one too, so a job writing through a view fails on its first one.
Deleting a family the view exposes in full, or single cells it exposes, goes through.
A condition sees only the view, too: a row in the view's range whose cells the view all hides counts as absent, as the table above records for `CheckAndMutateRow`.

Three features read or change the table itself, so they cannot go through a view and are refused where the job is assembled:

- **Change Streams**: neither of its requests can name a view, and `BigtableChangeStreamSource.builder()` has no such setter.
- **`createDisposition(CREATE_IF_NEEDED)`**: a view is written through and never created, so a missing table or view cannot be repaired.
- **`EXACTLY_ONCE`**: the staged sink checks the app profile and the marker family's policy through `GetAppProfile` and `GetTable`, which a principal granted only the view cannot call.

A `NOT_FOUND` through a view fails the job with a message naming the view, because the status does not say whether the table, the view or a column family is missing.
The emulator does not model authorized views (see [Where the emulator differs from the service](#where-the-emulator-differs-from-the-service)).
[ADR-0217]({{< param BookRepo >}}/blob/main/docs/adr/0217-bigtable-reads-and-writes-address-an-authorized-view-configured-beside-the-table.md) records why the view is a setting beside the table rather than part of `TableDestination`.

## Materialized views

A **continuous materialized view** is defined by a GoogleSQL query over one table of its instance, and Bigtable keeps its rows up to date as that table changes.
`materializedView(project, instance, id)` on `BigtableSource.builder()` reads a view instead of a table: the enumerator's `SampleRowKeys` and each split's `ReadRows` address the view, and the id is a bare view id.
A view belongs to its instance rather than to a table, so it replaces `table(...)`, and neither `table(...)` nor `authorizedViewId(...)` can be set beside it.
`roles/bigtable.reader` granted on the view is enough for the data requests; the client-metrics export note under [Authorized views](#authorized-views) applies here too.
A view is read-only and Change Streams cannot name one, so the sinks and `BigtableChangeStreamSource` have no such setter.

The deserializer receives the rows as the view stores them, which its query decides.
Google documents the value encodings, and the rest was measured on 2026-12-19:

- **Row key**: the bytes of the query's `_key` column, a `BYTES` value the query builds; without one, a structured key that Bigtable composes from the grouping or ordering columns, which the source returns as stored, because `ReadRows` ignores a row key schema.
  Google recommends a `_key` for a view read with `ReadRows`.
- **Cells**: one family, `default`, with each column's alias as the qualifier and cell timestamp 0.
  A whole source family selected into the view keeps its own family name and the source cells' bytes.
- **Values**: `INT64` as eight big-endian bytes, `FLOAT64` as the eight big-endian bytes of its IEEE 754 form, `BOOL` as one byte `00` or `01`, `STRING` as UTF-8, `BYTES` as stored, and `TIMESTAMP` as eight big-endian bytes of microseconds since the epoch.
- **Row marker**: every row also carries one `default` cell whose qualifier and value are both empty, beside its columns.
  A deserializer that iterates the cells sees it; no column's alias can be empty, so it is never a column's value.

A view is updated after its source table, so a scan reads what the view held when each range was read, not a snapshot of the source.
Google documents that a view still in its initial population refuses reads with `FAILED_PRECONDITION`, which fails the job; in the measurement the create operation completed only after the population, and the view could be read as soon as it did.
The emulator does not model materialized views (see [Where the emulator differs from the service](#where-the-emulator-differs-from-the-service)).
[ADR-0223]({{< param BookRepo >}}/blob/main/docs/adr/0223-bigtable-sources-read-a-continuous-materialized-view-in-place-of-a-table.md) records why a view replaces the table rather than sitting beside it, and what the Table API reads from one.

## Source

Reads the rows of a table into a `DataStream`.

{{< java-snippet file="BigtableConnectorSource.java" tag="bigtable-connector-source" >}}

API notes:

- The scan is **bounded**: the configured ranges are read once and the source finishes. That is not
  the same as batch-only — a bounded source runs inside a streaming pipeline and simply ends, which
  is what makes reading a Bigtable table and joining it against an unbounded stream work.
- `table(...)` takes the same `TableDestination` the sink does, and `appProfileId(...)` is a source
  option for the same reason it is a sink one: it chooses a path to the data, not the data's
  address.
- `serviceAccountKeyFile(path)` is read by the JobManager when it creates or restores the
  enumerator, whether or not that enumerator then plans, and by each TaskManager when its reader starts.
  The key authenticates both `SampleRowKeys` and `ReadRows` clients.
  It is rejected beside `emulatorEndpoint(...)`; when absent, ADC remains in effect.
- Reading and writing this table from SQL exist today, on the [Bigtable SQL
  connector]({{< relref "docs/connectors/table/bigtable" >}}) page: its `ScanTableSource` maps onto
  this source, and its [lookup joins]({{< relref "docs/connectors/table/bigtable" >}}#lookup-joins)
  serve point lookups over the same table.
- Every option is listed, with its default, in the
  [configuration reference]({{< relref "docs/reference/bigtable" >}}#bigtablesourcebuilder).

### Splits, ranges and recovery

**A split is one row-key range, and the range is the work that is left.** The enumerator asks
Bigtable where the table's sections begin (`SampleRowKeys`), cuts each configured range at every
boundary that falls strictly inside it, and hands the pieces out one per request — a reader asks
for the next when it finishes one, so a dense range does not hold up a subtask that could be reading
another.

A checkpoint **truncates** the range to start just past the last row successfully deserialized,
including one that produced no output, so a restore resumes rather than replays. `ReadRows` has no
row offset to resume at, only a range to ask for, which is what makes the range and not a count the
unit of progress. Delivery is
**at-least-once**: rows emitted after the last completed checkpoint are read again after a restore.

**Parallelism is the service's decision, not the job's.** The boundaries come from how Bigtable
stores the table, so a table held in few tablets is read by few subtasks whatever the parallelism —
the subtasks left without a split finish immediately, and the enumerator logs a warning naming both
numbers. Splitting more finely than a tablet is not something the read path can do.

A restore from a checkpoint that recorded the plan does **not** sample the table again. Tablets
split and merge while a job runs, so a second sampling would name different ranges under the split
ids the readers are already holding. A checkpoint taken before sampling finished records no plan, so
a restore from it samples afresh, as a start without one does.

### Fetch memory and responsiveness

Each fetch hands at most `maxRowsPerFetch` input rows and targets at most `maxBytesPerFetch` of decoded input content before returning control to Flink.
The defaults are 1,000 rows and 8 MiB, and the first limit reached ends the batch.
The byte estimate is measured while the SDK materializes the row and covers its row key, cell values, qualifiers, family names, timestamps, and labels.
It is a stable input-content estimate rather than an exact measurement of Java retained heap.

If adding the next row would cross the byte target, the reader keeps that one materialized row for the next fetch.
A row larger than the target is handed over alone so the source always makes progress.
SDK transport buffers, the one look-ahead row, the element queue's own overhead and capacity for multiple batches, the records produced by the deserializer, and downstream operators remain outside the byte target.

Lower bounds reduce each hand-off and let checkpoints and cancellation be observed sooner, but increase fetch-thread hand-offs.
Higher bounds can improve throughput for narrow rows at the cost of more queued input per source subtask.
Each active source subtask has its own independently queued batches, so effective source parallelism can multiply queued input; tune the per-fetch bounds together with the planned split count and the TaskManager memory budget.
Server-side `filter(...)` shaping is the first memory control to use because excluded cells never reach the SDK; narrower returned rows also consume less of the byte target.
These controls apply only to the bounded scan source, not to Change Streams.

**How a range is written in a log line or an error.** Both this source and the Change Streams source
render ranges as `[start, end)`, where `[` and `]` include the key, `(` and `)` exclude it, and `*`
stands for a bound the range does not have — so `(*, row-9)` is everything below `row-9` and
`(*, *)` is the whole table. A key is shown as text where it is printable, and any other byte as
`\xNN`. Three printable bytes are also shown escaped, because each means something in the notation
itself: `\x5c` for a backslash, `\x2a` for `*`, and `\x2c` for a comma. That last one is what keeps
`[a\x2c b, c)` — the range from `a, b` to `c` — from reading as a range from `a` to `b, c`. Two
different ranges therefore never print the same way, which is what lets you tell two of them apart
in a warning; the rendering is for reading, though, and the connector never uses it to decide
whether two ranges are the same.

### Push-down: ranges, prefixes and filters

`rowRange(...)` and `prefix(...)` are repeatable and additive; with none set the whole table is
read. A `prefix` is sugar for the range it describes, converted by the client library so that an
all-`0xFF` prefix — which has no successor — becomes a range running to the end of the table.

Overlapping ranges are **merged**, not rejected. Two nested prefixes are easy to write by accident,
and left alone the rows they share would land in two splits read by two subtasks, so a single
*successful* run would emit them twice. An **empty** range is rejected instead, at `build()`: a
range that reads nothing under a green job looks exactly like a job with nothing to read.

`filter(...)` takes one `Filters.Filter` and applies it to every split. That is safe by
construction, and the reason is worth stating: Bigtable's filter language has no row-count limiter —
its limit and offset filters count cells *within* a row — so nothing expressible through a filter
can depend on how the key space was divided. Per-cell shaping is all expressible there too: which
families and qualifiers to return, which timestamp window, how many versions of a cell. A filter is
also the cheapest thing a scan can carry, since what it excludes never leaves the server.

A filter naming a **column family the table does not have** fails the read with `NOT_FOUND` — the
service checks the family against the table's schema rather than matching it against nothing
(measured 2026-08-10, [#481]({{< param BookRepo >}}/issues/481)). The job fails loudly instead of
finishing empty, and the source deliberately does not pre-validate a filter's families: that would
cost every scan a metadata read to soften an error the service already reports precisely.

### Deserialization

`BigtableRowDeserializationSchema<T>` turns a row into **zero or more** records through a
`Collector`. A Bigtable row is a whole row — many column families, many qualifiers, many timestamped
cell versions — so fanning one out into a record per qualifier or per cell is a mapping wide-table
jobs want. Emitting nothing filters the row: it is not a failure, it reaches no handler, and
`recordsSkipped` is the only thing that reports it.
Every collected record must be non-null and emitted synchronously during the deserialization call.
Do not retain the collector or use it from another thread.

The other row-oriented source SPIs use the same zero-to-many collector contract.
A successfully deserialized row producing none or five advances input progress by exactly one row
either way: this source resumes at a row *key*, BigQuery stores a consumed-input-row count, and
Spanner replays an interrupted partition from its start.
If deserialization or downstream collection fails, the row-key progress does not advance; a retry
can therefore duplicate an output emitted earlier from that same row before a later output failed.

Records are emitted **without a timestamp**. A Bigtable row has one per cell rather than one per
row, so any row-level event time would be a choice the connector made on the job's behalf; assign a
watermark strategy over the records instead.

### Serverless reads with Data Boost

[Data Boost](https://docs.cloud.google.com/bigtable/docs/data-boost-overview)
is Bigtable's read-only serverless compute, selected **by the application profile** — so a job
points at it with `appProfileId(...)`, exactly as it would name any other profile. There is
no separate switch, and the connector does not ask what kind a profile is: the profile is the
server-side source of truth, and asking would need admin permissions a read job should not have.
With a regional endpoint the connector does check, without them, that the endpoint serves the
profile ([Regional and private endpoints](#regional-and-private-endpoints)).

Its eligible methods are `ReadRows`, `SampleRowKeys` and `PingAndWarm` — this source's whole RPC
set, so both the scan and the split planning behind it are compatible with such a profile. Data
Boost needs no edition upgrade: Google offers it from the Enterprise edition, which is what an
instance created without naming an edition gets.

A scan of a four-tablet table through a Data Boost profile was measured on 2026-10-17
([#248]({{< param BookRepo >}}/issues/248)). The service reported every `SampleRowKeys` and
`ReadRows` call as `READ_ELIGIBLE` in `bigtable.googleapis.com/server/data_boost/eligibility_count`
and recorded no ineligible reason for any of them in `server/data_boost/ineligible_reasons`, so the
scan ran on Data Boost compute rather than on the cluster's nodes.

Four things to know before pointing a job at one.

**Recent writes may not be readable.** Bigtable documents no guarantee for data written less than
**35 minutes** before the read, so a pipeline that writes with this sink and reads back through a
Data Boost profile may not see its own recent work. That is a stronger statement than "the read is
a little stale": the data is not merely old, it may be absent. The measurement showed the shape. A
scan that finished seven minutes after a 20,000-row write job ended returned 5,000 rows, one at
eleven minutes returned 15,000, and a read twenty minutes after the write returned all of them.
The eleven-minute scan was missing one whole tablet rather than scattered rows, and neither early
scan reported an error.

**Eligibility is a property of the traffic, not only of the profile**, and a parallel source is
exactly the shape that can lose it: traffic above **1,000 read requests per second per cluster** is
reported as *ineligible* rather than rejected, so the symptom is a bill and a metric
(`server/data_boost/ineligible_reasons`) rather than an error. Reverse scans are ineligible too;
this source issues none.

**A Data Boost profile is read-only**, and takes single-cluster routing with no request priority.
Named on the sink's `appProfileId`, it fails the job. Under the default `AT_LEAST_ONCE`, the
service answers the first `MutateRows` batch with `UNIMPLEMENTED` ("Databoost can only be used for
reads"), which is not a data-shaped failure, so the failed-mutation handler never sees it. Under
`EXACTLY_ONCE`, the profile is refused before anything is written, because it does not allow
transactional writes.

**Change Streams cannot use one.** The service refuses `GenerateInitialChangeStreamPartitions`
with `UNIMPLEMENTED`, so the job fails while the source initializes its partitions.

### Not here yet

- `Query.limit()`, a global row limit. It cannot be partitioned across splits without coordination,
  and the client library says the same thing from the other side by refusing to shard a query that
  carries one.
- A separate transport read-ahead or response-paging control. `maxRowsPerFetch` and
  `maxBytesPerFetch` bound the connector's materialized hand-off to Flink; they do not configure the
  Bigtable SDK's transport buffers.

## Change Streams source

`BigtableChangeStreamSource` is a separate FLIP-27 source because `ReadChangeStream` has a moving
partition topology and continuation-token checkpoints rather than the bounded scan's row ranges.
The change-stream API is `@PublicEvolving` rather than `@Public`: the record model mirrors a client
surface the vendor still evolves, so it is expected to change at a minor release, announced in the
release notes.

{{< java-snippet file="BigtableConnectorChangeStreamSource.java" tag="bigtable-connector-change-stream-source" >}}

The example permits at most four open `ReadChangeStream` RPCs in each of three source subtasks.
Its configured job-wide read capacity is therefore `3 * 4 = 12`.
This number bounds connector activity; it is not a Bigtable quota or a statement about how many service partitions a table has.

Source parallelism distributes the service partition set across Flink subtasks, while `maxConcurrentStreamsPerSubtask` bounds open RPCs and their callback state in each subtask.
Increasing source parallelism can reduce the reads and resource use in one subtask, provided the Flink deployment has enough task slots and TaskManagers to run that parallelism.
Adding slots or TaskManagers alone does not change partition concurrency when source parallelism stays fixed.
A parallelism change takes effect through a checkpoint or savepoint restart, when Flink redistributes the checkpointed partition splits.

The source converts the client library's internal record into the connector-owned immutable
`BigtableChangeStreamMutation` before invoking the deserializer.
With output filters, only retained SDK entries are converted; an explicitly skipped empty
projection is not materialized as a public mutation.
With no output filter, filter evaluation is bypassed, although the public-model conversion still
occurs.
The model preserves the row key, mutation type, source cluster, commit timestamp, tie breaker,
continuation token, estimated low watermark, and every ordered `SetCell`, `DeleteCells`,
`DeleteFamily`, `AddToCell`, and `MergeToCell` entry the client returns.
An aggregate value is a `RawValue`, a `RawTimestamp`, an `Int64Value` or a `BytesValue`, so
branch on `Value.getType()` rather than assuming one.
Over an Int64 Sum family, for example, a `MergeToCell` input arrives as `BytesValue`, the encoded
accumulator, and an `AddToCell` written with an integer arrives as `Int64Value`.
Mutations are immutable and compare by value, so two of them can be compared, put in a set, or
asserted on directly.
The public constructor accepts mutable and immutable entry lists, including empty lists.
`List.of(...)` and `List.copyOf(...)` inputs are supported.
It copies entries in their supplied order, including duplicates, and exposes an unmodifiable list.
A null list throws `NullPointerException`; a null entry throws `IllegalArgumentException`.
Each entry reports which of those five it is through `Entry.getKind()`, and the `Value` an
`AddToCell` or `MergeToCell` entry carries reports its own through `Value.getType()`, so a
deserializer can tell them apart without a chain of `instanceof` checks — reading a subtype's own
fields still needs the cast that the kind has just made safe.
Both hierarchies have private constructors, so the subtypes listed above are the complete set and
no entry arrives that is none of them.
They deliberately have no `toString`: the row key and the cell values are your own table data, and a
value type that renders them is one accidental log line away from putting that data somewhere it
does not belong.
Print what you choose through the accessors.
Its Flink type information selects the connector serializer even when a later transformation asks
for `TypeInformation.of(BigtableChangeStreamMutation.class)`.
An explicit `.returns(...)` remains useful when a transformation erases its declared output type:

{{< java-snippet file="BigtableConnectorChangeStreamTypeInformation.java" tag="bigtable-connector-change-stream-type-information" >}}

Family and qualifier filters project entries after a complete mutation crosses the service and
reader protocol boundary, but before the application deserializer runs.
They do not reduce `ReadChangeStream` network traffic.
Each Java regular expression uses full-match semantics.
A qualifier expression matches `family:qualifierBase64`, where `qualifierBase64` is canonical
padded RFC 4648 standard Base64; for example, qualifier bytes `temporary` become
`dGVtcG9yYXJ5`.
Family-delete entries have no qualifier and are governed only by the family filter.
Include and exclude lists are mutually exclusive within each dimension, while a family filter and
a qualifier filter compose by intersection.

Filtering preserves entry order and every mutation-level field.
If it removes every entry, the default delivers the mutation with an empty entry list so the
atomic row mutation remains observable.
`skipMessagesWithoutChange(true)` instead bypasses the deserializer for that mutation.
Both dispositions advance the continuation token and estimated low watermark, so filtering does
not change checkpoint, restore, partition-transition, or heartbeat progress.
The filter configuration belongs to the submitted source, not to checkpointed split state.
A failure restart of the same job keeps that configuration, while a newly submitted job restoring
a savepoint applies its new filter configuration to the restored split progress.
These entry-projection setters belong to the DataStream mutation API and have no Table API or SQL
option; SQL Change Streams preserve their documented envelope, selected-cell or Debezium contract.
The source refuses them beside a
[`DebeziumSelectedCellDeserializationSchema`](#debezium-records).

The application profile is required and must use single-cluster routing. A
[Data Boost](#serverless-reads-with-data-boost) profile is refused. The Bigtable emulator
does not implement Change Streams, so this builder deliberately has no emulator option.

`serviceAccountKeyFile(path)` is read by the JobManager coordinator and by each TaskManager reader.
The coordinator shares one provider among its data, table-admin and instance-admin clients; the
reader shares one provider between streaming and restore-time table metadata calls.
When the setter is absent, ADC remains in effect.
The same path must therefore be mounted on every eligible JobManager and TaskManager process.

Fresh jobs default to `StartPosition.latest()`. Restores use the exact checkpointed continuation
token and estimated low watermark instead. If that position has fallen outside the table's
retention, restore fails by default; `resumeFallback(...)` explicitly accepts the resulting gap and
restarts the affected partition without its stale token. The check covers every restored position:
each reader checks the partitions it restores, closed ones included, and reads an expired closed
one again from the fallback rather than report successors whose tokens have expired with it; the
coordinator checks unassigned partitions, pending merges, and the reconciler's checkpointed
missing-partition ledger. A bounded
run's completed ranges are restored without one, because a range that has already been read to the
end time is never resumed from.
`boundedTimestamp(...)` makes the source bounded.

Each mutation is handed to `BigtableChangeStreamDeserializationSchema` and may produce zero or more
records. Every produced record carries the mutation's commit time as its Flink timestamp. A
heartbeat produces no record but advances the checkpointed continuation token and low watermark.
`CloseStream` transfers successor partitions and their tokens to the coordinator.
Every collected record must be non-null and emitted synchronously during the deserialization call;
retaining the collector or using it from another thread is invalid.

Each subtask uses asynchronous `ReadChangeStream` calls with manual inbound flow control and one shared bounded handover budget.
Callbacks may receive a continuation token before the task thread consumes its record, but checkpoints retain only the position the task thread has emitted.
When assigned partitions outnumber the subtask limit, the reader queues the excess and rotates stable streams at service heartbeats so every queued partition can open or reopen from its checkpointed position.
The coordinator fills each subtask's free read slots first, and once every source subtask has reported, it hands each assignable partition still left to the subtask holding the fewest, which queues it.
So when a table has more partitions than the job has read slots, every partition is read part of the time rather than some waiting for a slot that a stable partition never frees.
Connector-initiated rotation and shutdown cancellation do not complete or fail a partition.
Every request asks for a five-second heartbeat, so a partition queued behind others waits several rotations, and a stream still draining responses rotates only once its next heartbeat reaches the task thread.
That interval is not configurable, and the `heartbeatInterval` of the Spanner Change Streams source has no counterpart here; [ADR-0103]({{< param BookRepo >}}/blob/main/docs/adr/0103-the-bigtable-change-stream-reader-bounds-asynchronous-partition-reads.md) records why.

The coordinator also compares the live service keyspace with its checkpointed assigned,
unassigned, and pending-merge ledger every 10 seconds. A missing partition is checkpointed with
its first-observed time. Compatible parent tokens may reconstruct it after two minutes; only after
20 minutes without a complete token set does the connector restart the remainder at its tracked
low watermark, emit a WARN naming that ledger, and increment `changeStreamTokenlessRestarts`.
These intervals are internal protocol constants rather than public tuning options.

Under `boundedTimestamp(...)` the comparison also counts the ranges the run has already read to
that end time. A bounded partition ends by closing without a successor, which retires its range
from the live ledger, while the service goes on reporting that keyspace for as long as the table
exists. Those completed ranges are checkpointed beside the rest of the ledger.
A bounded run neither reports its own finished work as missing nor re-reads it.
A restore resumes with the same account of what is left to do.

A tracked low watermark that falls before one minute inside the retention window is moved forward
to that point, because the service answers no request for a position it no longer retains. Such a
restart skips the changes between the position it tracked and the one it starts from, and nothing
tells the two apart: `changeStreamTokenlessRestarts` counts a clamped restart and an unclamped one
alike, and the WARN names the position the restart used rather than the one it replaced. The clamp
covers a position that ages past retention while the job runs, and the coordinator's copy of an
assigned partition, which lags its reader by a completed checkpoint and which a restore leaves to
that reader to check. An expired unassigned, pending-merge or missing position cannot reach it,
because the restore-expiry check fails the job or applies `resumeFallback(...)` before the
reconciler runs.

Change Streams cover every column family. Garbage-collection changes can therefore appear beside
application writes. Bigtable preserves the service's per-partition order, but records from
different partitions have no connector-imposed global order; under the default partition hand-off,
one row key's changes keep their commit order across a partition split or merge, within the limits
[One row key's changes across a partition split or merge](#one-row-keys-changes-across-a-partition-split-or-merge)
describes. Delivery is at least once across a
failure between downstream emission and the next completed checkpoint, so side effects should be
idempotent. A savepoint is the supported cross-job handoff: starting a separate job at a wall-clock
time is not an exact continuation-token transfer.

### Debezium records

Two deserialization schemas in `source.changestream.debezium` turn each mutation into a
Debezium-compatible value row, filling each field by the same rule as the Table API's
[`debezium` mode]({{< relref "docs/connectors/table/bigtable" >}}#debezium-records).
The DataStream row has the fixed field order of `getValueType()`; a SQL table matches its columns
by name, so its column order and its subset of `source` fields follow its declaration.
`DebeziumMutationDeserializationSchema` emits one create record per mutation, with the generic
mutation envelope as `after`.
`DebeziumSelectedCellDeserializationSchema` reads the
[selected-cell producer protocol]({{< relref "docs/connectors/table/bigtable" >}}#selected-cell-upserts)
and emits an update record, with a key-only `before` and the decoded row as `after`, for each
replacement, and a delete record with a key-only `before` for each full delete.
A garbage collection of the selected cell emits nothing, or a delete record under
`garbageCollection(SelectedCellGarbageCollection.DELETE)`.
Mutations of other cells emit nothing from the selected-cell schema.
Both schemas are `@PublicEvolving`, like the rest of the change-stream API.

Neither schema takes a table or an application profile.
`BigtableChangeStreamSourceBuilder#build()` calls `forSource(...)` on every deserializer, with a
`BigtableChangeStreamSourceDescription` of its `table(...)`, its `appProfileId(...)` and whether
family or qualifier filters remove entries.
The default implementation returns the deserializer unchanged.
Both Debezium schemas return a copy whose `source` row reports that table and profile, so the row
always reports what the source reads.
A deserializer that wraps one of them must forward `forSource(...)` to it; a schema that never
receives the call fails when it is opened, rather than reporting no table.
A wrapper that never opens it is the user's own code.
The selected-cell schema refuses a source that filters entries, which fails `build()`: a family
delete passes a qualifier filter, so a filter that removed the selected `SetCell` after it would
turn an update into a delete.
`DebeziumMutationDeserializationSchema` accepts the filters, and its `entries` then hold only the
retained entries.
A mutation whose entries are all filtered out is still emitted, as a `c` record with empty
`entries`, unless `skipMessagesWithoutChange(true)` is set.
The filters are configured explicitly, so the projection removes only what the job asked to
remove.

In addition to the [Quickstart dependencies]({{< relref "docs/quickstart" >}}#getting-the-connector-onto-the-classpath), add `org.apache.flink:flink-table-runtime`, `org.apache.flink:flink-connector-kafka` and `org.apache.flink:flink-json`.
Use `compile` scope for `flink-table-runtime` when running in an IDE or on the embedded MiniCluster, and `provided` when the cluster ships it in `lib/`.
If `flink-table-runtime` is missing from the classpath, the job fails with a `NoClassDefFoundError` for a Flink table class.

{{< java-snippet file="BigtableDebeziumKafka.java" tag="selected-cell-kafka" >}}

`getValueType()` returns `before`, `after`, `op`, the complete
[source row]({{< relref "docs/connectors/table/bigtable" >}}#source-fields), then `ts_ms`, `ts_us`
and `ts_ns`.
The outer timestamps share one processing instant per mutation and can change on replay; the
`source` timestamps are the commit time.
The builder makes every image field except `rowKeyField(...)` nullable, because a null non-key
field means the record does not carry that value; `getImageType()` returns the result.
The image must declare at least one field besides the row-key field, as the Table API requires.
The value deserializer decodes the selected cell into the image fields other than the row-key
field, in image order and each nullable, and is opened with the schema.
`Builder#getPayloadType()` returns that row type once `imageType(...)` and `rowKeyField(...)` are
set, so the example builds its JSON deserializer over it; the built schema's `getPayloadType()`
returns the same type.
When the value deserializer's type information is an `InternalTypeInfo` over a row, `build()`
refuses a row type other than the payload type and names both types.
Otherwise, an emitted row whose arity differs from the payload type's field count fails the job
when it is read.
The `source` row of each record reports the selected cell in `selected_cell_family` and
`selected_cell_qualifier`; the mutation schema leaves both null.
The row-key decode defaults to `TrailingBytes.REJECT`, which fails the job (the task fails and
restarts) when a row key is longer than a fixed-width row-key field's layout.
`trailingBytes(TrailingBytes.IGNORE)` decodes the leading bytes instead, as SQL's
`decode.trailing-bytes` default does, but two row keys sharing those bytes then produce one key,
and an update or delete names the wrong row downstream.
`keySerializationSchema(...)` returns a `DebeziumSelectedCellKeySerializationSchema`, which
serializes `getKeyType()`, the row-key field alone; returning null from the wrapped serializer
fails the write rather than sending an unkeyed record.
A key-only `before` cannot retract non-key values downstream, so an aggregation over a non-key
field keeps counting the value an update replaced.

{{< java-snippet file="BigtableDebeziumKafka.java" tag="mutation-kafka" >}}

`DebeziumMutationDeserializationSchema` exposes no key serializer.
Two mutations of one row are distinct records, so a row-key message key would let a compacted topic
or an upsert sink discard the earlier ones.
Both examples write ordinary JSON with `TimestampFormat.SQL`, the default timestamp format of the
downstream `debezium-json` reader:

{{< java-snippet file="BigtableDebeziumKafka.java" tag="json-sink" >}}

Under `garbageCollection(SelectedCellGarbageCollection.DELETE)`, a garbage-collection deletion is
not delivered when a family's maximum age passes, but when the change stream reports the collection,
which Bigtable says
["typically takes a few days but might take up to a week"](https://docs.cloud.google.com/bigtable/docs/garbage-collection).
The [Table API page]({{< relref "docs/connectors/table/bigtable" >}}#garbage-collection-of-the-selected-cell)
describes both settings, the collection a delete cannot tell apart from a removal, and the
delay.

### One row key's changes across a partition split or merge

Bigtable closes a partition when it splits or merges and names the successors that continue its row keys.
The partition's last records can still be on their way downstream when its reader sees the close, in a network buffer or a sink writer's batch.
If another subtask reads a successor, the successor's records take a different path and can reach a keyed operator or a sink first.
One row key's changes then arrive out of commit order, and an upsert keeps the older value until the row changes again.

`partitionHandoff(PartitionHandoff.AFTER_CHECKPOINT)`, the default, starts a successor only after a checkpoint taken after its parent closed has completed.
The parent's reader emitted its last records before that checkpoint's barrier.
Once an aligned checkpoint completes, every operator that handles its input before the barrier has therefore processed those records, and every sink that flushes on the barrier has written them.
Each split or merge delays its successors until the next checkpoint completes, up to one checkpoint interval plus that checkpoint's own duration.
Once a checkpoint has completed, the successors do not start while later checkpoints keep failing; before the first completes, the timeout described below applies.
The coordinator assigns a reader a successor, or sends it anything else, only once that reader has been polled after the coordinator's latest checkpoint snapshot, which normally happens while the checkpoint completes.
A stop-with-savepoint stops each source before its task takes the savepoint's snapshot and never polls it again, so the coordinator sends nothing to a task that is about to finish; what waits goes out when a poll report from that reader names the coordinator's latest checkpoint snapshot that was not aborted, or a later one, or when aborted snapshots stop holding it back, so a reader that is not being polled, under backpressure for example, or whose reports keep naming an older snapshot, waits longer.
Under a `HybridSource` that switches to this source, the switch itself is outside this protection, and so is a reader restarted by a failover, while it catches up through the earlier sources: an event sent then can reach a task that a stop-with-savepoint has stopped and fail the stop.
If the savepoint was already created, Flink fails the job with a non-recoverable `StopWithSavepointStoppingException` that names the savepoint, and the job can be started again from it.
Schedule a planned stop-with-savepoint after the switch, and not while a restarted reader is catching up.
Nothing waits at source parallelism 1, where every record takes one path, or after a partition whose reader emitted no record, such as a quiet partition that saw only heartbeats, since nothing of it is downstream to overtake.
The coordinator records each successor when the close arrives and holds back only its assignment, so a waiting successor counts in `unassignedSplits` and `unassignedChangeStreamPartitionLagMillis`.
When one parent of a merge is itself a waiting successor, the other parent's closed range is covered by no split until the waiting one is read and closes too; when that takes more than two minutes, the reconciler recovers that range from the closed parent's token, so `changeStreamPartitionsReconciled` counts in a healthy job, and the recovered partition waits like a successor.
The waiting parent's own close then starts a merge that no other token completes, and its range is recovered the same way two minutes later.

The order this buys has three limits.

- **Unaligned checkpoints**: an unaligned checkpoint, including one that an aligned-checkpoint timeout switches to, stores records in flight without processing them. It covers a sink chained to the source, but not an operator behind a shuffle.
- **Operators that store pending elements**: an operator that keeps elements in its state instead of finishing them before the barrier, such as asynchronous I/O or an asynchronous sink's buffered requests, can still emit a parent's last records after the successor's.
- **Failover**: order holds between failures. A failover restores the last completed checkpoint and replays from it, at least once, so a parent read again by a restarted subtask can deliver its last changes after its successors'. A restore from a checkpoint taken while a parent was being read again also starts that parent's successors at once, because a restored checkpoint has completed.

`PartitionHandoff.IMMEDIATE` starts a successor as soon as its parent closes.
It suits a consumer that orders each row key's changes by their commit timestamp and tie breaker, when the delay is unwanted.

A job without checkpointing never completes the checkpoint a successor waits for, and the coordinator cannot read the job's checkpoint configuration.
The source therefore measures the wait: when no checkpoint has completed and a close or a waiting successor has waited `firstCheckpointTimeout`, 10 minutes by default, it logs a warning and starts successors as soon as their parent closes until a checkpoint completes.
A savepoint taken while the job runs does not count, because Flink reports completion to the source only for a checkpoint or a savepoint that stops the job.
The wait counts from a close rather than from the start, and it applies until the first checkpoint completes, so a job whose first checkpoint completes more than the timeout, plus the time to the next check, after a close, as a long checkpoint interval can make it, also starts successors at once until then; raise the timeout above the checkpoint interval plus a checkpoint's duration.
Zero waits indefinitely, which suits only a job with checkpointing: without it, a held successor never starts and its position ages toward the retention limit.
A bounded run without checkpointing therefore holds the successors of a split or merge once, for up to the timeout plus the 30 seconds or less between checks, while partitions already running keep reading, and then starts every successor at once; enable checkpointing, or set `IMMEDIATE` when the run's consumer does not need the order.
With `IMMEDIATE` nothing waits, but a job without checkpointing still logs the timeout's warning once, for its pending closes.
The emulator does not implement Change Streams, so the reordering this prevents was measured on the Spanner source, whose coordinator has the same shape, and a scripted Bigtable stream reproduces it in the connector's tests; [ADR-0097]({{< param BookRepo >}}/blob/main/docs/adr/0097-the-bigtable-change-stream-coordinator-checkpoints-the-partition-ledger.md) records the decision.

### Checkpoints and region failover

Region failover, Flink's default, restarts the failed tasks from the last completed checkpoint but
keeps the source coordinator.
Every partition the failed subtasks were given since that checkpoint restarts where it was
assigned, including one that closed since, and a partition that closed after the checkpoint is read
again when a restored reader holds it.
So a close becomes final only once a checkpoint taken after it completes.
The successors of a partition read again already exist: its next close creates none.
A successor still waiting for the close goes on waiting until the close of the re-read is final.
A successor already read beside it, because the source runs at parallelism 1, the hand-off was
immediate, the partition emitted nothing, or no checkpoint had completed in time, keeps running,
so the order of the two is not restored.
A reader also keeps a closed partition in its checkpoint until the coordinator acknowledges the
close, so a restore from a checkpoint whose coordinator snapshot missed the close still creates
the successors.

Reading the partition never waits for that checkpoint; only the coordinator's record of the close
does, and, under the default hand-off, the start of its successors.
A job without checkpointing never completes a checkpoint, so `firstCheckpointTimeout` (10 minutes
by default) bounds the wait.
Once a close has waited that long with none completed, the source logs a warning, every close is
final at once, so a region failover does not read it again, and its successors start at once,
until a checkpoint completes.
Zero waits until one completes: closes stay pending, one small entry per closed partition, and
successors wait.
The coordinator learns positions from a report each reader sends when a checkpoint completes, and,
until one does, from current positions at most once a second.
[ADR-0097]({{< param BookRepo >}}/blob/main/docs/adr/0097-the-bigtable-change-stream-coordinator-checkpoints-the-partition-ledger.md)
records the protocol.

### Event time

Watermark generation remains the job's `WatermarkStrategy`; the source does not emit Bigtable's
estimated low watermark as a Flink watermark.
Bigtable describes that value as an estimate and explicitly permits a future record with an older
commit timestamp, so even a minimum across every active, queued, unassigned, pending-merge and
missing partition would not prove Flink's non-early watermark contract.
The estimate remains checkpoint progress and a reader metric for lag monitoring.

An application can replace `WatermarkStrategy.noWatermarks()` with its own bounded-out-of-orderness
policy over the commit timestamps attached to emitted records.
Do not add `withIdleness(...)` to it: [FLINK-40234](https://issues.apache.org/jira/browse/FLINK-40234)
can mark a split idle while it still has records, the watermark can then pass them, and an
event-time operator downstream drops them as late.
That policy is an application-owned completeness/latency trade-off rather than a Bigtable guarantee:
the service publishes no finite maximum lateness, and connector concurrency can leave a partition
queued or unassigned before Flink has a split output for it, a successor for as long as it
[waits for a checkpoint](#one-row-keys-changes-across-a-partition-split-or-merge).
Under the default partition hand-off that happens at every split or merge, so a successor's first
records arrive about a checkpoint interval plus a checkpoint's duration behind the other
partitions' output; an out-of-orderness below that makes them late every time, and `IMMEDIATE`
with a consumer that orders by commit timestamp and tie breaker avoids the delay.
Configure downstream allowed lateness or late-data routing for records that violate the chosen
assumption.
The decision and the difference from Spanner's heartbeat contract are recorded in
[ADR-0109]({{< param BookRepo >}}/blob/main/docs/adr/0109-bigtable-change-stream-estimates-do-not-become-native-source-watermarks.md).

## Sink

This section is the `MutateRows` sink: every record becomes an entry of a batched request. Bigtable's
two request-response writes, `CheckAndMutateRow` and `ReadModifyWriteRow`, run on a second runtime
described under [Single-row request writes](#single-row-request-writes).

### API notes

The record-to-mutation step is the whole public surface beyond the builder:

The following signature excerpt omits its package declaration, imports, and Javadocs.

```java
@Public
public interface BigtableSerializationSchema<T> extends Serializable {
    default void open(SerializationSchema.InitializationContext context) throws Exception {}

    @Nullable
    RowMutationEntry serialize(T element, SinkWriter.Context context) throws IOException;
}
```

Returning a `RowMutationEntry` rather than a narrower value type is deliberate: it is the client's
own mutation builder, so `setCell`, `deleteCells`, `deleteFamily`, `deleteRow` and the aggregate
`addToCell` and `mergeToCell` are all expressible, several of them per record, and the sink adds no
vocabulary of its own to learn.
The writer passes the complete entry to `BigtableDataClient.newBulkMutationBatcher` without translating its mutations.
[Mutations within one entry](https://cloud.google.com/bigtable/docs/reference/data/rpc/google.bigtable.v2#mutaterowsrequest.entry) execute in their listed order and atomically; the batch as a whole is not atomic.
The client offers typed `Value` arguments as well as convenience overloads for integer inputs and encoded accumulator bytes.
The typed value model is a client-library beta API, so upgrades can move that surface.
For Int64 Sum, Bigtable requires a `MergeToCell` input as `bytes_value` and rejects `raw_value`; the SDK's `mergeToCell` convenience overload and its typed `Value.bytesValue` both send `bytes_value`.
The [aggregate example]({{< relref "docs/examples/bigtable" >}}#updating-aggregate-cells) merges accumulator state through that overload; ADR-0041 records the measurements.

Aggregate updates require an aggregate family whose input or state type matches the supplied value.
See the source-backed [aggregate updates]({{< relref "docs/examples/bigtable" >}}#updating-aggregate-cells) and [immediate column replacement]({{< relref "docs/examples/bigtable" >}}#replacing-a-column-immediately) examples.
The Table sink exposes immediate column replacement through [`sink.write-mode = keep-latest`]({{< relref "docs/connectors/table/bigtable" >}}#keep-latest).
The Table sink accepts integer aggregate contributions through [`sink.write-mode = aggregate`]({{< relref "docs/connectors/table/bigtable" >}}#aggregate-contributions).
Returning `null` **skips** the record — it is written nowhere, is not a failure, and never reaches
the failed-mutation handler — which is how a filter that depends on the mutation being built belongs
in the serializer rather than upstream of the sink. Every serializer in this connector family reads
`null` that way. A skip is counted by [`recordsSkipped`](#metrics), the only thing that reports
it: a serializer skipping every record would otherwise leave an empty table under a green job.

The signature and the null-means-skip convention are shared with the `BaseRowMutationSerializer` of
[google/flink-connector-gcp](https://github.com/google/flink-connector-gcp), so a
serializer written against that connector ports by changing the interface name. Its built-in
`GenericRecord` and `RowData` serializers are deliberately not ported: `RowData` conversion belongs
to the [Table API layer]({{< relref "docs/connectors/table/bigtable" >}}), which supplies its own,
and an Avro convenience is additive whenever there is a use case asking for it.

`context` is Flink's write context, so `context.timestamp()` is the record's event time — usually
the right cell timestamp when the record carries none of its own.

`serviceAccountKeyFile(path)` authenticates every data client and the table auto-creation admin
with the service-account JSON key at `path`.
The file is read when each writer starts, so the same path must be readable on every eligible
TaskManager.
When the setter is absent, application-default credentials remain in effect, including
`GOOGLE_APPLICATION_CREDENTIALS`.
A read or parse failure reports neither the path nor credential material.
The option is rejected beside `emulatorEndpoint(...)`, whose channel carries no credentials.
See [Credential file deployment](#credential-file-deployment) before deploying a key file.

`emulatorEndpoint("host:port")` points the sink at a Bigtable emulator over a plaintext channel with
no credentials, so it must only ever be used against an emulator — never against production
Bigtable. The setter parses it into the host and port the client's emulator settings take, so a
malformed value is rejected by that call on the client rather than when the writer builds its client
on a task manager ([#235]({{< param BookRepo >}}/issues/235)).

Wherever the connector takes an emulator endpoint, that setting is the only way it reaches an
emulator; the Change Streams source takes none, because the emulator does not implement Change
Streams.
The client library reads the `BIGTABLE_EMULATOR_HOST` environment variable on its own: a value it can
parse would point the data client at that host over plaintext, while the admin clients would still
reach Bigtable, and one it cannot parse fails in the library's own parser.
So in a process where the variable is set to a non-empty value, the connector refuses to open a
Bigtable client unless an emulator endpoint is configured, and the failure names the variable.
The refusal comes when a component opens a client.
A configured emulator endpoint takes precedence over the variable, and a configured production endpoint does not lift the refusal ([Regional and private endpoints](#regional-and-private-endpoints)); to reach Bigtable itself, unset it.

### Per-record destinations

`table(...)` writes every record to one table. `destinationResolver(...)` names the table per
record instead, so one sink writes to many — a table per tenant, a table per day — the same shape
the BigQuery, Pub/Sub and Cloud Tasks sinks take. The two setters write the same field, so the last
one wins, and one of them is required.

The following builder excerpt omits the application serializer supplied to `serializer(...)`.

```java
Sink<OrderEvent> sink =
        BigtableSink.<OrderEvent>builder()
                .destinationResolver(
                        (event, context) ->
                                TableDestination.of("my-project", "my-instance",
                                        "orders-" + event.day()))
                .serializer(...)
                .build();
```

The resolver runs once per record, **before** the serializer, so a record the serializer then
rejects is still reported against the table it was headed for. It must be cheap and deterministic,
and it should return cached `TableDestination` instances when destinations repeat — a small
`Map.computeIfAbsent` keyed on the varying part is enough. Returning `null` fails the job: a
resolver that cannot name a table is a configuration error, not a bad record, so it is never handed
to the [failed-mutation policy](#failed-mutation-policy).

What a destination costs is a **bulk mutation batcher of its own**, because the client binds one to
one table. Under those batchers the sink keeps one client per (project, instance), shared by every
table of that instance, so a resolver spreading records over many tables of one instance multiplies
batchers rather than channel pools.

A batcher is dropped once its table has gone
`writerOptions(...).destinationIdleTimeout(...)` without a mutation — one hour by default, swept
at the end of a checkpoint's flush when the batcher is already empty — and rebuilt transparently
if that table is written to again.
The factory releases the client when that sweep removes the instance's last live table; removing
one of several sibling tables leaves their shared client open.

Each writer subtask also keeps at most
`writerOptions(...).maxActiveInstances(...)` open-or-closing instance clients — 16 by default.
When a record names another instance at capacity, the writer sends and waits for all outstanding
mutations, then evicts the least recently used instance and its table batchers.
Client close normally runs on daemon reapers, so an idle sweep does not wait for the SDK's final
metrics export, but the closing client keeps its capacity slot; creation waits interruptibly if
every slot is still open or closing.
If the runtime refuses to schedule a reaper task, the factory closes that client synchronously to
avoid leaking it, so that exceptional sweep can wait for the export before reporting the
scheduling failure.
An ordinary scheduling exception is logged as close hygiene; an `Error` still fails the task or
reaches Flink's JVM-fatal handling.
A later record for that instance rebuilds its client and batcher transparently.
This capacity is per subtask, and many tables in one fixed instance still consume one slot.
So a resolver's *instance cardinality* is bounded even during a burst shorter than the idle
timeout.

The in-flight bounds are the writer's, summed across every destination rather than split among
them: `maxInFlightEntries` and `maxInFlightBytes` mean the same thing whether the sink writes one
table or fifty. What grows with the destination count is one accumulator per live batcher, on top
of those bounds.

By default the sink never **creates** a table or a column family, so both must exist. Opting into
[auto-creation](#table-auto-creation) requires declaring the schema, not only permitting the
creation ([#233]({{< param BookRepo >}}/issues/233)): a Bigtable table's schema is its column
families and their garbage-collection policies, which is exactly the part a sink cannot guess — and
unlike a topic, a table created bare would reject every mutation.

**Auto-creation beside a resolver is a different risk profile** from auto-creation of one fixed
table. One schema serves every table the sink creates — a resolver names tables, not schemas — and
a resolver that computes a table id from record data can invent one table per record, each an admin
RPC against an instance-level table limit. Prefer a resolver whose range you can state, and keep
`CREATE_NEVER` where you cannot.

### Table auto-creation

Off by default. `createDisposition(CREATE_IF_NEEDED)` opts in, and requires
[`tableCreateOptions(...)`]({{< relref "docs/reference/bigtable" >}}#tablecreateoptions) naming at
least one column family — the disposition says the sink *may* create, the options say *what*, and
the builder rejects each without the other:

{{< java-snippet file="BigtableConnectorTableAutoCreation.java" tag="bigtable-connector-table-auto-creation" >}}

Creation is **reactive** for the DataStream batch sink: a mutation failing with `NOT_FOUND` triggers the repair.
Raw-only creation options open no admin client before that failure.
Options declaring an aggregate type first inspect the existing declared families before a destination receives data, and repeat that inspection if its batcher is evicted and reopened.
Missing tables and families still reach the repair below; a type mismatch fails before submission and is never routed to the row failure handler.
The inspection requires `bigtable.tables.get`.
The [SQL aggregate mode]({{< relref "docs/connectors/table/bigtable" >}}#aggregate-contributions) also creates or validates its fixed destination during writer startup.

When a mutation fails with `NOT_FOUND`,
the failed mutations are *parked*, the sink ensures the table and its declared families exist —
idempotently, so parallel subtasks race safely; a lost race falls through to adding whatever
families are still missing, in one atomic request, re-reading at most once more per family it
declares — and then re-applies the parked mutations,
retrying on a jittered backoff (the
[`recovery*` knobs]({{< relref "docs/reference/bigtable" >}}#bigtablewriteroptions): 500 ms
doubling to 10 s, at most 10 attempts, ±25% jitter so subtasks resuming against the same fresh
table do not re-apply in lockstep). The repair runs before the next record and inside every
`flush()`, so a completed checkpoint never leaves a mutation parked; a repair that exhausts its
budget fails the job with the incident's cause. A creation that itself fails spends attempts from
the same budget — the admin client retries neither of its RPCs, so this schedule is what stands
between one transient admin failure and a restart, and it is where an ensure whose declared
families keep vanishing between the read and the addition ends up as well, rather than in a loop
whose only symptom would be checkpoints that stop completing. Nothing is ever dropped by the repair — a mutation
is re-applied or the job fails — which is why `NOT_FOUND` may be acted on even when an outage
status arrives beside it.

**Add-only, per family.** Missing declared families are added with their type and rule.
When any aggregate type is declared, every existing declared type must match, including raw declarations and after a concurrent creation wins; a mismatch names the destination, family and both types and fails the job.
Raw-only options leave existing family types unconstrained and use the declarations only when adding missing families.
An existing family's garbage-collection rule is neither compared nor updated.
Use `columnFamily(name, ColumnFamilyType.INT64_SUM, rule)` for a typed family; `INT64_MIN`, `INT64_MAX`, `INT64_HLL`, and `RAW` are also available.
The one- and two-argument overloads still declare raw families, and raw and aggregate declarations can coexist in DataStream options.
See the [aggregate example]({{< relref "docs/examples/bigtable" >}}#updating-aggregate-cells).
Creation also cannot repair a mutation naming an absent family the options do not declare. After ensuring the table, the sink compares a
missing-family response with the entry and the families the ensure observed; an absent referenced
family fails immediately with the table and family named instead of spending the remaining
recovery attempts. A `NOT_FOUND` that does not specifically identify a missing family keeps the
existing bounded retry behaviour ([#432]({{< param BookRepo >}}/issues/432)).
A `NOT_FOUND` whose description names a missing application profile (`Profile <id> not found.`) is never parked.
Creating a table cannot supply a profile, so the job fails under either disposition with the profile named, and the repair makes no admin call ([#2215]({{< param BookRepo >}}/issues/2215)).

**The garbage-collection rule is the decision that matters.** The default sink is at-least-once: a replay
whose serializer sets no explicit cell timestamps writes duplicate cell versions, and the family's
rule is what decides whether those accumulate forever. A family declared without a rule keeps
Bigtable's default of collecting nothing;
`GcRule.union(GcRule.maxVersions(1), GcRule.maxAge(...))` is the usual shape for keeping only the
latest cell. The [reference]({{< relref "docs/reference/bigtable" >}}#tablecreateoptions) lists the
four rule shapes.

Under the default `CREATE_NEVER` a missing table's `NOT_FOUND` stays **fatal** — a missing table fails every
record alike, so it must never reach a handler that may drop records — and the failure names the
disposition, so the reader meeting it learns the knob that changes it. Auto-creation needs the
`bigtable.tables.create` and `bigtable.tables.update` permissions (`roles/bigtable.admin` carries
both) on top of the data-plane role; a job whose table exists never exercises them.

Two caveats. The repair happens inside `write()`/`flush()`, so an incident's backoff extends
checkpoint duration by up to the recovery budget — about a minute at the defaults. And the sink
creates tables, never instances — provisioning an instance is capacity planning, not schema — so a
job pointed at a missing instance fails when the repair's own creation is refused.

### Retries belong to the client

The client ships retry settings for `MutateRows` — per entry, for the transient codes
(`UNAVAILABLE`, `DEADLINE_EXCEEDED`, …), with its own exponential backoff — and this sink leaves
them alone rather than adding a loop around them. That is the opposite of the
[Cloud Tasks]({{< relref "docs/connectors/datastream/cloudtasks" >}}) sink, whose generated
client's retry settings name no status for `CreateTask`, so that sink adds its own retry loop; the
difference is in the clients, not in a preference. What reaches this writer is a failure the
client already gave up on, so it is classified and either routed or fatal — never retried again.

## Single-row request writes

Bigtable's two request-response write RPCs,
[`CheckAndMutateRow`](https://cloud.google.com/bigtable/docs/writes#conditional) and
[`ReadModifyWriteRow`](https://cloud.google.com/bigtable/docs/writes#increment-append), cannot go
through the batcher the sink above is built on. Each is one request for one row that returns a
value — whether the predicate matched, or the row after the atomic append or increment — and the
value is the reason to call it. This connector runs them on a second runtime, in the
`sink.singlerow` package beside the `MutateRows` sink rather than inside it
([ADR-0148]({{< param BookRepo >}}/blob/main/docs/adr/0148-bigtable-single-row-requests-run-on-a-request-response-runtime-beside-the-batcher.md)).

`BigtableConditionalSink` and `BigtableConditionalAsync` expose conditional writes through immutable
`ConditionalRequest`, `ConditionalFilter` and `ConditionalMutation` values.
`BigtableReadModifyWriteSink` and `BigtableReadModifyWriteAsync` expose append and increment rules.
The [async SQL functions]({{< relref "docs/connectors/table/bigtable-functions" >}}) return conditional outcomes and changed cells in Flink 2.x streaming mode.
The [Table sink]({{< relref "docs/connectors/table/bigtable" >}}#sink) also offers `insert-if-absent`, `append` and `increment` modes.

### Conditional requests and results

These examples receive a stream named `changes` whose records have this shape:

{{< java-snippet file="BigtableConditionalWrites.java" tag="conditional-input" >}}

Build a schema that changes the name only when its latest stored value equals the expected value:

{{< java-snippet file="BigtableConditionalWrites.java" tag="conditional-schema" >}}

The true branch contains the replacement, and the false branch is empty.
`latestCellValueEquals` selects the exact family and qualifier, then the newest version, then tests byte equality.
A matching historical value cannot satisfy it.
`rowExists` checks any cell in the entire row, or, through an [authorized view](#authorized-views), any cell the view exposes; `cellExists` checks any version of one column.
Family, qualifier, value, timestamp and cell-count selections compose through `chain` and `interleave`.
A chain filters one cell set in order; it does not express boolean AND across distinct cells.
Branches preserve mutation order and support SetCell, DeleteCells, DeleteFamily, DeleteRow, AddToCell and MergeToCell.
Aggregate inputs use `AggregateValue.raw`, `AggregateValue.bytes` or `AggregateValue.int64` and require a compatible aggregate family.
These preserve distinct `raw_value`, `bytes_value` and `int_value` transport variants.
For Int64 Sum merging, pass an accumulator read from Bigtable through `AggregateValue.bytes`; `raw` does not select the typed bytes variant.
The adapter handles the protobuf encoding that the SDK's typed `Value` wrapper cannot express (ADR-0041).
Each branch may have up to 100,000 mutations; at least one branch must be nonempty.

Use the schema with a sink when successful responses need no downstream processing:

{{< java-snippet file="BigtableConditionalWrites.java" tag="conditional-sink" >}}

Use the same schema with the async helper to receive the original input and its response:

{{< java-snippet file="BigtableConditionalWrites.java" tag="conditional-async" >}}

Each tuple's `f0` is the input and `f1` is a `ConditionalResult`.
The result contains the actual resolved destination, row key, `predicateMatched` and `selectedBranchHasMutations`.
Constructing it does not call the resolver or schema again.
It has explicit Flink type information and a versioned field serializer; the tuple's input retains its own stream type information.
Both helpers pass `maxInFlightRequests` to Flink as operator capacity and require a timeout representable in nanoseconds.
Flink truncates that timeout to milliseconds; the truncated value must remain greater than `requestTimeout`.
`orderedWait` orders emitted results; separate RPCs targeting the same row can still execute in either order, and the helpers refuse `OrderingMode.PER_KEY` (only the sink surface [orders requests per row](#shared-request-runtime)).
No `*WithRetry` entry points are provided.
On the async surface the resolver and schema receive a null `SinkWriter.Context`; they cannot use its timestamp or watermark.
The schema's `open` runs once per subtask on both surfaces.

`EmptyBranchPolicy.IGNORE` accepts either predicate outcome, including an empty selected branch.
`FAIL` fails the job when that list is empty, after counting RPC completion and the predicate outcome.
A dropping failure handler cannot override this policy.
A nonempty branch can still leave stored bytes unchanged, for example when deleting an absent cell.
An applied request whose acknowledgement is lost may replay and select a different branch.
With fail-on-empty, a successful initial insertion can therefore make recovery fail repeatedly because the row now exists.

Explicit microsecond timestamps are preserved; the destination table validates its timestamp granularity.
`ConditionalMutation.setCellAtClientTime(...)` sends its timestamp as a client clock reading instead, which Bigtable truncates to the table's granularity rather than rejecting, so one reading suits a table of either granularity.
Only SetCell accepts `-1` to request server time, which can produce another version on replay.
AddToCell and MergeToCell require a concrete nonnegative timestamp, including zero; no writer clock is inferred for an aggregate cell.

### Append and increment requests

Use read-modify-write for appending bytes to a raw cell or incrementing its signed 64-bit integer when the updated state is needed.
For counters that can use an aggregate family, Google recommends [aggregate cells and AddToCell](https://cloud.google.com/bigtable/docs/writes#appends).
Read-modify-write uses its own RPC and never enters `MutateRows`.

These examples receive a stream named `changes` with this input shape:

{{< java-snippet file="BigtableReadModifyWriteWrites.java" tag="rmw-input" >}}

The schema appends a nonempty note and adds a signed delta to a raw counter in one atomic row request:

{{< java-snippet file="BigtableReadModifyWriteWrites.java" tag="rmw-schema" >}}

Both families must already exist.
A request holds one nonempty row key and between one and 100,000 ordered rules.
The list can mix append and increment and can address one column more than once; earlier rules affect later ones.
Empty append values are rejected by the connector and the Java SDK builder.
Increment accepts negative amounts and zero; an unset counter starts at zero, while an existing counter must use the service's eight-byte big-endian signed representation.
Arithmetic and overflow follow Bigtable; the connector does not read the counter first, saturate it or calculate a replacement value.

Use the sink when successful responses need no downstream processing:

{{< java-snippet file="BigtableReadModifyWriteWrites.java" tag="rmw-sink" >}}

Use the same schema with the async helper to receive the input and response:

{{< java-snippet file="BigtableReadModifyWriteWrites.java" tag="rmw-async" >}}

Each result contains the actual resolved destination and a `BigtableRow` with the final changed cells, not a complete stored row or one result per rule.
Cell values remain bytes and timestamps remain service microseconds.
The result uses explicit Flink type information and a versioned serializer; the input keeps its stream type information.
For this schema, decode the returned counter as follows:

{{< java-snippet file="BigtableReadModifyWriteWrites.java" tag="rmw-returned-integer" >}}

Both helpers resolve destinations before serialization and call the schema's `open` once per subtask.
A null serializer result skips the record without an RPC, output or failure callback.
The async resolver and schema receive a null `SinkWriter.Context`.
`orderedWait` orders emitted results, not separate RPC executions against the same row; the sink surface's `OrderingMode.PER_KEY` [does](#shared-request-runtime).
Neither helper retries; a timeout or lost acknowledgement can leave an applied request whose replay appends or increments again.
Checkpoint completion drains sink requests and does not deduplicate recovery.

### Shared request runtime

This section describes the internal runtime shared by the request operations.
The public conditional and read-modify-write helpers wrap it with `orderedWait` and `unorderedWait` only;
they do not expose the retrying forms discussed below.

**Both RPCs are Bigtable's single-row transactions, and the instance has to allow them.** Bigtable
permits a conditional write or a read-modify-write only through an application profile that uses
[single-cluster routing](https://cloud.google.com/bigtable/docs/routing) and has single-row
transactions enabled; a single-cluster instance's default profile has them, and a multi-cluster
instance's default profile never allows them, so a job writing to a replicated instance needs a
profile of its own; both surfaces take a profile id, as the batching sink's `appProfileId(...)`
does.

**IAM permissions for table-targeted requests.** The service account's permissions depend on the RPC:

- [`CheckAndMutateRowRequest.table_name`](https://docs.cloud.google.com/bigtable/docs/reference/data/rpc/google.bigtable.v2#checkandmutaterowrequest) requires `bigtable.tables.mutateRows` on the specified table.
- [`ReadModifyWriteRowRequest.table_name`](https://docs.cloud.google.com/bigtable/docs/reference/data/rpc/google.bigtable.v2#readmodifywriterowrequest) lists `bigtable.tables.readRows` and `bigtable.tables.mutateRows`, with authorization requiring "one or more" of those permissions on the specified table.

The predefined [`roles/bigtable.user`](https://docs.cloud.google.com/bigtable/docs/access-control#predefined_roles) role includes `bigtable.tables.readRows` and `bigtable.tables.mutateRows`.
A permission denial is a fatal failure
[below](#delivery-guarantees-and-state), not a row-level one, because every request to that table
would fail the same way.

Classification follows the service status, without an application-profile admin lookup.
An unambiguous `INVALID_ARGUMENT` reaches the sink failure handler even if its cause is an invalid
profile; `FAILED_PRECONDITION` fails the job.
A dropping handler can therefore discard a profile rejection reported as `INVALID_ARGUMENT`.
The default handler fails the job, and the async helper has no dropping handler.
The single-row routing hint states a prerequisite; the preserved service cause gives the rejection reason.

**Two surfaces over one runtime.** A *sink* surface — a `SinkWriter` in the shape of the batching
writer: one request per record, the answers discarded, `flush()` waiting for every outstanding
request at each checkpoint barrier — and an *async-operator* surface, a `RichAsyncFunction` base
for `AsyncDataStream.unorderedWait` or `orderedWait` or their retrying forms, where each answer
becomes the operator's output. Both resolve the table per record — the sink surface through a `DestinationResolver`, the
function through its own `destination(IN)` step — and the request is built against that table only
when it starts, which is what lets one request shape be routed anywhere. A record whose request comes back `null` — from the serializer on the sink surface, from
the function's own request step on the async one — is skipped exactly as [above](#api-notes):
written nowhere, not a failure, counted by `recordsSkipped`, and emitting nothing.

**`BigtableRequestOptions`** tunes both surfaces — six knobs, all defaulted, in the
[reference]({{< relref "docs/reference/bigtable" >}}#bigtablerequestoptions):
`maxInFlightRequests` (100), `requestTimeout` (20 s), `destinationIdleTimeout` (1 h),
`maxActiveInstances` (16), `perDestinationMetrics` (`false`) and `orderingMode` (`NONE`). It is a
separate type from `BigtableWriterOptions` on purpose: a single-row request has no batch thresholds
and no in-flight bytes, so sharing the type would leave most of its setters inert here.

**By default, two requests for one row may be applied in either order.** The sink surface keeps up
to `maxInFlightRequests` requests outstanding at once, and nothing orders them: on the emulator, ten
interleaved appends to each of twenty rows came back out of order in every run, and on the service 100 appends to one row were out of
order in three of three runs. `orderingMode(OrderingMode.PER_KEY)`
makes the sink surface start a request only once the earlier request for the same row, in the same
table, has been answered: applied, or refused and routed to the failure handler. Requests for other
rows are not held back, and held requests count against `maxInFlightRequests`, which `bufferedRequests`
reports. Each held request costs a round trip: the same 100 appends took about 17 seconds instead of
0.3. As on the batch path, a held request whose turn comes while no record arrives starts with the
next record or at the next checkpoint, and a turn ends when the client answers, so a request a
restart cancelled may in principle still be applied after the row's next request. The async helpers refuse `PER_KEY` when `requestOptions(...)` is called, because the async
operator starts each request as its input arrives and has no place to hold one back; the staged
`EXACTLY_ONCE` sink refuses it too.

**The client's deadline is the only timeout, and neither the client nor the runtime retries.** The
client ships both RPCs with an empty retryable-code set and a 20 s total timeout, and this runtime
keeps it that way: `requestTimeout` is applied to the client as one attempt's whole deadline, no
connector loop sits around it, and there is no knob to add one. Retrying a non-idempotent RPC after
an ambiguous failure could apply an increment twice; the client's own defaults make the same
judgement, and a test pins them so that a client upgrade which changes them goes red rather than
changing the semantics. This is the mirror image of the batching sink's
[retries belong to the client](#retries-belong-to-the-client), for the same reason: the difference
is in the RPCs, not in a preference. The one loop a job can put around a request is Flink's own,
the async operator's retry mode, which the job opts into with a predicate; the runtime treats its
attempts as the job's decision, described with the async surface's timeout below.

**Answers are connector-owned.** `CheckAndMutateRow` answers with a `boolean` — whether the
predicate matched. `ReadModifyWriteRow` answers with the row it wrote, which the runtime hands on as
a `BigtableRow`: the key and its cells, each a family, a qualifier, a timestamp in microseconds, a
value and its labels, with its own Flink type information and serializer so that a job can emit it
downstream, key on it or hold it in state. No client-library type crosses the surface — the
client's `Row` is `@InternalExtensionOnly`, and its request builders carry a table id that the
resolver must own — with the one exception of protobuf's `ByteString`, which is the row key and
cell value type here as it is in the batching sink's `RowMutationEntry`.

The `BigtableRow` and `BigtableRow.Cell` constructors accept mutable and immutable lists.
Both accept empty lists, including those created by `List.of(...)` and `List.copyOf(...)`.
They copy the lists in their supplied order, including duplicates, and expose unmodifiable lists.
A null list throws `NullPointerException`; a null element throws `IllegalArgumentException`.

**On the async surface, capacity and the outer timeout are Flink's.** The operator's capacity — the
number handed to `AsyncDataStream` — is that surface's in-flight bound, while `maxInFlightRequests`
bounds the sink surface. The conditional async helper passes that same value as operator capacity. Flink's operator timeout should sit *above* `requestTimeout`, so that the client's
deadline — with its Bigtable-named message and its ambiguity verdict — is what a slow request fails
on. When the operator timeout fires first, the function cancels the request and fails the record
with a message naming both timeouts; a cancelled request is as ambiguous as a timed-out one.

**Flink's retry mode is the job's own retry, and the function is written for it.**
`AsyncDataStream.unorderedWaitWithRetry` and `orderedWaitWithRetry` call the function again, after
the strategy's backoff, for an input whose failure the job's predicate accepts; a strategy with a
result predicate can retry an empty result too, and a [skipped](#api-notes) record completes with
one. To the runtime an attempt is a new request, with the at-least-once cost of a
[replay](#delivery-guarantees-and-state): a `ReadModifyWriteRow` retried after an ambiguous failure
may apply its increment twice. That is the judgement the runtime declines to make on its own, and
the job makes it here by naming the failures its predicate accepts. The operator timeout spans every
attempt and every backoff of one input, so under retry mode it has to sit above `requestTimeout`
for each attempt the strategy allows, plus the backoff between them. When it fires between
attempts there is nothing to cancel, and the function fails the input with a message saying that no
request was in flight; that failure is counted under no request counter, since the attempt before
it was already counted as what it was. An answer arriving in the moment the timeout fires stands
only if the operator processed it first, as under Flink's own default timeout: otherwise the
function's failure saying the request answered as the timeout elapsed is the outcome, and the
answer's own completion is dropped; the request is counted as answered either way. One exception
belongs to Flink 1.20 and a predicate that accepts that failure: the retry it schedules reopens
the input, and an answer landing after that retry started is taken as the outcome while the retry
runs. Two behaviours of the operator itself shape the arithmetic: on
Flink 1.20 a failure raised by the timeout goes back through the predicate, so a predicate that
accepts it schedules further attempts, each bounded by `requestTimeout` alone and by the strategy's
attempt count, while Flink 2.x refuses a retry once the timeout has elapsed; and at the end of a bounded
input Flink gives every input in its retry set one immediate attempt, under whatever remains of
its operator timeout, beside a retry of it already in flight if there is one.

**The instance cap is met differently by the two surfaces.** One client per (project, instance),
shared by that instance's tables, as [above](#per-record-destinations). At `maxActiveInstances` the
sink surface drains its outstanding requests and evicts the least recently used instance, as the
batching writer does. The async surface cannot wait — `asyncInvoke` must return — so it evicts an
instance with nothing in flight, or fails the record naming the option when every held instance is
busy. Idle tables are swept at the end of each successful non-final `flush()` on the sink surface;
the async surface, which has no flush, sweeps as inputs arrive, at most once per idle timeout,
skipping a table with a request in flight.

## Delivery guarantees and state

This section describes the default bulk sink; [checkpoint-owned writes](#checkpoint-owned-writes) have a separate state and replay contract.

See [Write and key-collision semantics]({{< relref "docs/connectors/delivery-guarantees" >}}#write-and-key-collision-semantics)
for the Table and DataStream API comparison.

**At-least-once.** The writer is stateless — it stores nothing in Flink state — and `flush()` runs
at every checkpoint barrier: it sends what the client has buffered and then waits until every
outstanding mutation has been acknowledged. So a completed checkpoint means Bigtable has applied
every record up to the barrier — other than those the [serializer skipped](#api-notes), which are
written nowhere by design — and discarding operator state can never lose sink-buffered records.

That guarantee assumes the default `FailureHandler.failJob()` policy. Under `logAndDrop()` or
`sendToDeadLetterQueue(...)` a completed checkpoint means every record up to the barrier was either
applied, [skipped by the serializer](#api-notes), or handed to the
[failed-mutation policy](#failed-mutation-policy), which says which failures reach it.

Checkpointing must be enabled in a streaming job. Without it `flush()` never runs mid-stream and
outstanding mutations are lost on a failure; batch execution is covered by the end-of-input flush.

**Whether a replay is idempotent is the serializer's decision.** After a restart the records since
the last checkpoint are written again, and:

- a `setCell` carrying an **explicit** timestamp overwrites the same cell — the second write is
  invisible;
- a `setCell` **without** one takes the writer's wall clock, which the client library stamps when
  the entry is built, so the replay writes another version of the cell, and the table's
  garbage-collection policy (`maxVersions`, `maxAge`) decides how long both survive.

Neither is wrong, but only one of them is a choice made on purpose. Setting the timestamp from the
record — its event time, an updated-at column, `context.timestamp()` — is what makes a replay a
no-op. The no-op is Bigtable's storage model absorbing the duplicate, not the sink: nothing in the
sink tracks or rejects a replayed record, and the
[delivery-guarantees guide]({{< relref "docs/connectors/delivery-guarantees" >}}#bigtable) says
where the effect ends. Note that a cell timestamp is in microseconds but a table's granularity is
milliseconds by default (a table created with microsecond granularity accepts any value), so on a
default table the value must be a multiple of 1000 — `context.timestamp()`, which is in
milliseconds, has to be multiplied rather than passed through. Bigtable answers a violation with `INVALID_ARGUMENT`
(*"Timestamp granularity mismatch. Expected a multiple of 1000 (millisecond granularity)"*), which
makes it a [row-level failure](#error-handling) and so droppable — measured against the service, not
inferred. Worth reading before running a dropping policy: a job that multiplies the timestamp
wrongly produces the violation on *every* record, which is the case that puts the sink into the
[isolation pass](#error-handling) for the whole stream and costs it its batching.

For `addToCell` and `mergeToCell`, the timestamp selects the aggregate cell to update.
It must remain stable when a replay is intended to address that same cell, and must match the table's timestamp granularity.
A timestamp regenerated from a clock on replay can address a different version.
A stable timestamp alone does not deduplicate the contribution: replaying an Int64 Sum input or accumulator can add it again to the same cell.
The connector provides no durable input identity for aggregate mutations, and neither SDK retries nor the sink's isolation resubmissions establish a Flink exactly-once contract.
Repeated contributions are also possible without a Flink restart: if Bigtable applies an input but its response is lost, an SDK retry can apply it again.
A successfully completed job therefore does not prove that each aggregate input contributed only once.

The delete-all-versions followed by `setCell` pattern is atomic only when both mutations are in one entry, in that order.
A replay with the same value and timestamp leaves that replacement in place if no intervening write changed the column.
Replaying an older replacement after a newer write can delete the newer value; an explicit timestamp does not make the deletion conditional.

Deletes replay the same way and are naturally idempotent, with one caveat worth stating: a
`deleteRow` replayed after later writes for the same key would delete those too. That is a property
of the mutation, not of the sink.

**Single-row requests replay too, and neither RPC is idempotent.** On the
[sink surface](#single-row-request-writes) `flush()` waits for every outstanding request exactly as
it waits for every mutation, so a completed checkpoint means the service answered every request up
to the barrier — applied, or refused at the row level and routed. On the async surface the guarantee
is Flink's own: the async operator checkpoints every input whose result it has not yet emitted and
replays those after a restore, so a completed checkpoint there means *emitted or replayed*, never
*applied*. Under either, a replayed `CheckAndMutateRow` re-evaluates its condition against whatever
state the first attempt left, and a replayed `ReadModifyWriteRow` applies its increment or append
**again** — there is no cell timestamp to make it a no-op. That is the at-least-once cost of these
two RPCs, and the failure that fails a job on an [ambiguous answer](#error-handling) states it.

## Error handling

Failures are classified on the task thread — mutation completion callbacks re-dispatch onto Flink's
mailbox, so the writer's state is touched from one thread only — and routed by class:

| Class | Examples | Behavior |
|---|---|---|
| Row-level | `INVALID_ARGUMENT` — a cell timestamp that is not a multiple of 1000, an empty row key | Routed to the configured [failed-mutation handler](#failed-mutation-policy) once confirmed against the one mutation (below); applying the same mutation again could not succeed |
| Missing application profile | `NOT_FOUND` whose description names the profile (`Profile <id> not found.`): `appProfileId` names a profile the instance does not have | Fatal under either disposition, with the profile named in the failure; never repaired, since creating a table cannot supply a profile |
| Missing table | `NOT_FOUND` — the table or one of its column families does not exist, or any other `NOT_FOUND` | [Repaired](#table-auto-creation) under `CREATE_IF_NEEDED`; fatal under the default `CREATE_NEVER`, with the disposition named in the failure. Through an [authorized view](#authorized-views), fatal and naming the view, which may be the missing one |
| Fatal | `PERMISSION_DENIED`, `UNAUTHENTICATED`, `FAILED_PRECONDITION`, `OUT_OF_RANGE`; an outage the client's own retries gave up on (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, the two it retries) or a contended or overloaded service it does not retry at all (`ABORTED`, `RESOURCE_EXHAUSTED`); failures carrying no status at all | Fail the ongoing write or checkpoint |

The row-level examples are the ones measured against the service, and they are the whole list this
page will vouch for — see [what the gated suite measures](#testing). Two conditions that read like
`INVALID_ARGUMENT` candidates are not: an entry carrying more than 100,000 mutations, or more than
200 MiB of them, is rejected by the **client**, before any RPC, so it arrives as a serialization
failure rather than as a service rejection (see
[serializer failures](#failed-mutation-policy) — such a `FailedMutation` carries no entry and no row
key). The check sits in the mutation list itself, so it covers `deleteCells` and `deleteRow` exactly
as it covers `setCell`.

The split's purpose is that a *dropping* handler never sees a condition. An outage would otherwise
bleed the stream one mutation at a time instead of backpressuring it, and a missing column family —
which fails every record alike — would empty the whole stream into the dead-letter destination under
a green job. `NOT_FOUND` is checked ahead of everything else in the chain, because acting on it is
safe where a drop would not be: the [repair](#table-auto-creation) re-applies and never discards,
and under `CREATE_NEVER` the outcome is a job failure either way.

**A rejection is confirmed against one mutation before it is routed.** Bigtable may reject a whole
`MutateRows` request rather than the entry that provoked it, and the client then fails every entry of
that batch with the same status — measured against the service, one bad record written beside a good
one had **both** futures fail with the same `INVALID_ARGUMENT` and neither row written. Routing on
that report would hand a dropping handler a whole batch for one bad record.

So a row-level rejection answering a batched request is *parked* rather than routed, and the sink
runs an **isolation pass**: each parked mutation is re-submitted as the only entry of its own
request, so the service answers it alone. One that succeeds was collateral damage and is now
applied; one rejected again is the mutation the service really refused, and only that one reaches
the handler. The pass runs before every checkpoint completes and again as soon as the next record is
written, so nothing waits in the park across a checkpoint —
[`parkedEntries`](#metrics) is what reports its depth.

The cost is a real one and worth planning for: while isolating, the sink spends roughly one request
per record, so a stream with frequent rejections loses the batching it normally gets. That is the
price of not discarding the records batched with a bad one
([#239]({{< param BookRepo >}}/issues/239)).

Under the default `failJob()` policy that cost is bounded by the failure itself — the first
confirmed rejection fails the job, so the pass isolates one mutation and stops. It is a **dropping**
policy that pays it, and what ends the pass there is
[`maxConsecutiveRejections`]({{< relref "docs/reference/bigtable" >}}#bigtablewriteroptions)
([#361]({{< param BookRepo >}}/issues/361)): a dropping policy is a decision to keep running
through *anomalous* records, and a stream being refused wholesale is not that — it is broken data
degraded to one request per record under a green job — so once that many confirmed rejections
arrive in a row, with not one successfully applied mutation between them, the job fails with a
message naming the option, the count and the last rejection's status. Every mutation rejected up to
that point — the tripping one included — was routed to the handler first; what a handler had
durably delivered by then follows the `FailureHandler` contract's own checkpoint-contingent
guarantee. Any applied mutation resets the count — an occasional bad record can never accumulate into a
failure — and only rejections the pass has *confirmed* count: records the serializer rejects say
nothing about the service's view of the stream. The `-1` sentinel removes the bound for a pipeline
that really does want to trickle through arbitrarily bad data.

**Only a status that is unrecoverable by definition is routed**, which is why the row-level class is
`INVALID_ARGUMENT` alone. gRPC defines it as *"problematic regardless of the state of the system"*
and [AIP-194](https://google.aip.dev/194) lists it as must-not-retry; `FAILED_PRECONDITION`, by the
same definition, means the system is *not in the required state*, so a mutation rejected with it
might well be accepted later — dropping it would be data loss, however data-shaped the failures it
names look.

Routing takes **both halves** of a condition, and each half reads the cause chain differently on
purpose: no transient status *anywhere* in the chain, so an unstable service cannot produce a dead
letter even when a data-shaped status sits in front of it; and the chain's *first* classifiable
status is `INVALID_ARGUMENT`, because one buried under an `INTERNAL` or an `UNKNOWN` describes the
inner call, and dropping the mutation over it would discard a record on a server-side failure. The
two mistakes are mirror images, and the classifier's tests pin both.

A failure captured in a completion callback is rethrown on the task thread from the next `write()`
or `flush()`, and `flush()` waits for every outstanding mutation, so a failure can never slip past a
checkpoint barrier.

**A failure the sink has already acted on is not reported a second time when the task closes.** The
client's batcher accumulates every entry failure of its lifetime and re-states all of them as it
shuts down, which consuming a mutation's own future does not clear — so the sink absorbs that report
and logs it rather than letting it fail a job the configured policy had deliberately kept running.
Logging is also all that can be done with a failure that *first* appears during close, carried by a
batch the shutdown itself sent: Flink stops accepting mailbox work before it closes operators, so
the completion that would classify and route such a failure can no longer run, and that log line is
its only record. The mutation itself is covered by at-least-once, since a close with unsent work
only happens on a path that is already ending the job.

**A single-row request draws one more line: ambiguity.** The
[single-row runtime](#single-row-request-writes) reads a failure through the same classifier, so the
two families cannot drift in how they see a status, and it keeps both halves of the rule above —
only `INVALID_ARGUMENT` is row-level, and an unstable service never produces a dead letter. What
differs is that a request-response RPC has one attempt and no retry, so a failure that ends the call
before the service answers leaves the service's state *unknown*:

| Class | Statuses | Behavior |
|---|---|---|
| Row-level | `INVALID_ARGUMENT`, with no ambiguous status anywhere in the chain; or a request the client's own validation refuses before it is sent (`IllegalArgumentException` or `IllegalStateException` thrown from the call — a `CheckAndMutateRow` whose `then` and `otherwise` are both empty) | On the sink surface, routed to the configured `FailureHandler<FailedRequest>`; on the async surface, fails the job |
| Ambiguous | `DEADLINE_EXCEEDED`, `UNAVAILABLE`, `ABORTED` or `CANCELLED` anywhere in the chain, or a cancelled request | Fails the job with a message naming the RPC and the table, saying that the service may or may not have applied it, and stating what a [replay](#delivery-guarantees-and-state) does to each RPC |
| Fatal | Everything else: `NOT_FOUND` (the table, one of its families or the application profile does not exist; a missing profile is named in the failure), `PERMISSION_DENIED`, `RESOURCE_EXHAUSTED`, failures carrying no status | Fails the job. There is no isolation pass — a request has exactly one identity — and no [auto-creation repair](#table-auto-creation), which is the batching sink's feature |

A deadline failure is additionally counted under [`requestsTimedOut`](#single-row-request-metrics).
The async surface has **no failure handler**: the handler contract is task-thread, and an answer
arrives on a client thread with no mailbox to hop back onto, so every failed request fails the job
there. The conditional helper emits successful predicate outcomes as values; an RPC failure
completes the input exceptionally. The read-modify-write helper emits successful changed cells and likewise fails RPC errors.

### Failed-mutation policy

Two data-shaped failures are pluggable: a record the serializer rejects, and a row-level rejection.
A record the serializer *skips* by returning `null` is neither: it is not a failure, so it never
reaches the handler and is counted by [`recordsSkipped`](#metrics) rather than
`numRecordsSendErrors`.
The policy is `failedMutationHandler(...)`, taking the shared `FailureHandler<FailedMutation>` SPI
from `flink-connector-gcp-base` ([#37]({{< param BookRepo >}}/issues/37) standardizes it across the
connectors in this repository):

{{< java-snippet file="BigtableConnectorFailedMutationPolicy.java" tag="bigtable-connector-failed-mutation-policy" >}}

- `FailureHandler.failJob()` (default) — every failed mutation fails the checkpoint
- `FailureHandler.logAndDrop()` — logs each failed mutation at WARN and drops it
- `FailureHandler.sendToDeadLetterQueue(...)` — forwards each one to a `DeadLetterQueue`
  (experimental)

`FailedMutation` carries the destination, the `RowMutationEntry` (`null` when serialization itself
failed), the row key, and — as the shared contract's payload — the **serialized
`MutateRowsRequest.Entry`**, so a dead-letter consumer recovers every mutation of the row with
`MutateRowsRequest.Entry.parseFrom(bytes)` rather than just learning which row it was. Delivery of
handled elements is at-least-once for failures that recur on replay; the SPI's own page states that
guarantee in full.

The [single-row sink surface](#single-row-request-writes) takes the same SPI as
`FailureHandler<FailedRequest>`, and the same two failures reach it: a record the serializer
rejects and a [row-level rejection](#error-handling). `FailedRequest` carries the destination, the
operation (`CHECK_AND_MUTATE_ROW` or `READ_MODIFY_WRITE_ROW`), the row key, the message and the
cause — and its payload is **`null`**. The runtime holds a request as connector-owned
values that become the client's builder only when the request starts, and the builder's wire form
is reached through an `@InternalApi` conversion this connector declines to depend on for a
dead-letter payload, so a dead-letter consumer learns which row and which RPC failed rather than the
request's contents. The conditional model does not define a dead-letter wire encoding; consumers cannot reconstruct a complete request from `FailedRequest`.

`PubSubDeadLetterQueue`, this repository's one shipped implementation, reports what it published,
what it still holds and how long its waits take on **this sink's** writer
group — documented once, with the queue, under
[Dead-letter metrics]({{< relref "docs/connectors/datastream/pubsub" >}}#dead-letter-metrics).

`PubSubDeadLetterQueue.builder().serviceAccountKeyFile(path)` selects credentials for the dead-letter
publisher independently of this Bigtable sink's credentials.
Each sink writer reads the file when it opens the queue, so the path must be readable on every
TaskManager that can run the sink.
If the setting is absent, the queue uses application-default credentials.
The Pub/Sub [credential file deployment]({{< relref "docs/connectors/datastream/pubsub" >}}#credential-file-deployment)
note covers Kubernetes Secret mounts, session clusters and rotation.

Watch [`numRecordsSendErrors`]({{< relref "docs/connectors/datastream/bigtable" >}}#metrics) rather
than the job status when running anything other than `failJob()`: it counts every mutation the
handler received. A **serializer** bug rejecting every record shows up only as a rate — serializer
rejections never count toward
[`maxConsecutiveRejections`]({{< relref "docs/reference/bigtable" >}}#bigtablewriteroptions), since
they say nothing about the service's view of the stream — where a stream the *service* refuses
wholesale fails the job at that bound. It counts records rather than batches: a rejection is
[confirmed against one mutation](#error-handling) before the handler sees it.

## Staged metrics

These metrics apply to the experimental checkpoint-owned mode.
Writer gauges exclude the committer's pending checkpoint collections.
The committer's client reports its own `CheckAndMutateRow` metrics as [client-library metrics](#client-library-metrics) when they are exported to Flink.

| Metric | Type | Meaning |
|---|---|---|
| `stagedEntries` | gauge | Entries held by this writer before transfer to the committer |
| `stagedBytes` | gauge | Serialized request bytes plus the per-entry admission allowance held by this writer |
| `requestsDeduplicated` | counter | Successful commits whose retained marker already existed |
| `requestsCompleted` | counter | Successful conditional responses, including deduplicated envelopes |
| `requestsFailed` | counter | Commit invocations that fail, including validation and interruption |
| `recordsSkipped` | counter | Serializer results skipped before staging |

When enabled, per-destination `recordsSend` counts submitted attempts and `sendErrors` counts response failures observed while draining futures under the committer's `destination` metric group.
Outstanding requests cancelled when the commit fails or is interrupted are not counted by `sendErrors`.
An RPC failure does not establish whether the row was applied.

## Metrics

Registered on the sink writer's metric group, one set per subtask:

| Metric | Type | Meaning |
|---|---|---|
| `numRecordsSend` | counter (Flink standard) | records handed to the client library for application |
| `numBytesSend` | counter (Flink standard) | their serialized size |
| `numRecordsSendErrors` | counter (Flink standard) | records routed to the failed-mutation handler |
| `recordsSkipped` | counter | records the serializer skipped by returning `null` — neither sent nor failed |
| `inFlightEntries` | gauge | entries the service has not acknowledged, against `maxInFlightEntries` (together with `bufferedEntries` under `OrderingMode.PER_KEY`) |
| `inFlightBytes` | gauge | their serialized size, against `maxInFlightBytes` |
| `parkedEntries` | gauge | entries held for [the isolation pass](#error-handling) or the [auto-creation repair](#table-auto-creation) |
| `bufferedEntries` | gauge | entries held back under `OrderingMode.PER_KEY` and not yet handed to a batcher, because an earlier entry for their row was unanswered when they arrived; always `0` under the default |
| `activeClients` | gauge | active instance slots currently tracked by this writer subtask, against `maxActiveInstances` |
| `capacityEvictions` | counter | instance slots removed from the tracked set after the active-instance capacity selected the least recently used instance |
| `idleEvictions` | counter | instance slots removed from the tracked set after the idle sweep evicted their last live table |
| `errorClass.CODE.errors` | counter | failed mutations by status code, `CODE` being a gRPC status name or `UNCLASSIFIED` |
| `tablesCreated` | counter | tables created by [auto-creation](#table-auto-creation), including aggregate SQL startup; declared families included |
| `columnFamiliesAdded` | counter | families added to an existing table by repair or aggregate SQL startup |
| `destination.TABLE.recordsSend`, `destination.TABLE.sendErrors` | counter | the same two counts per table, **only** with `perDestinationMetrics(true)` |

**`numRecordsSendErrors` is the counter to watch when the handler is not `failJob()`.** It counts
exactly what reached `failedMutationHandler(...)` — a record the serializer rejected, and a mutation
the service answered `INVALID_ARGUMENT` — whether the handler then dropped it or failed the job. A
serializer bug that makes *every* record invalid is dropped one at a time under a dropping policy,
and this counter is what shows it while the job stays green.

**`parkedEntries` is what to watch beside it.** As
[the error-handling section](#error-handling) describes, a row-level rejection reported against a
whole batch is held for the isolation pass rather than routed, and a missing table's `NOT_FOUND`
under `CREATE_IF_NEEDED` is held for the repair; this gauge is the only thing that reports those
entries: they have already left `inFlightEntries` and have not yet reached the handler. It is a
*transient* reading rather than a backlog — both passes empty their park at the next record or the
next checkpoint, whichever comes first — so what a dashboard shows is how often a sample catches
the writer mid-isolation or mid-repair. Frequent non-zero samples mean the sink is spending its
requests one entry at a time, or waiting out a recovery backoff. A batched rejection is
deliberately *not* counted under `errorClass.INVALID_ARGUMENT.errors`, so that counter reports
records the service refused rather than the batch sizes they travelled in; a parked `NOT_FOUND`
**is** counted under `errorClass.NOT_FOUND.errors`, per entry, because a missing table leaves no
identity to confirm — every entry genuinely failed on it, and each failed re-application during a
repair is a further give-up.

**`tablesCreated` and `columnFamiliesAdded` split first contact from schema drift.** A created
table's families ride along in `tablesCreated`; `columnFamiliesAdded` counts only families the
repair or aggregate SQL startup added to a table that already existed — the signal that what a job declares and what the
table holds had drifted apart. Both are registered whatever the disposition, so a `CREATE_NEVER`
dashboard reads zeroes rather than holes.

**`errorClass` does not measure retry volume here.** Cloud Tasks owns its retries, but its error
classes still describe failed attempts rather than retry count: first failures count, and a retry
selected from a nested status is classified under the outer status. This connector leaves retrying
to the client (see [Retries belong to the client](#retries-belong-to-the-client)), which retries per
entry inside the batcher and surfaces nothing until it gives up. Every code counted here is
therefore a mutation the client already exhausted its budget on — `UNAVAILABLE` here means an outage
that outlasted ten minutes of backoff, not one slow call. The client's own retry attempts are
invisible to this sink, and no metric in this table reports them; the client reports them itself
under `rpcMethod.METHOD.retries`, with [its own metrics](#client-library-metrics) exported.

**`numRecordsSend` counts records, not attempts**, as it does in every connector here, which is what
makes the number comparable across them. Retries inside the SDK cost nothing to exclude, since they
never surface; the one re-entered call site is the isolation pass, and a mutation it re-submits was
counted by the write that admitted it. The
consequence is the same one the other pages state — `numBytesSend` is payload volume rather than
wire volume, since a mutation the client retried three times moved three times its size.

**`perDestinationMetrics` is off by default, and should stay off for a resolver whose destinations
are many.** Flink cannot unregister a metric, so every table the job has ever written to keeps its
counters for the lifetime of the task — and, for the same reason, a table whose batcher was
[evicted](#per-record-destinations) and later rebuilt resumes its old counters rather than
restarting at zero. Switch it on when the table set is small and known; the option is in
[`BigtableWriterOptions`]({{< relref "docs/reference/bigtable" >}}#bigtablewriteroptions). A sink
built with `table(...)` is not excepted: the writer does not inspect the resolver, so there the two
counters simply restate the totals above.

`currentSendTime` is deliberately **not** set: the client batches mutations and completes their
futures asynchronously, so any latency this writer could report would measure its own bookkeeping
rather than the service's response time — a missing number beats a wrong one. The client's own
latencies are what [the client-library metrics](#client-library-metrics) report. There is no committer
either (the sink is single-phase), so Flink's committer metrics do not apply.

### Client-library metrics

The Bigtable client measures its own RPCs, and by default it exports those measurements only to Cloud Monitoring.
With `exportClientMetricsToFlink(true)` (`client-metrics.export-to-flink` in SQL), the component that owns the client also reports them on its own metric group, so every configured Flink metric reporter sees them.
The client records them into an OpenTelemetry instance the connector supplies, which adds each value straight into a Flink counter; the connector sends nothing to Cloud Monitoring or any other service on their behalf.

Each RPC method gets a `rpcMethod.METHOD` subgroup, where `METHOD` is the method name without its `Bigtable.` prefix.
A component registers the methods its client calls when it opens:

| Component | Metric group | `METHOD` |
|---|---|---|
| At-least-once sink writer | the writer's | `MutateRows` |
| `EXACTLY_ONCE` sink | the committer's; the writer stages without a client | `CheckAndMutateRow` |
| Conditional sink, async helper, SQL `BigtableCheckAndMutateFunction` | the writer's, the async operator's, or the function's `bigtableSql.<name>` group | `CheckAndMutateRow` |
| Read-modify-write sink, async helper, SQL `BigtableReadModifyWriteFunction` | the same three | `ReadModifyWriteRow` |
| Scan source | each reader's; the enumerator's, which samples row keys to plan its splits | `ReadRows`; `SampleRowKeys` |
| Change Streams source | each reader's; the enumerator's, which discovers the partitions | `ReadChangeStream`; `GenerateInitialChangeStreamPartitions` |
| SQL lookup, `NONE` or `PARTIAL` cache | the lookup function's | `ReadRow` |
| SQL lookup, `FULL` cache | none: Flink gives the cache's loader no metric group, so its `ReadRows` reach Cloud Monitoring only, while that export runs | — |

A reporter that reads group variables as tags (Prometheus, Datadog, OTLP) sees the method as a tag on one metric name, as it sees `CODE` under `errorClass`.

| Metric | Type | Meaning |
|---|---|---|
| `rpcMethod.METHOD.operations` | counter | operations the client completed, successful or not; an operation spans its retries |
| `rpcMethod.METHOD.operationTimeMillis` | counter | their total duration in milliseconds, retries and backoff included |
| `rpcMethod.METHOD.attempts` | counter | RPC attempts the client sent, retries included |
| `rpcMethod.METHOD.attemptTimeMillis` | counter | their total duration in milliseconds, as the client observed it |
| `rpcMethod.METHOD.retries` | counter | attempts after the first of each operation |
| `rpcMethod.METHOD.connectivityErrors` | counter | attempts that never reached a Google data center, judged by the absence of Google's response headers |
| `rpcMethod.METHOD.attemptsWithServerTiming` | counter | attempts whose response carried the Google front end's server timing; the denominator of `serverTimeMillis` |
| `rpcMethod.METHOD.serverTimeMillis` | counter | their total time from entering the Google data center to completion, in milliseconds |
| `rpcMethod.METHOD.firstResponseTimeMillis` | counter | total time from an operation's start to its first response, in milliseconds, summed over the operations the client records it for: a streamed `ReadRows`, and every operation it serves on the session path (single-row reads, recorded as `ReadRow`, and conditional and read-modify-write calls, described below). A single-row-key `ReadRows` and a `ReadRow` on the classic path add nothing, so dividing by `operations` gives the mean only where every operation is of the recorded kind; under any other method it stays zero |
| `rpcMethod.METHOD.applicationTimeMillis` | counter | total time per operation that its attempts did not spend on the server, in milliseconds, which the client attributes to the application consuming responses; divide by `operations` |

Latencies arrive as a count and a millisecond sum, so a backend divides the rate of the sum by the rate of the count for the mean over any window.
Only those two are kept, not percentiles, buckets or extremes, which keeps every series a monotonic counter that any reporter can rate.
Two histograms report only their sum, because the client records them at most once per operation: application time for every operation, so its count would repeat `operations`, and first-response time for the operations named in its row.
The client's `throttling_latencies` is not reported at all: the client adds a batch's flow-control wait to it in milliseconds but records the total as nanoseconds, and carries the total across attempts, so it measures neither a duration nor one attempt.

Every attribute the client attaches other than the method (status, table, application profile, cluster, zone, client id) is ignored, so a component reports ten series per method whatever it reads or writes.
Failures by status are what a sink's `errorClass.CODE.errors` already counts.
A component whose clients reach several instances or application profiles reports their RPCs together.

An operation ends when the RPC's last response arrives, so its series move then: a `ReadRows` operation is one stream a reader opens over a range (a reader reopens one after each wake-up), and a `ReadChangeStream` operation is one partition's stream, which can stay open for as long as the partition does.
An enumerator's series belong to the source rather than to one enumerator: Flink keeps one enumerator metric group for as long as the JobManager leads the job and drops a second registration of a name in it, so every enumerator that a failover or a restart builds records into the series the first one registered.
That holds under the default and the adaptive scheduler alike, as it does for the [source's other enumerator metrics](#source-metrics).

The client adds to the counters as it records, so a report reads the totals up to that moment: the attempt series move as each RPC attempt ends, and the operation series as each operation ends, retries included. Until then they read zero.
A count and its sum are added separately, so a report taken while the client records can see one value more in one of them; over a rate window the difference vanishes.
A method the client reports and the component did not register is logged once, at `WARN`, and is not reported.
Against the emulator the client records too, with one deviation: the emulator sends none of the Google front end's headers, so every attempt counts under `connectivityErrors` and `attemptsWithServerTiming` stays zero.

**Exporting to Flink does not stop the export to Cloud Monitoring.**
The client keeps its built-in exporter beside the second recorder this option adds, and it also exports per-connection and channel-pool measurements that only Cloud Monitoring receives.
`exportClientMetricsToCloudMonitoring(false)` (`client-metrics.export-to-cloud-monitoring = 'false'`) removes that exporter, whether or not anything is exported to Flink.
Beside a configured endpoint the client library may also leave it out by itself, as [Regional and private endpoints](#regional-and-private-endpoints) describes.
The sources' enumerators never keep it: they open a client for each call on the JobManager, the Change Streams enumerator every 10 seconds, and each such client would report under a client id of its own and run its exporter's channel on gRPC's own event-loop group (see [gRPC threads and job shutdown]({{< relref "docs/connectors" >}}#grpc-threads-and-job-shutdown)).
Their series in Flink are unaffected.
Off Google Cloud it also removes a stall: when a client closes, the exporter detects the platform by connecting to the metadata server's address with no timeout, and where nothing answers there, a close can wait for the operating system's connect timeout (75 seconds, measured on [#1815]({{< param BookRepo >}}/issues/1815) and again on [#1902]({{< param BookRepo >}}/issues/1902), where a client without the exporter closed in under a millisecond).

**Single-row operations can take another path, where a scan's single-key reads go unreported.**
The Bigtable client can serve single-row reads, `MutateRow`, `CheckAndMutateRow` and `ReadModifyWriteRow` over a newer, session-based path, which the service enables through the session diversion in its client configuration, for all four at once or per method, and which is off until it does. On 2027-01-02 it had enabled the path for the point reads of the connector's test project.
A lookup's `ReadRow` can take it, and so can a scan whose only range is one row key (a SQL `WHERE` on one row key), which the client then records as `ReadRow` rather than `ReadRows`.
So can the conditional writes of the exactly-once committer and the conditional sink, and the calls of the read-modify-write sink, async helpers and SQL functions, which keep their own method names there.
On that path the client records into the connector's recorder whether or not its built-in exporter is present (`MetricsImpl.newTableTracer`), so the Cloud Monitoring option does not change what reaches Flink.
A scan reader's single-key reads arrive under `ReadRow`, which the reader does not register, so they are logged once and dropped.
No component calls `MutateRow`.

Every component that owns a Bigtable data client takes both options: the sink in either delivery guarantee, the single-row sinks and async helpers, the SQL async functions (as `client-metrics.export-to-flink` and `client-metrics.export-to-cloud-monitoring` in their settings), both sources, and the lookups.
The `FULL` lookup cache takes only the Cloud Monitoring one in effect, for the reason in the table above.

### Single-row request metrics

Registered by the [single-row runtime](#single-row-request-writes) on the sink writer's group or, on
the async surface, on the operator's group. The sink surface also moves Flink's `numRecordsSend` and
`numRecordsSendErrors` with the meaning the table [above](#metrics) gives them — a record is sent
when the client accepts its request, and a send error is a record routed to the handler, whether
the serializer rejected it, the client's validation refused it or the service answered
`INVALID_ARGUMENT` — so a dashboard built on those reads the two sink families alike, and a failure
that fails the job is under `requestsFailed` but under neither of them, exactly as the batching
sink's is not. An operator group has no such counters, and the async surface routes nothing.

A record whose failure came before the client took a request — a destination that resolved to
`null`, a request step that threw on the async surface, a client that refused to start the call —
fails the write or the record without moving `requestsAccepted`, `requestsFailed` or `errorClass`:
no request existed to count. And on the async surface a request the service answered counts as
completed even when the function's result step then fails the record, because the service did
answer it.

| Metric | Type | Meaning |
|---|---|---|
| `requestsAccepted` | counter | requests the client accepted — one per record, since a single-row RPC carries one row |
| `requestsCompleted` | counter | requests the service answered, including responses whose empty-branch policy fails the job |
| `predicatesMatched` | counter | successful conditional responses whose predicate selected cells |
| `predicatesNotMatched` | counter | successful conditional responses whose predicate selected no cells |
| `emptyBranchesSelected` | counter | successful conditional responses whose selected mutation list was empty, before policy handling |
| `requestsFailed` | counter | requests that did not complete — row-level, ambiguous and fatal failures alike — plus, on the sink surface, records the serializer rejected or the client's validation refused and, on the async surface, requests Flink's operator timeout ended |
| `requestsTimedOut` | counter | those of them that ended on a deadline: the request's own (`DEADLINE_EXCEEDED`) or, on the async surface, Flink's operator timeout. Counted on top of `requestsFailed`; an operator timeout that finds no request in flight, between the attempts of Flink's retry mode, or finds the request answered as it fires, counts nothing |
| `inFlightRequests` | gauge | requests accepted and not yet answered, against `maxInFlightRequests` on the sink surface (together with `bufferedRequests` under `OrderingMode.PER_KEY`) and the operator's capacity on the async one |
| `bufferedRequests` | gauge | sink surface only: requests held back under `OrderingMode.PER_KEY` and not yet started, because an earlier request for their row was unanswered when they arrived; always `0` under the default |
| `activeClients` | gauge | instance clients held by this subtask, against `maxActiveInstances` |
| `capacityEvictions` | counter | instances evicted to make room under `maxActiveInstances` |
| `idleEvictions` | counter | instances evicted after their last table went idle past `destinationIdleTimeout` |
| `recordsSkipped` | counter | records whose request was `null` — neither sent nor failed |
| `errorClass.CODE.errors` | counter | failed requests by status code, `CODE` being a gRPC status name or `UNCLASSIFIED`; a record the serializer rejected carries no status and is counted under none |
| `destination.TABLE.recordsSend`, `destination.TABLE.sendErrors` | counter | the standard pair per table — requests the client accepted and records routed to the handler — **only** with `perDestinationMetrics(true)` |

These counters describe attempts within one running subtask, not unique application records.
Recovery creates fresh task metrics and can submit a previously applied append or increment again.
`requestsAccepted` does not prove a unique service application, and no replay counter can infer external deduplication.

**There is no counter of discarded answers on the sink surface**: every completed request discards
its answer there, so the count would equal `requestsCompleted`. And `errorClass` here counts one
attempt per request, since the client retries neither RPC — `UNAVAILABLE` under it means one failed
call, not an outage that outlasted a backoff budget as it does in the table above.

### Source metrics

Registered on the source reader's and the split enumerator's metric groups.
The clients' own per-method RPC metrics are the [client-library metrics](#client-library-metrics), registered on the same groups when they are exported to Flink.
The enumerator's counters count for as long as the JobManager leads the job: an enumerator that a failover or a restart builds adds to the counters the first one registered, and the enumerator's gauges read the enumerator now running.
A JobManager failover, or a JobManager that loses and regains leadership, starts the counters again from zero.

| Metric | Type | Meaning |
|---|---|---|
| `rowsRead` | counter | rows this subtask pulled off a stream |
| `changeStreamMutationsRead` | counter | change-stream mutations this subtask received |
| `changeStreamHeartbeatsRead` | counter | heartbeats this subtask received; they advance state without producing a record |
| `changeStreamReadsStarted` | counter | `ReadChangeStream` RPCs this subtask opened, including token-based reopens and fair rotations |
| `activeChangeStreamReads` | gauge | `ReadChangeStream` RPCs currently open in this subtask |
| `queuedChangeStreamPartitions` | gauge | assigned partition splits waiting for a read slot in this subtask |
| `queuedChangeStreamPartitionLagMillis` | gauge | wall-clock lag of the oldest checkpointed position among this subtask's queued partitions, or zero when none are queued |
| `missedHeartbeatIntervals` | gauge | maximum whole five-second heartbeat intervals since any active read last returned a mutation or heartbeat |
| `changeStreamCloseStreamsRead` | counter | `CloseStream` records this subtask received |
| `changeStreamUserMutationsRead` | counter | user-initiated mutations this subtask received |
| `changeStreamGarbageCollectionMutationsRead` | counter | garbage-collection mutations this subtask received |
| `changeStreamMutationEntriesFiltered` | counter | mutation entries removed by configured family or qualifier output filters |
| `changeStreamRecordsSkippedWithoutChange` | counter | mutations whose every entry was filtered and whose deserializer was bypassed because `skipMessagesWithoutChange(true)` was configured |
| `partitionLowWatermarkMillis` | gauge | minimum checkpointed low watermark across every active and queued partition assigned to this subtask, as epoch milliseconds |
| `recordsSkipped` | counter | rows or change-stream mutations the deserializer emitted no record for |
| `numRecordsIn` | counter (Flink standard) | records handed downstream. With a one-to-many deserializer this is neither `rowsRead` nor `rowsRead` minus `recordsSkipped` |
| `splitsAssigned` | counter | splits handed to a reader. On the enumerator, so one set per job |
| `splitsReturned` | counter | splits a failed reader gave back. On the enumerator |
| `changeStreamPartitionsDiscovered` | counter | initial and successor service partitions first accepted into the coordinator ledger. On the enumerator; an enumerator that rebuilds its ledger after a restart, from scratch or from an older checkpoint, counts the partitions it accepts again |
| `changeStreamPartitionSplits` | counter | successor partitions created from one parent, including a one-to-one move; a counted successor may still wait for a checkpoint before it is assigned. On the enumerator |
| `changeStreamPartitionMerges` | counter | successor partitions created once tokens from multiple parents cover their target; a counted successor may still wait for a checkpoint before it is assigned. On the enumerator |
| `unassignedChangeStreamPartitionLagMillis` | gauge | wall-clock lag of the oldest unassigned partition in the coordinator, a successor waiting for a checkpoint included, or zero when none are unassigned. On the enumerator |
| `changeStreamPartitionsReconciled` | counter | missing service partitions reconstructed from tokens or a tracked low watermark. On the enumerator |
| `changeStreamTokenlessRestarts` | counter | reconciliations that had to restart without a continuation token after the long grace period. On the enumerator |
| `rowKeySamplesTaken` | counter | `SampleRowKeys` calls, on the enumerator: one each time an enumerator's planning call completes, none for one that restored the plan. A checkpoint that starts after a rise records the plan unless the job restarts first, so once such a checkpoint has completed with no restart in between, a further rise means the plan was recomputed; in a run started from a savepoint or a checkpoint that recorded the plan, any rise does. Inside a `HybridSource`, each sub-source that plans adds its own rise. A recomputed plan would renumber the splits the readers hold |
| `unassignedSplits` | gauge (Flink standard) | splits planned but not yet handed out. On the enumerator |

There is deliberately **no bytes-read counter**. A row does not report its serialized size, and a
number summed from its keys, qualifiers and values would look exactly like the quantity Bigtable
bills for while not being it. There is no records-remaining gauge either: the samples estimate bytes
for a table's sections and say nothing about how many rows are left inside a range.

### Operating Change Streams capacity

Read `activeChangeStreamReads`, both queued metrics, `unassignedSplits`, and `unassignedChangeStreamPartitionLagMillis` together.
If aggregate active reads reach `source parallelism * maxConcurrentStreamsPerSubtask` while queued lag grows, increase source parallelism or raise the per-subtask bound after checking subtask and Bigtable cluster resources; unassigned lag is not a capacity signal, as below.
If the goal is fewer reads and less callback work in each subtask without reducing aggregate capacity, increase source parallelism before lowering the per-subtask bound.

Persistently queued partitions beside free read slots indicate a reader scheduling, rotation, or handover problem; infer free slots in a subtask from its configured bound minus its active and queued counts.
Partitions beyond the subtasks' free read slots stay unassigned until every source subtask has reported its reads; partitions also stay unassigned while a failed subtask restarts and, under the default partition hand-off, while a successor waits for its parent's close to be final: the first checkpoint taken after the close must complete, and a close a region failover takes back waits until its re-read closes again and a checkpoint taken after that close completes. Unassigned partitions that persist for several checkpoint intervals while checkpoints complete, no subtask restarts and no partition is being read again after a failover indicate an assignment-protocol problem.
Alert before the minimum active or queued low watermark, or the oldest unassigned position, approaches the table's configured Change Streams retention boundary.

The connector metrics cannot reproduce Bigtable cluster load or retained log volume.
Monitor `bigtable.googleapis.com/cluster/cpu_load_by_app_profile_by_method_by_table`, filtered to the Change Streams application profile, table, and `ReadChangeStream` method, together with `bigtable.googleapis.com/table/change_stream_log_used_bytes`.
The Bigtable `server/latencies` metric measures the lifetime of the streaming request, so it is not a change-processing latency signal.

The counters follow Beam's initial-partition, split, merge, reconciliation, heartbeat, `CloseStream`, user-mutation, garbage-collection-mutation, and active-stream signals where the runtimes have equivalent lifecycle points.
Flink keeps the partition ledger in checkpoint state, so Beam's orphaned metadata-table counter has no counterpart.
Flink's `currentEmitEventTimeLag` describes the latest emitted record rather than Beam's lifetime processing-delay distribution, and the connector does not duplicate Flink's `numRecordsIn`, `watermarkLag`, split `currentWatermark`, or `sourceIdleTime` metrics.

## OpenTelemetry tracing

The Bigtable data client can record OpenTelemetry spans for the calls the connector makes through it.
`enableOpenTelemetryTracing()` turns that on for one source, sink or async helper, `'opentelemetry-tracing.enabled' = 'true'` turns it on for every direction a [table]({{< relref "docs/connectors/table/bigtable" >}}#options) is used in, and the [SQL async functions]({{< relref "docs/connectors/table/bigtable-functions" >}}) take the same key among their settings.
Left unset, the client records no spans.

The spans show when one call ran, how often the client retried it and what error it received.
For counts and latencies over all calls, use the [client-library metrics](#client-library-metrics) instead; both can be on at once.

### Where the spans go

Without an argument, the client records into the global OpenTelemetry instance of each TaskManager, which an [OpenTelemetry Java agent](https://opentelemetry.io/docs/zero-code/java/agent/) attached to the TaskManager JVMs provides.
`enableOpenTelemetryTracing(OpenTelemetrySupplier)` records into an instance the job supplies instead.
The tracing page describes [what either choice requires]({{< relref "docs/connectors/tracing" >}}#where-the-instance-comes-from) of the job, which is the same for every connector.

Each component that owns a data client on the TaskManager calls the supplier once, as it starts: a sink's writer (the committer under `EXACTLY_ONCE`, whose writer opens no data client), an async function, a source reader and a lookup function.
A `FULL` lookup cache calls it when the lookup opens and once more for each load.
A component whose instance has a no-op tracer provider fails to start and names the cause.

The calls made on the JobManager are not traced: a scan's `SampleRowKeys` planning, the partition discovery and checks of a Change Streams source, and everything the sources' enumerators do.
Neither are the Admin API calls, such as those that create a table or read its column families, nor the catalog's.
A [Pub/Sub dead-letter queue]({{< relref "docs/connectors/datastream/pubsub" >}}#dead-lettering-to-a-pubsub-topic) has a switch of its own.

The SQL connector jar relocates the OpenTelemetry API, so neither an agent nor an SDK outside the jar can reach the instance its client would record into.
The option and the builder methods are refused there when the job is planned; use the plain `flink-connector-gcp-bigtable` artifact with its dependencies for tracing.

### What the client records

The spans are those of gax, the library beneath the client, whose names and attributes may change with the library.
For each call gax starts an operation span named `Client Request`, of kind `INTERNAL`, and a child of kind `CLIENT` for each attempt, named `Bigtable/METHOD/attempt`.
`METHOD` is `MutateRows`, `CheckAndMutateRow`, `ReadModifyWriteRow`, `ReadRows`, `ReadChangeStream`, or `ReadRow` for a point lookup.
Beside a configured endpoint and application profile, a lookup and a `FULL` cache load also record the `SampleRowKeys` calls of their [profile check](#regional-and-private-endpoints).
One `MutateRows` span covers a batch, so the spans count calls, not records.

Read them with these limits in mind:

- **Status codes**: a failed attempt's span can carry `UNKNOWN` as its `rpc.response.status_code`, with the code the service returned in the span's status message.
- **Partial failures**: a `MutateRows` attempt in which the service refused some entries ends without an error. The [failed-mutation policy](#failed-mutation-policy) and the sink's [metrics](#metrics) report those entries.
- **Trace context**: the client sends no trace context to Bigtable, so a trace ends at the client.
- **Parent spans**: an operation span is a child of the span current on the thread that sends the call. A batch sent by the client's delay timer has no parent.
- **Single-row calls on the client's session path**: the service can move point lookups, conditional requests and read-modify-write requests to [a newer path](#client-library-metrics). Point lookups are tested there against the service. The other two are tested offline only, because on 2027-01-02 the service refused them on that path for the connector's test project.

A failure inside the OpenTelemetry instance, such as a `SpanProcessor` that throws, does not reach the Bigtable calls.
The connector drops it and logs the first one of each client at `WARN`, and spans can then be missing or incomplete.
An `OutOfMemoryError` or an error fatal to the JVM is dropped too, and each one is logged at `ERROR`.
An instance that throws when the client asks it for its tracer is the exception: the client is not created, and the component fails.
Time a processor spends still counts, because it runs on the threads that send and complete the calls.

The sampler of the instance decides which spans are recorded and exported.
Error messages can name rows and resources, so review what an exporter sends before pointing it at a shared backend.

## Tuning

Two pairs of knobs, doing different jobs, both on
[`BigtableWriterOptions`]({{< relref "docs/reference/bigtable" >}}#bigtablewriteroptions).

**Every count among them counts entries, not mutations.** An entry is one `RowMutationEntry` — one
record the serializer returned — and every set, delete, add or merge inside it counts as a mutation.
An immediate replacement uses two mutations for one column, while a job setting ten cells per record puts ten mutations behind each unit these knobs count. Bigtable's own documented limit is stated in the other unit: no more than
[100,000 mutations](https://cloud.google.com/bigtable/quotas) in a batch. **The two never have to be
reconciled by a job**, because the client enforces the mutation limit itself and unconditionally: it
flushes the accumulated batch as soon as one more entry would carry it past 100,000 mutations,
whatever `batchElementCountThreshold` says, and refuses to build a single entry carrying more than
that on its own. So no setting of these knobs produces an over-limit request, and a test pins both
facts so that a client upgrade moving either one goes red.
The SDK's 100 MiB flow-control budget described below is an outstanding-byte budget, not a documented service limit on request bytes.

**The batch thresholds** (`batchElementCountThreshold`, `batchRequestByteThreshold`) are handed to
the client and decide when it sends a batch. Both are unset by default, which leaves the client's
own values (100 entries, 20 MiB, and a one-second timer) in place — recorded in the reference for
sizing rather than restated in this project's code, so a client upgrade that retunes them is
inherited. A batch goes out on whichever of five conditions arrives first: those two, the
one-second timer, the client's 100,000-mutation guard, and a full writer sending every batcher.
Any claim of the form
"setting `batchElementCountThreshold` to *N* makes batches of *N*" has to name the condition that
*binds*, or it is false — no batch ever holds more than `maxInFlightEntries` entries whatever this
knob says, because an entry counts as unacknowledged from the moment the batcher accepts it, so
what a batcher is still accumulating is part of a total the writer stops admitting past.

**The in-flight bounds** (`maxInFlightEntries`, `maxInFlightBytes`) are the writer's own, and they
are what backpressures the stream: at either cap `write()` yields to the task mailbox until
completions bring the counters down. Both are needed — an entry may be megabytes, so a count alone
bounds no memory. Admission is checked as "below the cap", never as "does this entry fit", so an
entry larger than the byte cap is admitted on an empty writer and overshoots it until it
completes; that is deliberate, because such a wait ends only when a completion arrives and none can
with nothing in flight, which would make a fits-predicate a task hang rather than backpressure.

**The client's own flow controller is why raising the bounds has a ceiling.** It permits 20,000
outstanding entries and 100 MiB of accumulated size, and when either is reached it *blocks* the
calling thread — which is Flink's task thread, the one that has to stay free to run mailbox mails
and checkpoint barriers. The client accepts other limits only through its `@BetaApi` batching
settings (`BigtableBatchingCallSettings`), and a larger budget would block just the same once
reached, so the connector leaves them at their defaults and the sink's answer is to keep its own
bounds below them: the defaults are, and a much larger
`maxInFlightEntries` simply moves the effective bound into the client, where it stalls instead of backpressuring. This is the same defect class the
Pub/Sub sink removed its SDK flow-control knobs over
([#85]({{< param BookRepo >}}/issues/85)).

The client has two switches that throttle on other signals, and the sink exposes neither.
Latency-based throttling shrinks the flow controller's budget when RPC latency exceeds a target,
which blocks the thread that adds an entry; `setBulkMutationFlowControl` rate-limits each
`MutateRows` call by the rate the cluster signals back, which blocks the thread that sends a batch.
Here both can be the task thread, so either would bring back the stall that
[ADR-0041]({{< param BookRepo >}}/blob/main/docs/adr/0041-the-bigtable-sink-is-implemented-on-four-checked-sdk-facts.md)
and
[ADR-0074]({{< param BookRepo >}}/blob/main/docs/adr/0074-the-bigtable-writer-pools-a-batcher-per-table-over-a-client-per-instance.md)
keep out of it. The second switch is also marked `@InternalApi`, intended for Google's Dataflow
connectors.

**It is also where the batch thresholds' ceilings come from — 19,999 entries and 100 MiB − 1
byte.** The client's settings builder requires each threshold to stay *strictly* below the matching
flow-control budget and refuses to build a client at all otherwise, so a job configured past either
one does not get a bigger batch; it dies on the task manager as the writer opens, reported as
`Failed to create a Bigtable mutation batcher`. Rejecting those values at the setter is what turns
that into a message at submission ([#436]({{< param BookRepo >}}/issues/436)).

**The in-flight bounds are warned about at the same two figures, not capped.** An
`maxInFlightEntries` above 20,000 or a `maxInFlightBytes` above 100 MiB still describes a working
job — what changes is which layer bounds it — so `build()` logs a `WARN` naming the value and the
cost rather than refusing it. Refusing would be wrong: that budget is per *client*, and this sink
holds one per (project, instance), so a resolver spreading records over several instances draws on
several budgets and can legitimately want a writer-global bound above one of them. Nothing at
`build()` knows how many instances a resolver will name, which is exactly why this one is advice
and the batch thresholds' ceilings are not.

There are no rate knobs beyond this. Bigtable's throughput is a property of the instance's nodes and
of how well the row keys spread across tablets; a sink-side rate limit would not change either.

**A sink whose client has stopped answering says so in the log, and nothing else does.** Both waits
— the admission gate in `write()` and the drain at a checkpoint — emit a `WARN` naming the
connector, the wait, the in-flight entry count and the number of live tables once a minute has
passed with no mutation answered, repeating no more than once a minute however many waits the writer
makes. There is no knob and no sink-side timeout, because the client already has one: it gives up on
a stalled `MutateRows` at its own 10-minute total timeout (measured: 10 min 1 s against an endpoint
that accepts and never answers, 9 min 46 s against one that refuses the connection). The warning
exists because of what happens in those ten minutes — no counter moves, since `numRecordsSend` only
counts what was sent and a mutation that never answers is never counted as a failure — and because
of what happens at the end of them: with Flink's defaults
(`execution.checkpointing.timeout` 10 min, `execution.checkpointing.tolerable-failed-checkpoints`
0) the checkpoint can expire first, failing the job with a message that names nothing about
Bigtable. See [#431]({{< param BookRepo >}}/issues/431).

**The single-row runtime has one bound and one deadline, and they mean different things on its two
surfaces.** `maxInFlightRequests` backpressures the sink surface exactly as the in-flight bounds
above do — at the cap `write()` yields to the mailbox until completions bring the count down, with
the same admission rule and the same once-a-minute stall warning, though under the default 20 s
`requestTimeout` every stalled request fails before the warning's minute is up, so it fires only
when the deadline has been raised past a minute — and it counts requests, since a single-row RPC
carries one row and nothing accumulates. On the async surface the bound is the
capacity handed to `AsyncDataStream`; both public helpers supply `maxInFlightRequests`
automatically. `requestTimeout` is the
client's whole deadline for one attempt, 20 s by default; a request past it is
[ambiguous](#error-handling), and the runtime would rather report that than retry it; whatever
value it takes, keep Flink's operator timeout above it, and under the operator's retry mode above
it for every attempt the strategy allows plus the backoff, since one timeout covers them all. There
is no batching to tune: every request is its own RPC, so throughput is the instance's, not a
threshold's.

## Testing

Unit tests cover the writer against a fake batcher and a fake mailbox: the skip contract, both
failure classes, both in-flight caps engaging, the drain-then-flush ordering the failure SPI
requires, and a handler failure raised inside a completion callback surviving to the next call. The
fake completes nothing on its own, which is what lets a test hold the writer at a cap; the writer
tests carry a timeout, because a broken admission predicate hangs rather than fails.

`BigtableAdvancedMutationTest` checks exact protobuf types, binary qualifiers, input/state values, timestamps and delete-then-write order after schema serialization, writer submission and isolation resubmission.
It also decodes the failure payload to verify that a dead-letter consumer receives the whole entry.
Its SDK characterization case pins the `mergeToCell` convenience overload's `bytes_value` encoding, which the aggregate example relies on, so an encoding change fails it.
The emulator write suite seeds multiple versions and checks that delete-then-write preserves other columns while replacing the target column immediately.

The adapter that wraps the client's batcher is unit-tested too
([#324]({{< param BookRepo >}}/issues/324)): its teardown shuts the batcher down and then releases
the client, and releases it whatever that shutdown throws — the sink absorbs only the batcher's
report of its accumulated entry failures, so anything else propagates, and the client must not be
left holding a channel when it does. The batcher's operations reach the adapter as functional
values, because the client library's `Batcher` may not be implemented by a fake — the same reason
this connector defines its own batcher interface.

The [single-row runtime](#single-row-request-writes) is tested the same way, over a fake client
behind the same kind of seam: the client factory's tests prove that both RPCs' settings carry an
empty retryable-code set and the configured deadline — and, separately, pin the client's own
defaults, so a client upgrade that changes them fails the build rather than the semantics; the
writer's tests hold that capacity is released on every terminal outcome, that a synchronous
rejection by the client counts nothing, that a closed writer turns late completions into no-ops,
and that `flush()` waits for every accepted request; the async function's tests hold the ambiguity
boundary from the callback thread, that Flink's timeout cancels and counts, that a late answer after
it is ignored, that a timeout arriving between the attempts of Flink's retry mode still completes
the result while one arriving as an answer is being handed off reads the request as answered, that
an answered instance is idle for the next input before its result reaches Flink, and that the
counters are exact under concurrent completions. The emulator suite drives both RPCs through the production
client-construction path and reads the rows back, and a MiniCluster job emits `BigtableRow`
downstream through `AsyncDataStream.unorderedWait` and fails a never-answering request with the
Bigtable-named timeout message; a second one, under `unorderedWaitWithRetry`, fails a job whose
operator timeout fires inside a retry backoff with the message naming that no request was in
flight.

The source's coverage is split three ways, because no one level can carry it. **Split planning is a
unit test**, over a pure function fed sampled boundaries directly: the emulator models no tablets,
so every plan built against it is one split, and its assertions compare the reconstructed ranges
rather than counting splits — a planner that loses the tail of a table produces a job that succeeds
and reads less. **Resume across a failure is a MiniCluster test** over scripted seams rather than
the emulator, for the same reason: one split cannot show a split being reassigned, and the
assertion that distinguishes "resumed" from "restarted" is that a reopened range starts past the
rows already handed over. **The emulator suite** drives the whole assembly through the public
builder — ranges, prefixes and filters surviving into the query the reader sends — and proves the
wiring, nothing more.

Real `SampleRowKeys` over a **pre-split table** is the gated suite's, and so is the measurement the
truncation design leans on: the service **refuses** a range whose start is exclusive at its own end
key — the state a split reaches after emitting its last row — with `INVALID_ARGUMENT` rather than
answering it empty (measured 2026-08-10, [#481]({{< param BookRepo >}}/issues/481)). That is what
makes the reader finishing such a split without opening a stream load-bearing rather than merely
tidy, and the unit test pinning that short-circuit asserts zero open calls, not just an empty
result.

Integration tests run against the
[Bigtable emulator](https://cloud.google.com/bigtable/docs/emulator) in a container, through the
production client-construction path in its emulator mode, plus two MiniCluster jobs — streaming with
checkpoints while the source is still producing, and batch with nothing but the end-of-input flush —
built through the public builder with no test seams. They need no credentials and run on every pull
request.

**The emulator is a convenience, not an authority.** It implements `MutateRows`, `CheckAndMutateRow`,
`ReadModifyWriteRow` and the table admin surface, which is enough to prove that mutations and
requests arrive and that a flush means what it says, and nothing there asserts a rejection the real
service would produce.

A **gated suite against real Cloud Bigtable** covers what the emulator cannot
([#218]({{< param BookRepo >}}/issues/218)). It runs weekly, and locally through `just e2e` with
`BIGTABLE_IT_PROJECT` set; without that variable its classes skip. Because this suite bills for the
instances it creates rather than using a standing resource, running it is **opt-in per command**
([#245]({{< param BookRepo >}}/issues/245)): its classes carry `@Tag("gated")`, which the build
excludes from every test run by default, so an ordinary `mvn verify` does not select them at all,
whatever the environment holds. `just e2e` clears that exclusion (`-Dtest.excluded.groups=`, which
is also how to run a single gated class by hand). The exclusion is Maven's, so a run started
straight from an IDE bypasses it — there the environment variable is again the only thing standing
between you and a new instance. The gated suite shows:

- **The production-endpoint ADC client-construction path.** Every emulator test passes
  `emulatorEndpoint(...)`, so the branch that builds a client over application-default credentials
  against the production endpoint runs nowhere else. A MiniCluster streaming job with checkpoints
  covers it. The explicit-key branch cannot accompany the emulator and needs no service call to
  prove that it supplies a credentials provider: unit and runtime-boundary tests parse a key file
  and inspect every affected client settings family.
- **Which status Bigtable rejects a mutation with**, and therefore which side of the
  [row-level/fatal boundary](#error-handling) each rejection lands on. This is where the two
  `INVALID_ARGUMENT` examples in that table come from, where the `NOT_FOUND` of a missing table
  and of a missing column family are pinned (the Table sink and conditional suites pin the
  wording of a missing application profile's, which the classifier matches), and where the
  batch-wide rejection that the isolation pass answers was both found and, since
  [#239]({{< param BookRepo >}}/issues/239), verified to be answered: a good record written beside
  a bad one is applied, and only the bad one is routed.
- **Aggregate and delete-then-write semantics.** The gated sink suite exercises `AddToCell` and `MergeToCell` against a pre-created Int64 Sum family, including repeated inputs with a fixed timestamp.
  The merge writes the service's accumulator bytes through the SDK's convenience overload, as the aggregate example does; the service rejects a `raw_value` merge input for Int64 Sum (ADR-0041).
  It also checks immediate column replacement, replay with no intervening write, and that a rejected compound entry preserves the original versions.
  Its replay cases submit a reserialized input in a second completed job; they do not simulate an SDK retry or a checkpoint restore.
- **The checkpoint-owned mode over the native client path.** Every emulator and proxy test of
  `EXACTLY_ONCE` passes `emulatorEndpoint(...)`, so the gated staged class is where the production
  DataStream and Table sinks dial the service themselves over application-default credentials. It
  checks that 24 inputs staged at parallelism 2 reach the table only through a stop-with-savepoint,
  that restoring that savepoint at parallelism 1 and 3 leaves the SUM and the 24 retained markers
  unchanged without serializing anything again, that the metadata validation rejects a
  non-transactional or multi-cluster profile and a missing, GC-managed or typed marker family
  before any target write, and that a missing table is `NOT_FOUND` on both the admin and the data
  path. It cannot discard a successful response; that oracle stays with the proxy lease recorded
  in ADR-0166.
- **How same-row entries behaved in one `MutateRows` request under a bounded campaign**
  ([#471]({{< param BookRepo >}}/issues/471), ADR-0093): 86,196 pairs across mirrored submission
  arms and request sizes from 2 through 19,998 produced zero reversals. The probe was deliberately
  not retained as a regression test because the service contract permits arbitrary order; a test
  requiring zero reversals would pin an observation the connector cannot promise.
- **The missing-family leg of [auto-creation](#table-auto-creation)**, which the emulator cannot
  drive at all (it answers `INTERNAL` where the service says `NOT_FOUND` — the table below), and
  the repair against real metadata propagation: a family the options declare but an existing table
  lacks is added through the write path, and an existing family's garbage-collection rule survives
  the repair untouched. The missing-*table* leg runs against the emulator too, whose `NOT_FOUND`
  matches the service's.

There is no persistent instance to run it against: a one-node instance is a standing cost of roughly
$470 a month, so each gated class **creates an instance and deletes it afterwards**, and a run that
dies before deleting is swept by the next one — instance names carry their creation time, and
anything older than two hours is reclaimed. Cleanup disables Change Streams on every table before
deleting its instance, because Bigtable refuses the instance deletion while retained change data
exists. The per-class teardown, its startup sweep and the scheduled sweep all use that order. That is
why nothing in `opentofu/` declares a Bigtable instance, only the API enablement and the grant.

### Where the emulator differs from the service

The real-Bigtable column was measured 2026-08-02 (the missing-table row 2026-08-09, the
missing-family row re-measured 2026-09-26) in
`us-central1`; the emulator column was re-measured 2026-09-03 when the pin moved from
`google-cloud-cli:441.0.0-emulators` to `583.0.0-emulators`, and the timestamp row 2026-10-11
against `588.0.0-emulators`, for the same inputs on both sides.
Every row is asserted from both sides, except where a cell says the suite leaves part of it
unasserted, so an emulator image bump has to state what it changed rather than making this table
quietly wrong. The 2026-09-03 bump moved three rows: the empty-row-key row
below, and two in the read table further down.

| Input | Real Bigtable | Emulator |
|---|---|---|
| Cell timestamp not a multiple of 1000, **explicitly set** | `INVALID_ARGUMENT`, the whole request rejected: every entry of the batch routed to the handler, nothing written | `INTERNAL` ("Timestamp granularity mismatch: timestamp 1234 is not a multiple of 1000 microseconds"), the offending entry only — the rest of the batch is written |
| Empty row key | `INVALID_ARGUMENT`, "Row keys must be non-empty", the whole request rejected | `INTERNAL` wrapping the same wording, the offending entry only — the rest of the batch is written. Up to `441.0.0-emulators` the emulator **accepted** the write instead; it now refuses it on this path, and on single-row `MutateRow` it answers the service's own `INVALID_ARGUMENT` unwrapped. `ReadModifyWriteRow` still accepts one — see the read table |
| Mutation naming a column family the table does not have | `NOT_FOUND`, the offending entry. The rest of the batch was failed with it and not written through 2026-09-19, and was written on 2026-09-26, so the suite asserts neither | `INTERNAL` ("unknown family"), the offending entry only |
| Mutation against a table that does not exist | `NOT_FOUND`, for every entry — worded "No tables found for instance …" against an instance holding no tables | `NOT_FOUND` ("table ... not found") — the one rejection the emulator answers with the service's status, which is what lets the emulator suite drive the [auto-creation](#table-auto-creation) repair end-to-end; only the wording differs, and the sink classifies a missing table by status alone |

The status is the deviation that matters. `INTERNAL` is [fatal](#error-handling) to this sink while
`INVALID_ARGUMENT` is routed, so an emulator test would conclude "fails the job" for a condition the
service makes droppable — the wrong lesson, learned cheaply. It is also why the emulator suite
asserts no rejection except in the class that exists to record these differences.

The read path has its own table, measured 2026-08-09 against `441.0.0-emulators` and re-measured
on the emulator side 2026-09-03 against `583.0.0-emulators` (the last two rows 2026-08-10,
[#481]({{< param BookRepo >}}/issues/481)):

| Behaviour | Real Bigtable | Emulator |
|---|---|---|
| `SampleRowKeys` on a populated table | one boundary per tablet, so a pre-split table samples deterministically | the table's final key plus others at roughly one-in-a-hundred probability, whatever the table holds — and, since `583.0.0-emulators`, a trailing end-of-table marker after them. A three-row table answers `['c'@2, ''@3]` where `441.0.0-emulators` answered `['c'@2]` |
| `SampleRowKeys` on an empty table | one response carrying the empty end-of-table key | the same one response since `583.0.0-emulators`; up to `441.0.0-emulators` it was no samples at all. The planner drops empty-key samples and treats both the same way, so nothing behind this row moved |
| Application profile named on a request | honoured | ignored entirely |
| Empty row key, written through `ReadModifyWriteRow` | rejected, as on every write path | **still accepted**, and the row it stores breaks the client's own read state machine ("rowKey missing"), a state the service cannot reach. The mutate paths stopped accepting one at `583.0.0-emulators`, so the deviation narrowed to this path rather than closing — which is why the connector's range algebra expresses progress past an empty key |
| Range whose start is exclusive at its own end key | `INVALID_ARGUMENT`, "start_key must be less than end_key" | answered empty, no error |
| Filter naming a column family the table does not have | `NOT_FOUND`, the read fails | answered empty, no error |

The first row is why **split planning is never an emulator test**: every plan built against the
emulator is effectively one split, so an emulator suite could not tell a working planner from one
that loses the tail of a table. The third is why a configured `appProfileId` is covered only by the
gated suite.

The emulator does not model authorized views at all.
Measured 2026-12-12 against `google-cloud-cli:594.0.1-emulators`, `CreateAuthorizedView` and `GetAuthorizedView` answered `UNIMPLEMENTED`, and every view-scoped data request tried (read, point read, sample, mutate) answered `NOT_FOUND: table "" not found`, because the emulator reads only a request's table name; `BigtableEmulatorReadDeviationITCase` pins the first answer and a read through a view.
The connector's view targets are proven against a recording gRPC service on the emulator-endpoint path instead, and the service's answers by `BigtableAuthorizedViewRealGcpITCase`, which runs as a principal granted only the view ([Authorized views](#authorized-views)).

The emulator does not model materialized views either.
Measured 2026-12-19 against `google-cloud-cli:594.0.1-emulators`, `CreateMaterializedView` and `ListMaterializedViews` ended the emulator process with a nil-pointer panic, leaving the client waiting, and a read or sample naming a view answered `NOT_FOUND: table "" not found`.
A fix is proposed upstream as [googleapis/google-cloud-go#21202](https://github.com/googleapis/google-cloud-go/pull/21202) ([#2551]({{< param BookRepo >}}/issues/2551)).
The connector's view targets are proven against the recording gRPC service, and the reads by `BigtableTableSourceRealGcpITCase`, which creates views in its own instance ([Materialized views](#materialized-views)).

## Scope

The [async SQL functions]({{< relref "docs/connectors/table/bigtable-functions" >}}) return conditional outcomes and changed cells in Flink 2.x streaming mode.
The [conditional SQL sink]({{< relref "docs/connectors/table/bigtable" >}}#ddl-defined-conditional-commands) accepts DDL-defined commands with named predicates and numbered mutation options on Flink 1.20 and 2.x.
Composable filters are available through DataStream and the async SQL functions.

## Provenance and attribution

No code is copied from any other project. The serializer's shape — the `RowMutationEntry` return
type and null-means-skip — is shared with
[google/flink-connector-gcp](https://github.com/google/flink-connector-gcp)
(Apache-2.0) so its users migrate mechanically, and Apache Beam's `BigtableIO` (Apache-2.0) was read
as a design reference for how a runner drives the bulk mutation batcher. Depending on the former, or
vendoring it, was evaluated and rejected on
[#33]({{< param BookRepo >}}/issues/33), which records the grounds.
