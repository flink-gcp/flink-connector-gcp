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

# ADR-0224: Datastore-mode tracing is resolved by each TaskManager-side client owner and leaves JobManager planning untraced

- Status: Accepted
- Date: 2026-12-20
- Issues: [#2455], [#2453]
- Modules: firestore (`datastore`, `datastore.sink`, `datastore.sink.writer`, `datastore.source`,
  `datastore.source.batch`, `datastore.table`, `datastore.table.source`, `datastore.table.sink`),
  `flink-sql-connector-gcp-firestore`
- Current behavior: `docs/content/docs/connectors/datastream/firestore.md` § OpenTelemetry tracing in
  Datastore mode; the `opentelemetry-tracing.enabled` row of
  `docs/content/docs/connectors/table/datastore.md` § Options; `docs/content/docs/reference/firestore.md`

## Context

[ADR-0214] gave Pub/Sub a way to enable its client library's OpenTelemetry tracing, with an
`OpenTelemetrySupplier` and checks in the base module that refuse tracing which would record
nothing. [ADR-0220] applied it to the first gax-only client, Cloud Tasks, and named Datastore mode as
the next. The facts below were read from the bytecode of google-cloud-datastore 3.13.0, gax 2.93.0
and Flink 2.2.1 (libraries-bom 26.96.0), and the spans were measured against the emulator in
`DatastoreTracingITCase`.

- **The seam is gax's, as for Cloud Tasks.** The connector does not use the library's high-level
  `DatastoreOptions`, so its tracing settings never reach the connector's clients. Every gRPC
  client is the generated `v1.DatastoreClient`, built from `DatastoreSettings` in
  `DatastoreClients`, whose stub settings builder takes gax's `OpenTelemetryTracingFactory`, and
  whose `DatastoreStubSettings` declares the library metadata the factory needs.
- **Nothing else holds the seam.** Datastore mode exports no client metrics through [ADR-0186]'s
  bridge, so no tracer factory is installed today and nothing needs composing.
- **The clients run in four kinds of component, on two processes.** On the TaskManager: the sink's
  writer (commits, lookups that confirm a refused write, id allocations), the source's reader
  (pages), the Table API lookup function (lookups), and a `FULL` lookup cache's load, which plans
  each load with one snapshot-time query and reads it with a page reader. On the JobManager: the
  source's enumerator, whose planner parses a GQL query, takes the snapshot time and reads the
  kind's statistics through a client of its own.
- **The query splitter has no seam.** Its `__scatter__` sampling goes through the HTTP proto client
  (`SplitterClient`, [ADR-0177]), which takes no tracer.
- **Flink plans a full-cache load and reads it on different objects.** `InputFormatCacheLoader`
  configures the format it was given once, when the cache opens, and calls `createInputSplits` on
  it for every load; it reads each load from a copy it makes with `InstantiationUtil.clone` and
  configures (Flink 2.2.1 and 1.20.5). Anything a load holds only in memory from planning is gone
  by the time it reads.
- **A failed first load reaches lookups late.** `LookupFullCache.open` runs the loader's `open`,
  and with it that first `configure`, synchronously, then schedules the first load. Its
  `CacheLoader` releases the lookups waiting for that load before the failure is recorded, so a
  lookup in between can read the empty cache as no match ([#2225]).
- **A call yields gax's span pair.** As [ADR-0220] records for Cloud Tasks, an operation span of
  kind `INTERNAL` per call and a `CLIENT` child per attempt, both carrying `rpc.method` (such as
  `google.datastore.v1.Datastore/Commit`). The sink's client is set to one attempt per call and the
  writer owns its retries; the readers', the planner's and the lookup's clients retry on
  `UNAVAILABLE` and `DEADLINE_EXCEEDED`.

## Decision

**`DatastoreSinkBuilder` and `DatastoreSourceBuilder` gain `enableOpenTelemetryTracing()` and
`enableOpenTelemetryTracing(OpenTelemetrySupplier)`; the `datastore` table gains
`opentelemetry-tracing.enabled`.** The key carries no direction prefix for [ADR-0214]'s reason: one
setting governs the scan, the lookup and the sink of a table. The names, the supplier, the global
default, the no-op refusal and the SQL-jar refusal are [ADR-0214]'s, through
`DatastoreTracing.TRACING`, a `ClientTracing` for the module word `firestore`, under which the
Firestore SQL jar relocates Datastore mode too.

**Each TaskManager-side component that opens a client resolves the supplier once, as it starts.**
The writer resolves it in `createWriter`, inside the guard that releases the opened failure handler,
and hands the instance to its access factory as an argument. The reader resolves it in
`createReader` and hands it to its page reader, beside the credentials. The lookup function resolves
it in `open`; the table hands the lookup the global supplier when the option is on, since the lookup
has no DataStream builder. A `FULL` cache's input format resolves it in `configure`: the format
Flink plans with does so once, as the cache opens, for the planner of every load, and the copy each
load reads from does so for its page reader. A no-op instance thus fails the lookup function's
open, before a first load is scheduled. The instance is never serialized; what travels in the job
graph is the supplier.

**JobManager planning is not traced.** The enumerator never calls the supplier, created or
restored, and never hands its planner an instance; `QueryPlanner.useOpenTelemetry` is called only by
a full-cache load. The splitter is untraced everywhere.

**The tracer factory is set in `DatastoreClients.settings`,** which takes the instance, or `null`,
as a required argument so that every client-opening path decides; it is set before the transport
is chosen, so the emulator's channel and the service's get it alike. With no instance the settings
are left alone. Nothing is composed with it.

**The spans are gax's.** The connector promises that they are recorded, not their names, attributes
or shape. It adds no spans of its own and links no retries into one trace: a retry the writer makes,
a write sent again alone to confirm a refusal, and a lookup the table function retries are each a
call with its own spans.

## Declined alternatives

- **Tracing the enumerator's planner from the source's setting.** [ADR-0214] declined the same for
  Pub/Sub's subscription admin: the instance would be resolved on the JobManager, a job whose agent
  is attached to the TaskManagers alone would fail its enumerator at start and at every restore under
  the no-op refusal, and accepting a no-op instance there would make the setting record nothing
  without a sign. A coordinator-side switch with its own refusal stays possible if planning spans
  are ever wanted; the BigQuery query source's switch, planned in [#2558], would be the first.
- **Leaving the `FULL` load's planner untraced, for symmetry with the enumerator.** The load runs on
  the TaskManager, where the table's setting already resolves, and its snapshot-time query is part
  of every reload; carving it out would leave the one call that explains a slow reload unrecorded.
- **One resolution per `FULL` cache.** Flink reads from a copy of the format, so an instance
  resolved for planning cannot reach the reader without being serialized, which an SDK is not.
- **Resolving in `planLoad` and `openReader`.** That was this change's first form. It made a no-op
  instance fail the first load rather than the lookup's open, so lookups made before Flink records
  that failure could read the empty cache as no match ([#2225]).
- **Refining [ADR-0220] instead of a new record.** That record's title and decisions are Cloud
  Tasks's composition with the metrics factory, which Datastore mode does not have. What this record
  decides, which components resolve and where the process boundary falls, has no Cloud Tasks
  counterpart. [ADR-0220] gains a refinement note on the composition helper it left to this issue.
- **Moving the composition into the base module.** Datastore mode composes nothing, so Cloud Tasks
  stays its only caller.

[#2225]: https://github.com/flink-gcp/flink-connector-gcp/issues/2225
[#2453]: https://github.com/flink-gcp/flink-connector-gcp/issues/2453
[#2455]: https://github.com/flink-gcp/flink-connector-gcp/issues/2455
[#2558]: https://github.com/flink-gcp/flink-connector-gcp/issues/2558
[ADR-0177]: 0177-the-datastore-source-reads-key-ranges-the-client-librarys-splitter-cuts.md
[ADR-0186]: 0186-client-library-metrics-reach-flink-reporters-through-a-narrow-opentelemetry-api.md
[ADR-0214]: 0214-pubsub-tracing-records-into-a-taskmanagers-opentelemetry-instance-and-refuses-the-no-op-one.md
[ADR-0220]: 0220-cloud-tasks-tracing-composes-gaxs-tracing-factory-with-the-metrics-factory.md
