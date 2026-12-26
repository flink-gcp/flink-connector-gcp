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

# ADR-0227: Firestore Native mode hands its clients the no-op OpenTelemetry instance unless tracing is enabled

- Status: Accepted
- Date: 2026-12-21
- Issues: [#2456], [#2453]
- Modules: firestore (`firestore`, `firestore.sink`, `firestore.sink.writer`, `firestore.source`,
  `firestore.source.batch`, `firestore.table`, `firestore.table.source`, `firestore.table.sink`),
  `flink-sql-connector-gcp-firestore`
- Current behavior: `docs/content/docs/connectors/datastream/firestore.md` § OpenTelemetry tracing;
  the `opentelemetry-tracing.enabled` row of `docs/content/docs/connectors/table/firestore.md`
  § Options; `docs/content/docs/reference/firestore.md`

## Context

[ADR-0214] gave Pub/Sub a way to enable its client library's OpenTelemetry tracing, with an
`OpenTelemetrySupplier` and checks in the base module that refuse tracing which would record
nothing; [ADR-0220] and [ADR-0224] applied it to Cloud Tasks and to Datastore mode. Each of those
libraries records nothing until tracing is enabled, so "unset" there meant "no spans" without the
connector doing anything. The Native-mode library is the exception. The facts below were read from
google-cloud-firestore 3.55.0 and OpenTelemetry API 1.68.0 (libraries-bom 26.96.0) and measured
against the emulator in `FirestoreTracingITCase` and offline in `FirestoreClientsTest`.

- **The library traces by default, into the global instance.** `FirestoreOptions` builds a
  `TraceUtil` in its constructor, on every build. `TraceUtil.getInstance` is enabled unless
  `FIRESTORE_ENABLE_TRACING` is `false` or `off` (case-insensitive, untrimmed), and
  `EnabledTraceUtil` reads `GlobalOpenTelemetry.get()` when `FirestoreOpenTelemetryOptions`
  carries no instance. The connector set no OpenTelemetry options, so a DataStream job with an
  OpenTelemetry Java agent, or with a global SDK registered before a client opened, already
  received the library's spans, from the TaskManagers and from the JobManager's enumerator.
- **Reading an unset global pins it.** `GlobalOpenTelemetry.get()` registers the no-op instance
  when nothing is registered and autoconfiguration is absent, and a later `set` in the same class
  loader then throws. Measured on main before this change: opening a client with nothing
  registered made a later `GlobalOpenTelemetry.set` fail. Which component opens a client first on
  a TaskManager is not fixed, so a Firestore client could decide whether another operator's code
  can register an SDK.
- **The environment switch overrides an explicit instance.** With the variable off,
  `DisabledTraceUtil` is used whatever instance the options carry.
- **The instance governs tracing only, for now.** `MetricsUtil.shouldCreateEnabledInstance` is
  hard-coded to `false` and the setter that would export built-in metrics is private, but
  `EnabledMetricsUtil` reads the same instance from the same options.
- **The gRPC interceptor follows the instance.** `EnabledTraceUtil.getChannelConfigurator` returns
  `null` for the no-op tracer provider and otherwise a configurator adding the library's gRPC
  instrumentation, which the library puts on the provider it builds when the options have none.
  `FirestoreClients.serviceOptions` builds the options twice and composes the event-loop group's
  configurator after the library's ([ADR-0208]), so against the service a call records a `CLIENT`
  span named after the RPC. An emulator client runs on a channel the connector opens
  ([ADR-0208]), which carries no interceptor, so it records only the library's method spans, such
  as `BulkWriter.Commit`, `Query.Get` and `DocumentReference.Get`.
- **The SQL connector jar relocates the API.** Its library reads a relocated global that nothing
  registers, so a SQL-jar job never received spans.
- **The clients run in the same kinds of component as Datastore mode's.** On the TaskManager: the
  sink's writer, the source's reader, the table's lookup function and a `FULL` cache's load, which
  plans with a snapshot-time query and a probe and reads with a page reader. On the JobManager: the
  enumerator's planner. Flink plans and reads a `FULL` load on different objects, as [ADR-0224]
  records.

## Decision

**Unset means the no-op instance on every client.** `FirestoreClients.settings` takes the
instance, or `null` for tracing off, as a required argument, and always sets
`FirestoreOpenTelemetryOptions` before the first build: the resolved instance, or
`OpenTelemetry.noop()`. With tracing off the library therefore neither reads nor pins the global
instance, records no span and installs no gRPC interceptor, on the TaskManagers and the JobManager
alike. An agent's own instrumentation of gRPC channels is outside this setting, as it is for every
connector. Jobs that received the library's spans implicitly lose them on upgrade, and the release notes say so: a
TaskManager's spans return with the setting below, the enumerator's do not.

**`FirestoreSinkBuilder` and `FirestoreSourceBuilder` gain `enableOpenTelemetryTracing()` and
`enableOpenTelemetryTracing(OpenTelemetrySupplier)`; the `firestore` table gains
`opentelemetry-tracing.enabled`.** The names, the supplier, the global default, the no-op refusal
and the SQL-jar refusal before the endpoint grammar are [ADR-0214]'s, through
`FirestoreTracing.TRACING`, a `ClientTracing` for the module word `firestore`. Enabling with the
global supplier still reads `GlobalOpenTelemetry.get()`, for [ADR-0214]'s reasons, so the guarantee
against pinning holds for unset, not for an enabled job whose global instance turns out unset.

**Each TaskManager-side component that opens a client resolves the supplier once, as it starts,**
as [ADR-0224] decides for Datastore mode: the writer in `createWriter`, inside the guard that
releases its failure handler; the reader in `createReader`, handing the instance to its page reader;
the lookup function in `open`; and a `FULL` cache's input format in `configure`, once for the format
that plans every load and once for each copy a load reads from.

**JobManager planning is not traced.** The enumerator never calls the supplier, created or
restored, and its planner's client gets the no-op instance whether or not tracing is enabled.

**`FIRESTORE_ENABLE_TRACING` set to `false` or `off` fails a component that enabled tracing.**
`FirestoreTracing.resolve` checks the variable as the library reads it, before it calls the
supplier, so the refused component neither reads the global instance nor starts an SDK the supplier
builds. The check is Native-mode's alone, outside `ClientTracing`, and the variable is not read
when tracing is off.

**The spans are the library's.** The connector promises that they are recorded, not their names,
attributes or shape, and adds none of its own.

The meaning of unset is the maintainer's decision (2026-12-21). The rest are implementation
decisions that follow [ADR-0214] and [ADR-0224].

## Declined alternatives

- **Keeping the library's default for unset and adding only the enabling setting.** Jobs with an
  agent would keep their spans, but every job would keep the pinning, which the connector causes
  without being asked, and whose effect depends on the order components open in.
- **A third state that disables tracing explicitly.** It adds a setting without fixing the default,
  which is where the pinning comes from; with unset meaning off, there is nothing left to disable.
- **Reading the global instance with `getOrNoop()` when unset.** It does not pin, but it skips
  autoconfiguration and is bridged only by recent agents ([ADR-0214]), and an unset setting that
  records spans into whatever is registered first is still order-dependent.
- **Warning, or doing nothing, when `FIRESTORE_ENABLE_TRACING` turns the library off.** Tracing was
  asked for explicitly, and a job that runs without it is the loss [ADR-0214]'s no-op refusal exists
  to prevent.
- **Tracing the enumerator's planner from the source's setting.** Declined for [ADR-0224]'s reason:
  the instance would be resolved on the JobManager, where a job whose agent is attached to the
  TaskManagers alone would fail its enumerator under the no-op refusal. A coordinator-side switch
  of its own, as the BigQuery query source has ([ADR-0222]), stays possible.
- **Refining [ADR-0224].** That record decides where Datastore mode resolves the supplier, which
  this one follows. What this record decides, that the connector must override the library's
  default and how, has no Datastore-mode counterpart.

## Consequences

- On a BOM bump, re-read `TraceUtil.getInstance`, the global fallback in `EnabledTraceUtil` and
  `MetricsUtil.shouldCreateEnabledInstance`. Once the library's built-in metrics are enabled by
  default, the instance a job supplies for tracing also becomes the one those metrics record into,
  and the no-op instance turns them off.
- The no-op instance stops spans, not the library's tracing code: `EnabledTraceUtil` still builds
  span attributes and scopes against its no-op tracer.

[#2453]: https://github.com/flink-gcp/flink-connector-gcp/issues/2453
[#2456]: https://github.com/flink-gcp/flink-connector-gcp/issues/2456
[ADR-0208]: 0208-grpc-channels-run-on-a-connector-owned-event-loop-group.md
[ADR-0214]: 0214-pubsub-tracing-records-into-a-taskmanagers-opentelemetry-instance-and-refuses-the-no-op-one.md
[ADR-0220]: 0220-cloud-tasks-tracing-composes-gaxs-tracing-factory-with-the-metrics-factory.md
[ADR-0222]: 0222-bigquery-rest-tracing-is-a-switch-per-direction-resolved-once-per-component-that-makes-the-calls.md
[ADR-0224]: 0224-datastore-mode-tracing-is-resolved-by-each-taskmanager-side-client-owner-and-leaves-jobmanager-planning-untraced.md
