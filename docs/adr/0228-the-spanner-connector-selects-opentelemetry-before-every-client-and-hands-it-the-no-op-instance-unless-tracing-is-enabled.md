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

# ADR-0228: The Spanner connector selects OpenTelemetry before every client and hands it the no-op instance unless tracing is enabled

- Status: Accepted
- Date: 2026-12-26
- Issues: [#2458], [#2453]
- Modules: spanner (`spanner`, `spanner.sink`, `spanner.sink.writer`, `spanner.source`,
  `spanner.source.batch`, `spanner.source.changestream`, `spanner.table`, `spanner.table.sink`,
  `spanner.table.source`), `flink-sql-connector-gcp-spanner`
- Current behavior: `docs/content/docs/connectors/datastream/spanner.md` § OpenTelemetry tracing;
  the `opentelemetry-tracing.enabled` row of `docs/content/docs/connectors/table/spanner.md`;
  `docs/content/docs/reference/spanner.md`

## Context

[ADR-0214] gave Pub/Sub a way to enable its client library's OpenTelemetry tracing, and [ADR-0220],
[ADR-0222], [ADR-0224] and [ADR-0227] applied its supplier and its checks to other connectors.
[#2458] asked whether Spanner can join them, given that its library chooses a tracing framework once
per JVM. The facts below were read from google-cloud-spanner 6.130.0 (libraries-bom 26.96.0) and
measured against the emulator on 2026-12-26; `SpannerTracingTest` and `SpannerTracingITCase` hold
those the decision rests on.

- **The framework is a static field, chosen once.** `SpannerOptions.activeTracingFramework` is
  shared by every client whose `SpannerOptions` class one class loader loaded. The first `build()`
  fixes an unset field to OpenCensus, and `enableOpenTelemetryTraces()` throws after that. It does
  nothing when the choice is already OpenTelemetry. With built-in tracing on and usable, `build()`
  fixes the field to OpenTelemetry instead (read from the sources).
- **An instance alone records nothing.** Under OpenCensus, `setOpenTelemetry` produced no span.
  Under OpenTelemetry the same instance received `CloudSpannerOperation.*` spans for the batch
  write, the reads, the queries and the session, and none for the calls that partition a read.
- **Left unset, the instance is the global one.** `SpannerOptions.getOpenTelemetry()` falls back to
  `GlobalOpenTelemetry.get()`, which registers the no-op instance when nothing is registered, so a
  later registration throws ([ADR-0227]). Under OpenTelemetry a client with no instance recorded
  into the registered global; the no-op instance stopped it.
- **gax's tracing factory is no way around the choice.** Under OpenCensus,
  `setApiTracerFactory(new OpenTelemetryTracingFactory(...))` produced no span: the library's
  composite factory forwards neither `needsContext()` nor `withContext(...)`, the defect [ADR-0225]
  records for Bigtable. A factory given its context by hand did record spans.
- **The instance also carries metrics in two cases.** `SpannerRpcMetrics` records into it once the
  application calls `SpannerOptions.enableOpenTelemetryMetrics()`, and grpc-gcp's channel-pool
  metrics take a meter from it. The metrics of [ADR-0186] and the built-in Cloud Monitoring export
  use providers of their own.
- **The library reads its own switches from the environment**: API, extended, end-to-end and
  built-in tracing. Extended tracing puts SQL text on query spans. Built-in tracing exports to Cloud
  Trace when the framework is OpenTelemetry and the client's instance has a disabled tracer
  (`Tracer.isEnabled()`). It is not used for an emulator, a host other than the default, a client
  without credentials or another universe domain, nor where the library finds that its spans cannot
  be made current, for which its warning names an attached Java agent. Where it is usable it also
  turns end-to-end tracing on, whichever instance records.
- **Two calls end the caller's span.** The library takes the current span as the span of a batch
  transaction, and of the query behind `getDialect()`, and ends it with them. It reads that span from
  the context, so the client's own instance does not matter: with the no-op one, an application's
  recording span was ended by both. Single-use reads and queries, their asynchronous forms, a
  read-only transaction and a batch write left it recording. Apart from that, every RPC writes its
  request id and server latencies as attributes on whatever span is current, under either framework
  (`HeaderInterceptor`, read from the sources).

## Decision

**The connector selects OpenTelemetry before every client it builds, tracing or not.** The one
method every client's settings pass through calls `SpannerOptions.enableOpenTelemetryTraces()`
before the first `build()`. If only traced clients selected it, a client without tracing that opened
first would fix the choice to OpenCensus and leave every later one unable to trace, and which
component opens first is not fixed.

**Every client is given an instance: the resolved one, or `OpenTelemetry.noop()`.** Under
OpenTelemetry an unset instance would mean the global one, so selecting the framework for every
client requires this. With tracing off the client neither reads nor registers the global instance.

**Those two calls are made under the root context**, through `SpannerTracing.leaveCallersSpan()` and
`SpannerTracing.dialect(DatabaseClient)`, so that selecting OpenTelemetry does not let the connector
end a span of the application or of a Java agent. The spans of a batch read are therefore not
children of a span that was current around it. The attributes are left alone where no such scope is
needed anyway, as in the catalog: they are the library's, no span is lost, and they were written
before this decision too.

**A choice of OpenCensus made elsewhere fails a component that enabled tracing, and nothing else.**
`SpannerTracing.resolve` selects the framework before it calls the supplier, and a refusal by the
library becomes a message that names the cause and the call that avoids it. With tracing off the
client is built under either framework.

**The builders and the table gain [ADR-0214]'s settings, with its supplier, global default, no-op
refusal and SQL-jar refusal**: `enableOpenTelemetryTracing()` and
`enableOpenTelemetryTracing(OpenTelemetrySupplier)` on `SpannerSinkBuilder`, `SpannerSourceBuilder`
and `SpannerChangeStreamSourceBuilder`, and `opentelemetry-tracing.enabled` on the `spanner` table.

**Each TaskManager-side component that opens a client resolves the supplier once, as it starts**, as
[ADR-0224] decides: the writer, the readers of both sources, the lookup functions, and a `FULL`
cache's input format in `configure`. The enumerator's planner, the Change Streams coordinator and
the catalog never resolve it and are given the no-op instance.

**API, extended and end-to-end tracing get no option.** Extended tracing exports SQL text and
end-to-end tracing sends the trace context to the service, so each needs a decision of its own. The
library's environment variables still turn them on.

Always selecting OpenTelemetry and handing the no-op instance to a client without tracing is the
maintainer's decision (2026-12-26). The rest are implementation decisions that follow [ADR-0214],
[ADR-0224] and [ADR-0227].

## Declined alternatives

- **Selecting OpenTelemetry only when a job enables tracing.** Jobs without tracing would keep
  today's framework, but in a class loader several jobs share, a job's tracing would work or fail
  by which component opened a client first.
- **Leaving the choice to the operator**, through a call the job must make before anything else. It
  cannot be made from SQL, and a DataStream job has no place on a TaskManager that is certain to run
  before every component.
- **A gax tracing factory with its context set by hand**, under OpenCensus. It works without the
  static choice, but the connector would have to build the library's tracer context itself and keep
  it current with the library, for spans of the RPC attempts alone.
- **Resetting the framework.** The library's reset is package-private and for its tests, and it would
  change the framework under clients that are open.

## Consequences

- A Spanner client that the job's own code opens in the same class loader records into OpenTelemetry
  after the connector's first client, into its own instance or the global one, and no longer into
  OpenCensus. The release notes say so, as they do that the connector's own clients no longer send
  spans to OpenCensus. Where other code chose OpenCensus first and tracing is off, they still do.
- With tracing off, `SpannerRpcMetrics` and the channel-pool metrics of the connector's clients go to
  the no-op instance rather than the global one.
- Where `SPANNER_ENABLE_BUILTIN_TRACING=true` is usable, it exports to Cloud Trace the spans of every
  connector client that has the no-op instance, the JobManager's included. Before this change a
  recording global instance received them. With an attached Java agent the library may refuse the
  export, and then they go nowhere. It is the operator's own switch, so the connector leaves it
  alone, and the release notes state the change.
- On a BOM bump, re-read which calls take `getCurrentSpan()` for their own,
  `SpannerOptions.enableOpenTelemetryTraces`, the choice in `build()`,
  `getOpenTelemetry` and `getTracingOpenTelemetry`. If the library makes OpenTelemetry its default or
  the framework a per-client setting, the static call can go.

[#2453]: https://github.com/flink-gcp/flink-connector-gcp/issues/2453
[#2458]: https://github.com/flink-gcp/flink-connector-gcp/issues/2458
[ADR-0186]: 0186-client-library-metrics-reach-flink-reporters-through-a-narrow-opentelemetry-api.md
[ADR-0214]: 0214-pubsub-tracing-records-into-a-taskmanagers-opentelemetry-instance-and-refuses-the-no-op-one.md
[ADR-0220]: 0220-cloud-tasks-tracing-composes-gaxs-tracing-factory-with-the-metrics-factory.md
[ADR-0222]: 0222-bigquery-rest-tracing-is-a-switch-per-direction-resolved-once-per-component-that-makes-the-calls.md
[ADR-0224]: 0224-datastore-mode-tracing-is-resolved-by-each-taskmanager-side-client-owner-and-leaves-jobmanager-planning-untraced.md
[ADR-0225]: 0225-the-bigtable-connector-ships-no-client-tracing-until-a-measured-route-exists-because-its-data-client-drops-the-tracing-factorys-context.md
[ADR-0227]: 0227-firestore-native-mode-hands-its-clients-the-no-op-opentelemetry-instance-unless-tracing-is-enabled.md
