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

# ADR-0220: Cloud Tasks tracing composes gax's tracing factory with the metrics factory

- Status: Accepted
- Date: 2026-12-19
- Updated: 2026-12-20 (Datastore mode composes nothing, so the composition stays here, [ADR-0224])
- Issues: [#2454], [#2453]
- Modules: cloudtasks (`sink`, `sink.writer`, `table`, `table.sink`), `flink-sql-connector-gcp-cloudtasks`
- Current behavior: `docs/content/docs/connectors/datastream/cloudtasks.md` § OpenTelemetry tracing;
  the `opentelemetry-tracing.enabled` row of `docs/content/docs/connectors/table/cloudtasks.md` § Options;
  `docs/content/docs/reference/cloudtasks.md`

## Context

[ADR-0214] gave Pub/Sub a way to enable its client library's OpenTelemetry tracing, with an
`OpenTelemetrySupplier` the job configures and checks in the base module that refuse tracing which
would record nothing. [#2453] extends that to the other connectors, one issue each, because each
client library takes the instance differently. This record is the first gax-only client:
`google-cloud-tasks` has no tracing switch of its own, so its spans can only come from the gax
framework beneath it. The facts below were read from the bytecode and sources of gax 2.93.0 and
`google-cloud-tasks` 2.105.0 (libraries-bom 26.96.0); the span pair of a `CreateTask` call was
measured against the Cloud Tasks emulator in `CloudTasksTracingITCase`, and the `GetQueue` span
against a loopback server in `DefaultTaskCreatorFactoryTest`.

- **The seam is the stub settings' tracer factory.** `StubSettings.Builder.setTracerFactory`, which
  gax marks `@BetaApi` ("the surface for tracing is not stable yet"), takes an `ApiTracerFactory`,
  an interface gax marks `@InternalApi`. `OpenTelemetryTracingFactory(OpenTelemetry)` is gax's
  tracing implementation of it, and carries no stability annotation of its own. The factory
  records nothing until gax calls `withContext` with the client's library metadata, which the v2
  and v2beta3 `CloudTasksStubSettings` both declare.
- **The seam is already taken when client metrics are on.** [ADR-0186] installs gax's
  `OpenTelemetryMetricsFactory` there, over the client metrics' own OpenTelemetry instance, which
  implements metrics only. A stub has one tracer factory, so tracing and metrics together need gax's
  `CompositeTracerFactory`, which needs context when any child does and passes `withContext` to
  every child.
- **The composite does not isolate its children on completion.** `CompositeTracer` reports a
  completed call to its tracers in reverse order and catches only failures entering and closing a
  scope, so a tracer that throws on completion skips every tracer listed before it.
- **A call yields two spans.** gax's tracer starts an operation span of kind `INTERNAL` for the call
  and a `CLIENT` child for each attempt; both carry the `rpc.method` attribute and the request's
  resource name (`CreateTaskRequest.parent`, the queue). The client's retry settings name no status
  for `CreateTask`, but gax can still retry an attempt itself, so a call can carry more than one
  attempt span. A retry the sink makes
  is a new call with new spans. A failed attempt's span records the error message.
- **The client can propagate trace context to the service.** gax can write a span context into
  the request metadata through `W3CTraceContextPropagator`, as a `traceparent` header. The
  connector writes nothing into the task.
- **Two clients run on the TaskManager.** The at-least-once writer owns the creation client. Under
  `EXACTLY_ONCE` the committer owns it, and before opening it, unless the endpoint is an emulator or
  the check is disabled, reads the queue's retention through a separate v2beta3 client with one
  `GetQueue` call ([ADR-0158]). That client retries `GetQueue` itself on `UNAVAILABLE` and
  `DEADLINE_EXCEEDED`. The `EXACTLY_ONCE` writer opens no client.

## Decision

**`CloudTasksSinkBuilder` gains `enableOpenTelemetryTracing()` and
`enableOpenTelemetryTracing(OpenTelemetrySupplier)`; the table gains `opentelemetry-tracing.enabled`.**
The names, the supplier, the global default, the no-op refusal and the SQL-jar refusal are
[ADR-0214]'s, through `CloudTasksTracing.TRACING`, a `ClientTracing` for the module word
`cloudtasks`.

**The component that owns the creation client resolves the supplier, once, as it starts.** That is
the at-least-once writer in `createWriter`, inside the guard that releases the opened failure
handler, and the `EXACTLY_ONCE` committer in `createCommitter`, right after its validation and
before the retention readback, so a no-op instance fails it before any call and with nothing held.
The `EXACTLY_ONCE` writer never resolves it. The instance travels to the client as an argument
(`TaskCreatorFactory.create(ClientMetrics, OpenTelemetry)`), never in the serialized factory.

**The tracer factory follows the two switches.** Client metrics alone keep
`OpenTelemetryMetricsFactory`, tracing alone gets `OpenTelemetryTracingFactory` over the resolved
instance, and both get a `CompositeTracerFactory` of the two, the tracing factory first, so that
the metrics tracer records a completed call before the tracing tracer ends its operation span. With neither,
the settings are left alone. The factory is set on the emulator arm as on the production one.

**The retention readback follows the committer's setting.** The committer hands the instance it
resolved to the v2beta3 client too, which records its `GetQueue` call. No setting is added: the
readback is part of the committer's start, on the TaskManager the instance belongs to, as topic
creation is part of the Pub/Sub writer's ([ADR-0214]). The readback still exports no Flink client
metrics; [ADR-0186] registers only the creation client's `CreateTask` series.

**The spans are gax's.** The connector promises that they are recorded, not their names, attributes
or shape, which gax may change. The sink's own retries are not linked into one trace: each call is
parented on whatever context is current when the sink makes it.

## Declined alternatives

- **Refining [ADR-0214] instead of a new record.** That record's title and modules are Pub/Sub's,
  and its client library has a tracing switch of its own. What this record decides (sharing gax's
  one tracer-factory seam with the metrics factory, the committer as resolver, the readback) is what
  the next gax-only client, Datastore mode ([#2455]), will refine.
- **Leaving the retention readback untraced.** Its spans are the ones that explain a committer slow
  or failing to start, the instance is already resolved where it runs, and the documentation would
  have to carve the one untraced call out of "the sink's calls".
- **A switch of its own for the readback.** Two knobs where the instance is the same would admit a
  traced readback with an untraced sink for no use.
- **Metrics first in the composite.** It would let a tracing tracer that throws on completion skip
  the metrics tracer and lose the `operations` count, which [ADR-0186] documents as every completed
  call.
- **Moving the composition into the base module now.** Datastore mode is its only other caller, and
  that issue decides whether the helper moves, once a second caller shows what is shared. It did not
  move: Datastore mode exports no client metrics, so its clients take the tracing factory alone and
  compose nothing ([ADR-0224], 2026-12-20).
- **Linking the sink's retries into one trace**, by making a span current around a record's
  attempts. The sink owns retries in two components with different lifecycles, and the spans the
  connector would add are not the client library's, which [ADR-0214] keeps out of scope.

[#2453]: https://github.com/flink-gcp/flink-connector-gcp/issues/2453
[#2454]: https://github.com/flink-gcp/flink-connector-gcp/issues/2454
[#2455]: https://github.com/flink-gcp/flink-connector-gcp/issues/2455
[ADR-0158]: 0158-cloud-tasks-checkpointed-creation-stages-named-tasks-and-commits-after-the-checkpoint.md
[ADR-0186]: 0186-client-library-metrics-reach-flink-reporters-through-a-narrow-opentelemetry-api.md
[ADR-0214]: 0214-pubsub-tracing-records-into-a-taskmanagers-opentelemetry-instance-and-refuses-the-no-op-one.md
[ADR-0224]: 0224-datastore-mode-tracing-is-resolved-by-each-taskmanager-side-client-owner-and-leaves-jobmanager-planning-untraced.md
