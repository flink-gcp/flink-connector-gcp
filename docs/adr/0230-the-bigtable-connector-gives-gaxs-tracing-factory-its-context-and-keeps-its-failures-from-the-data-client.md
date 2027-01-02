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

# ADR-0230: The Bigtable connector gives gax's tracing factory its context and keeps its failures from the data client

- Status: Accepted
- Date: 2027-01-01
- Issues: [#2576], [#2453], [#2577]
- Modules: bigtable
- Supersedes: [ADR-0225]
- Current behavior: `docs/content/docs/connectors/datastream/bigtable.md` § OpenTelemetry tracing

## Context

[ADR-0225] left the Bigtable connector untraced.
A gax `OpenTelemetryTracingFactory` set on the data client's stub settings records nothing, because the client never gives it the context it needs ([googleapis/google-cloud-java#15653](https://github.com/googleapis/google-cloud-java/issues/15653)).
That record assigned [#2576] the route that builds the context by hand, as a permanent option, and the measurements it still needed.
Those measurements, made with google-cloud-bigtable 2.92.0 and gax 2.94.0 (libraries-bom 26.97.0), settle two questions.

**The route records.**
Success, retry, failure and cancellation each end every span they start, and the attempt spans match the Flink `attempts` series in every case.

**A failing tracer breaks the client's calls.**
The data client's `CompositeTracer` calls the factory set on the settings before the recorder that feeds the Flink client metrics, and it catches nothing.
A `SpanProcessor` that throws, which the OpenTelemetry SDK passes on to gax's tracer, therefore fails the call at most points of its life and loses the metrics their callback.
At the start of a `MutateRows` attempt it does worse.
The client's own metrics tracer misses the attempt's start, throws a `NullPointerException` when the attempt ends, and the entries' futures never complete, so a checkpoint that waits for the flush would hang.
With the client's total timeout cut to 2 s, the entries were still pending after 20 s.

## Decision

**The connector offers tracing as the other connectors do**: `enableOpenTelemetryTracing()` and its `OpenTelemetrySupplier` overload on every source, sink and async builder, `opentelemetry-tracing.enabled` on a table, and the same key among a SQL function's settings.
It is off by default.
The supplier, the refusal of a no-op instance and the refusal in the SQL connector jar are [ADR-0214]'s, through `BigtableTracing.TRACING`.

**`BigtableTracing` builds the context by hand.**
It names the client's artifact, the gRPC transport and the service name `bigtable`.
The last two add `rpc.system.name`, `gcp.client.service` and, on a retry, `gcp.grpc.resend_count`.
The context carries no library version and no server address: the library exposes its version only as a mutable field, and the address is resolved after the settings are built.
`ApiTracerContext` is `@InternalApi` in gax and `LibraryMetadata` is as well, so their use stays in that one class.

**`IsolatedTracerFactory` keeps every failure of that factory from the client's calls, and the option does not ship without it.**
It guards the creation of a tracer, every callback, and the opening and closing of a scope.
An error fatal to the JVM, or an `OutOfMemoryError`, is not rethrown either: that can leave the same incomplete future, and gax catches it at an attempt's start, so no handler of fatal errors would see it there. The wrapper logs each one at `ERROR` instead.
An instance that throws when it is asked for its tracer, as the client is built, fails that creation: dropping the failure there would leave a client without spans that the job asked for.
A tracer that failed still receives the rest of its operation's callbacks, since the last ones end its spans, and the first failure of each client is logged once at `WARN`.
It extends gax's `BaseApiTracerFactory` and `BaseApiTracer`, and a reflection test requires both classes to declare every method of their interfaces, so a method a later gax adds cannot slip past the guard.
`withContext` returns the same factory, because replacing it would drop the guard.

**Every TaskManager-side component that owns a data client resolves the supplier once, as it starts**, which is [ADR-0224]'s rule: the writers of the `MutateRows`, conditional and read-modify-write sinks, the staged committer, the async functions, the readers of both sources, and the lookups.
A `FULL` cache's input format resolves it in `configure`.
A client such a component opens to check its application profile at a configured endpoint uses the same instance.
The enumerators, the coordinator, the admin clients and the catalog are not traced.

## Consequences

- The spans add little to the Flink client metrics ([ADR-0186]): the timing of one call and its retries, and the error message of a failed one.
  Every operation span is named `Client Request`, no span carries `rpc.method`, and nothing propagates to the service.
  The option ships because a user who already exports traces can place a Bigtable call among them, not because it replaces the metrics.
- The client hands its tracers its own exception type for some failures, so a failed attempt can carry the status code `UNKNOWN`, with the real code in its message.
  A `MutateRows` attempt in which only some entries failed ends without an error.
- A batch that the client's delay timer sends has no parent span, because the timer's thread has no current span.
- The service can select the client's session path for single-row calls, and did so for point reads on 2027-01-02.
  `BigtableTracingRealGcpITCase` forces a point lookup onto it through the client's `bigtable.internal.client-config-override` property and holds its spans and its isolation at every point a processor can throw.
  Conditional and read-modify-write requests forced onto it were answered `UNIMPLEMENTED: Method is not available` for the test project, so `BigtableTracingTest` holds the path offline, through the client's own classes.
- The same gated class holds the rest against the service, in jobs: the conditional sink, the read-modify-write helper, the staged committer, the Change Streams source, and the profile check of a lookup and of a `FULL` cache at a regional endpoint.
  It logs which path the service chose for each.
- `BigtableTracingFactoryITCase` fails when the plain factory starts recording, which is when the context built here becomes unnecessary ([#2577]), and when the connector's route stops.
  `BigtableTracingTest` also holds that an unguarded factory still fails a call; when that case fails, the client isolates its tracers itself and the wrapper can be reconsidered.

## Evidence

The full tables are on the issue: [the calls, a throwing tracer and the session path](https://github.com/flink-gcp/flink-connector-gcp/issues/2576#issuecomment-8277202495), and [the remaining RPCs and parent spans](https://github.com/flink-gcp/flink-connector-gcp/issues/2576#issuecomment-8277804484).
Each case ran once on 2027-01-01, against a scripted local gRPC server.
What a processor that throws at each point does to a call without the wrapper:

| Throws at | `MutateRow` | `ReadRows` | `MutateRows` batcher |
| --- | --- | --- | --- |
| operation start | fails | fails | fails |
| attempt start | fails | fails | never completes |
| attempt end | succeeds, or fails if a retry was due | fails | fails |
| operation end | succeeds | fails | succeeds, operation not counted |

With the wrapper every one of these calls succeeded, and the Flink series matched a run without a tracer.

The session path was measured against the service on 2027-01-02, on one-node instances in `us-central1-b` with the same client.

| Call | Path left to the service | Forced onto the session path |
| --- | --- | --- |
| `ReadRow` | session, both calls in each of three runs | succeeds, also with a processor that throws at each point |
| `CheckAndMutateRow` | classic | `UNIMPLEMENTED`, five jobs of five |
| `ReadModifyWriteRow` | classic | `UNIMPLEMENTED`, one job of one |

The `ReadRow` calls of a lookup at the regional endpoint took the classic path.

## Alternatives declined

Codex and Claude Fable 5.2 reviewed the candidates on 2027-01-01.
Both found the value thin, and both recommended shipping only with the isolation.

- **Keeping Bigtable untraced until the upstream defect is fixed.**
  Nothing promises a fix, and the hand-built context is confined to one class that the fix would let us delete.
- **Shipping without the wrapper, and documenting that a processor must not throw.**
  The same mistake in a user's processor is a lost span on most tracing libraries; here it can hang a checkpoint.
- **Deriving `rpc.method` from the span name.**
  Declined in [ADR-0225], and still: the client names a point read `ReadRow` while it calls `ReadRows`.
- **Tracing the JobManager's planning calls too.**
  The instance a job configures for its TaskManagers need not exist on the JobManager ([ADR-0224]).

[#2453]: https://github.com/flink-gcp/flink-connector-gcp/issues/2453
[#2576]: https://github.com/flink-gcp/flink-connector-gcp/issues/2576
[#2577]: https://github.com/flink-gcp/flink-connector-gcp/issues/2577
[ADR-0186]: 0186-client-library-metrics-reach-flink-reporters-through-a-narrow-opentelemetry-api.md
[ADR-0214]: 0214-pubsub-tracing-records-into-a-taskmanagers-opentelemetry-instance-and-refuses-the-no-op-one.md
[ADR-0224]: 0224-datastore-mode-tracing-is-resolved-by-each-taskmanager-side-client-owner-and-leaves-jobmanager-planning-untraced.md
[ADR-0225]: 0225-the-bigtable-connector-ships-no-client-tracing-until-a-measured-route-exists-because-its-data-client-drops-the-tracing-factorys-context.md
