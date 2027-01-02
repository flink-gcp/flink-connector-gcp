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

# ADR-0225: The Bigtable connector ships no client tracing until a measured route exists, because its data client drops the tracing factory's context

- Status: Superseded by [ADR-0230](0230-the-bigtable-connector-gives-gaxs-tracing-factory-its-context-and-keeps-its-failures-from-the-data-client.md)
- Date: 2026-12-20
- Issues: [#2459], [#2453], [#2576], [#2577]
- Modules: bigtable
- Current behavior: `docs/content/docs/connectors/datastream/bigtable.md` § OpenTelemetry tracing

## Context

[#2453] lets each connector enable its client library's OpenTelemetry tracing where the library
supports it, or records why it has none. Cloud Tasks ([ADR-0220]) and Datastore mode ([ADR-0224])
set gax's `OpenTelemetryTracingFactory` on their stub settings. google-cloud-bigtable has no tracing
switch of its own (`BigtableDataSettings` takes a metrics provider, which [ADR-0186] bridges to
Flink), so [#2459] asked whether the same gax seam works for the Bigtable data client. The facts
below were read from the sources of google-cloud-bigtable 2.91.0 and gax 2.93.0 (libraries-bom
26.96.0); google-cloud-bigtable 2.92.0 and upstream `main` at ed83c25 have the same wiring.

- **gax gives the factory a tracer only through `withContext`.** `OpenTelemetryTracingFactory`
  returns a no-op `BaseApiTracer` until `withContext` has been called with library metadata that
  names an artifact; with empty metadata `withContext` returns a `BaseApiTracerFactory`. gax's
  `ClientContext.create` makes that call for a factory whose `needsContext()` is true, with the
  settings' `getLibraryMetadata()`.
- **The data client's settings declare no library metadata.** `EnhancedBigtableStubSettings` does
  not override `getLibraryMetadata()`, so it returns `LibraryMetadata.empty()`; only the generated
  `BigtableStubSettings` names `com.google.cloud:google-cloud-bigtable`.
- **The data client uses the factory as it was set.** `BigtableClientContext.create` hands
  `settings.getTracerFactory()` to `MetricsImpl`, calls `ClientContext.create`, and then replaces
  the resulting context's tracer factory with `MetricsImpl.createTracerFactory`: Bigtable's own
  `CompositeTracerFactory` over its OpenCensus factories, the factory as it was set, and its
  metrics factories. That composite forwards neither `needsContext()` nor `withContext`, and the
  session path's `UserApiVRpcTracer` wraps a tracer made from the factory as it was set too.
- **A factory given its context by hand does record, thinly.** Built with `ApiTracerContext` and
  `LibraryMetadata`, which gax marks `@InternalApi` (the latter also `@BetaApi`), it records gax's
  pair per call, an `INTERNAL` operation span and a `CLIENT` attempt span. The stub calls the
  `newTracer(parent, SpanName, OperationType)` overload, so no per-method context reaches the
  tracer: every operation span is named `Client Request`, attempt spans are named
  `Bigtable/<method>/attempt`, and no span carries `rpc.method`. Bigtable's `CompositeTracer` does
  not forward `injectTraceContext`, so no trace context would reach the request metadata (read from
  the source, not measured).
- **Bigtable's composite does not isolate its children.** It calls them in list order and catches
  nothing, and the user factory sits before the metrics factory that feeds Flink, so a tracer that
  throws could cost the Flink client metrics their callbacks.

## Decision

**The Bigtable connector offers no tracing option, and no component sets a tracer factory on a
data client.** The docs say the connector records no spans and why.

**`BigtableTracingFactoryITCase` holds the premise against the emulator, through the connector's
own client path.** A plain factory finishes no span; the same factory given its context by hand
finishes an attempt span for each call, so the zero is not an exporter that sees nothing. A client
release that starts recording from the plain factory fails the first case on the `libraries-bom`
bump that brings it, which is the trigger to supersede this record with one offering an option over
the plain factory.

**The defects were reported upstream** as
[googleapis/google-cloud-java#15653](https://github.com/googleapis/google-cloud-java/issues/15653),
which [#2577] tracks.

**[#2576] designs the hand-built route as a permanent option, not as a stopgap,** because nothing
promises an upstream fix. It measures first what this record leaves unmeasured: a failed, retried
and cancelled call, a throwing tracer's effect on the Flink client metrics, and the session path.

## Consequences

- A user who wants Bigtable spans in 1.7.0 has none from the connector. Per-method counts and
  latencies remain in the Flink client metrics ([ADR-0186]).
- If the upstream fix lands before [#2576] ships, [#2576] becomes an option over the plain factory.

## Evidence

Measured 2026-12-20 against the Bigtable emulator, with each client built by
`BigtableDataClients.settings`, `BigtableDataClients.applyClientMetrics` over a
`BigtableClientMetrics.register` set for `ReadRows`, `MutateRows` and `MutateRow`, and
`BigtableClients.openData`; each ran one `mutateRow`, one bulk-mutation batcher with two entries and
one full-table `readRows`, with spans read from an in-memory exporter (one run per row;
[measurement](https://github.com/flink-gcp/flink-connector-gcp/issues/2459#issuecomment-7887994729)):

| Tracer factory on the stub settings | Finished spans | Flink `operations`, ReadRows / MutateRows / MutateRow |
| --- | --- | --- |
| none | 0 | 1 / 1 / 1 |
| `new OpenTelemetryTracingFactory(openTelemetry)` | 0 | 1 / 1 / 1 |
| the same, given its context by hand | 6 | 1 / 1 / 1 |

The six spans carried only `rpc.response.status_code`. The session path was not measured: the
emulator has none.

## Alternatives declined

Codex and Claude Fable 5.2 were consulted on 2026-12-20; Codex recommended the first, Fable this
record's decision, and both declined the last.

- **Shipping the hand-built route in 1.7.0, with the upstream report (Codex's recommendation).**
  The internal types would stay in one helper and the public option could survive their removal.
  Declined for 1.7.0 because the spans add little to what the Flink client metrics already report:
  they carry no method attribute, every operation span has the same name, and nothing propagates
  to the service (the measured spans also carried no service address, which the hand-built context
  could set), while the failure, retry, cancellation and session paths
  were unmeasured a week before the release and a throwing tracer would land on those metrics.
  [#2576] takes it up with those measurements.
- **Recording Bigtable as untraced until an upstream release fixes it.** This change's first
  framing. Nothing promises a fix (the owner, 2026-12-20, from this project's upstream reports so
  far), so it could leave Bigtable untraced indefinitely; [#2576] is scheduled whatever upstream
  does.
- **A connector-owned factory that derives a per-method context from the span name,** for
  `rpc.method` and per-method operation span names. It would implement an interface gax marks
  `@InternalExtensionOnly`, and the span name is not the RPC: the client names a single-row read
  `ReadRow` while it calls `ReadRows`, so the derived `rpc.method` would name a method that does not
  exist. Both consultants declined it.

[#2453]: https://github.com/flink-gcp/flink-connector-gcp/issues/2453
[#2459]: https://github.com/flink-gcp/flink-connector-gcp/issues/2459
[#2576]: https://github.com/flink-gcp/flink-connector-gcp/issues/2576
[#2577]: https://github.com/flink-gcp/flink-connector-gcp/issues/2577
[ADR-0186]: 0186-client-library-metrics-reach-flink-reporters-through-a-narrow-opentelemetry-api.md
[ADR-0220]: 0220-cloud-tasks-tracing-composes-gaxs-tracing-factory-with-the-metrics-factory.md
[ADR-0224]: 0224-datastore-mode-tracing-is-resolved-by-each-taskmanager-side-client-owner-and-leaves-jobmanager-planning-untraced.md
