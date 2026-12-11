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

# ADR-0214: Pub/Sub tracing records into a TaskManager's OpenTelemetry instance and refuses the no-op one

- Status: Accepted
- Date: 2026-12-10
- Updated: 2026-12-11 (the supplier and the checks move to the base module before v1.6.0 releases
  them, [#2452])
- Issues: [#2013], [#2452]
- Modules: pubsub, base, `flink-sql-connector-gcp-pubsub`
- Current behavior: `docs/content/docs/connectors/datastream/pubsub.md` § OpenTelemetry tracing;
  `docs/content/docs/connectors/table/pubsub.md` § Shared;
  `docs/content/docs/reference/pubsub.md`

## Context

`google-cloud-pubsub`'s `Publisher.Builder` and `Subscriber.Builder` record OpenTelemetry spans
when both `setEnableOpenTelemetryTracing(true)` and `setOpenTelemetry(...)` are set, and record
nothing otherwise. Before this record neither connector factory set them, so a job had no way to
obtain the client's spans. [ADR-0186] covers the client libraries' *metrics*; Pub/Sub has none, and
spans are a separate surface.

[#2013] left two questions open: where the `OpenTelemetry` instance comes from, and whether
propagating trace context through message attributes is in scope. The facts below were read from
the client library at 1.161.0 (libraries-bom 26.94.0) and the OpenTelemetry API at 1.67.0, and the
behavior was measured against the Pub/Sub emulator in `PubSubTableTracingITCase`.

- **The client propagates on its own, with no switch.** `OpenTelemetryPubsubTracer.startPublisherSpan`
  starts a `<topic> create` span per message and, whenever that span's context is valid, writes it
  into the message as `googclient_traceparent` (and `googclient_tracestate` when non-empty) through
  `PubsubMessageWrapper.injectSpanContext`. A span the sampler drops still has a valid context, so
  the attribute is written for it too: with an `alwaysOff` sampler the message carried a
  `traceparent` whose sampled flag was clear and no span was exported. The subscriber extracts the
  attribute and parents its `<subscription> subscribe` span on it; with an `alwaysOn` sampler the
  exported `CONSUMER` span's parent was the `PRODUCER` span's id.
- **Apache Beam's switch is not this one.** `PubsubIO.withEnableOpenTelemetryTracing` makes Beam's
  own `PubSubIO.Read`/`PubSubIO.Write` spans, reads and writes the same `googclient_` attributes,
  and makes the extracted context current while emitting downstream. Its instance is
  `SdkHarnessOptions.getOpenTelemetry()`, which defaults to `GlobalOpenTelemetry.get()`.
- **The SQL connector jar relocates the API, so nothing outside it can supply an instance.**
  `flink-sql-connector-gcp-pubsub` relocates `io.opentelemetry` and bundles the API only. The
  OpenTelemetry Java agent bridges the class named `io.opentelemetry.api.GlobalOpenTelemetry`
  (`opentelemetry-api-1.0`'s `OpenTelemetryInstrumentation.typeMatcher`), which the relocated copy
  is not.
- **Reading an unset global pins the no-op instance.** `GlobalOpenTelemetry.get()` sets the no-op
  instance as the global when nothing is registered and autoconfiguration is absent, and a later
  `set(...)` then throws. `getOrNoop()` (since 1.57) does not pin, but it skips autoconfiguration,
  and the agent bridges it only from its `opentelemetry-api-1.57` instrumentation; `isSet()` is
  likewise blind to an older agent.
- **The source holds spans open until a checkpoint.** The subscriber's `subscribe` span ends when
  the message's acknowledgement or nack reaches the service, and its `process` child when the source
  settles the message, which this source does after a covering checkpoint completes.
- **Flink's trace API cannot hold these spans.** `org.apache.flink.traces.Span` (1.20, 2.2 and 2.3)
  carries a scope, a name, millisecond timestamps, attributes and, from 2.2, children, but no trace
  id, parent id or link, so the producer-to-consumer relation would be lost.

## Decision

**Both builders gain `enableOpenTelemetryTracing()` and
`enableOpenTelemetryTracing(OpenTelemetrySupplier)`; the table gains
`opentelemetry-tracing.enabled`.** The key carries no direction prefix because one setting governs
both directions of a table, as `service-account-key-file` does. When enabled, the factories set both
SDK properties on every publisher or subscriber. Left unset, nothing changes from before.

**The instance comes from the TaskManager.** `OpenTelemetrySupplier`, in the base module's
`base.tracing` package, is a `@Public` serializable functional interface, `@Public` because a
`@Public` builder names it ([ADR-0141]'s closure). The
no-argument form uses `OpenTelemetrySupplier.global()`, an enum singleton returning
`GlobalOpenTelemetry.get()`. The supplier is called on the TaskManager once per sink writer or
source reader, in `createWriter` and `createReader`, and the instance is shared by every client that
writer or reader creates, including clients rebuilt after an eviction or a pause. The connector never
closes it. `get()` rather than `getOrNoop()`: it covers autoconfiguration and every agent version,
and the pinning it causes only happens when nothing is registered, which the next rule turns into a
failure anyway.

**An instance with the no-op tracer provider fails the writer or reader.** `ClientTracing.resolve` refuses a
`null` instance and one whose tracer provider is `TracerProvider.noop()`, which is what an unset
global yields; `ObfuscatedOpenTelemetry` delegates `getTracerProvider()`, so the identity holds
through the global wrapper. Tracing was asked for explicitly, and a job that runs without it is a
loss nobody would notice. The check is on the provider's identity and detects exactly the no-op
provider; how a real SDK is configured is the user's.

**The SQL connector jar refuses the option when the job is planned.** `ClientTracing.isApiRelocated()`
compares the API's class name with `io.github.flink.gcp.connector.<module>.shaded.`, assembled at
run time from the module word `pubsub`. A literal naming `io.opentelemetry` would not work: the
shade plugin rewrites string constants that start with a relocated package along with the classes,
so both sides of the comparison would be relocated. Nor is the prefix taken from a class's package:
the SQL jar relocates the base module too, and the Firestore jar holds two connector roots under
one relocation root. The table factory raises a `ValidationException` naming the option, and both builders'
`build()` refuse too. `PubSubSqlConnectorSmokeITCase` holds the jar case against the packaged jar.

**Only the client's own propagation is in scope.** The connector neither strips nor adds
`googclient_` attributes. The source does not make a received message's context current while it
emits, and the documentation states the consequences: a published message carries the attribute
whenever the client's span has a valid context, sampled or not, it counts toward Pub/Sub's
attribute-count and message-size limits, the
writer's `maxInFlightBytes` counts the message before the attribute is added, the table source's
`attributes` column passes it through, a job that copies attributes onward can republish a stale
context, and a republished message takes the context current at its republish.

**Dead-letter publishing and administration are not traced.** `PubSubDeadLetterQueue` builds its own
publisher and is usable from other connectors, so it would need a switch of its own. The topic and
subscription admin clients lack the publisher's and subscriber's OpenTelemetry switch; their gax
stub settings take an `ApiTracerFactory`, which this change leaves untouched.

## Declined alternatives

- **Carrying the received context into downstream operators, as Beam does.** Flink has no
  per-record context carrier. Making the context current while the source emits would reach only
  operators chained to it, and a shuffle, a rebalance or an asynchronous boundary would drop it
  without a sign. The client's own attribute propagation already joins a publisher and a subscriber
  across jobs.
- **Exporting the spans through Flink's trace reporters**, a span counterpart of [ADR-0186]'s
  metric bridge. Flink's `Span` has no trace id, parent or link (see Context), so every span would
  arrive unconnected, and per-message spans are a volume Flink's trace reporters are not built for.
- **Warning instead of failing on a no-op instance.** A TaskManager log line is not loud, and the
  job would run for its whole life without the spans it asked for.
- **Not offering the option in SQL, or leaving `io.opentelemetry` unrelocated in the SQL jar.** The
  same factory class serves the plain artifact, where the option works with an agent. Unrelocating
  the API would reopen [ADR-0015]'s isolation rule and let the jar's API collide with another SQL
  jar's or the job's own.
- **Keeping `OpenTelemetrySupplier` in the Pub/Sub module until a second adopter.** The record first
  chose this, because no issue then proposed tracing for another connector. [#2453] since planned
  it for Cloud Tasks, Datastore mode, Firestore and BigQuery, and an investigation for Spanner and
  Bigtable, and once v1.6.0 released the type from the Pub/Sub package, moving it would have
  changed the public builders' signatures at a minor release ([ADR-0199]).
  [#2452] moved it to base before that release, with the connector-independent checks as
  `base.tracing.ClientTracing`. What stays per connector is what differs between client libraries:
  how the instance reaches the client (Spanner's `setOpenTelemetry` also serves its own metrics),
  which components resolve the supplier, and the option.
- **A boolean setter beside a separate supplier setter.** Two knobs where one implies the other
  admit a supplier without tracing; one method family has no such state.
- **`getOrNoop()` for the global.** It avoids pinning, but loses autoconfiguration and any agent
  older than its 1.57 bridge, and the no-op refusal already covers the case pinning arises in.

[#2013]: https://github.com/flink-gcp/flink-connector-gcp/issues/2013
[#2452]: https://github.com/flink-gcp/flink-connector-gcp/issues/2452
[#2453]: https://github.com/flink-gcp/flink-connector-gcp/issues/2453
[ADR-0015]: 0015-everything-bundled-in-a-sql-uber-jar-is-relocated-and-its-notice-is-generated.md
[ADR-0141]: 0141-a-surfaces-stability-tier-is-set-by-what-can-reshape-its-inputs-and-outputs.md
[ADR-0186]: 0186-client-library-metrics-reach-flink-reporters-through-a-narrow-opentelemetry-api.md
[ADR-0199]: 0199-public-api-compatibility-follows-the-google-cloud-libraries.md
