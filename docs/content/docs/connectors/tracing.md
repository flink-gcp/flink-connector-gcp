---
title: OpenTelemetry Tracing
type: docs
weight: 55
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

# OpenTelemetry Tracing

The Google Cloud client libraries under most of these connectors can record OpenTelemetry spans for the calls they make.
This page shows which connector traces which calls, and what a job needs before it turns tracing on.
Each connector's own page describes the spans.

Tracing is off by default.
It is turned on for one source, sink or dead-letter queue at a time, and never for a whole job.

## Turning tracing on

| Connector | Builder method | Setting in the `WITH` clause |
| --- | --- | --- |
| [BigQuery sink]({{< relref "docs/connectors/datastream/bigquery" >}}#what-the-sink-traces) | `enableOpenTelemetryTracing()` | `sink.opentelemetry-tracing.enabled` |
| [BigQuery source that runs a query]({{< relref "docs/connectors/datastream/bigquery" >}}#what-the-query-source-traces) | `enableQueryOpenTelemetryTracing()` | `scan.query-opentelemetry-tracing.enabled` |
| [Pub/Sub source and sink]({{< relref "docs/connectors/datastream/pubsub" >}}#opentelemetry-tracing) | `enableOpenTelemetryTracing()` | `opentelemetry-tracing.enabled` |
| [Pub/Sub dead-letter queue]({{< relref "docs/connectors/datastream/pubsub" >}}#dead-lettering-to-a-pubsub-topic) | `enableOpenTelemetryTracing()` | None; a table cannot name a dead-letter queue |
| [Cloud Tasks sink]({{< relref "docs/connectors/datastream/cloudtasks" >}}#opentelemetry-tracing) | `enableOpenTelemetryTracing()` | `opentelemetry-tracing.enabled` |
| [Spanner sources and sink]({{< relref "docs/connectors/datastream/spanner" >}}#opentelemetry-tracing) | `enableOpenTelemetryTracing()` | `opentelemetry-tracing.enabled` |
| [Firestore source and sink, Native mode]({{< relref "docs/connectors/datastream/firestore" >}}#opentelemetry-tracing) | `enableOpenTelemetryTracing()` | `opentelemetry-tracing.enabled` |
| [Firestore source and sink, Datastore mode]({{< relref "docs/connectors/datastream/firestore" >}}#opentelemetry-tracing-in-datastore-mode) | `enableOpenTelemetryTracing()` | `opentelemetry-tracing.enabled` |
| [Bigtable sources, sinks and async helpers]({{< relref "docs/connectors/datastream/bigtable" >}}#opentelemetry-tracing) | `enableOpenTelemetryTracing()` | `opentelemetry-tracing.enabled` |

A table's `opentelemetry-tracing.enabled` covers every direction the table is used in, its lookup joins included.
The [Bigtable SQL functions]({{< relref "docs/connectors/table/bigtable-functions" >}}), which have no `WITH` clause, take `opentelemetry-tracing.enabled` among their own settings.
A BigQuery table has one setting per direction, because its sink and its query run in different Flink processes.

## Which calls are traced

| Connector | Traced | Recorded on | Not traced |
| --- | --- | --- | --- |
| BigQuery sink | REST calls: table creation, schema look-ups and updates, the CDC table contract, and the jobs of `FILE_LOADS` with their polling | TaskManager | Storage Write API appends, Cloud Storage staging, and the label update that moves a CDC table between states |
| BigQuery source | REST calls of `query(...)` and `materializeViews()`: the view look-up, the query job and its polling | JobManager | The Storage Read API session and row streams, so nothing for a lookup join, or for a source that reads a `table(...)` without `materializeViews()` |
| Pub/Sub source | Each received message, and the acknowledgement and deadline-extension requests | TaskManager | Subscription checks, creation and seeks |
| Pub/Sub sink | Each published message, the publish requests, and the creation of a missing topic | TaskManager | |
| Pub/Sub dead-letter queue | Each published dead letter, and the publish requests | TaskManager | |
| Cloud Tasks sink | Task creation, and the queue-retention check of `EXACTLY_ONCE` | TaskManager | |
| Spanner sources and sink | Batch writes, reads, queries including a Change Streams partition's, lookups, and `FULL` cache loads | TaskManager | Read planning and Change Streams coordination on the JobManager, and the calls that partition a `FULL` cache load |
| Firestore, Native mode | Batch writes, page reads, lookups, and `FULL` cache loads | TaskManager | Read planning on the JobManager |
| Firestore, Datastore mode | Commits, id allocations, page reads, lookups, and `FULL` cache loads | TaskManager | Read planning on the JobManager |
| Bigtable | Mutation batches, conditional and read-modify-write requests, scans, Change Streams reads, lookups, and `FULL` cache loads | TaskManager | Read planning and Change Streams coordination on the JobManager, and every Admin API call |

The BigQuery, Spanner and Bigtable catalogs are not traced.

The table covers what the connectors' settings turn on.
The Spanner client library can also export spans to Cloud Trace by itself, from clients the connector does not trace, when the environment sets `SPANNER_ENABLE_BUILTIN_TRACING=true`; the [Spanner page]({{< relref "docs/connectors/datastream/spanner" >}}#the-spans-the-client-records) describes when that applies.

A dead-letter queue has a switch of its own because it can serve the sink of any connector here.
Turning on the sink's tracing does not trace its dead letters.

The connectors start no spans of their own; every span these settings turn on comes from a client library.
An OpenTelemetry Java agent can also instrument the gRPC and HTTP calls beneath the client libraries by itself, which the connectors' settings do not govern.
A call therefore appears as the library describes it, and a retry the connector makes is a separate call with separate spans.

## Where the instance comes from

The client library records into an OpenTelemetry instance, which has to exist in the Flink process that makes the calls: the one the table above names.

### The global instance

The builder methods without an argument, and the table settings, use the global instance of that process, which `GlobalOpenTelemetry.get()` returns there.
An [OpenTelemetry Java agent](https://opentelemetry.io/docs/zero-code/java/agent/) attached to the process provides it.
`env.java.opts.taskmanager` attaches an agent to the TaskManagers, and `env.java.opts.jobmanager` to the JobManager, which only the BigQuery query source needs.

Code that registers a global SDK in the process before the traced component starts provides it too.
That code must run in the class loader the connector loads the OpenTelemetry API from, which is the job's own when the job jar bundles the API, as the plain artifacts' dependencies do.
A global registered from a `lib/` jar with its own copy of the API is not the one the connector reads.
A global the job's `main()` registers does not reach a TaskManager in another JVM, because `main()` runs on the client or the JobManager.

### An instance the job supplies

Each builder method in the first table also takes an `OpenTelemetrySupplier`, and then records into the instance it returns.
`OpenTelemetrySupplier` is in the `io.github.flink.gcp.connector.base.tracing` package of `flink-connector-gcp-base`, which the plain artifacts depend on.
The supplier is serialized with the job and called in the process that makes the calls, once for each component that owns the traced clients, such as a sink writer or a source reader; a `FULL` lookup cache calls it when it opens and again for each load.
The connector pages name those components.

The supplier must return an instance that outlives the component, such as one held in a static field, because the connector never closes it.
Building a new SDK on each call would leave one exporter running for every component that ever started.

A static field in the job jar lives as long as the job's class loader.
On a session cluster that loader is released when the job ends, while an export thread the SDK started, such as a batch span processor's, keeps running, so every later run of the job adds another.
Shut such an SDK down in each process that created one, when that process releases the job's class loader, or use an agent, whose SDK belongs to the process.

### An instance that cannot record

A component whose instance has a no-op tracer provider fails, and the message names the cause.
That is what the global instance is when no agent is attached and nothing registered one, and tracing that was asked for and then records nothing would otherwise go unnoticed.

Reading the global while it is unset also fixes it to the no-op instance for the rest of that class loader's life, so a `GlobalOpenTelemetry.set(...)` that runs afterwards throws.
Register the global before the traced components start.

## SQL connector jars

The `flink-sql-connector-gcp-*` jars cannot be traced.
They relocate the OpenTelemetry API, so neither an agent nor an SDK outside the jar can reach the instance their clients would record into.
The settings and the builder methods are refused there when the job is planned.
Use the plain `flink-connector-gcp-*` artifact with its dependencies for tracing.

## Traces across a job

A trace does not follow a record through the job.
Flink carries no per-record trace context between operators, and the connectors add none, so a call a sink makes for a record is not in the trace of the message the record came from.

Pub/Sub is the only connector whose traces reach across systems through the data.
Its publisher writes the trace context into each message, and a subscriber with tracing enabled continues that trace, as [Trace context in the message]({{< relref "docs/connectors/datastream/pubsub" >}}#trace-context-in-the-message) describes.

## Before exporting

The sampler of the instance decides which spans are recorded and exported.
Spans can carry resource names, request URLs and error messages, so review what an exporter sends before pointing it at a shared backend.
Their names and attributes belong to the client libraries and may change when those are upgraded.
