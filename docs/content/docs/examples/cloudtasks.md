---
title: Flink Cloud Tasks Connector Examples
linkTitle: Cloud Tasks
type: docs
weight: 30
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

# Cloud Tasks examples

Starting from the [Cloud Tasks quickstart]({{< relref "docs/quickstart/cloudtasks" >}}) job.

The [DataStream connector]({{< relref "docs/connectors/datastream/cloudtasks" >}}) explains sink
runtime behavior, while the [Table connector]({{< relref "docs/connectors/table/cloudtasks" >}})
owns DDL, writable metadata, and planner restrictions.

For checkpointed task creation, the [DataStream configuration]({{< relref "docs/connectors/datastream/cloudtasks" >}}#checkpointed-task-creation) and [SQL example]({{< relref "docs/connectors/table/cloudtasks" >}}#checkpointed-task-creation) include retained checkpoints and bounded restart settings.
They share the same creation and recovery protocol; the examples below use eager creation unless explicitly configured otherwise.

## DataStream sink

### Basic dispatch job

The [Quickstart]({{< relref "docs/quickstart/cloudtasks" >}}) is the canonical basic job: it creates
one external HTTP task for each input record and leaves dispatch pacing to the queue.
The examples below change its destination or use the Table API instead of copying that job.

### Sharding across queues

The [dynamic destinations guide]({{< relref "docs/examples/dynamic-destinations" >}}#cloud-tasks-queues)
places this sharding pattern in the shared resolver contract.

{{< java-snippet file="CloudTasksExamplesShardingAcrossQueues.java" tag="cloud-tasks-examples-sharding-across-queues" >}}

A single Cloud Tasks client serves every queue, and the sink creates no per-queue client, stream,
publisher, or batcher to cache or evict.
When `CloudTasksWriterOptions.builder().perDestinationMetrics(true).build()` is supplied through
`writerOptions(...)`, each queue with a recorded send or failure registers counters that remain for
the task lifetime because Flink cannot unregister metrics.
That optional metric registry state is separate from service-client state.

Sharding this way is how a pipeline exceeds the per-queue throughput ceiling.
The aggregate limits, and why they rarely matter for the workload this connector exists for, are
on the [Cloud Tasks connector]({{< relref "docs/connectors/datastream/cloudtasks" >}}) page.
All the queues must exist; the sink creates none of them.

## Table sink

The Table sink encodes physical columns as a request body and projects writable metadata into the
task and its HTTP or App Engine request.
The following cases organize that split around the system Cloud Tasks invokes.

### An App Engine handler

An App Engine target uses the queue project's native `AppEngineHttpRequest` arm rather than an
external URL.
The writable `relative-uri`, service, version, and instance columns select the handler and its
task-level routing for each row.

{{< sql-snippet file="flink/CloudTasksExamples.sql" tag="app-engine-target" >}}

An absent service or version uses the App Engine default when the task is attempted, and an absent
instance selects an available instance.
A specific instance requires manual scaling, and a queue-level `appEngineRoutingOverride` still
wins over the values in the row.
The [Table connector page]({{< relref "docs/connectors/table/cloudtasks" >}}#app-engine-targets)
defines the reserved headers and routing constraints.

### An authenticated Cloud Run function

An HTTP Cloud Run function uses the external HTTP target with an OIDC token.
The target URL includes the function path, while the audience remains the function's stable root
`run.app` URL.

{{< sql-snippet file="flink/CloudTasksExamples.sql" tag="cloud-run-function" >}}

The OIDC settings are fixed options rather than writable metadata because the connector exposes no
per-row dispatch identity.
The identity that calls `CreateTask` still comes from the Flink writer's application-default or
key-file credentials.
That creator identity needs `iam.serviceAccounts.actAs` on the configured dispatch service account.
Cloud Tasks later generates the OIDC token for `dispatcher@my-project.iam.gserviceaccount.com` when
it dispatches the task, and that service account needs permission to invoke the function.
Creating the task proves neither that the function ran nor that it succeeded.
The [authentication reference]({{< relref "docs/connectors/table/cloudtasks" >}}#authentication-has-two-independent-identities)
lists both identities and their permissions.

### An external API request

An external API often varies the resource URL and request details per row.
This table keeps the JSON body in physical columns and supplies method, URL, headers, schedule time,
and task identity through writable metadata.

{{< sql-snippet file="flink/CloudTasksExamples.sql" tag="external-api" >}}

The `PATCH` body contains only `order_id`, `status`, and `amount`; the five metadata columns are
projected out before JSON serialization.
The `task-id` value deduplicates task creation within Cloud Tasks' retained-name window, but it does
not make the external API operation exactly once.

Once the connector successfully creates the task, Cloud Tasks owns dispatch and its retries.
A 2xx handler response completes the task; a non-2xx response or a missed deadline is retried under
the queue's retry policy, unless the task carries its own retry configuration.
The connector observes task creation only, so the API operation must be idempotent or deduplicate
using a durable business key.

### Pub/Sub events enriched from Bigtable

This pipeline consumes order events from Pub/Sub, looks up each customer's endpoint and tenant in
Bigtable, and creates an external API task from the enriched row.

{{< sql-snippet file="flink/CloudTasksExamples.sql" tag="pubsub-bigtable-cloud-tasks" >}}

Checkpointing is required here: Pub/Sub acknowledges consumed messages at completed checkpoints,
and the Cloud Tasks sink flushes outstanding task creations at the same boundary.
The equality condition covers Bigtable's complete row key, so the temporal join becomes one point
read per input event.
An inner join emits no task when the route is absent.
The null predicates also drop incomplete route rows and events without the order or task identity
needed to construct a valid request.
Monitor those rejected inputs in a production pipeline rather than treating their absence as a
successful dispatch.
The event ID becomes the task identity, while the lookup result selects the URL and tenant header.
Treat the routing table as trusted configuration and constrain endpoint values to an allowlist
before this insert; the connector forwards each URL but does not enforce which hosts the job may
target.
Validate `order_id` as one path segment before concatenating it, rejecting path separators, dot
segments, query delimiters and fragment delimiters that could select a different resource on an
allowed host.

The [Pub/Sub examples]({{< relref "docs/examples/pubsub" >}}#publishing-and-consuming-with-sql)
cover subscription startup, checkpoint acknowledgement, and per-key ordering.
The [Bigtable lookup example]({{< relref "docs/examples/bigtable" >}}#joining-a-bigtable-lookup-table)
covers the lookup-key rule and synchronous default.
Its [Pub/Sub enrichment example]({{< relref "docs/examples/bigtable" >}}#enriching-pubsub-events-before-creating-tasks)
compares synchronous and asynchronous lookup with the cache choices.
Composing those connectors does not strengthen their delivery or ordering guarantees, and the
Cloud Tasks handler remains responsible for idempotent execution.

### Table API request bodies

The `cloud-tasks` Table sink passes physical columns to the selected Flink serialization format
and projects writable request metadata out before encoding.
The metadata columns in the four format-specific examples after this overview therefore set
`X-Trace-Id` without appearing in the body.
This projection is a connector guarantee.

The connector treats bytes from a generic format as opaque and does not select their media type.
Each table therefore sets the `Content-Type` expected by its HTTP handler.
External HTTP `POST`, `PUT` and `PATCH` requests carry the encoded body, while App Engine `POST`
and `PUT` requests do; other methods do not serialize the row or carry a body.
Those method rules are connector guarantees, while the byte representation inside the body belongs
to the selected Flink format.

Use the matching format reference for the Flink version deployed with the job:

| Format | Flink 1.20 | Flink 2.3 | Flink 2.4 |
|---|---|---|---|
| JSON | [JSON format](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/json/) | [JSON format](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/formats/json/) | [JSON format](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/connectors/table/formats/json/) |
| CSV | [CSV format](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/csv/) | [CSV format](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/formats/csv/) | [CSV format](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/connectors/table/formats/csv/) |
| raw | [raw format](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/raw/) | [raw format](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/formats/raw/) | [raw format](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/connectors/table/formats/raw/) |
| Avro | [Avro format](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/avro/) | [Avro format](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/formats/avro/) | [Avro format](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/connectors/table/formats/avro/) |

The following sibling sections keep each format visible in the page outline and name only the
options that determine its body.

### Nested JSON

JSON derives its object shape from the physical table schema.
This table includes a nested row, an array of rows, a map, a null value and text that requires JSON
escaping.

{{< sql-snippet file="flink/CloudTasksExamples.sql" tag="nested-json" >}}

The HTTP handler receives these UTF-8 bytes:

```json
{"order_id":"o-42","customer":{"name":"Alice \"A\"","city":"東京"},"items":[{"sku":"book","quantity":2},{"sku":"pen","quantity":1}],"attributes":{"priority":"high"},"note":null}
```

The current supported Flink lines write row members in physical schema order.
JSON object order has no semantic meaning, and Flink does not promise that map iteration or object
member order remains byte-for-byte stable across future versions.
HTTP handlers should parse the object instead of comparing its member order.

### CSV quoting and nulls

CSV derives one output record from the physical row.
This table selects a pipe delimiter, the ordinary double-quote character and an explicit null
literal.

{{< sql-snippet file="flink/CloudTasksExamples.sql" tag="csv" >}}

The body contains one line break inside the quoted second field and no line separator after
`NULL`:

```text
"42"|"line 1 | ""quoted""
line 2"|NULL
```

Flink owns the delimiter, quoting, escaping and null-literal behavior.
Its CSV schema supports scalar fields and one level of `ARRAY` or `ROW` whose members are simple
types; it rejects `MAP` and deeper nesting.
Flatten structured input or use JSON or Avro when a CSV consumer needs another convention.

### A pre-serialized raw body

The raw format accepts exactly one physical column, so that column can hold a complete body
prepared by SQL or an upstream function.
Writable metadata does not count toward the one-column boundary because the connector projects it
out first.

{{< sql-snippet file="flink/CloudTasksExamples.sql" tag="raw" >}}

UTF-16BE encodes the body as four bytes:

```text
67 71 4E AC
```

For a `VARBINARY` physical column, raw forwards the supplied byte sequence unchanged and
`raw.charset` has no effect.
The string charset and numeric endianness options are upstream Flink behavior rather than
connector policy.

### Binary Avro

Avro derives its writer schema from the physical table schema and physical field order.
Declare the fields `NOT NULL` when the receiving schema must not contain nullable unions.

{{< sql-snippet file="flink/CloudTasksExamples.sql" tag="avro" >}}

Flink derives this writer schema from the three physical columns:

```json
{
  "type": "record",
  "name": "record",
  "namespace": "org.apache.flink.avro.generated",
  "fields": [
    {"name": "order_id", "type": "string"},
    {"name": "quantity", "type": "int"},
    {"name": "gift", "type": "boolean"}
  ]
}
```

The binary datum is `06 6F 2D 37 06 01` in hexadecimal, or `Bm8tNwYB` in base64.
Decoded with the derived schema, it contains `order_id = "o-7"`, `quantity = 3` and
`gift = true`.

The body is an Avro binary datum without an object-container header, embedded schema or magic
bytes.
The handler must use the same writer schema, and changing field order, nullability or types changes
the wire representation.
The Cloud Tasks SQL uber-jar does not bundle generic Flink formats; JSON, CSV and raw are available
in the Flink SQL distribution, while Avro requires the version-matched `flink-avro` format artifact
on the SQL Client and cluster classpaths.

## Local development

### Running against the emulator

Google publishes no Cloud Tasks emulator; the one the integration tests use is
[`aertje/cloud-tasks-emulator`](https://github.com/aertje/cloud-tasks-emulator) (MIT). Queues are
declared at startup, since neither the emulator nor the sink creates one on demand:

```sh
docker run --rm -p 8123:8123 --add-host=host.docker.internal:host-gateway \
    ghcr.io/aertje/cloud-tasks-emulator:2.0.1 \
    -host 0.0.0.0 -port 8123 \
    -initial-queue projects/my-project/locations/asia-northeast1/queues/webhooks
```

{{< java-snippet file="CloudTasksExamplesEmulator.java" tag="cloud-tasks-examples-emulator" >}}

Unlike the Pub/Sub emulator this one dispatches over **real HTTP**, so a server on your machine
sees exactly what the tasks carry — which is the whole reason it is worth running, and also why the
target URL has to be reachable from the container's network rather than yours. (The module's own
tests solve the same problem with testcontainers' `exposeHostPorts(...)`.)

Use real GCP to establish the service's task-name deduplication window, task-size boundaries,
scheduling and App Engine routing behavior, per the
[rule about emulators]({{< relref "docs/examples" >}}#an-emulator-is-a-convenience-not-an-authority).
The emulator's HTTP dispatch supports OIDC only, and its unimplemented `UpdateQueue` leaves
queue-level `uriOverride` routing untested here. Transient failure injection remains in the
connector's tests with fake clients.
