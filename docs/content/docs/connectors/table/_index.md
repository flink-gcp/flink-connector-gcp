---
title: Table API Connectors
bookCollapseSection: true
weight: 20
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

# Table API Connectors

Use these pages for DDL, SQL type mappings, metadata columns, and planner-specific restrictions.
Each Table connector maps onto the DataStream connector it is documented with rather than providing a
separate implementation; the `datastore` connector maps onto the Firestore connector's Datastore mode.
The corresponding [DataStream connector]({{< relref "docs/connectors/datastream" >}}) page
documents runtime behavior and builder-only features.
The [connector overview]({{< relref "docs/connectors" >}}) explains how to choose between the two
APIs.

## Capability map

Pushdown describes bounded scans; the lookup column separately describes point-read behavior.
Metadata stays with the direction that reads or writes it.
A catalog lists a service's tables and derives each schema, in place of a hand-written `CREATE TABLE`.
`Not applicable` means that the capability does not fit the service's role; it is not an
implementation-status claim.

| Connector pages | Primary role | Scan and pushdown | Sink changelog | Lookup | CDC composition | Metadata | Catalog |
|---|---|---|---|---|---|---|---|
| BigQuery: [Quickstart]({{< relref "docs/quickstart/bigquery" >}}), Table examples [source]({{< relref "docs/examples/bigquery" >}}#table-source), [sink]({{< relref "docs/examples/bigquery" >}}#table-sink), and [CDC]({{< relref "docs/examples/bigquery" >}}#change-data-capture), Table reference [source]({{< relref "docs/connectors/table/bigquery" >}}#source), [sink]({{< relref "docs/connectors/table/bigquery" >}}#sink), and [CDC]({{< relref "docs/connectors/table/bigquery" >}}#change-data-capture), DataStream reference [source]({{< relref "docs/connectors/datastream/bigquery" >}}#source) and [sink]({{< relref "docs/connectors/datastream/bigquery" >}}#sink) | Analytics warehouse | Bounded; projection and filter pushdown | Insert or keyed CDC upsert/delete; Experimental ([#706]({{< param BookRepo >}}/issues/706)); a table's append requests committed in order per subtask only with [`sink.ordering-mode = per-table`]({{< relref "docs/connectors/table/bigquery" >}}#commit-order-of-a-tables-rows) | Synchronous full cache only ([lookup]({{< relref "docs/connectors/table/bigquery" >}}#lookup)); any scalar column but `FLOAT` or `DOUBLE` | Consumes an upsert/delete changelog | Sink-writable CDC sequence inputs; no readable metadata | Read-only; datasets as databases and tables resolved from their BigQuery schemas ([catalog]({{< relref "docs/connectors/table/bigquery" >}}#catalog)) |
| Cloud Pub/Sub: [Quickstart]({{< relref "docs/quickstart/pubsub" >}}), [Examples]({{< relref "docs/examples/pubsub" >}}), [DataStream]({{< relref "docs/connectors/datastream/pubsub" >}}) ([source]({{< relref "docs/connectors/datastream/pubsub" >}}#source), [sink]({{< relref "docs/connectors/datastream/pubsub" >}}#sink)), [Table]({{< relref "docs/connectors/table/pubsub" >}}) ([source]({{< relref "docs/connectors/table/pubsub" >}}#source), [sink]({{< relref "docs/connectors/table/pubsub" >}}#sink)) | Messaging | Unbounded | Insert | Not applicable | Carries a format-provided source changelog | Readable and writable message metadata | Not applicable; the connector reads no topic schema, and a topic without one has no columns to derive |
| Cloud Tasks: [Quickstart]({{< relref "docs/quickstart/cloudtasks" >}}), [Examples]({{< relref "docs/examples/cloudtasks" >}}), [DataStream]({{< relref "docs/connectors/datastream/cloudtasks" >}}), [Table]({{< relref "docs/connectors/table/cloudtasks" >}}) | Task delivery | Not applicable; sink only | Insert; opt-in checkpointed creation within its recovery window | Not applicable | Not applicable | Writable task and request metadata | Not applicable; sink only, and a queue carries no schema |
| Bigtable: [Quickstart]({{< relref "docs/quickstart/bigtable" >}}), [Examples]({{< relref "docs/examples/bigtable" >}}), DataStream [source]({{< relref "docs/connectors/datastream/bigtable" >}}#source), [sink]({{< relref "docs/connectors/datastream/bigtable" >}}#sink), and [Change Streams]({{< relref "docs/connectors/datastream/bigtable" >}}#change-streams-source), Table [source]({{< relref "docs/connectors/table/bigtable" >}}#source), [sink]({{< relref "docs/connectors/table/bigtable" >}}#sink), [lookup]({{< relref "docs/connectors/table/bigtable" >}}#lookup-joins), and [Change Streams]({{< relref "docs/connectors/table/bigtable" >}}#change-streams) | Wide-column store | Bounded; projection and row-key filter pushdown | Upsert and atomic keep-latest; insert-only compatibility mode; atomic insert-if-absent and DDL-defined conditional commands with INSERT-only input; one row's order kept per subtask only with [`sink.ordering-mode = per-key`]({{< relref "docs/connectors/table/bigtable" >}}#two-rows-for-one-key-in-one-batch-have-no-defined-winner) | Sync or async with partial cache; synchronous full cache; projected families | Envelope for transformation, keyed upsert/delete directly to an upsert sink, or insert-only Debezium records | Readable CDC and writable cell-timestamp metadata | Read-only; an instance as one database and its tables resolved as a row key and one map per column family ([catalog]({{< relref "docs/connectors/table/bigtable" >}}#catalog)) |
| Spanner: [Quickstart]({{< relref "docs/quickstart/spanner" >}}), [Examples]({{< relref "docs/examples/spanner" >}}), [DataStream]({{< relref "docs/connectors/datastream/spanner" >}}), [Table]({{< relref "docs/connectors/table/spanner" >}}) | Relational database | Bounded; projection and primary-key filter pushdown | Insert or upsert, and [`DELETE`, `UPDATE` and `TRUNCATE TABLE`]({{< relref "docs/connectors/table/spanner" >}}#delete-update-and-truncate-table) statements in batch mode; one key's order kept per subtask only with [`sink.ordering-mode = per-key`]({{< relref "docs/connectors/table/spanner" >}}#delivery-guarantee) | Sync or async; primary-key filter pushdown; partial or full cache | Full retract or keyed upsert/delete source to keyed sink, or insert-only Debezium envelopes | Readable CDC transaction metadata | Read-only; an instance's databases as databases and base tables resolved from `INFORMATION_SCHEMA` in both dialects ([catalog]({{< relref "docs/connectors/table/spanner" >}}#catalog)) |
| Firestore: [Quickstart]({{< relref "docs/quickstart/firestore" >}}), [Examples]({{< relref "docs/examples/firestore" >}}), [DataStream]({{< relref "docs/connectors/datastream/firestore" >}}), [Table]({{< relref "docs/connectors/table/firestore" >}}) | Document database | Bounded snapshot of one collection or a collection group; projection pushdown; comparisons, `IN` and `IS NOT NULL` pushed into a one-collection scan; `LIMIT` pushed, read as one query | Insert as new documents, or keyed upsert/delete (`merge` by default, `replace`) or upsert (`update`); one document's order kept per subtask only with [`sink.ordering-mode = per-key`]({{< relref "docs/connectors/table/firestore" >}}#changelog-and-ordering) | Document id, sync or async, with `NONE` or `PARTIAL` cache; any scalar field but `DOUBLE`, or the document path, with the synchronous full cache | Consumes a keyed upsert/delete changelog, without deletes under `update` | Readable document path and create, update and read times | None; a collection carries no schema to derive columns from |
| Firestore in Datastore mode: [DataStream]({{< relref "docs/connectors/datastream/firestore" >}}#datastore-mode), [Table]({{< relref "docs/connectors/table/datastore" >}}) | Document database | Bounded snapshot of one kind in key ranges; column projection client-side; a key equality or `IN` pushed always, other filters only with `scan.filter-push-down.enabled`; `LIMIT` pushed, read as one query | Insert as new entities, or keyed upsert/delete (`merge` by default, `replace`) or upsert (`update`); one key's order kept per subtask | Key name or id, sync or async, with `NONE` or `PARTIAL` cache; any scalar column but `DOUBLE`, unindexed ones included, or the key name or id metadata, with the synchronous full cache | Consumes a keyed upsert/delete changelog, without deletes under `update` | Readable key name or id, version, and create, update and read times | None; a kind carries no schema to derive columns from |

The Bigtable and Spanner keyed source-to-sink paths describe compatible changelog shapes, not a
stronger replication guarantee.
For example, a Spanner Change Streams table in `upsert` mode can feed a separate primary-key
Spanner sink table, but that sink remains at-least-once and keeps the application order of
successive writes to one key only with `sink.ordering-mode = per-key`.
