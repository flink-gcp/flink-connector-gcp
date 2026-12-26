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

# ADR-0223: Bigtable sources read a continuous materialized view in place of a table

- Status: Accepted
- Date: 2026-12-19; revised by [#2549](https://github.com/flink-gcp/flink-connector-gcp/issues/2549) (2026-12-26: no read through GoogleSQL while structured row keys are in Preview)
- Issues: [#1998](https://github.com/flink-gcp/flink-connector-gcp/issues/1998), [#2549](https://github.com/flink-gcp/flink-connector-gcp/issues/2549), [#2551](https://github.com/flink-gcp/flink-connector-gcp/issues/2551)
- Modules: base (`lineage.internal`), bigtable (`connector.bigtable`, `.source`, `.table`, `.table.source`)
- Current behavior: `docs/content/docs/connectors/datastream/bigtable.md` § Materialized views, and `docs/content/docs/connectors/table/bigtable.md` § Materialized views

## Context

A Bigtable **continuous materialized view** is defined by a GoogleSQL query over one table of its instance, and Bigtable keeps its rows up to date as that table changes.
A view belongs to its instance, not to a table, and it is read-only.
The data API reads one through the requests a table read uses: `ReadRowsRequest` and `SampleRowKeysRequest` carry `materialized_view_name` beside `table_name` and `authorized_view_name`, and no mutation or Change Streams request carries it.
In google-cloud-bigtable 2.91.0, `MaterializedViewId` is a `TargetId` that names only the view, and the client sends it on `ReadRows`, `ReadRow` and `SampleRowKeys`.
The admin API's `MaterializedView` resource holds the query, an etag and deletion protection, and nothing about the columns or their types.

A view's rows have a physical layout that its query decides.
Google documents that a view writes its columns to one family, `default`, with each column's alias as the qualifier, and that a query defining a `_key` column of type `BYTES` sets the row key; without one, Bigtable composes a structured row key from the grouping or ordering columns, which `ReadRows` returns as bytes because it ignores a row key schema.
A cell holds its value in GoogleSQL's encoding, and Google documents a `TIMESTAMP` as microseconds since the epoch, where the connector's `TIMESTAMP` codec reads milliseconds.

Before this record every read named a table, and the issue asked how a view would be addressed, what its layout would be decoded into, and how the catalog would present one.

## Decision

**A view replaces the table rather than sitting beside it.**
`BigtableSourceBuilder.materializedView(project, instance, id)` and the Table option `materialized-view-id`, read with `project` and `instance`, select a view; either one excludes the table and an authorized view (`table(...)` and `authorizedViewId(...)`, or `table` and `authorized-view-id`), and the table stays required when no view is set.
One internal type, `BigtableReadTarget`, holds a table, a table and one of its authorized views, or a view, and every bounded read builds its client target from it.
The writes and the Change Streams source keep addressing a `TableDestination`, which a view never reaches.

- **The id is a resource-path component**, checked with `ResourceNames.checkComponent` at the setter and again in the table layer under its key ([ADR-0127](0127-a-configured-name-is-checked-for-what-this-project-will-do-with-it.md)): the client composes `.../materializedViews/{id}` from it.
- **Every bounded read addresses the view**: the enumerator's row-key sample, each split's `ReadRows`, the lookup's point reads, and the `FULL` cache's load.
  `roles/bigtable.reader` granted on the view carries the two data permissions they need.
- **What cannot read a view is refused where the job is assembled.**
  A Table sink is refused with the option, because a view is read-only; `scan.mode` = `change-stream` is refused with it, because neither Change Streams request can name a view, and the Change Streams builder has no setter.
  A catalog table carries `table`, so an `OPTIONS('materialized-view-id' = ...)` hint on one is refused beside it, as a DDL declaring both is.
- **A Table column holds only a type whose codec reads the view's cells as stored.**
  On a view table the row key is a character or binary string, and a qualifier or a `MAP` family's value is `BOOLEAN`, `BIGINT`, `DOUBLE`, a character string or a binary string, which read GoogleSQL's `BOOL`, `INT64`, `FLOAT64`, `STRING` and `BYTES` cells in the layout the connector already uses for them.
  Any other type is refused, naming the column, when a statement reading the table is planned: a `TIMESTAMP` column would read microseconds as milliseconds and land a thousand times too late, and Google's encoding table for view cells lists no four-byte value for `INT` or `FLOAT` to read; a view cannot output `DATE`, `DATETIME`, `ARRAY` or `STRUCT` at all.
  A view's `TIMESTAMP` reads as `BIGINT` microseconds, which loses nothing.
- **A view's cells are read as their values.**
  The [null convention](0086-the-bigtable-table-layer-maps-onto-the-builders-over-an-hbase-compatible-ddl.md), under which an empty cell or one holding `null-string-literal` is a SQL `NULL`, belongs to cells the connector writes, and a view's query writes its own.
  On a view table only a qualifier with no cell reads as `NULL`; an empty string is an empty string, and a string equal to the literal is that string.
- **A view's row marker is skipped.**
  Every row of a view carries one cell of family `default` whose qualifier and value are both empty, beside its columns.
  A column's alias cannot be empty, so the marker is never a column's value; read, it would be a `MAP` family's `""` entry, or a failed decode where the map's value type is fixed-width.
  The Table source leaves that one cell out on a view table only, because a table's empty qualifier is data; a DataStream deserializer receives the row as stored, marker included.
- **The row key is returned as stored.**
  A `_key` the query defines reads as its bytes or as a string; a structured key reads as its bytes.
- **Lineage reports the view as its own dataset**: kind `bigtable-materialized-view`, namespace `bigtable://{project}/{instance}`, name `materializedViews/{view}`, and an identity of project, instance and `materializedView` ([ADR-0160](0160-lineage-reports-configured-resources-through-a-shared-listener-contract.md)).
  A view's cells are its query's output, not the source table's cells, which is why an [authorized view](0217-bigtable-reads-and-writes-address-an-authorized-view-configured-beside-the-table.md) keeps the table's dataset and a materialized view does not.
  The name's prefix keeps a view apart from a table of the same id in the same instance.
  On the Table API Flink names the dataset after the catalog identifier, as it does for a table, and the namespace and facet carry the view.
- **The catalog still lists tables only** ([ADR-0178](0178-the-bigtable-catalog-maps-an-instances-tables-and-column-families-to-flink-tables.md)): the view resource carries no column types, so a view table is declared by hand.

## Evidence

- SDK, google-cloud-bigtable 2.91.0, from its bytecode: `Query.toProto` and `SampleRowKeysRequest` set `materialized_view_name` and leave the other two names empty for a `MaterializedViewId`. The four mutation request models that carry a target, `RowMutation`, `BulkMutation`, `ConditionalRowMutation` and `ReadModifyWriteRow`, are created from any `TargetId`, a `MaterializedViewId` included, but none of their requests has a field to carry one, which leaves the connector's own types to keep a view off the write path.
- Emulator, `google-cloud-cli:594.0.1-emulators`, measured 2026-12-19 with a throwaway probe: `CreateMaterializedView` and `ListMaterializedViews` ended the emulator process with a nil-pointer panic, leaving the client waiting, and a read, point read or sample naming a view answered `NOT_FOUND: table "" not found`, because the emulator reads only `table_name`.
  The emulator's instance admin server leaves the materialized-view methods to a nil interface; the fix is proposed upstream as [googleapis/google-cloud-go#21202](https://github.com/googleapis/google-cloud-go/pull/21202) for [googleapis/google-cloud-go#21201](https://github.com/googleapis/google-cloud-go/issues/21201), tracked by [#2551](https://github.com/flink-gcp/flink-connector-gcp/issues/2551).
  The connector's view targets are therefore proven against a recording gRPC service on the emulator-endpoint path (`MaterializedViewWireTest`, `MaterializedViewLookupWireTest`), which assert the three resource names on every request kind, with table controls.
- Service, measured 2026-12-19 by `BigtableTableSourceRealGcpITCase` against views it creates in its ephemeral instance:
  - a view grouping by a `_key` built with `SPLIT` stored the row key as that column's bytes, every cell in family `default` under the column's alias with cell timestamp 0, and the values as Google documents them: `INT64` 2 as `0000000000000002`, `FLOAT64` 6.0 as `4018000000000000`, `BOOL` as `00` or `01`, `STRING` as UTF-8, and a `TIMESTAMP` of 3,000 ms as `00000000002dc6c0`, 3,000,000 microseconds;
  - every row also carried one cell `default:` with an empty value; a `MAP<STRING, BYTES>` family read listed it as a `""` key until the Table source skipped it, and a `MAP<STRING, BIGINT>` family would fail to decode it;
  - the SQL scan, a lookup join with no cache and one with the `FULL` cache read the view's rows, a label `'null'` reading as the string `null`;
  - a view ordered by two columns without a `_key` stored a structured key, which the scan returned as those bytes in the service's order, and a whole source family selected into the view kept its own family name, with the source's bytes and cell timestamp 0;
  - `SampleRowKeys` on the two-row view answered only the empty end-of-view key, so the scan planned it as one split;
  - the create operation completed in about three minutes, and the view was readable as soon as it did; Google documents `FAILED_PRECONDITION` for a read during the initial population, which these runs did not see.
- IAM, from `gcloud iam roles describe` on 2026-12-19: `roles/bigtable.reader` carries `bigtable.materializedViews.readRows` and `bigtable.materializedViews.sampleRowKeys`.
- GoogleSQL, checked 2026-12-26 for [#2549](https://github.com/flink-gcp/flink-connector-gcp/issues/2549) from Google's documentation and google-cloud-bigtable 2.92.0's class signatures, with nothing run against the service; the emulator's answer is from `bigtable/bttest/inmem.go` on google-cloud-go's default branch that day: [row key schemas](https://docs.cloud.google.com/bigtable/docs/manage-row-key-schemas) and [queries on structured row keys](https://docs.cloud.google.com/bigtable/docs/structured-row-key-queries) carry the Preview notice, and the key columns are read only through SQL; the [index queries](https://docs.cloud.google.com/bigtable/docs/asynchronous-secondary-index-queries) show lookups by an index's columns; the [query syntax](https://docs.cloud.google.com/bigtable/docs/reference/sql/query-syntax) defines row order only under `ORDER BY`, which takes `_key` alone; and the [views page](https://docs.cloud.google.com/bigtable/docs/continuous-materialized-views) warns that aggregates read during the initial population might reflect only some of the data.

## Alternatives declined

- **A view id beside the table, as for an authorized view.**
  A materialized view is not a view of the configured table: it belongs to the instance and its query may read a different table, so a required `table` would name something the reads never touch.
- **Decoding structured row keys.**
  Google recommends the structured key for a view queried with SQL and a `_key` column for one read with `ReadRows`, which ignores a row key schema; row key schemas are in Preview.
  The bytes the service stores are what the scan already returns, so decoding can be added later without changing what an existing job reads.
- **Reading a view's `TIMESTAMP` into a Flink `TIMESTAMP` through a microsecond codec.**
  One Flink type would then decode two ways depending on an option, and the `BIGINT` read already returns the full value; the owner chose the refusal.
- **Applying the null convention to views.**
  A view's string equal to `null-string-literal` would read as `NULL`, and its empty string as `NULL` too, though the query stored neither as a null.
  How a view stores a `NULL` result is neither documented nor measured; under plain decoding an empty fixed-width cell fails the read naming the cell, which is loud.
- **Retrying a view still in its initial population.**
  The measured create operation returned only after the population, and a `FAILED_PRECONDITION` fails the job loudly, so the connector adds no wait of its own.
- **Listing views in the catalog.**
  `ListMaterializedViews` returns names and queries only, so the catalog could not give a view table any column but the row key.
- **Reading through GoogleSQL's `PrepareQuery` and `ExecuteQuery`** ([#2549](https://github.com/flink-gcp/flink-connector-gcp/issues/2549)).
  The connector adds no GoogleSQL source, lookup or catalog metadata path while structured row keys are in Preview; their general availability reopens the question.
  Typed structured-key columns are the main gain over `ReadRows`.
  An aggregating view can define a `_key` instead and choose the key bytes a job reads and decodes today.
  An [asynchronous secondary index](https://docs.cloud.google.com/bigtable/docs/asynchronous-secondary-index), a view ordered by the indexed columns, has no such way out: Google documents that its key columns can be read only through SQL, so until the question reopens a job gets that key as the undecoded bytes `ReadRows` returns.
  A typed `TIMESTAMP` adds little to the `BIGINT` microseconds a view table already reads, and the `allow_incomplete_view` hint can return aggregates over only part of the data, which a bounded read should not take for a result.
  The cost is a second read path:
  - **Splits and recovery**: no documented request partitions a query, and Google leaves the order of its rows undefined without `ORDER BY _key`.
    The Java client's public `executeQuery` returns a `ResultSet` that exposes no resume token, so a source of arbitrary queries would run as one split and read it again from the start after a failure.
    A query the connector composes over a `_key` range with `ORDER BY _key` might split and resume as the [scan](0080-the-bigtable-scan-source-splits-by-sampled-row-key-range.md) does; whether the service runs that predicate as a range scan is neither documented on the pages read nor measured, and Google documents that a view answers `_key` only if its defining query selected `_key`, so this could not cover every view.
  - **Catalog**: `PrepareQuery` describes a query's result columns by name and type, while a table read through `ReadRows` also needs each column's family and qualifier.
  - **Lookup**: a point read by `_key` is what `ReadRow` already does; a lookup by structured-key columns would be new, and Google documents fast lookups by an asynchronous secondary index's columns through SQL. It is the strongest use case for this path, and it rests on the Preview key columns.
  - **Tests**: the emulator answers `UNIMPLEMENTED` for both requests, so only billed gated tests could prove the path end to end.

## Consequences

- A principal granted `roles/bigtable.reader` on a view alone can scan it and look rows up in it.
- A Table column for a view's `TIMESTAMP` is declared `BIGINT` and holds microseconds; a query can convert it with `TO_TIMESTAMP_LTZ(us / 1000, 3)`.
- The emulator cannot test a view until the upstream fix lands, so the read targets rest on the recording service and the decoding on the gated test.
- [ADR-0160](0160-lineage-reports-configured-resources-through-a-shared-listener-contract.md), [ADR-0178](0178-the-bigtable-catalog-maps-an-instances-tables-and-column-families-to-flink-tables.md) and [ADR-0217](0217-bigtable-reads-and-writes-address-an-authorized-view-configured-beside-the-table.md) carry the parts of this decision that refine them.
