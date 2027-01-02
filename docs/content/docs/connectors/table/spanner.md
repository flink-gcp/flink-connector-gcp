---
title: Flink Spanner Connector for the Table API and SQL
linkTitle: Spanner
description: "Read and write Google Cloud Spanner tables from Flink SQL: snapshot scans, change streams, lookup joins, and a catalog."
type: docs
weight: 50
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

# Spanner SQL connector

The `spanner` connector reads bounded Table API and SQL scans, emits Change Streams changelogs that are unbounded unless bounded at a timestamp, serves primary-key lookup joins, and writes rows through `flink-connector-gcp-spanner`.
It maps onto the [DataStream source and sink]({{< relref "docs/connectors/datastream/spanner" >}}), so partitioning, snapshot, batching, retry, delivery, metrics, and failure behavior remain the same, except for statements that run as [partitioned DML](#how-partitioned-dml-deletes-the-rows).
A read-only [catalog](#catalog) resolves tables from each database's `INFORMATION_SCHEMA`, so a statement can use them without a `CREATE TABLE`.

{{< sql-snippet file="flink/SpannerTableReference.sql" tag="overview" >}}

Use `flink-sql-connector-gcp-spanner`, the relocated SQL uber-jar, for SQL deployments.
Place `flink-sql-connector-gcp-spanner-<version>.jar` in Flink's `lib/` before starting the cluster,
or load it for one SQL Client session:

{{< sql-snippet file="flink/SpannerTableReference.sql" tag="add-jar" >}}

The artifact bundles the connector and its runtime dependencies while leaving Flink APIs provided
by the cluster. Its bundled dependency implementations are relocated so it can coexist with other connector jars and
with application dependencies. DataStream applications should depend on
`flink-connector-gcp-spanner` instead of the SQL uber-jar.

The shared lineage values `PhysicalResourceFacet` and `ResourceIdentifier` also retain their original package names so one listener can consume them across SQL connector jars.
See [Lineage]({{< relref "docs/connectors/lineage" >}}) for the class loader configuration and connector adoption status.

## Lineage

A bounded scan and a Table sink report their configured physical table in the `gcp` facet of one logical SQL dataset.
A statement that runs as [partitioned DML](#how-partitioned-dml-deletes-the-rows) has no job and reports no lineage.
The SQL catalog identifier remains Flink-owned.
Index/filter pushdown and deferred scan resolution retain the same table identity without running the resolver during extraction.
A Table CDC source reports its configured table and the configured Change Stream as provenance in that facet; it does not enumerate every table the stream watches.
Lookup joins are outside this extraction path.

Physical tables use namespace `spanner://{project}:{instance}` and name `{database}.{schema}.{table}`, omitting an absent schema segment.
The existing dialect rules determine schema/table spelling, including PostgreSQL's `public` default for an unqualified native table name.
A legacy native `schema.table` value already carries its qualification and does not receive another default schema prefix.
The facet retains the original configured schema/table syntax, including quotes and case; an omitted `named-schema` option leaves `schema` absent from the identity map even when the canonical name uses a default schema.
Extraction changes neither record routing nor source boundedness.

Flink 2.x retains the physical facet during planner extraction.
Flink 1.20 supports direct inspection of the runtime Source/Sink metadata, without automatic FLIP-314 listener delivery.
A custom listener must consume the `gcp` facet explicitly; an unmodified OpenLineage listener is not assumed to understand it.

## Credentials

`service-account-key-file` selects one service-account JSON key for the sink, bounded scan, Change Streams scan, and synchronous or asynchronous lookup paths.
When it and `emulator-endpoint` are absent, every path uses Application Default Credentials.
The option stores only the path in the job graph and reads the file in each runtime process that creates a Spanner client.
Sink and lookup jobs need the path on applicable TaskManagers, a [`DELETE`, `UPDATE` or `TRUNCATE TABLE`](#delete-update-and-truncate-table) also needs it in the process that submits the statement, and bounded and Change Streams scans need it on the JobManager and applicable TaskManagers.
Mount the same configured path in all of those containers, including after a restart or restore.
The option is mutually exclusive with `emulator-endpoint`; prefer an attached service account or Workload Identity when available.
`endpoint` sends every path to a regional or Private Service Connect endpoint over TLS with the same credentials, and a catalog's own `endpoint` does the same for its metadata requests and is carried into the tables it resolves; it is mutually exclusive with `emulator-endpoint`, and the statement is refused before either value is parsed ([Regional and private endpoints]({{< relref "docs/connectors/datastream/spanner" >}}#regional-and-private-endpoints)).
See the [DataStream credential deployment contract]({{< relref "docs/connectors/datastream/spanner" >}}#credentials) for the exact process boundaries and failure behavior.

## Schema and type mapping

### Named schemas

Set `named-schema` when the destination or source table belongs to a named Spanner schema.
The connector qualifies that schema with `table` for mutations, bounded scans, and synchronous and asynchronous lookups.
When `scan.index` is set, the same schema also qualifies the index because Spanner requires a table and its index to share a schema.
Leaving `named-schema` unset retains the empty GoogleSQL schema or PostgreSQL `public`.

The `named-schema`, `table`, and `scan.index` values each name one identifier component when `named-schema` is set.
Do not put a dot-qualified name in any of these options.
GoogleSQL accepts an unquoted identifier or a backtick-quoted identifier, and PostgreSQL accepts an unquoted identifier or a double-quoted identifier.
PostgreSQL folds unquoted values to lower case and preserves quoted values, including their case.
GoogleSQL compares schema-object names case-insensitively.
Quoted values use one canonical spelling: PostgreSQL doubles an embedded double quote, while GoogleSQL escapes an embedded backtick or backslash with a backslash.
Numeric, octal, and Unicode escape spellings are not accepted in these options.
The connector rejects blank values, multipart values, mismatched quotes, and non-canonical quote escapes before opening a client.
It does not duplicate Spanner's identifier character, length, or keyword rules.
The connector removes SQL quoting after decoding each component because Spanner's native data APIs accept catalog names, not SQL identifier tokens.
The bounded scan resolves those decoded names through `INFORMATION_SCHEMA`, while sink mutations and lookup reads leave final name validation to the Spanner API.
Quote a reserved word when it is used as the schema, the first component of the qualified name.

{{< sql-snippet file="flink/SpannerTableReference.sql" tag="named-schema" >}}

### Type mapping

Spanner's [GoogleSQL data types](https://cloud.google.com/spanner/docs/reference/standard-sql/data-types) and [PostgreSQL data types](https://cloud.google.com/spanner/docs/reference/postgresql/data-types) define the native column and key constraints that this mapping enforces.
A [catalog](#catalog) table is derived from the live schema instead of declared; the last column gives the Flink type each Spanner column resolves to.
JSON (`jsonb`), PROTO and ENUM columns resolve as their marked `STRING`, `BYTES` and `BIGINT` carriers, as the [type markers](#lookup-behavior) describe.

| Flink SQL type | Spanner type | Read back through the catalog as |
|---|---|---|
| `BOOLEAN` | `BOOL` | `BOOLEAN` |
| `BIGINT` | `INT64` | `BIGINT` |
| `FLOAT` / `DOUBLE` | `FLOAT32` / `FLOAT64` | `FLOAT` / `DOUBLE` |
| `DECIMAL(38, 9)` | GoogleSQL `NUMERIC` | `DECIMAL(38, 9)` |
| `DECIMAL(p, s)` | PostgreSQL `numeric` | `DECIMAL(38, 9)` |
| `CHAR` / `VARCHAR` / `STRING` | `STRING` | `STRING`, whatever the declared length |
| marked `CHAR` / `VARCHAR` / `STRING` | `UUID` | `STRING`, marked |
| `BINARY` / `VARBINARY` / `BYTES` | `BYTES` | `BYTES` |
| `DATE` | `DATE` | `DATE` |
| `TIMESTAMP_LTZ(0..9)` | `TIMESTAMP` | `TIMESTAMP_LTZ(9)` |
| `ARRAY<T>` | `ARRAY<T>` | `ARRAY<T>`, with nullable elements |

The mapping applies to one-dimensional array elements, and nullable Flink values become null Spanner values.
Nested arrays are rejected because neither Spanner dialect permits an array whose element is another array.
`ROW` is rejected because Spanner `STRUCT` cannot be stored in a table column.
Plain `TIMESTAMP` is rejected because it has no time-zone semantics; use `TIMESTAMP_LTZ` for an instant.
GoogleSQL accepts only `DECIMAL(38, 9)`, which exactly matches its fixed `NUMERIC` precision and scale.
PostgreSQL accepts every Flink-supported `DECIMAL(p, s)`, but the physical `numeric` column is wider than Flink's maximum precision of 38 and has no DDL-level precision or scale modifier.
On reads, a PostgreSQL numeric value must fit the declared Flink precision without reducing non-zero fractional digits; trailing fractional zeros may be removed without changing the value.
Precision overflow, scale loss, and PostgreSQL numeric `NaN` fail conversion instead of rounding or turning a non-null value into null.
The error names the physical column and declared Flink shape without including the stored value.
On reads, a Spanner `TIMESTAMP` value is truncated to the declared `TIMESTAMP_LTZ` precision: a `TIMESTAMP_LTZ(3)` column reads a stored `01:02:03.123456789` as `01:02:03.123`.
The truncation applies to bounded scans, lookups, the `FULL` lookup cache, and change-stream column values, and to array elements in each.
Unlike a decimal's scale loss it does not fail, because declaring a coarser precision than Spanner's nanoseconds is how a column asks for one.
Two stored values that differ only beyond the declared precision read as equal, so a declared primary key over such a column can repeat.
`FLOAT` cannot be a primary-key column in either dialect, and no PostgreSQL decimal can be a primary-key column because PostgreSQL `numeric` is not a key type.

## Catalog

A `spanner` catalog resolves tables from the schema each Spanner database already holds, so a statement reads or writes a table without a `CREATE TABLE`.
One catalog covers one instance: its databases are the catalog's databases, in either dialect, and their base tables are the catalog's tables.
The catalog is read-only, like the BigQuery catalog and the JDBC connector's.

{{< sql-snippet file="flink/SpannerTableReference.sql" tag="catalog" >}}

After `USE CATALOG sp`, `orders` names the `orders` table in the default schema of `orders-db`, and `` `sales.orders` `` names the `orders` table in its `sales` schema.
`SHOW DATABASES`, `SHOW TABLES` and `DESCRIBE` list and describe what Spanner holds.

### Table names

A Spanner table has three levels of address below its instance, a database, a schema and the table, while a Flink catalog has two, so a named schema travels inside the table name.
A table in the default schema, the empty GoogleSQL schema or PostgreSQL `public`, is listed by its name alone, and a table in a named schema as `schema.table`.
Each part uses the [canonical quoting](#named-schemas) the `named-schema` and `table` options accept.
A GoogleSQL part outside the plain identifier grammar is backtick-quoted.
A PostgreSQL part is double-quoted when it has an upper-case letter or a character outside the plain grammar, since an unquoted PostgreSQL part folds to lower case.
In Flink SQL the whole name is one identifier, so it is written in Flink backticks: `` `sales.orders` ``, or `` `"Sales"."Orders"` `` for a PostgreSQL table whose schema and table were created with quoted mixed-case names.

Every name `SHOW TABLES` prints resolves to the table it came from.
A GoogleSQL name is compared case-insensitively, as Spanner compares it, and a PostgreSQL name exactly after its quoting is decoded.

### What a catalog table carries

A table the catalog resolves behaves as the equivalent hand-written `CREATE TABLE` would, for scans, lookup joins and `INSERT INTO` alike.

- **Options**: `connector`, `project`, `instance`, `database` and `dialect`, the table's name, and the catalog's `service-account-key-file`, `endpoint` and `emulator-endpoint` when those are set.
  A default-schema table carries `table` alone, holding the native name; a named-schema table carries `named-schema` and `table` in canonical quoting.
  The markers its columns need are set from the column metadata: the type markers `json-field-paths`, `uuid-field-paths`, `proto-type-names` and `enum-type-names`, and `generated-columns`, which is a marker but not a type marker.
  Every other option is per statement, through an `OPTIONS` hint, which resolves an index in the table's own schema: ``SELECT * FROM `sales.orders` /*+ OPTIONS('scan.index' = 'orders_by_total') */``.
- **Schema**: each column resolves as the last column of the [type mapping](#type-mapping) gives, and a column Spanner declares `NOT NULL` resolves as `NOT NULL`.
  Spanner names a PROTO or ENUM column's type as `PROTO<pkg.Message>` or `ENUM<pkg.Enum>`; the emulator names only the fully qualified type, so there the catalog reads the database's proto bundle to tell a message from an enum.
  A PostgreSQL `numeric` resolves as `DECIMAL(38, 9)`, so a stored value with more fractional or integer digits than that fails the read, naming the column, rather than rounding.
- **Primary key**: the Spanner primary key becomes a `PRIMARY KEY ... NOT ENFORCED` in key order, over `NOT NULL` columns, so the table serves lookup joins and keyed upserts and deletes without a declaration.
  A GoogleSQL key column that Spanner allows to hold `NULL` is declared `NOT NULL` all the same, because the planner requires it of a key; a row whose key is `NULL` breaks that declaration.
  A key whose type the connector cannot key on, such as `FLOAT32`, PostgreSQL `numeric` or an ENUM, resolves, and a statement over the table is refused when it is planned, as for a hand-written table with that key.
- **Stored generated columns** resolve as ordinary columns listed in `generated-columns`: reads return them, and the sink leaves them out of every mutation, since Spanner refuses a value for a generated column.
  A generated column that is not stored is left out, because Spanner's read API, which scans and lookups go through, refuses to return one; the [DataStream source]({{< relref "docs/connectors/datastream/spanner" >}}) reading through a SQL query can select it.
  A generated column outside the key is nullable in the Flink schema, so an `INSERT INTO` that names the other columns need not supply it.
  A generated key column is `NOT NULL` like any key column, so an `INSERT INTO` must supply it, and the value supplied must be the one Spanner computes, as the [sink](#mutation-behavior) explains.
- **Hidden columns**, such as the `TOKENLIST` columns a search index reads, are left out, as Spanner's own `SELECT *` leaves them out; a hidden key column would be kept, since the key names it.

A column whose Spanner type the mapping has no row for, such as `INTERVAL`, fails the lookup, naming the table, the column and its Spanner type; the table never resolves with the column missing.

### Change streams

Change streams are not listed.
An `OPTIONS` hint turns a catalog table into its change-stream source instead: ``SELECT * FROM `sales.orders` /*+ OPTIONS('scan.mode' = 'change-stream', 'scan.change-stream.name' = 'order_changes', 'scan.change-stream.changelog-mode' = 'upsert') */``.
Spanner change streams do not watch a generated column outside the primary key, so a table with one refuses the hint when the statement is planned.
Such a table's change stream is read through a hand-written table that leaves those columns out, as [Change Streams scan behavior](#change-streams-scan-behavior) describes.
On Flink 2.3 the hint's key-only deletes can meet two Flink bugs ([FLINK-40477](https://issues.apache.org/jira/browse/FLINK-40477), [FLINK-40528](https://issues.apache.org/jira/browse/FLINK-40528)) when a non-key column is `NOT NULL`, which a catalog table keeps from Spanner; [Change Streams scan behavior](#change-streams-scan-behavior) describes them and the hand-written table that avoids them.

[`debezium` mode](#debezium-envelopes) requires a hand-written `CREATE TABLE` statement with `before` and `after` rows and no `PRIMARY KEY`.
An `OPTIONS` hint keeps the catalog table's Spanner primary key and physical columns, so the planner rejects it for this mode.

### What the catalog leaves out

Views are not listed: the table source reads through Spanner's read API, which takes a table.
`CREATE`, `DROP` and `ALTER` of tables and databases through the catalog are refused; Spanner's own DDL creates them.
Table statistics are unknown to the planner.

`CREATE CATALOG` and `USE CATALOG` make no request and need no credentials.
`SHOW DATABASES` and a database's dialect come from the database admin API, which needs the `spanner.databases.list` and `spanner.databases.get` permissions respectively.
Where a column's type names a proto type without saying whether it is a message or an enum, as on the emulator, the catalog also reads the database's proto bundle, which needs `spanner.databases.getDdl`.
Tables and columns come from `INFORMATION_SCHEMA`, read with the catalog's credentials.
The catalog asks a database's dialect once, and asks again only after finding the database dropped; the planner looks a table's columns up each time a statement names it, and possibly more than once per statement.

### Catalog options

| Option | Required | Type | Meaning |
|---|---|---|---|
| `project` | yes | String | The project that owns the instance; carried as each table's `project` |
| `instance` | yes | String | The instance whose databases are listed; carried as each table's `instance` |
| `default-database` | yes | String | The database a table name without a database resolves against, as a Spanner database id |
| `service-account-key-file` | no | String | A service-account JSON key-file path, read where the statement is planned and carried to every table; absent uses ADC. Rejected with `emulator-endpoint` |
| `endpoint` | no | String | A regional or Private Service Connect endpoint the catalog's metadata requests reach over TLS with its credentials, carried to every table; written as `host`, `host:port`, `https://host` or `https://host:port`. Rejected with `emulator-endpoint`. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/spanner" >}}#regional-and-private-endpoints) |
| `emulator-endpoint` | no | String | The emulator's endpoint as `host:port`, used for the catalog's metadata requests and carried to every table. Rejected with `endpoint` |

A tuning option in `CREATE CATALOG` is rejected as unknown: a catalog-level default would apply to statements that never mention it.
The keys are those of the table options they are carried as.
`project`, `instance` and `default-database` are checked as resource-path components, and `default-database` also against Spanner's database-id grammar, since a name outside it names no database.

## Source

### Scan behavior

The source is bounded and reads the table through Spanner `partitionRead` at one shared snapshot.
Top-level projection is pushed into the requested Spanner column list, so unused columns do not cross the network.
Nested projection is not advertised.
If the planner requests no physical column, the connector reads the first declared column as a carrier but emits zero-field rows in the requested shape.

The source translates `=`, `<`, `<=`, `>`, `>=`, and conjunctions over consecutive key columns into Spanner `KeySet` points and lexicographic ranges.
A complete primary-key equality is an exact point read, unless a key column is a coarser `TIMESTAMP_LTZ` as described below.
A leading equality prefix, optionally followed by a range on the next primary-key column, is exact and is removed from Flink's residual filter.
A comparison on a `TIMESTAMP_LTZ(p)` key column with `p` below 9 reads every stored value that [truncates](#type-mapping) into the compared range, so an equality with `01:02:03.123` on a `TIMESTAMP_LTZ(3)` key reads the stored values from `01:02:03.123` up to, but not including, `01:02:03.124`.
Such a comparison is never exact: it stays in Flink's residual filter, which evaluates it again on the truncated values.
An equality on such a column is a range read too, so it ends the key prefix, and later key columns no longer narrow the read.
For `DOUBLE` keys (`FLOAT64` / PostgreSQL `FLOAT8`), equality and ordered comparisons accept finite literals.
The literal must reach the connector as `DOUBLE`; a `DECIMAL` literal that Flink leaves unconverted remains residual.
The translator also handles infinite `DOUBLE` literals.
Both infinities are valid key values; a range includes or excludes them according to its comparison.
Flink leaves `CAST('Infinity' AS DOUBLE)` and `CAST('-Infinity' AS DOUBLE)` as expressions, so comparisons with these SQL string casts remain residual.
Both signed zeros are equal, including at open and closed range boundaries.
Comparisons with a `NaN` literal remain with Flink.
Spanner rejects `NaN` in `FLOAT64` / PostgreSQL `FLOAT8` key columns; the emulator accepts these keys, as recorded in the [emulator deviations]({{< relref "docs/connectors/datastream/spanner" >}}#emulator-deviations).
The PostgreSQL [type contract](https://cloud.google.com/spanner/docs/reference/postgresql/data-types) also states this restriction explicitly.
Predicates on later key columns, `OR`, `IN`, `<>`, computed expressions, casts that survive planning, field-to-field comparisons, and null literals remain with Flink.
A literal the connector cannot convert to its key column's Spanner type, such as a floating-point value compared with an `INT64` or `NUMERIC` column, a non-integral value compared with an `INT64` column, or text that is not a canonical UUID, also remains with Flink instead of failing the job during planning.

Set `scan.index` to read a bounded scan through a named [secondary index](https://cloud.google.com/spanner/docs/secondary-indexes).
The connector resolves the live index key order, sort direction, state, null filtering, and readable columns from the [GoogleSQL](https://cloud.google.com/spanner/docs/information-schema) or [PostgreSQL](https://cloud.google.com/spanner/docs/information-schema-pg) `INFORMATION_SCHEMA` at the batch transaction's exact snapshot.
It then uses matching predicates as a best-effort index-key prefilter and leaves every such predicate with Flink to preserve SQL semantics.
`EXPLAIN` lists parsed filter candidates under the source's `filter` as well as in the residual calculation.
Only candidates usable with the live index key order narrow the read.
Reporting these candidates keeps differently filtered scans distinct during Flink source reuse.
The selected index must be `READ_WRITE`, belong to the configured table and schema, cover every column the scan reads, and be safe for nullable key rows.
GoogleSQL `STORING` and PostgreSQL `INCLUDE` columns are readable through the index together with its key and the base-table primary key.
A null-filtered index is accepted only when the pushed filters prove every nullable index key is not null.
An unusable configured index fails the job during partition planning instead of falling back to the base table.
The connector resolves schema, table, and index metadata together at the scan snapshot.
A missing or invisible schema is reported separately from a missing or invisible table access path.

Partition count and size are service hints, not exact split controls.
The default timestamp bound is strong; set either a read timestamp or exact staleness, never both.
There are deliberately no column-range partition options because Spanner chooses partition boundaries from physical storage.

## Sink

### Mutation behavior

See [Write and key-collision semantics]({{< relref "docs/connectors/delivery-guarantees" >}}#write-and-key-collision-semantics)
for the cross-connector distinction between a planner key and a destination write operation.

A declared `PRIMARY KEY` makes the sink an upsert sink.
The `INSERT` and `UPDATE_AFTER` rows of an `INSERT INTO` statement use Spanner `insertOrUpdate`, and `DELETE` rows use a key built in the declared column order.
The key may be composite, but every member must map to a Spanner key type.
The sink reads the schema of its own table only, for the [batch limits]({{< relref "docs/connectors/datastream/spanner" >}}#batching) and, with `sink.ordering-mode` set to `per-key`, for the primary key; a `DELETE` or an `UPDATE` statement also [reads it while planning](#columns-that-allow-null-in-spanner).

On Flink 2.x a delete may carry the key alone, which is all the sink reads from it.
On Flink 2.3, two Flink bugs fixed in 2.4.0 affect such a delete, whose non-key columns are null.
Flink's not-null enforcer checks those columns and fails the job when the table declares one of them `NOT NULL` ([FLINK-40477](https://issues.apache.org/jira/browse/FLINK-40477)); setting `table.exec.sink.not-null-enforcer` to `DROP`, as the error suggests, drops the delete instead, so the row is never deleted.
A projection between the source and the sink also evaluates its expressions over those columns, which can fail the job when the source declares one of them `NOT NULL` ([FLINK-40528](https://issues.apache.org/jira/browse/FLINK-40528)).
Declare the non-key columns nullable, in this table and in the source table, when the input's deletes carry the key alone.
A [catalog](#catalog) table carries Spanner's `NOT NULL` over to Flink, so write such an input through a hand-written table that declares those columns nullable.

A field listed in `generated-columns` is left out of every mutation, because Spanner refuses a value for a generated column.
An upsert lets Spanner compute a generated key column from the columns written, but a delete still names the row by the value the row carries, and the planner keys its upserts by it, so that value must equal the one Spanner computes.
Rows read from the same table carry it; a value a statement invents does not, and a delete keyed by it removes nothing.

Without a primary key, an `INSERT INTO` accepts insert-only input and uses Spanner `insert`.
This preserves duplicate-key errors instead of pretending that an unknown physical key can support upserts or deletes.
As with other Flink connectors, `PRIMARY KEY ... NOT ENFORCED` describes the contract to the planner; the connector does not verify uniqueness.

### DELETE, UPDATE and TRUNCATE TABLE

The sink also runs Flink's `DELETE`, `UPDATE` and `TRUNCATE TABLE` statements, which Flink supports in batch execution mode only.

{{< sql-snippet file="flink/SpannerTableReference.sql" tag="row-level-statements" >}}

| Statement | What runs | What it writes |
|---|---|---|
| `TRUNCATE TABLE t` | One Spanner [partitioned DML](https://cloud.google.com/spanner/docs/dml-partitioned) statement, sent by the process that submits the statement; no Flink job | Deletes every row |
| `DELETE FROM t`, where [Spanner can select the rows](#when-a-delete-is-partitioned-dml) | The same, with the condition of the statement | Deletes the matching rows |
| Any other `DELETE FROM t` | A batch job that scans the matching rows | A delete for each row's key |
| `UPDATE t SET ...` | A batch job that scans the matching rows | Spanner's `update`, with the key and the assigned columns only |

Partitioned DML reads and deletes the rows inside Spanner, while a job transfers every row it changes and writes it back by its key.
An `UPDATE` is always a job, because Flink does not give the sink the assigned expressions.

#### When a DELETE is partitioned DML

The connector sends a `DELETE` as partitioned DML if both of the following hold, and runs a job otherwise:

- **Condition**: there is no `WHERE` clause, or it consists of these parts joined by `AND`:
  - `IS NULL` or `IS NOT NULL` on a column;
  - a `BOOLEAN` column, or `NOT` of one;
  - a comparison of a column with a constant: `=` and `<>` for `BOOLEAN`, `BIGINT`, `STRING`, `VARCHAR(n)` with a constant of at most `n` characters, `CHAR(n)` with a constant of exactly `n` characters, `DATE` and `TIMESTAMP_LTZ(9)`, and also `<`, `<=`, `>`, `>=` and `BETWEEN` for `BIGINT`, `DATE` and `TIMESTAMP_LTZ(9)`.
- **Snapshot**: neither the table nor an `OPTIONS` hint of the statement sets `scan.timestamp-bound.read-timestamp` or `scan.timestamp-bound.exact-staleness`, because partitioned DML always deletes the rows that match when it runs.

`OR`, `IN`, a function of a column, a subquery, and a comparison with a column of another type, including one marked as `UUID`, JSON, `PROTO` or `ENUM`, lead to a job.
So does a comparison of a `BIGINT` column with a constant that has a fraction, or with a floating-point constant such as `1E3`, for which Flink rounds the column.
A column whose type in Spanner is not the one the Flink table declares and, in the PostgreSQL dialect, a timestamp finer than microseconds have the same effect.
So do `CURRENT_TIMESTAMP` and a `TIMESTAMP` literal without a time zone, because Flink evaluates both only when the job runs.
Write a point in time as `CAST(TIMESTAMP '2026-01-01 00:00:00' AS TIMESTAMP_LTZ(9))`, which Flink resolves in the session time zone while planning.

Write a UUID constant in lower case: unless the scan takes over an equality on a primary-key column, Flink compares the constant as a string with the lowercase form that a read returns.

The submitting process logs at `INFO` which way a `DELETE` runs, and why when the connector decides that it is a job.
Flink itself makes some statements a job without asking the connector, and nothing is logged for them: one with a subquery, one whose condition Flink cannot hand to a connector, such as one with `JSON_VALUE`, and one without a `WHERE` clause on a table that has a computed column.
`TableEnvironment.explainSql` has no plan to show for a `DELETE` that is partitioned DML and throws an `UnsupportedOperationException`.

#### Columns that allow NULL in Spanner

A `DELETE` or an `UPDATE` is refused while planning if Spanner allows `NULL` in a column that is `NOT NULL` in the Flink table, whether or not a row holds one.
Flink relies on that declaration.
It removes a condition such as `tenant IS NOT NULL` on such a column, and it can turn a `NULL` it reads there into another value, such as an empty string, so the statement could change a row that it does not select.

- For a column outside the primary key, declare it as nullable in the Flink table.
- Flink treats every primary-key column as `NOT NULL`, but a GoogleSQL table allows `NULL` in a key column that it declares without `NOT NULL`.
  Run the statement in Spanner for such a table; `TRUNCATE TABLE` and queries are not refused, but a query can return a wrong result for a row whose key is `NULL`.

The connector reads the declarations from `INFORMATION_SCHEMA` while planning, so planning a `DELETE` or an `UPDATE`, even with `TableEnvironment.explainSql`, needs access to Spanner from the submitting process and fails without it.
It uses the credentials of the table, which need the read permissions that [the sink's own schema read]({{< relref "docs/quickstart" >}}#credentials) needs; `roles/spanner.databaseUser` covers them.
The declarations are the current ones: a scan at a `scan.timestamp-bound.read-timestamp` from before a column became `NOT NULL` can still read a `NULL` in it.
Only the table that the statement changes is checked.
Another table that it reads, such as in a subquery, can return a wrong result in the same way as in a query, so declare the nullability of its columns as Spanner does.

#### Requirements of a job

An `UPDATE`, and a `DELETE` that runs as a job, write a row back by its key, so the connector refuses them while planning unless the table declares a `PRIMARY KEY`.
The key must list Spanner's key columns in Spanner's order, and the connector refuses a declaration that differs.
A `TIMESTAMP_LTZ` key column must be declared with precision 9, because a [truncated](#type-mapping) key would name a different row, and deleting a key that does not exist succeeds in Spanner without an error.
For the same reason, a key column declared with a length, such as `VARCHAR(3)`, is refused when `table.exec.sink.type-length-enforcer` is `TRIM_PAD`, which would trim or pad the key.

An `OPTIONS` hint on the changed table applies to the scan only, because Flink does not pass it to the sink.
A hint that makes the scan read another Spanner table, such as one that sets `table` or `emulator-endpoint`, is therefore refused, also on the same Flink table in a subquery.
Declare a Flink table for the other Spanner table instead.
The check needs what the source of the changed table tells the sink.
Flink keeps one such message for a statement, so a job is also refused if the source of another connector in a subquery sends its own.

`UPDATE` refuses to assign a primary-key column, a column listed in `generated-columns`, or a computed column.
It also refuses a table whose primary key contains a generated column, because Spanner accepts no value for that column and an update has to carry the whole key.

#### Concurrent changes and repeated runs

This section is about the statements that run as a job; the next one describes partitioned DML.

Such a statement is not a transaction: each scan of the job reads at a snapshot of its own, and the rows are written afterwards.
A row another writer changes in between is still deleted or updated, even if it no longer matches the condition.
A row another writer deletes in between makes `UPDATE` fail the job with `NOT_FOUND`, and running the statement again at a snapshot taken after that deletion updates the remaining rows.
Columns the statement does not assign keep whatever another writer stored in them.

A job that fails leaves the rows it has already written changed.
Running it again is safe when the condition and the assigned value are deterministic and do not depend on what the statement changes, such as `SET total = 0 WHERE customer = 'Alice'`.
Otherwise the second run reads what the first one wrote.
`SET total = total + 1` then applies twice to the rows already written, and `DELETE FROM t WHERE total IN (SELECT MAX(total) FROM t)` deletes the rows with the next-highest total if the first run had already deleted every row with the highest.
The same happens without a second submission when a restart strategy is configured and the JobManager plans the scan again.
For such a statement, choose one `scan.timestamp-bound.read-timestamp` before the first run and set it on every Spanner table the statement reads, so that every run reads the same rows; a function such as `CURRENT_TIMESTAMP` still returns a new value in each run:

{{< sql-snippet file="flink/SpannerTableReference.sql" tag="update-read-timestamp" >}}

A run at a fixed timestamp also overwrites or deletes what other writers stored after that timestamp.
An `UPDATE` fails with `NOT_FOUND` for as long as a row it selects at that timestamp is absent, and any statement fails once the timestamp is older than the database's version retention period.

#### How partitioned DML deletes the rows

Partitioned DML divides the table itself, so the mutation limit of a commit does not bound the number of rows.
The client waits up to its default of two hours for the statement.
The statement is atomic for each partition only: a failed or cancelled statement can leave part of the rows deleted, and running it again deletes the rest.
A row that another writer adds or changes while the statement runs may or may not be deleted if it matches the condition.
Flink reports no row count, because Spanner returns only a lower bound, which the submitting process logs.
A table with interleaved child rows deleted by `ON DELETE CASCADE` can still exceed the limit when the children have global indexes; delete the rows of the child tables first.

The statement needs no `PRIMARY KEY`.
It uses the connection options, `sink.rpc-priority` and `sink.exclude-txn-from-change-streams`, and sends `sink.transaction-tag` as the request tag, not as the transaction tag that change records report.
The other `sink.*` options describe the writer of a job, so they have no effect here, and the call reports no Flink metrics and no OpenTelemetry spans.
The submitting process needs network access to Spanner and the credentials, including the file that `service-account-key-file` names.
The credentials need `spanner.sessions.create`, `spanner.databases.beginPartitionedDmlTransaction` and `spanner.databases.write`, and for a `DELETE` also `spanner.databases.select`; `roles/spanner.databaseUser` covers all of them.

### Flink 2.3 may demand ON CONFLICT

Flink 2.3 ([FLIP-558](https://cwiki.apache.org/confluence/display/FLINK/FLIP-558%3A+Improvements+to+SinkUpsertMaterializer+and+changelog+disorder)) refuses to plan an updating statement into a table with a PRIMARY KEY unless the PRIMARY KEY contains an upsert key the planner infers for the query, or the statement carries one of the `ON CONFLICT DO DEDUPLICATE`, `DO ERROR` or `DO NOTHING` clauses that Flink 2.3 introduces.
A query keyed by other columns, such as an aggregation written into a table keyed by its result, is refused, and so is one whose upsert key the planner cannot infer.
The refusal is the planner's, not this connector's: rows with different upsert keys that map to one primary key reach the sink in no defined order, and Flink 2.3 asks the statement to say what that should mean instead of materializing silently, as Flink 1.20 does.
An aggregation grouped by the key columns plans with no clause, and so does an insert-only statement, `INSERT INTO .. VALUES` included, because the sink answers an insert-only input with an insert-only changelog.
`ON CONFLICT DO DEDUPLICATE`, or the planner-wide `table.exec.sink.require-on-conflict = false`, plans a refused statement with the materialization Flink 1.20 uses; `DO ERROR` and `DO NOTHING` plan it only when every table the statement scans declares a watermark, while a lookup join's dimension table needs none (measured on 2.3.0).
Flink 2.4 keeps this check but turns the setting off by default, so it plans a statement with no clause as if it said `ON CONFLICT DO DEDUPLICATE`; set it to `true` to have the statement refused there too.
Flink 1.20 does not parse the clause, and ignores the setting.
All of this is streaming behaviour: in batch execution Flink 2.3 plans such a statement with no clause, and accepts an `ON CONFLICT` clause without watermarks but drops it, so the rows reach the sink with no materializer and the clause has no effect (measured on 2.3.0).

## Lookup behavior

The source supports temporal lookup joins when the equality key contains every column of the declared `PRIMARY KEY`.
Composite keys are encoded in the DDL declaration order even when the planner supplies the predicates in another order.
Additional equality keys on top-level physical scalar columns are supported, including constants in `ON` or `WHERE` and comparisons with an input column.
The complete primary key alone addresses the point read; the connector compares the additional keys against the converted Flink row before returning it.
A primary key with a `TIMESTAMP_LTZ(p)` part below precision 9 is read as a range instead, because every stored value that [truncates](#type-mapping) to the probe's value matches it, so one probe can join several rows.
The range covers the key parts before that part and its bucket, and the connector keeps the rows whose truncated key equals the probe.
To order the range, the lookup reads that part's sort direction from `INFORMATION_SCHEMA` once when it opens, and it also reads every primary-key column, projected or not, to match the rows on.
Binary values compare by content, and schema-marked values compare in their Flink carrier type: UUID and JSON strings, PROTO bytes, and ENUM integers.
Nested key paths, metadata columns, and additional `ARRAY`, `MAP`, or `ROW` keys are rejected during planning.
A null lookup key, an absent Spanner row, or a failed additional equality produces no joined row.
In streaming mode, Flink offers a condition on the looked-up table that holds before the join, such as one in the `ON` clause, to the source as it does for a scan, and exact pushed primary-key predicates then gate synchronous and asynchronous lookups before an RPC, while Flink evaluates any residual predicate normally.
A condition that holds only after the join, such as `o.customer IS NULL` in the `WHERE` clause of a left join, which a padded row satisfies, is evaluated after the join in either mode.
In batch mode the planner keeps a condition that holds before the join on the join as well, so only the lookup keys narrow a point read (measured on Flink 2.2.1 and 1.20.5).
A lookup join on a Flink view that filters the table with a `WHERE` fails to plan, with an error that does not name the view as the cause ([FLINK-21478](https://issues.apache.org/jira/browse/FLINK-21478)); join the table itself and write the condition in the join's `ON` clause.
`scan.index` does not change lookup keys or lookup access paths.
The following example uses an `order_events` input with `event_id`, `order_id`, and processing-time `proc_time` columns, and the `orders` table declared above.

{{< sql-snippet file="flink/SpannerTableReference.sql" tag="lookup-equality" >}}

`lookup.async` chooses Spanner's synchronous `readRow` or asynchronous `readRowAsync` API, or `read` and `readAsync` for a range.
`directed-read` routes every read a lookup makes, the sort-direction read included.
Flink's standard `lookup.cache` modes `NONE`, `PARTIAL`, and `FULL` are supported.
The standard partial-cache expiry, size, and missing-key options apply unchanged.
The cache stores the filtered result under the complete lookup-key tuple, so different additional values for the same primary key have separate entries.
An additional equality that fails follows the configured missing-key cache policy.
`lookup.max-retries` retries only `ABORTED`, `DEADLINE_EXCEEDED`, and `UNAVAILABLE` lookup read failures and counts retries after the initial request.
Of those, only `UNAVAILABLE` is also retried by the Spanner client, so this option is what buys a second attempt at the other two.
`RESOURCE_EXHAUSTED` is not retried here because the client already retries it whenever the server asks for a delay, and waits that delay; re-issuing the read at once would spend the budget against the wait rather than observe it.

### Full lookup cache

`lookup.cache = FULL` loads the whole table into memory through the bounded scan and answers every lookup from that copy, so a cache hit costs no Spanner read.
A load is one batch read: it plans the scan's partitions in a new read-only transaction at the `scan.timestamp-bound.*` bound, so all rows of one load come from one snapshot, and the next load reads a newer one.
The load applies everything a bounded scan of the same table would: the projection, pushed filters, `scan.index`, the partition hints, `scan.data-boost-enabled`, `scan.rpc-priority`, and `directed-read`.
Filters reach a load only in streaming mode, where a condition on the looked-up table that holds before the join is pushed as for a scan, while one that holds only after it, such as `o.customer IS NULL` in the `WHERE` clause of a left join, is evaluated after the join; in batch mode the planner keeps a condition that holds before the join on the join as well, and every load reads the whole table.
A `FULL` lookup join is rejected at planning when `scan.timestamp-bound.read-timestamp` is set, because a fixed timestamp would reload the same rows until it falls outside the database's version retention period and the load fails; a scan of the same table still accepts the option, and `scan.timestamp-bound.exact-staleness` is accepted for both.
A load reads its partitions one after another at its snapshot's timestamp, so a load that runs longer than the version retention period fails on the partitions it reaches after that.

Flink indexes the loaded rows by the join's lookup keys, so the keys need not include the primary key, and a key that matches several rows joins all of them.
Each key must be a top-level physical column of a scalar type other than `FLOAT` and `DOUBLE`.
The cache compares Flink values with Java equality, which tells `-0.0` from `0.0` and matches `NaN` to itself, unlike SQL `=`; `ARRAY` keys are rejected because their binary and generic Flink forms do not compare equal.
A row with a null key value is never matched, as SQL equality requires.
A UUID column loads as its lowercase canonical string and matches as a string, so a probe in upper case, which a primary-key point read under `NONE` or `PARTIAL` accepts, finds no row under `FULL`.
A `TIMESTAMP_LTZ(p)` primary-key column with `p` below 9 matches a probe of that precision to the same rows under all three modes: the loaded row carries the [truncated](#type-mapping) value, and `NONE` and `PARTIAL` read the probe's [range](#lookup-behavior).

`lookup.full-cache.reload-strategy` selects `PERIODIC`, which needs `lookup.full-cache.periodic-reload.interval`, or `TIMED`, which needs `lookup.full-cache.timed-reload.iso-time`.
`lookup.async = true` is rejected with `FULL` because Flink has no asynchronous full-cache provider.
`lookup.max-retries` does not apply to a load; the Spanner client's own retry settings cover the batch read, as they do for a bounded scan.

The cost moves from lookups to loads.
Each TaskManager holds one copy of the table for each lookup join that uses it, shared by that join's subtasks, and reads the whole table on every load; while a reload builds its new copy, the old copy keeps serving lookups, so a reload briefly needs memory for both.
The first load blocks lookups until it completes.
If a load fails, Flink keeps no partial result and fails the lookups that follow, so the job restarts and loads again.
After a failed first load, though, Flink can answer the lookups made in the moment before it records the failure from the still-empty cache, as no match: an inner join drops those rows and a left join pads them with NULL, without an error ([#2225](https://github.com/flink-gcp/flink-connector-gcp/issues/2225), measured on Flink 2.2.1 and 1.20.5).
`FULL` pays off when the table is small enough to hold twice per TaskManager and is joined far more often than it changes; for a large table, or one that must be read fresh on each lookup, `PARTIAL` reads only the keys the job asks for.
The loader runs with no Flink metric group, so `client-metrics.export-to-flink` reports nothing for it, while Flink's own cache metrics still report the load count and the latest load time.

UUID, JSON, protocol buffers, and enums share carrier types with ordinary columns, so the DDL marks them explicitly:

{{< sql-snippet file="flink/SpannerTableReference.sql" tag="schema-markers" >}}

UUID and JSON fields use `STRING`, PROTO fields use `BYTES`, and ENUM fields use `BIGINT` in the Flink schema.
The UUID marker maps `STRING` and `ARRAY<STRING>` carriers to native UUID columns in both dialects, including primary-key columns and composite lookup keys.
UUID input must use the complete 36-character `8-4-4-4-12` hexadecimal form, with either letter case; Java's shortened accepted forms are rejected.
Reads always emit lowercase canonical UUID strings, and nullable UUID scalars, arrays, and array elements remain null.
Malformed sink or lookup input fails conversion with the physical column name but without including the input value.
Set `dialect = 'POSTGRESQL'` for PostgreSQL-dialect databases; JSON markers then produce `jsonb` values.
PROTO and ENUM markers require `GOOGLE_STANDARD_SQL` and are rejected for PostgreSQL databases.
In [`debezium` mode](#debezium-envelopes), a marker names an image field without a `before.` or `after.` prefix and applies to both images.
In other modes it names a top-level physical field. In either case the field can be an array.
Each field accepts at most one type marker. You can combine it with `generated-columns`.

The connector does not inspect or migrate the live Spanner schema.
Changing an existing column from `STRING` to `UUID` therefore requires coordinating the Spanner DDL and this option before redeploying the Flink job, and every stored string must already be valid canonical UUID input before migration.

## Change Streams scan behavior

Set `scan.mode = 'change-stream'` to replace the bounded scan with a CDC source over one Spanner Change Stream.
The source is unbounded unless `scan.bounded.timestamp-millis` names the last commit timestamp it reads; it then finishes once every partition has been read to that instant, which the DataStream page's [bounded read]({{< relref "docs/connectors/datastream/spanner" >}}#bounded-reads) section describes.
The `bounded` in that key names where the change stream stops, not `scan.mode = 'bounded'`, and setting it on a batch-read table is rejected.
Spanner commit timestamps are finer than a millisecond, so a bound meant to include a particular commit rounds that commit's timestamp up to the next millisecond; truncating it would exclude the commit.
Run a bounded change-stream table in streaming mode. In `full` and `upsert` modes it emits an updating changelog, which Flink's batch execution mode refuses for any source; `debezium` mode is insert-only, but only streaming execution is tested. The source finishes when it reaches the bound.
The default remains `bounded`, so existing DDL keeps its snapshot behavior.
Change-stream mode maps the declared `named-schema` and `table` to the exact dialect-aware native table name and silently advances past records for other watched tables.
It does not support lookup joins, projection or filter pushdown, bounded-scan fetch, partition, and timestamp options, or lookup options.
A change-stream table is source-only.
The planner rejects an `INSERT INTO` targeting such a table to prevent writes back to the watched table.
A table written to may still carry the bounded-scan and lookup options it is also read with, but a `scan.change-stream.*` option on it is rejected rather than ignored.

`scan.change-stream.changelog-mode` is required.
Choose [`debezium`](#debezium-envelopes) to publish one insert per modification, including updates and deletes, to a sink such as Kafka.
`full` accepts only records captured with `NEW_ROW_AND_OLD_VALUES` and emits `INSERT`, adjacent `UPDATE_BEFORE` and `UPDATE_AFTER`, and full `DELETE` rows.
For an update, the complete new row is copied and each reported old value replaces its new value to reconstruct the before row.
`upsert` accepts `NEW_ROW` and `NEW_ROW_AND_OLD_VALUES`, requires a declared primary key, and emits `INSERT`, `UPDATE_AFTER`, and key-only `DELETE` rows.
A key-only `DELETE` carries `NULL` in every non-key physical column, including one the DDL declares `NOT NULL`, except the coordinate columns described in [a delete's own coordinates](#a-deletes-own-coordinates).
On Flink 2.x the planner hands such a delete on as it is to a sink that accepts key-only deletes, unless the query needs a `ChangelogNormalize`: reading a metadata column, filtering on a non-key column and aggregating each do.
That operator, which Flink 1.20 always keeps, completes each delete from the last row it holds for the key and drops the delete of a key the job never saw.
On Flink 2.3, two Flink bugs fixed in 2.4.0 affect a delete handed on as it is: a projection evaluates its expressions over the null columns, which can fail the job when this table declares one of them `NOT NULL` ([FLINK-40528](https://issues.apache.org/jira/browse/FLINK-40528)), and Flink's not-null enforcer fails the job when the sink table declares one of them `NOT NULL` ([FLINK-40477](https://issues.apache.org/jira/browse/FLINK-40477)).
Declare the non-key columns nullable, in this table and in the sink table; a catalog table keeps Spanner's `NOT NULL`, so read the stream through a hand-written table instead.

{{< sql-snippet file="flink/SpannerTableReference.sql" tag="change-stream" >}}

The source exposes the stable scalar identity, transaction, and record fields listed in the [Spanner metadata reference]({{< relref "docs/reference/spanner" >}}#table-change-stream-readable-metadata).
The vocabulary follows Debezium's Spanner source metadata where it represents the same Spanner field, with hyphenated keys matching this connector's SQL conventions.
The native `commit-timestamp` metadata type is non-null `TIMESTAMP_LTZ(9)`, preserving Spanner's nanosecond precision.
Flink permits watermark columns only through precision 3, so the example declares that metadata column as `TIMESTAMP_LTZ(3)` and lets the planner apply the compatible precision cast.
Omit the watermark declaration and use `TIMESTAMP_LTZ(9)` when downstream SQL must retain the full commit timestamp.
`SOURCE_WATERMARK()` uses the Change Streams source's existing commit-timestamped records and coordinator-owned heartbeat frontier, which follows completed checkpoints and so trails the newest changes by about one checkpoint interval; it does not introduce a second clock or a second out-of-orderness policy.

`mod-number` is the zero-based position of the mod in its original Spanner data-change record.
The adjacent before and after rows produced for one full-mode update carry the same `mod-number`, so metadata never splits the logical identity of that mod.

Before emitting any part of a record, the source validates watched column names and native types against the image fields in `debezium` mode or the physical columns excluding coordinates in the other modes.
It also checks primary-key membership in upsert mode and for the key copies in `debezium` mode.
Extra watched columns are ignored.
In `full` and `upsert` modes a missing declared column, a type mismatch, an incompatible value-capture mode, or an absent required row value fails deserialization.
In `debezium` mode every value capture type is accepted, and the other failures apply except where Spanner sends part of a row: the unchanged columns of an update under `OLD_AND_NEW_VALUES` or `NEW_VALUES`, and the before values of a capture type that records no old values, are null in the images, as [images by capture type](#images-by-capture-type) describes.
Spanner change streams do not watch a generated column outside the primary key, so a change-stream table that lists a column outside its declared key (the key copies in `debezium` mode) in `generated-columns` is refused when it is planned.
One declared without the marker fails on the first record in `full` and `upsert` modes, as any missing declared column does, with a message saying the record omits a declared column; in `debezium` mode it fails the first record that lists every watched column, such as an insert or a delete.
Explicit JSON null becomes SQL null, but in `full` and `upsert` modes an absent JSON member is never substituted with null when a complete row is required.
A conversion failure identifies the table, commit timestamp, transaction, record sequence, and mod index without including row JSON or credential paths.

Startup, expired-restore fallback, the bounded timestamp, retention fallback, heartbeat interval, RPC priority, per-subtask query concurrency, partition hand-off, first-checkpoint timeout, emulator endpoint, credential path, and source parallelism map to the DataStream Change Streams builder.
The checkpoint, retention, delivery, and capacity contracts therefore remain those of the [DataStream Change Streams source]({{< relref "docs/connectors/datastream/spanner" >}}#change-streams-source).

At source parallelism above 1, a child partition starts by default only after a checkpoint taken after its parents finished has completed, so one key's changes reach a `ChangelogNormalize`, an aggregation or an upsert sink in commit order across a partition split or merge.
Each split or merge then delays its children until the next checkpoint completes, up to one checkpoint interval plus that checkpoint's own duration.
`'scan.change-stream.partition-handoff' = 'immediate'` starts them at once, for a sink that orders each key's changes by their commit coordinates, such as a BigQuery CDC table with a `spanner-change-sequence`.
A job without checkpointing, such as a bounded backfill, holds the children of its first split or merge whose parent emitted a record for about `scan.first-checkpoint-timeout` while partitions already running keep reading, and then starts children at once with a warning; its source watermark stays at the start until that long has passed since the source started.
The timeout counts from the first hold and applies until the first checkpoint completes, so a job whose checkpoint interval plus a checkpoint's duration exceeds it can start children at once until then; raise it above that.
[One key's changes across a partition split or merge]({{< relref "docs/connectors/datastream/spanner" >}}#one-keys-changes-across-a-partition-split-or-merge) describes the wait, its limits under unaligned checkpoints, asynchronous operators and failover, and what a job without checkpointing does.

### Debezium envelopes

Use `debezium` to send a Spanner Change Stream to a new Kafka topic that another Flink job reads with `debezium-json`.
The mode accepts records of every [value capture type](https://cloud.google.com/spanner/docs/change-streams#value-capture-type), and what the images carry depends on the type each record carries, as [images by capture type](#images-by-capture-type) describes.
Use an ordinary JSON or registry Avro **writer**. Flink's `DebeziumJsonSerializationSchema` and `DebeziumAvroSerializationSchema` produce only `before`, `after` and `op`, with operations `c` and `d`.
Here the source builds the envelope, so the writer receives an insert-only stream and Flink needs no `ChangelogNormalize`.

{{< sql-snippet file="flink/SpannerTableReference.sql" tag="change-stream-debezium" >}}

The source matches physical columns by name in any order. Declare only the following columns, without a SQL `PRIMARY KEY` or any of the three upsert coordinate options.
Readable metadata and `SOURCE_WATERMARK()` still work.

| Column | Type and meaning |
| --- | --- |
| `before`, `after` | Required identical, nullable `ROW` types. Declare the watched columns in each; every field without a key copy must be nullable. Apply JSON, UUID, PROTO, ENUM and generated-column markers to image names such as `payload`, without a `before.` or `after.` prefix. |
| `op` | Required `STRING`. A create (`c`) has only an after image, an update (`u`) has both, and a delete (`d`) has only a before image. The absent image is null. |
| `source` | Optional `ROW` with any subset of the fields below in any order. |
| `ts_ms`, `ts_us`, `ts_ns` | Independently optional `BIGINT` fields. One processing instant per record in epoch milliseconds, microseconds and nanoseconds. These can change on replay. |
| `key_<column>` | Optional copies of **all** primary-key parts, named with the prefix `scan.change-stream.debezium.key-prefix` sets. Each must match its image field's type and nullability. The planner checks the image fields and the reader verifies the full key set against each record. |

The source fills `op`, timestamps, `source` and its fields whenever declared, so each accepts either nullability.
It copies keys from `after` for creates and updates and from `before` for deletes.
A key column named `op` becomes `key_op`.
Kafka strips `key_` from the serialized key and leaves the copies out of the value with `EXCEPT_KEY`.

Set `scan.change-stream.debezium.key-prefix` to name the copies by another convention, and give Kafka's `key.fields-prefix` the same value:

{{< sql-snippet file="flink/SpannerTableReference.sql" tag="change-stream-debezium-key-prefix" >}}

The prefix changes only the names of the copies: the message key is still `{"order_id":42}`, and the images, metadata and message value are the same as with `key_`.
It may not make a declared envelope column a copy as well: with the prefix `ts_` and an image field `ms`, the planner refuses a declared `ts_ms`.

#### Images by capture type

As in Debezium's Spanner connector, an image holds the record's key and the values the record sends.
Spanner sends a different set of values for each capture type, so the images of an update or a delete differ between them:

| Capture type | Create `after` | Update `before` | Update `after` | Delete `before` |
| --- | --- | --- | --- | --- |
| `NEW_ROW_AND_OLD_VALUES` | Key and inserted values | Complete old row: the old values of the changed columns laid over the new row | Complete new row | Key and old values of every column |
| `OLD_AND_NEW_VALUES` | Key and inserted values | Key and old values of the changed columns | Key and new values of the changed columns | Key and old values of every column |
| `NEW_ROW` | Key and inserted values | Key only | Complete new row | Key only |
| `NEW_VALUES` | Key and inserted values | Key only | Key and new values of the changed columns | Key only |

A create's `before` and a delete's `after` are null.
Under `OLD_AND_NEW_VALUES` and `NEW_VALUES`, Spanner lists only the key and the changed columns in an update's record, so the source fills the image fields of the unchanged columns with null instead of refusing the record.
Spanner sends a new value for every column such an update lists, and under `OLD_AND_NEW_VALUES` an old value too, so an update that lists a column without sending those values still fails.
Every other record lists every watched column and sends every value its capture type includes, so a declared column or value it omits, such as a misspelled column or one the stream does not watch, still fails the record.

A null field outside the key is therefore not a statement that the column is NULL.
In a partial image it can mean that the record did not send the value, and the image does not tell that apart from a column the change set to NULL: a `NEW_VALUES` update that sets `a` to NULL and leaves `b` alone gives both fields null in `after`.
For that reason every image field without a key copy must be nullable, and the planner refuses a table that declares one `NOT NULL`, naming the field.
Declare the consumer's fields nullable too: measured with Flink's decoders, a `NOT NULL` field receives the null silently through `debezium-json` and fails the job through `debezium-avro-confluent`.

The `after` of an update is partial under `OLD_AND_NEW_VALUES` and `NEW_VALUES`.
A consumer that upserts the `after` image, such as the Debezium JDBC sink, a Flink upsert sink or a BigQuery CDC table, then writes NULL into every column the change did not touch.
Use `NEW_ROW` or `NEW_ROW_AND_OLD_VALUES` for such a consumer.

A key-only or partial `before` cannot retract a downstream aggregation over a column it leaves out, because the `UPDATE_BEFORE` or `DELETE` a Debezium decoder produces from it carries null where that column's old value belongs.
`NEW_ROW_AND_OLD_VALUES` is the only capture type whose images are all complete.

The source keeps running when `ALTER CHANGE STREAM` changes the capture type, because each record carries its own capture type and the source builds that record's images from it.
From the first record under the new type, the images take that type's shape from the table above, and nothing fails or warns.
A change whose images every consumer accepts, such as from `NEW_ROW` to `NEW_ROW_AND_OLD_VALUES`, which only completes the `before` image, can be made while the job runs.
To change to a type whose images a consumer does not accept, such as from `NEW_ROW` to `NEW_VALUES` in front of an upsert consumer, stop the job first, and adapt the consumer before restarting it.

#### Source fields

| Flink type | Names and values |
| --- | --- |
| `STRING` | `connector` is `spanner`, `snapshot` is the string `false`, and `db` is the database ID. |
| `STRING` | `project_id`, `instance_id`, `database_id` and `change_stream_name` come from the configuration. |
| `STRING` | `table`, `server_transaction_id`, `sequence`, `transaction_tag` and `value_capture_type` come from the record. Sequence padding and empty tags survive. |
| `BIGINT` | `ts_ms`, `ts_us`, `ts_ns` are **commit time** in epoch milliseconds, microseconds and nanoseconds. Overflow fails conversion. |
| `BIGINT` | `number_records_in_transaction` and `number_of_partitions_in_transaction` give the two transaction counts. |
| `BOOLEAN` | `system_transaction` and `is_last_record_in_transaction_in_partition` carry Spanner's flags. |
| `INT` | `mod_number` is the original zero-based position in the record. |

#### Consumer compatibility

Use new topics and Schema Registry subjects when moving from the [Debezium Spanner connector](https://debezium.io/documentation/reference/stable/connectors/spanner.html).
Under `NEW_ROW_AND_OLD_VALUES`, Debezium populates an update's before image with the key and the captured old values, leaving unchanged non-key columns null in Flink's `UPDATE_BEFORE`.
This source overlays the old values on the complete new row instead, so unchanged columns retain their values.
Under the other capture types its images hold the same values as Debezium's.
Debezium maps TIMESTAMP, NUMERIC, DATE, JSON and TOKENLIST to strings.
The envelope follows this connector's [type mapping](#schema-and-type-mapping), including typed timestamps, decimals and dates. The raw record can carry TOKENLIST descriptors but the Table mapping cannot decode them.

There are no snapshots, heartbeat events, low-watermark events or tombstones after deletes.
Kafka compaction therefore retains a delete envelope instead of removing the key.
The `source` row omits Debezium's `version`, `name`, `partition_token`, `low_watermark`, `read_at_timestamp` and `record_sequence_prefix` fields.
It also leaves out this connector's `mod-type` metadata.

`source.sequence` preserves Spanner's zero-padded record sequence. Debezium writes the unpadded number.
BigQuery's `DebeziumSpannerCdcSequenceNumberProvider` accepts both forms.

Flink's `DebeziumJsonDeserializationSchema` and `DebeziumAvroDeserializationSchema` reject a null `before` on `u` or `d`. With `debezium-json.ignore-parse-errors=true` such a change silently disappears.
This source never sends one: the `before` of an update or a delete is never null, and when the image declares the key columns it holds at least the key.
[Debezium JSON](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/table/formats/debezium/) exposes `source.properties` as `MAP<STRING, STRING>`.
Numbers arrive as decimal strings, so the four source fields in the example feed BigQuery's `DebeziumSpannerCdcSequenceNumberProvider` unchanged.

Flink's `debezium-avro-confluent` reader projects only `before`, `after` and `op` and does not expose `source` metadata.
If an Avro consumer needs the ordering coordinates, read the full envelope as a `GenericRecord`.
The [BigQuery envelope adapter]({{< relref "docs/examples/bigquery" >}}#debezium-spanner-envelope-adapter) copies `connector`, `ts_ns`, `sequence` and `mod_number` from the nested `source` record into a string map.
Use the nested `ts_ns` for commit time. The top-level `ts_ns` records processing time.

Flink's `avro-confluent` writer (`RegistryAvroFormatFactory`) uses legacy timestamp mapping and cannot encode `TIMESTAMP_LTZ`, the connector's mapping for Spanner TIMESTAMP.
Even the non-legacy mapping stops at precision 6. Use JSON for an image with a Spanner TIMESTAMP.

### A delete's own coordinates

To receive each change's commit timestamp, record sequence and mod number as ordinary columns, declare a `TIMESTAMP_LTZ(9)`, a `STRING` and an `INT` column in the `CREATE TABLE` statement and name them in `scan.change-stream.commit-timestamp-column`, `scan.change-stream.sequence-column`, and `scan.change-stream.mod-number-column`.
The source writes into those columns the same values the metadata columns of those names read, on every row it emits, a key-only `DELETE` included.
The column names are the table author's to choose; each option only says which column receives its value, and any of them may be set alone.
The options apply in `upsert` mode only.

{{< sql-snippet file="flink/SpannerTableReference.sql" tag="change-stream-coordinate-columns" >}}

These columns are not watched table columns, so a record is neither validated against them nor expected to carry them.
A record that does carry a watched column of a coordinate column's name fails deserialization, since the coordinate would otherwise replace that column's value, and a type marker such as `json-field-paths` that names a coordinate column is refused when the table is planned.

The `commit-timestamp`, `sequence`, and `mod-number` metadata columns read the same values, except on an `upsert` delete.
In a Flink changelog a `DELETE` row stands for the row being deleted, so when a query reads a metadata column of an upsert source, the planner puts a `ChangelogNormalize` operator after the source, and that operator completes each key-only delete from the last row it holds for the key, metadata included.
The completed delete therefore carries the coordinates of the change it deletes rather than its own, and the delete of a key the operator holds no row for is dropped.
That is Flink's design rather than a bug: the completed row is the deleted row, which is what the changelog promises, but a sink that orders a key's changes by their coordinates, such as a BigQuery CDC table with a `spanner-change-sequence`, needs the delete's own.

Physical columns avoid the operator on Flink 2.x.
When a query reads them and no metadata column, the planner drops the `ChangelogNormalize` in front of a sink that accepts key-only deletes, such as a BigQuery CDC table, so each delete reaches the sink with its own coordinates, and the delete of a key the job holds no row for reaches the sink instead of being dropped.
Filtering on a non-key column, aggregating, reading any metadata column or setting `table.exec.source.cdc-events-duplicate` brings the operator back.
Flink 1.20 keeps the operator after every upsert source, so on 1.20 a delete still carries the coordinates of the row it deletes, and the delete of a key the job holds no row for is still dropped.
Both `full` and `debezium` refuse the three coordinate options. Read the `commit-timestamp`, `sequence` and `mod-number` metadata columns instead.
In `full` mode a retraction must repeat the row it withdraws, but a coordinate column would carry the retracting change's coordinates.
Flink plans no `ChangelogNormalize` in `full` mode unless `table.exec.source.cdc-events-duplicate` is set.

On Flink 2.x this rests on one planner behaviour: with the operator dropped, a key-only delete's non-key columns reach the sink as the source wrote them.
Flink describes a key-only delete as carrying the key (`ChangelogMode#keyOnlyDeletes`) and says nothing about its other columns, so this is measured rather than promised.
The connector's tests check it on every Flink version the connector supports, the plan tests for the operator's absence and the emulator test for the values a delete carries, so a Flink release that changed it would fail them.

The columns are filled on every row, so declaring them `NOT NULL` is safe on Flink 2.3 too: the two Flink bugs [described above](#change-streams-scan-behavior) concern columns a delete leaves `NULL`.
A catalog table cannot declare them, since its columns are the Spanner table's; read the stream through a hand-written table, which the Flink 2.3 bugs already call for.
The [native Change Streams SQL example]({{< relref "docs/examples/bigquery" >}}#native-change-streams-sql) builds a BigQuery change sequence from the three columns.

## Options

| Option | Default | What it does |
|---|---|---|
| `project` | **required** | The Google Cloud project containing the instance |
| `instance` | **required** | The Spanner instance containing the database |
| `database` | **required** | The database containing the table |
| `named-schema` | *unset ⇒ empty GoogleSQL schema or PostgreSQL `public`* | Named schema containing the table; one canonical quoted or unquoted identifier component |
| `table` | **required** | Table receiving or supplying rows; one canonical quoted or unquoted identifier component when `named-schema` is set |
| `endpoint` | *unset ⇒ the client library's default, `spanner.googleapis.com` in Google's default universe* | `endpoint(...)` on the builder of each direction the table is used in, and the endpoint of the lookups and the full lookup cache: a regional or Private Service Connect endpoint the clients reach over TLS with their credentials, written as `host`, `host:port`, `https://host` or `https://host:port`. Parsed when a statement over the table is planned, and the rejection of a malformed value names `endpoint`. Rejected with `emulator-endpoint` before either value is parsed. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/spanner" >}}#regional-and-private-endpoints) |
| `emulator-endpoint` | *unset ⇒ the real service* | `host:port` of a Spanner emulator; setting it also stops credential discovery. Parsed when a statement over the table is planned — not at `CREATE TABLE`, which registers the options without calling the connector — so a malformed value fails on the client for every direction, whether the table is written to, scanned, watched as a Change Stream, or joined as a lookup dimension. The rejection names `emulator-endpoint`, the key written in the DDL. Rejected with `endpoint` |
| `service-account-key-file` | *unset ⇒ ADC for the real service* | Service-account JSON key-file path shared by the sink, bounded scan, Change Streams scan, and lookup paths; rejected with `emulator-endpoint` |
| `client-metrics.export-to-flink` | `false` | `exportClientMetricsToFlink(...)`: reports the client's own per-method RPC metrics as `rpcMethod.METHOD.*` on the metric group of the sink writer, the scan's enumerator and readers, or the lookup function; a `FULL` lookup cache's loader has no metric group and reports nothing. See [Client-library metrics]({{< relref "docs/connectors/datastream/spanner" >}}#client-library-metrics). Against the emulator they stay at zero |
| `client-metrics.export-to-cloud-monitoring` | `true` | `exportClientMetricsToCloudMonitoring(...)`: whether the same clients take part in the client's built-in export to Cloud Monitoring, each through an exporter of its own that closing the client stops. `false` keeps them out of it. Beside an `endpoint` other than the service's default host the client library turns the export off itself unless `SPANNER_MONITORING_HOST` names a monitoring host |
| `opentelemetry-tracing.enabled` | `false` | `enableOpenTelemetryTracing()` on the builder of each direction the table is used in, and the same for each lookup function and `FULL` cache load: the client records [OpenTelemetry spans]({{< relref "docs/connectors/datastream/spanner" >}}#opentelemetry-tracing) into the TaskManager's global instance, which an OpenTelemetry Java agent attached to the TaskManagers provides. Unset or `false`, every client is given the no-op instance and records into none that the job or an agent registered; an attached agent's own gRPC instrumentation is outside this option. The option never covers planning a scan or coordinating a Change Streams scan, on the JobManager. A component fails to start if the instance has a no-op tracer provider, or if other code in its class loader [made the client library use OpenCensus]({{< relref "docs/connectors/datastream/spanner" >}}#other-spanner-clients-in-the-same-class-loader). Refused in the SQL connector jar when the job is planned |
| `directed-read` | *unset ⇒ Spanner routes the reads* | `directedReadOptions(...)`: the replicas or regions every read of a bounded scan, `FULL` cache load, Change Streams scan, or lookup goes to, metadata reads included, as `DirectedReadOptions` in protobuf JSON, the form the Spanner JDBC driver's `directed_read` property takes: `{"includeReplicas":{"replicaSelections":[{"location":"us-east1"}]}}`. Rejected at planning when it is not one strict JSON object of that form or selects no replica; a `location` must be a JSON string or `null`, a name may not repeat within an object, and a region the instance configuration does not have is served elsewhere rather than rejected. A sink ignores it. See [Directed reads]({{< relref "docs/connectors/datastream/spanner" >}}#directed-reads) |
| `json-field-paths` | empty | Semicolon-separated field paths (image fields in `debezium`) whose `STRING` carriers map to Spanner JSON |
| `uuid-field-paths` | empty | Semicolon-separated field paths (image fields in `debezium`) whose `STRING` carriers map to native Spanner UUID |
| `generated-columns` | empty | Semicolon-separated top-level fields Spanner generates. Reads return them and writes omit them. In `full` and `upsert` each must belong to the declared primary key. In `debezium` name the image fields and declare key copies for the entire key, including those fields |
| `dialect` | `GOOGLE_STANDARD_SQL` | Database dialect; use `POSTGRESQL` for PostgreSQL `jsonb` values |
| `proto-type-names` | empty | Comma-separated `field-path:fully.qualified.Type` entries whose `BYTES` carriers map to Spanner PROTO |
| `enum-type-names` | empty | Comma-separated `field-path:fully.qualified.Type` entries whose `BIGINT` carriers map to Spanner ENUM |
| `scan.mode` | `bounded` | `bounded` reads one snapshot; `change-stream` emits a CDC changelog, unbounded unless `scan.bounded.timestamp-millis` is set, and makes the table source-only, so writing to it is rejected |
| `scan.change-stream.name` | **required in change-stream mode** | Change Stream whose generated read function supplies records |
| `scan.change-stream.changelog-mode` | **required in change-stream mode** | `full` emits retract rows from `NEW_ROW_AND_OLD_VALUES`; `upsert` emits keyed upserts from `NEW_ROW` or `NEW_ROW_AND_OLD_VALUES`. [`debezium`](#debezium-envelopes) emits one insert per mod from any capture type |
| `scan.change-stream.commit-timestamp-column` | *unset ⇒ no such column* | `upsert` change-stream mode only; a non-key `TIMESTAMP_LTZ(9)` physical column the source fills with the record's commit timestamp on every row, a key-only `DELETE` included. See [a delete's own coordinates](#a-deletes-own-coordinates) |
| `scan.change-stream.sequence-column` | *unset ⇒ no such column* | `upsert` change-stream mode only; a non-key `STRING` physical column the source fills with the record sequence on every row, a key-only `DELETE` included |
| `scan.change-stream.mod-number-column` | *unset ⇒ no such column* | `upsert` change-stream mode only; a non-key `INT` physical column the source fills with the mod's zero-based position in its record on every row, a key-only `DELETE` included |
| `scan.change-stream.debezium.key-prefix` | `key_` | `debezium` change-stream mode only; the prefix of the optional top-level copies of the primary-key fields, so `pk_` makes `pk_order_id` the copy of the image field `order_id`. Must not be blank. See [Debezium envelopes](#debezium-envelopes) |
| `scan.startup.mode` | `latest` | Fresh Change Streams start: `earliest`, `latest`, or `timestamp` |
| `scan.startup.timestamp-millis` | *unset* | Unix epoch milliseconds required only when startup mode is `timestamp` |
| `scan.resume-fallback.mode` | *unset ⇒ fail an expired restore* | Position used after discarding an expired restored ledger: `earliest`, `latest`, or `timestamp` |
| `scan.resume-fallback.timestamp-millis` | *unset* | Unix epoch milliseconds required only when resume-fallback mode is `timestamp` |
| `scan.bounded.timestamp-millis` | *unset ⇒ unbounded* | Unix epoch milliseconds of the last commit the Change Streams source reads before it finishes, inclusive. Requires `scan.mode = 'change-stream'`; a restore must keep the checkpointed value |
| `scan.change-stream.absent-retention-fallback` | `7 d` | Retention assumed when the Change Stream has no explicit retention row |
| `scan.change-stream.heartbeat-interval` | `2 s` | Change Streams service heartbeat interval, from one second through five minutes |
| `scan.max-concurrent-queries-per-subtask` | `8` | Maximum Change Streams partition queries opened concurrently by one source subtask |
| `scan.change-stream.partition-handoff` | `after-checkpoint` | When a child partition starts after its parents finish: `after-checkpoint` waits for a checkpoint taken after they finished, keeping one key's changes in commit order across a split or merge; `immediate` starts it at once |
| `scan.first-checkpoint-timeout` | `10 min` | How long the source waits for a completed checkpoint before it logs a warning: a child partition held this long starts without one, and once this long has passed since the source started, the source watermark follows current reader positions and a finished partition is final at once, until a checkpoint completes. Zero waits indefinitely, so a job without checkpointing then never starts a held child and does not advance its watermark before the source ends; a positive value must be at least 1 ms |
| `scan.index` | *unset ⇒ primary-key table read* | Secondary index used only by bounded scans; one canonical quoted or unquoted component in the configured schema, validated from live metadata when the job plans partitions |
| `scan.partition.max-partitions` | *unset* | Desired maximum partition count passed to Spanner as a hint |
| `scan.partition.size-bytes` | *unset* | Desired partition size passed to Spanner as a hint |
| `scan.max-rows-per-fetch` | *unset ⇒ builder default of 1,000 rows* | Maximum input rows one bounded-scan fetch hands to Flink's element queue |
| `scan.max-bytes-per-fetch` | *unset ⇒ builder default of 12 MiB* | Target maximum decoded logical field bytes one bounded-scan fetch hands to Flink's element queue. One oversized row is handed over alone |
| `scan.data-boost-enabled` | `false` | Whether scans use Data Boost compute |
| `scan.rpc-priority` | *unset ⇒ bounded Spanner default; Change Streams `HIGH`* | Priority of scan or Change Streams partition-query RPCs |
| `scan.timestamp-bound.read-timestamp` | *unset* | RFC 3339 snapshot timestamp; mutually exclusive with exact staleness |
| `scan.timestamp-bound.exact-staleness` | *unset ⇒ strong read* | Exact age of the snapshot; mutually exclusive with read timestamp |
| `scan.parallelism` | *unset ⇒ operator parallelism* | Flink's standard source parallelism override |
| `lookup.async` | `false` | Use asynchronous `readRowAsync` point reads, or `readAsync` for a [range](#lookup-behavior), instead of synchronous `readRow` or `read` |
| `lookup.cache` | `NONE` | Flink's standard lookup cache mode: `NONE`, `PARTIAL`, or `FULL`. See [Full lookup cache](#full-lookup-cache) |
| `lookup.max-retries` | `3` | Retries after the initial point or range read, for transient failures only |
| `lookup.partial-cache.expire-after-access` | *unset* | Flink's standard partial-cache access expiry |
| `lookup.partial-cache.expire-after-write` | *unset* | Flink's standard partial-cache write expiry |
| `lookup.partial-cache.cache-missing-key` | `true` | Whether partial cache records lookup misses |
| `lookup.partial-cache.max-rows` | *unset* | Maximum rows retained by the partial cache. The source rejects negative values at planning, regardless of cache mode |
| `lookup.full-cache.reload-strategy` | `PERIODIC` | Flink's standard full-cache reload strategy: `PERIODIC` or `TIMED` |
| `lookup.full-cache.periodic-reload.interval` | *unset* | Interval between periodic full-cache loads; required by `PERIODIC`, and at least 1 ms, because Flink schedules it in whole milliseconds |
| `lookup.full-cache.periodic-reload.schedule-mode` | `FIXED_DELAY` | Periodic schedule mode: `FIXED_DELAY` or `FIXED_RATE` |
| `lookup.full-cache.timed-reload.iso-time` | *unset* | Local ISO time of a timed full-cache load; required by `TIMED` |
| `lookup.full-cache.timed-reload.interval-in-days` | `1` | Days between timed full-cache loads |
| `sink.buffer-flush.max-cells` | `5000` | Maps to `maxBatchCells` |
| `sink.buffer-flush.max-mutations` | `500` | Maps to `maxBatchMutations` |
| `sink.buffer-flush.max-size` | `1 mb` | Maps to `maxBatchBytes` |
| `sink.rpc-priority` | *unset ⇒ Spanner treats it as `HIGH`* | Maps to `rpcPriority` |
| `sink.exclude-txn-from-change-streams` | `false` | Maps to `excludeTxnFromChangeStreams`; only a change stream whose `allow_txn_exclusion` option is true leaves the writes out |
| `sink.transaction-tag` | *unset ⇒ no tag* | Maps to `transactionTag` |
| `sink.batch-write.timeout` | `30 s` | Maps to `batchWriteTimeout`; bounds one complete `BatchWrite` attempt |
| `sink.recovery.initial-backoff` | `500 ms` | Maps to `recoveryInitialBackoff` |
| `sink.recovery.max-backoff` | `10 s` | Maps to `recoveryMaxBackoff` |
| `sink.recovery.max-attempts` | `10` | Maps to `recoveryMaxAttempts` |
| `sink.ordering-mode` | `none` | Maps to `orderingMode`: `per-key` applies changes to one row in the order the sink subtask received them, `none` does not order them within a request |
| `sink.parallelism` | *unset ⇒ operator parallelism* | Flink's standard sink parallelism override |

The sink options map directly onto the DataStream writer options; their validation limits are listed in the [Spanner reference]({{< relref "docs/reference/spanner" >}}#spannerwriteroptions).

### Former option keys

Releases up to 1.1.0 named five of these options with a `schema` prefix.
A catalog that stores a table as properties, such as Flink's Hive catalog for a generic table, loses an option under such a key without an error.
Flink rebuilds the table's options from those properties and drops every key it takes for part of the serialized table schema: every key starting with `schema.`, and from Flink 2.2 a bare `schema` too.
The options therefore have keys without the prefix, and each former key is still accepted as a deprecated key:

| Former key | Current key |
|---|---|
| `schema` | `named-schema` |
| `schema.json-field-paths` | `json-field-paths` |
| `schema.uuid-field-paths` | `uuid-field-paths` |
| `schema.proto-type-names` | `proto-type-names` |
| `schema.enum-type-names` | `enum-type-names` |

A former key keeps working in a `WITH` clause or an `OPTIONS` hint, and Flink logs a warning naming the current key when it reads one.
A table stored in such a catalog under a former key that Flink drops is read back without the option: without the named schema, writes and scans address the same-named table in the default schema, and without a marker, the column is written and read as its plain carrier type.
Recreate such a table with the current keys.
Setting one option under both its current and its former key is refused when a statement is planned, because Flink would read the current key and ignore the other.
An `OPTIONS` hint counts, because Flink merges it into the table's options: a hint overrides an option only under the key the table already sets, which for a `spanner` catalog table is the current key.
`generated-columns` arrived after 1.1.0 and has no former key, so `schema.generated-columns` is an unsupported option.
The `spanner` catalog sets the current keys, and the catalogs that keep a table's options as written, such as Flink's in-memory catalog, lose no key.

## Delivery guarantee

Both source modes are **at least once**.
The bounded source can replay one partition after recovery or when a reader is interrupted
mid-partition, while the Change Streams source can replay records at the inclusive checkpoint
timestamp.
The sink is **at-least-once**.
Replaying one upsert or delete is idempotent, while insert-only writes can fail on a replayed primary key.
The writer submits records as separate `BatchWrite` mutation groups, whose application order within one request is not guaranteed, so by default successive updates to the same key in one request do not provide a latest-input-value guarantee.
`'sink.ordering-mode' = 'per-key'` sends the batch before a change whose key it already holds, so each request carries a key at most once and the changes of a key are applied in the order the sink subtask received them, unless the service applies an attempt that timed out on the client after a later request.
It costs one request per change of a key changed repeatedly in a row, and it reads the table's primary key when the writer opens.
The writer cannot detect a changed primary key, so restart a `per-key` job after dropping its table and creating it again with another primary key.
The order kept is the order the sink subtask receives, so it is the changelog's order for a key only when every change of the key reaches one sink subtask.
They do when Flink shuffles the input by the PRIMARY KEY, which it does for an upsert changelog it materializes and when the sink's parallelism differs from the input's; an insert-only input carrying several rows per key at the same parallelism is not shuffled unless `table.exec.sink.keyed-shuffle` is `FORCE`.
The [DataStream page]({{< relref "docs/connectors/datastream/spanner" >}}#order-per-row) describes which changes the writer orders against a whole table, and the measured cost.

## Design decisions and testing

The Table connector composes the bounded source, Change Streams source, and sink implementations documented on the
[DataStream connector page]({{< relref "docs/connectors/datastream/spanner" >}}); its Table-only lookup behavior is documented above.
That page records the underlying design decisions, emulator deviations, and gated real-GCP coverage.

**A `DELETE` is partitioned DML only where that selects the same rows.**
[ADR-0231]({{< param BookRepo >}}/blob/main/docs/adr/0231-the-spanner-table-sink-runs-a-delete-as-partitioned-dml-where-it-selects-the-same-rows-and-by-key-otherwise.md)
records what has to be proved for that, why an `UPDATE` writes by key, and which statements are refused.
`SpannerRowLevelModificationITCase` runs all three statements against the emulator in both dialects.

**The catalog derives tables and never creates them.** It follows the read-only shape
[ADR-0168]({{< param BookRepo >}}/blob/main/docs/adr/0168-connector-catalogs-are-read-only-views-of-the-service-schema.md) records for every connector catalog, and
[ADR-0176]({{< param BookRepo >}}/blob/main/docs/adr/0176-the-spanner-catalog-maps-an-instances-databases-and-information-schema-to-flink-tables.md)
records the Spanner mapping: the `SPANNER_TYPE` grammar of both dialects, the `schema.table` naming,
and the answers for generated, hidden, PROTO and ENUM columns, views and change streams.
The catalog's unit tests drive it against an in-memory instance, including every listed name
resolving back to its table in both dialects. `SpannerCatalogITCase` then runs it through the
planner against the emulator in both dialects: listing, the type mapping, a write Spanner completes
with a generated column, a lookup join and an index hint on a named schema, a change-stream hint, and
PROTO and ENUM columns.
