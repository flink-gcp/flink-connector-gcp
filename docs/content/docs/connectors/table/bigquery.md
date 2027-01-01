---
title: Flink BigQuery Connector for the Table API and SQL
linkTitle: BigQuery
description: "Query and write BigQuery tables from Flink SQL: scans, lookup joins, a catalog, CDC upserts, exactly-once writes, and batch load jobs."
type: docs
weight: 10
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

# BigQuery SQL Connector

The `bigquery` connector provides a bounded [source](#source) for BigQuery tables and query results, and a [sink](#sink) for all three write methods through the module `flink-connector-gcp-bigquery`.
The sink also supports experimental [CDC ingestion](#change-data-capture): upserts and deletes with a declared primary key, using only the at-least-once default-stream write method.
A read-only [catalog](#catalog) resolves tables from the schemas BigQuery holds, so a statement can use them without a `CREATE TABLE`.
It maps onto the DataStream source and sink documented in
[BigQuery]({{< relref "docs/connectors/datastream/bigquery" >}}) — that page carries the design,
the delivery guarantees and the error handling; this one carries the DDL surface. Per-feature
status is in the module README.

`scan.parallelism` and `sink.parallelism` come from Flink's own `FactoryUtil` rather than from this
connector. There is no `format` option: a BigQuery row is structured and the DDL schema *is* the
schema, so the connector supplies its own `RowData` converter and serializer.

{{< sql-snippet file="flink/BigQueryTableReference.sql" tag="overview" >}}

A query source needs a billing project but no `dataset` or `table`:

{{< sql-snippet file="flink/BigQueryTableReference.sql" tag="query-source" >}}

## Getting the connector onto the classpath

Use `flink-sql-connector-gcp-bigquery`, an uber-jar built for exactly this: put it in Flink's `lib/`
directory, or add it with `ADD JAR` in the SQL client. It bundles `flink-connector-gcp-bigquery`
together with its whole runtime tree — the Storage Read API, Storage Write API and REST clients, the Cloud Storage
client, gRPC, protobuf, Avro, Guava, the Google auth and HTTP clients — which is 110 artifacts, not
a dependency list anyone wants to assemble by hand.

The plain `flink-connector-gcp-bigquery` jar works too, where the deployment already resolves
transitive dependencies. That is the right choice for a DataStream job built with Maven or Gradle —
and for one using the Avro serializer it is the only choice: `avro` is relocated inside the
uber-jar, so the `AvroRecordSerializationSchema` in it takes a relocated `IndexedRecord` that an ordinary job
cannot supply. None of that applies to SQL, where the connector supplies its own `RowData`
serializer.

### Relocation and shared APIs

Bundled *third-party* packages move under `io.github.flink.gcp.connector.bigquery.shaded.`,
so the versions of gRPC, protobuf, Guava, Jackson and Avro this connector needs cannot collide with
the ones a job, another connector, or Flink itself brings. That is the point of the artifact:
without it, a BigQuery job that also touches any other Google Cloud library becomes a
version-alignment exercise. The connector's own `io.github.flink.gcp.connector.bigquery` stays
where it is — it is this jar's public surface, and it is what the DDL's `connector` option resolves
through.

`com.github.luben.zstd`, the compression library `file-loads` staging uses by default, is *not*
relocated, because its native library works only under its original package name.
If another jar on the same classpath bundles it too, both use whichever classes are found first, so the two versions have to be compatible.

Six more third-party packages are deliberately *not* relocated, and none of them can collide in a way
that matters: `org.conscrypt`, which gRPC picks up reflectively as an optional TLS provider and
does without when it is unusable; and the annotation-only `javax.annotation`, `org.jspecify`,
`org.checkerframework`, `org.codehaus.mojo.animal_sniffer` and `android.annotation`, where a
duplicate class is inert because nothing ever invokes it. `javax.annotation` here is jsr305's
classes only — `javax.annotation-api`, the other artifact publishing into that package, is not
bundled ([#352]({{< param BookRepo >}}/issues/352)).

Two packages the jar references are not in it. `org.slf4j` is excluded deliberately: Flink's own
distribution provides it, and bundling it would be wrong either way round — relocated, the
connector's logging would bind to a copy no Flink log configuration reaches and go silent;
unrelocated, the jar would put a second `slf4j-api` on a classpath that already has one.
`org.apache.commons.logging` is absent because nothing in the tree brings it; the Apache HTTP
transport it belongs to is not the one the Google clients use by default, and it is left
unrelocated precisely so that a deployment that does reach it can supply commons-logging in `lib/`
in the ordinary way.

The shared lineage values `PhysicalResourceFacet` and `ResourceIdentifier` also retain their original package names so one listener can consume them across SQL connector jars.
See [Lineage]({{< relref "docs/connectors/lineage" >}}) for the class loader configuration and connector adoption status.

`io.grpc:grpc-netty-shaded` *is* relocated, which takes some care: gRPC ships it already relocated
once, having renamed its `META-INF/native/` libraries to match, because netty derives the native
library name from its own package at load time. Relocating those classes a second time therefore
means renaming the library files again in step. Leaving it alone was the obvious alternative and is
wrong — the jar would then be unable to share a classpath with `flink-sql-connector-gcp-pubsub`,
which bundles gRPC too. Sharing a `lib/` with it does work: of the 501 file entries the two jars
have in common (directory entries excluded), 497 are byte-identical, and the four that differ are
per-jar metadata Flink reads through `ServiceLoader`, which enumerates every copy — the manifest,
the `NOTICE`, and the two service files (measured 2026-08-08, one build of each jar). **Merging the two into one fat
jar is the case that does not work** — one connector's factory registration and one jar's `NOTICE`
would be shadowed, silently. Put them in `lib/`, or add each with its own `ADD JAR`. One consequence of relocating an already-relocated gRPC: netty's **system
property names** move with it, so a `-D` spelled `io.grpc.netty.shaded.io.netty.maxDirectMemory`
has no effect here — it has to carry the shaded prefix above.
Logger names move the same way: the JSON health-check warnings the Storage Write client logs come
from a logger under the shaded prefix, as
[Storage Write client health-check warnings]({{< relref "docs/connectors/datastream/bigquery" >}}#storage-write-client-health-check-warnings)
explains.

The jar is about 64 MB (measured 2026-08-06). The source uses the Storage Read API's Avro wire
format, but `google-cloud-bigquerystorage` also brings Apache Arrow and flatbuffers for the declined
Arrow path; together with netty those three are 3.2 MB, about 5% of the jar. They remain bundled
because the bundle is defined as "the runtime classpath" rather than as a hand-maintained list, and
a list is how a dependency gets silently dropped from a jar instead of failing a build.

### Credentials

The connector uses **application default credentials** when `service-account-key-file` is absent.
Set that option to a service-account JSON key-file path to use an explicit identity for every
BigQuery client and, under `file-loads`, for GCS staging too.

Only the path enters the job graph.
The file is read when runtime clients open, so it must exist at the same path on every JobManager
and TaskManager that can plan a read or run a source reader, sink writer or committer, including
after failover or rescaling.
Every copy at that path must contain the same service-account key; a query result created by one
identity might not be readable by another.
Only service-account JSON is accepted, and failures do not include the path or parser cause.
The option is rejected with either emulator endpoint because emulator connections are
credential-free.

`endpoint`, `rest-endpoint` and `sink.file-loads.staging-endpoint` send the table's clients to regional or Private Service Connect endpoints, one per API, over TLS with these credentials.
A configuration that would move only some of the clients a statement opens is refused when the statement is planned: a query or view source and a Storage API sink take `endpoint` and `rest-endpoint` together, a `file-loads` sink takes `rest-endpoint` and the staging endpoint together, and a direct table scan takes `endpoint`.
[Regional and private endpoints]({{< relref "docs/connectors/datastream/bigquery" >}}#regional-and-private-endpoints) covers the forms they take and what each moves.
An endpoint decides where the table's credentials are presented, so an `OPTIONS` hint that sets one, on a catalog table that carries a key file or under application-default credentials, sends that identity's access token to the host it names.
`table.dynamic-table-options.enabled = false`, set where users cannot change it in their session, refuses such hints on the tables a statement reads, but Flink 1.20.6 and 2.2.1 apply a hint on an `INSERT` target whatever the option's value, so a deployment that accepts statements from users it does not trust with that identity has to keep their hints from setting an endpoint on the tables they write to by other means, such as by checking their statements before they reach Flink.

### Licensing

`META-INF/NOTICE` inside the jar lists every bundled artifact grouped by licence, and
`META-INF/licenses/` carries the full text of each non-Apache-2.0 one — protobuf, gax, the Google
auth library, the ThreeTen backport and ThreeTen-Extra, RE2/J, animal-sniffer, the Checker
Framework qualifiers, the Stax2 API and JSON-java.

The prose of the NOTICE is human-written, in the module's `NOTICE.template`; the artifact lists are
generated into it from what Maven actually resolves, so a wrong licence grouping or a stale version
cannot be written at all. Each licence text has a pinned source — the artifact's own jar where one
ships a text, otherwise a curated URL matched to the bundled version — recorded with its sha256, so
a text that changes upstream fails the build instead of being shipped unreviewed. `just
update-notice <module>` regenerates both after a dependency change; `just check-notice <module>`
verifies, offline, that what is checked in still matches the bundle and the pins. Generic
licence-name URLs (`opensource.org`, `spdx.org`) are rejected as sources: they serve HTML pages or
bare templates, and the copyright holder is part of a BSD or MIT text.

## Lineage

The scan source and all three write methods expose FLIP-314 metadata, including a CDC sink on the default-stream path.
Flink owns the dataset's SQL catalog name.
The `gcp` facet separately identifies the configured BigQuery resource as `bigquery` / `{project}.{dataset}.{table}`, retaining those components with resource kind `bigquery-table`.
Projection and filter pushdown preserve that identity.

A direct scan reports the configured table.
With `scan.materialize-views`, it reports the explicitly named input table or view, without discovering underlying tables or reporting a materialized result.
A `scan.query` source retains its logical catalog dataset but has an empty physical-resource list, including when `scan.query-result-dataset` specifies where the query result lands.
Sink lineage names the output table, without adding internal streams, staging objects, temporary tables or jobs.
Extraction performs no authentication, client creation or RPC.

Flink 2.3 and 2.4 retain the physical-resource facet beside the planner's catalog name.
Flink 1.20 supports the connector metadata API, but does not automatically deliver it to FLIP-314 listeners.
See [Lineage]({{< relref "docs/connectors/lineage" >}}) for listener configuration and the distinction from OpenLineage-specific integration.

## Schema and type mapping

### Type mapping

A sink derives the BigQuery column type from the SQL declaration and uses that schema when it
creates a missing table.
A source reads the Storage Read API's Avro field by physical name and converts it to the declared
SQL type.
A hand-written DDL must therefore agree with the source table or query result because planning
does not fetch the live schema.
A [catalog](#catalog) table is derived from that schema instead; the last column gives the Flink
type each BigQuery column resolves to.

| Flink declaration | BigQuery source column | BigQuery sink column | Read back through the catalog as |
|---|---|---|---|
| `CHAR`, `VARCHAR`, `STRING` | `STRING`, `JSON` or `GEOGRAPHY` | `STRING`, or `JSON` / `GEOGRAPHY` when marked | `STRING` |
| `BOOLEAN` | `BOOL` | `BOOL` | `BOOLEAN` |
| `BINARY`, `VARBINARY`, `BYTES` | `BYTES` | `BYTES` | `BYTES` |
| `TINYINT`, `SMALLINT`, `INT`, `BIGINT` | `INT64` | `INT64` | `BIGINT` |
| `FLOAT`, `DOUBLE` | `FLOAT64` | `FLOAT64` | `DOUBLE` |
| `DECIMAL(p, s)` | A fitting `NUMERIC` or `BIGNUMERIC` value | `NUMERIC` when `s <= 9` and `p - s <= 29`; otherwise `BIGNUMERIC` | `DECIMAL(p, s)`; a `NUMERIC` without parameters as `DECIMAL(38, 9)`; a `BIGNUMERIC` without parameters or wider than 38 digits fails the lookup |
| `DATE` | `DATE` | `DATE` | `DATE` |
| `TIME(p)` | `TIME`; Flink 1.20 resolves SQL `p` to `0`, while 2.3 and newer retain it through `3` | `TIME`; the same Flink-version boundary applies | `TIME(3)` |
| `TIMESTAMP(p)` | `DATETIME`; `p > 6` is rejected | `DATETIME`; `p > 6` is rejected | `TIMESTAMP(6)` |
| `TIMESTAMP_LTZ(p)` | `TIMESTAMP`; `p > 6` is rejected | `TIMESTAMP`; `p > 6` is rejected | `TIMESTAMP_LTZ(6)` |
| `ROW` | `STRUCT`, recursively | `STRUCT`, recursively, or `JSON` when marked | `ROW`, recursively; a marked one as `STRING` |
| `` ROW<`start` DATE, `end` DATE> `` | `RANGE<DATE>`; source only | `STRUCT<start DATE, end DATE>` | The same `ROW` |
| `` ROW<`start` TIMESTAMP(p), `end` TIMESTAMP(p)> `` | `RANGE<DATETIME>`; source only | `STRUCT<start DATETIME, end DATETIME>` | The same `ROW`, at `p = 6` |
| `` ROW<`start` TIMESTAMP_LTZ(p), `end` TIMESTAMP_LTZ(p)> `` | `RANGE<TIMESTAMP>`; source only | `STRUCT<start TIMESTAMP, end TIMESTAMP>` | The same `ROW`, at `p = 6` |
| `ARRAY<T>` | `REPEATED T`; declarations may use nullable elements although BigQuery values contain none | `REPEATED T`; nested arrays and nullable element declarations are rejected | `ARRAY<T NOT NULL>` |
| `MAP<K, V>`, `MULTISET<T>` | `REPEATED STRUCT<key, value>` | `REPEATED STRUCT<key, value>` | `ARRAY<ROW<key, value> NOT NULL>` |
| `TIMESTAMP WITH TIME ZONE`, `INTERVAL`, `RAW`, `NULL`, structured and distinct types | rejected | rejected | A BigQuery `INTERVAL` column fails the lookup |

Unsupported Flink logical types are rejected on the client when the job graph is built.
A DDL that disguises BigQuery `INTERVAL` as a `ROW` is rejected from the live writer schema before
the first value is converted.
A source decimal that does not fit the declared precision fails the read rather than becoming
`NULL`.

#### `RANGE` is source-only

The Storage Read API represents `RANGE<T>` as a record with nullable `start` and `end` fields.
Declare that record as one of the three `ROW` shapes in the table above.
A null endpoint means that side is unbounded, while a null `ROW` means the range value itself is
null.

The sink does not infer `RANGE` from a two-field `ROW`.
The same declaration sent to a sink creates a BigQuery `STRUCT`, which keeps source and sink schema
derivation deterministic instead of guessing from field names.

#### `INTERVAL` remains unsupported

BigQuery returned `INTERVAL` as an undocumented Avro record containing months, days and
microseconds in a real-service measurement on 2026-08-13.
Flink divides intervals into a year-month value and a day-time value, so neither type can preserve
all three components.
Flink's internal day-time value is also measured in milliseconds and cannot preserve the observed
microseconds.

The source therefore rejects both Flink interval types and rejects declaring BigQuery `INTERVAL`
as a raw `ROW<months INT, days INT, microseconds BIGINT>`.
If the textual representation is sufficient, use a query source that casts the BigQuery interval
to `STRING` and declare that result column as Flink `STRING`.
The sink continues to reject interval declarations because it has no lossless BigQuery mapping.

#### `TIMESTAMP` is civil and `TIMESTAMP_LTZ` is an instant

`TIMESTAMP` is a wall-clock type, so it becomes BigQuery's `DATETIME`; `TIMESTAMP_LTZ` is an
instant, so it becomes `TIMESTAMP`. The GoogleCloudDataproc connector maps these the other way
round, which stores a wall-clock value as an instant and an instant as a wall-clock value. If you
are migrating from it, this is the row to check.

#### SQL `TIME` precision depends on the Flink version

BigQuery Storage Read returns `TIME` as Avro `time-micros`. Flink 1.20 resolves a SQL
declaration such as `TIME(3)` to `TIME(0)` before the connector sees the schema, so source and sink
SQL paths on that version carry only whole seconds. Flink 2.3 and newer retain the declared
precision and the connector preserves milliseconds through `TIME(3)`. Use a query source that casts
the value to `STRING` when fractional text must be preserved on Flink 1.20.

A catalog schema constructed programmatically can carry `TIME(1)` through `TIME(3)` to the
connector on every supported version, whose internal value stores milliseconds. The connector
rejects a programmatic precision above `3` rather than claiming it can preserve BigQuery's
microseconds.

#### Marked columns

`sink.json-field-paths` and `sink.geography-field-paths` name columns by dotted path — `payload`,
`event.body`, `the_map.value`. A map's key cannot be marked.

A marked `STRING` is passed through **verbatim and unvalidated**: malformed JSON or an invalid
geometry is a row-level error BigQuery reports, exactly as on the other write paths. A marked `ROW`
is different — it is rendered as JSON text rather than expanded into a `STRUCT`, so its columns
become object members. Strings are escaped, `BYTES` becomes base64, `DECIMAL` an unquoted number,
and the temporal types ISO-8601 strings. A `MULTISET` has no JSON form and is rejected, as is a map
with non-string keys. `GEOGRAPHY` may only mark a `STRING`: no structured value means a geometry to
BigQuery.

### Schema evolution

The two `sink.schema-update.*` options are accepted under every write method.
Whenever the connector reconciles rather than replaces a table schema, they select the same additive union rules: existing fields are not removed, reordered or retyped, new fields are added as `NULLABLE`, and `REPEATED` modes do not change.

`sink.derive-required-columns` and `sink.schema-update.allow-field-relaxation` operate at different stages.
The former changes the desired schema derived from the DDL: when enabled, a `NOT NULL` column becomes `REQUIRED`; when disabled, every non-repeated derived column is `NULLABLE`.
The latter permits the connector to relax an existing table column from `REQUIRED` to `NULLABLE` when the DDL-derived schema is nullable.
During additive reconciliation it never tightens a `NULLABLE` table column to `REQUIRED`, and a new `REQUIRED`-derived column is added to an existing table as `NULLABLE` because BigQuery cannot add required fields.
Changing `sink.derive-required-columns` alone therefore does not rewrite an existing table.

The selected write method decides when that union is applied.
`storage-api-at-least-once` rebuilds its default-stream writer after reconciling the table.
`storage-api-exactly-once` drains old-schema rows and reconnects the same buffered stream at the same next offset.
`file-loads` reconciles once per destination before loading each batch run or streaming checkpoint, then puts the reconciled schema on every load job.
For `file-loads`, `write-append` and `write-truncate-data` jobs also carry BigQuery's native schema-update options, `write-empty` relies on the connector's pre-load reconciliation, `write-truncate-data` preserves the live schema and constraints, and `write-truncate` replaces the table schema instead of reconciling it.

See [Schema evolution]({{< relref "docs/connectors/datastream/bigquery" >}}#schema-evolution) on the DataStream page for the nullability result table, failure behavior, propagation waits and serializer compatibility rules.

## Catalog

A `bigquery` catalog resolves tables from the schemas BigQuery already holds, so a statement reads or writes a table without a `CREATE TABLE`.
One catalog covers one project: its datasets are the catalog's databases, and the tables and views in them are the catalog's tables.
The catalog is read-only, like the JDBC connector's.

{{< sql-snippet file="flink/BigQueryTableReference.sql" tag="catalog" >}}

After `USE CATALOG bq`, `events` names `my-project.analytics.events`, and `staging.events` names the table of that name in the `staging` dataset.
`SHOW DATABASES`, `SHOW TABLES` and `DESCRIBE` list and describe what BigQuery holds.

### What a catalog table carries

A table the catalog resolves behaves as the equivalent hand-written `CREATE TABLE` would, for `SELECT` and `INSERT INTO` alike.

- **Options**: `connector`, `project`, `dataset` and `table`, plus the catalog's `service-account-key-file`, production endpoints (`endpoint` and `rest-endpoint`), emulator endpoints, `scan.parent-project` and `sink.parent-project` when those are set.
  When the catalog sets production endpoints, a `file-loads` statement over its table adds `sink.file-loads.staging-endpoint` in its hint, beside its staging path, since the staging bucket, and so its endpoint, is the statement's choice.
  Every other option is per statement, through an `OPTIONS` hint, which also overrides a carried value: `SELECT * FROM events /*+ OPTIONS('scan.row-restriction' = 'amount > 0') */`.
- **Schema**: each column resolves as the last column of the [type mapping](#type-mapping) gives, `REQUIRED` as `NOT NULL`, and BigQuery descriptions become the table and column comments.
  A sink-created table therefore reads back with the lossy cases that column names: an `INT` declaration as `BIGINT`, a `VARCHAR(n)` as `STRING`, and a `NOT NULL` as nullable unless `sink.derive-required-columns` made the column `REQUIRED`.
- **Primary key**: a BigQuery primary key becomes a `PRIMARY KEY ... NOT ENFORCED` whose columns are `NOT NULL`, as a primary key in Flink DDL makes them.
  A key column that holds a `NULL` all the same breaks that declaration, as it would for a hand-written table: BigQuery does not enforce the key.
  An upsert `INSERT INTO` takes the [CDC](#change-data-capture) path through a table created `LIKE` the catalog table with a sequence column added, since the catalog table has no column to carry the sequence a CDC sink requires.
  On Flink 2.3 a `NOT NULL` non-key column, which a `REQUIRED` one becomes, fails an input whose deletes carry the key alone ([FLINK-40477](https://issues.apache.org/jira/browse/FLINK-40477), [FLINK-40528](https://issues.apache.org/jira/browse/FLINK-40528)); [CDC](#change-data-capture) describes the hand-written table that avoids it.

A column the connector cannot carry fails the lookup, naming the table, the column path and the BigQuery type; the table never resolves with the column missing.
Those are `INTERVAL`, a `BIGNUMERIC` without parameters or wider than 38 digits, a `TIMESTAMP` finer than microseconds, and a type the client does not know, such as `FOREIGN`.
For those, a hand-written query source that casts the column, as [`INTERVAL` remains unsupported](#interval-remains-unsupported) describes, is the way to read the table.

`TIME` resolves as `TIME(3)`, the finest precision the source converts.
On Flink 1.20, `DESCRIBE` shows `TIME(3)` while queries treat the column as `TIME(0)`; the connector still receives milliseconds, as the [`TIME` note](#sql-time-precision-depends-on-the-flink-version) describes.

### Views

A logical or materialized view is listed by `SHOW TABLES` and resolves as a table, never as a Flink view: its definition is GoogleSQL, which Flink cannot expand.
`SHOW VIEWS` therefore lists nothing.
The view resolves with `scan.materialize-views` set, so a read runs a billed BigQuery query job and reads its result.
It also resolves with `scan.query-location`, which that job requires, set to the location of the view's dataset; the catalog reads it from the dataset when it resolves the view.
`scan.reuse-query-result-within` in a hint can adopt an earlier job's result instead; its conditions, and the stale result a redeploy under the same job name can read, are under [reusing the query job across a failover]({{< relref "docs/connectors/datastream/bigquery" >}}#reusing-the-query-job-across-a-failover).
Naming the view in a statement is the opt-in that the option otherwise asks for.
`INSERT INTO` a view plans like any table and then fails when BigQuery refuses the write.

### What the catalog leaves out

`CREATE`, `DROP` and `ALTER` of tables and databases through the catalog are refused; the sink's [table creation](#table-creation) and BigQuery itself create tables.
Time and range partitioning and clustering do not become Flink partition keys, for the reason `PARTITIONED BY` is [rejected](#design-decisions).
Table statistics are unknown to the planner: BigQuery's row count omits rows still in the streaming buffer, and the planner would ask for it again on every lookup.

`CREATE CATALOG` and `USE CATALOG` make no request and need no credentials.
A statement that names a catalog table asks BigQuery whether its dataset exists and fetches the table's metadata, and for a view fetches the dataset again for its location; the planner may look one table up more than once.
The dataset is read through its metadata view, which needs `bigquery.datasets.get` and, unlike the default view, no `bigquery.datasets.getIamPolicy` where the project enforces fine-grained dataset access controls.

### Catalog options

| Option | Required | Type | Meaning |
|---|---|---|---|
| `project` | yes | String | The project whose datasets are listed and whose tables resolve; carried as each table's `project` |
| `default-database` | yes | String | The dataset a table name without a database resolves against |
| `service-account-key-file` | no | String | A service-account JSON key-file path, read where the statement is planned and carried to every table; absent uses ADC. Rejected with either emulator endpoint |
| `endpoint` | no | String | A production Storage API endpoint, unused by the catalog itself and carried to every table for its rows; see the [destination options](#destination). Set together with `rest-endpoint` or not at all, and rejected with either emulator endpoint |
| `rest-endpoint` | no | String | A production BigQuery API (REST) endpoint, used over TLS with the catalog's credentials for its metadata requests and carried to every table. Set together with `endpoint` or not at all: either alone would send one half of the catalog to a global endpoint. Rejected with either emulator endpoint |
| `emulator-endpoint` | no | String | The emulator's gRPC endpoint as `host:port`, unused by the catalog itself and carried to every table for its rows |
| `emulator-rest-endpoint` | no | String | The emulator's REST endpoint as `host:port`, used for the catalog's metadata requests and carried to every table. The two endpoints are set together or not at all: either alone would send one half of the catalog to BigQuery itself |
| `scan.parent-project` | no | String | Carried to every table as the Storage Read billing project; see [Source options](#source-options) |
| `sink.parent-project` | no | String | Carried to every table as the project the sink's BigQuery jobs run in and are billed to; see [Sink options](#sink-options) |

A tuning option in `CREATE CATALOG` is rejected as unknown: a catalog-level default would apply to statements that never mention it.
The two parent projects are carried all the same, because a deployment, rather than a statement, usually decides them: they name the project that pays for the reads and jobs and in which the job's identity must be allowed to create them.
The keys are those of the table options they are carried as, and `project`, `default-database` and both parent projects are checked as resource-path components.

`sink.parent-project` takes effect only where the sink creates jobs.
That is an `INSERT INTO` whose hint selects `'sink.write-method' = 'file-loads'`, which reads the carried value each time the statement is planned, and a [CDC](#change-data-capture) table created `LIKE` a catalog table, which copies the value once, when it is created, and runs any maximum-staleness statements in that project until it is re-created.
Any other insert writes through the Storage Write API alone, creates no jobs, and is unaffected by the value.
Setting it on a catalog whose FILE_LOADS statements already run follows the rule for adopting the option on any table: the first value names the project their jobs have run in so far, and a later change is safe for a statement that restores from a checkpoint or savepoint only when that state was taken after the option was set, as [File loads]({{< relref "docs/connectors/datastream/bigquery" >}}#file-loads) describes.
A statement whose jobs ran in another project, such as one whose hint sets its own `service-account-key-file`, names that project in its hint when the catalog first sets the option, since a hint can replace the carried value but not remove it.

## Source

The source is bounded and insert-only. A direct source names `project`, `dataset`, and `table`.
`scan.query` switches to the query-result path, where either `project` or
`scan.parent-project` is required, and so is `scan.query-location`, as it is with
`scan.materialize-views`: the source looks its query job up by id, and a look-up that names no
location finds a job only in the `US` or `EU` multi-region. Projection
pushdown sends the planner's retained columns to the Storage Read session. It prunes
the direct table read and the generated SQL used to materialize a named view. A user-supplied query
is left unchanged, so projection prunes only its result-table read and does not reduce what the
query itself scans. A plan needing no output column retains the first physical column as a carrier;
the planner discards it above the source.

The source also accepts nested projection, so `SELECT r.a FROM t` reads the field `a` of the `ROW` column `r` rather than the whole column.
Storage Read returns `r` holding only `a`, and still returns `NULL` where `r` itself is `NULL`, so `r.a` reads `NULL` under a `NULL` row as Flink evaluates it.
Flink pushes nested paths only when the query has no `WHERE` clause.
Because every predicate stays with Flink (see below), a filtered query keeps a filtering step above the source, and the planner then pushes whole top-level columns: `SELECT r.a FROM t WHERE id = 1` reads all of `r`.
A path stops at a `ROW` that may be a BigQuery `RANGE`, one that declares only fields named `start` or `end`, because Storage Read cannot select a field of a `RANGE`; such a column is read whole.
A materialized view's generated SQL selects the path's top-level column, and the read session over its result then narrows the transfer to the nested field.
A table that declares a `NOT NULL` field under a nullable `ROW` reads whole columns on every Flink version, because Flink before 2.4 would type that field `NOT NULL` although its row may be `NULL`.
Flink 1.20 drops a `NOT NULL` that SQL DDL declares on a `ROW`'s field, so there this concerns only a table defined through the Table API.

The source also translates a conservative subset of SQL predicates into Storage Read row
restrictions.
The supported field-literal comparisons are:

| Column type | Operators |
|---|---|
| Integer, `DATE`, `DECIMAL`, `FLOAT`, `DOUBLE`, `BYTES` / `VARBINARY`, `BINARY(n)`, `TIME(0..3)`, `TIMESTAMP(0..6)`, `TIMESTAMP_LTZ(0..6)` | `=`, `<>`, `<`, `<=`, `>`, `>=` |
| `BOOLEAN` | `=`, `<>` |
| BigQuery `STRING` | `=` |

These types also support `IS NULL` and `IS NOT NULL`.
An `AND` can push a subset of its translatable necessary children, while an `OR` requires a necessary condition from every branch.
String inequality and ordered string comparisons are not translated.
Decimal and Flink `FLOAT` restrictions use weaker necessary bounds to cover declared-scale
rounding and BigQuery `FLOAT64`-to-Flink-`FLOAT` narrowing, respectively.
Temporal comparisons cover source-side truncation to the declared Flink precision.
For example, equality to `12:34:56.123` at precision 3 reads every BigQuery microsecond from `12:34:56.123000` through `12:34:56.123999`.
`TIMESTAMP(6)` and `TIMESTAMP_LTZ(6)` preserve BigQuery microseconds and use the literal directly.
Temporal literals must align with the declared precision and fit BigQuery's value range; other literals remain with Flink.
`TIMESTAMP` predicates use BigQuery `DATETIME` literals, while `TIMESTAMP_LTZ` predicates use UTC `TIMESTAMP` literals.
The source uses the precision the planner supplies: SQL `TIME(p)` resolves to `TIME(0)` on Flink 1.20, while Flink 2.3 and newer retain precision through 3.
A programmatically constructed catalog schema can retain `TIME(1..3)` on every supported version.
The source rejects `TIME` precision above 3 and timestamp precision above 6; these schemas cannot be read with residual filtering alone.
Binary literals preserve every byte, including empty and non-UTF-8 values, and ordered comparisons use unsigned lexicographic byte order.
A `BINARY(n)` declaration preserves the actual source bytes, including arrays shorter or longer than `n`; reading does not pad or truncate them.
Direct comparisons use the resolved literal bytes without resizing them to `n`.
A cast that remains in the predicate stays with Flink, while a constant cast that Flink folds can become a supported literal.
For example, with `b BINARY(2)`, `b = X'0080'` and `b < X'80'` are pushed, while `b = X'80'` retains an implicit cast and stays residual.
Both null predicates are supported regardless of length.

BigQuery `JSON` and `GEOGRAPHY` string equality is unsupported.
Planning does not fetch the BigQuery schema, so a Flink `STRING` declaration cannot identify an
unsupported `JSON` or `GEOGRAPHY` column before the Storage Read session is created; BigQuery can
reject the generated restriction at that point.
A collated `STRING` equality can admit additional rows, which the Flink residual removes.
A field of a `ROW` column follows the same matrix as a top-level column of its type, so `r.a > 3` becomes `` `r`.`a` > 3 ``.
BigQuery evaluates such a field as `NULL` under a `NULL` row, as Flink does, so `r.a IS NULL` also admits rows whose `r` is `NULL`.
A field stays with Flink when the path passes through a `ROW` that may be a BigQuery `RANGE`, or when a `NOT NULL` field follows a nullable one on the path, because Flink before 2.4 treats that field as never `NULL` while BigQuery reads `NULL` for it under a `NULL` row.
Fixed-length `CHAR` columns, other complex types, fields inside an `ARRAY` or `MAP`,
field-to-field comparisons, casts, and functions stay with Flink.
Every generated restriction is a necessary condition for the Flink predicate because residual
evaluation cannot recover a row BigQuery excluded.
Every translated predicate also remains above the source, so Flink rejects any returned row that
does not satisfy its own predicate semantics.
An accepted filter may have contributed only a best-effort necessary condition, such as the safe
children of a partially translatable `AND`; acceptance does not mean BigQuery evaluated the whole
filter.

`scan.row-restriction` remains the escape hatch for a BigQuery-native expression.
When both it and a translated SQL predicate are present, the connector parenthesizes them
separately and combines them with `AND`.
The connector admits each generated restriction only while the combined UTF-8 expression remains
within the Storage Read API's 1 MB limit.
Within an `AND`, the connector visits children in their original order, skips unsupported or oversized children, and still tries later children against the remaining budget.
An `OR` contributes only if every branch supplies a necessary condition and their combination fits; an `AND` inside a branch may contribute only its fitting children.
If an `OR` fails, its tentative conditions consume no budget for later filters.
The connector does not retry an earlier branch with fewer conditions to make a later branch fit.
Every original predicate remains with Flink for residual evaluation.

The connector selects the restriction before rendering its large literals, escaped identifiers, or compound text.
It counts UTF-8 bytes, escaping, operators, separators, and wrappers before allocating the final generated-text buffer.
The generated-text buffer uses space proportional to the admitted byte budget.
This does not impose a 1 MB heap limit on Flink's input expressions, traversal metadata, scalar conversion, or residual-filter lists.

Boolean condition selection and SQL text generation use iterative traversal, so their Java call-stack usage does not grow with predicate nesting.
Traversal state occupies heap space, and the UTF-8 budget still controls which conditions are pushed.
This does not guarantee arbitrary-depth SQL or Table API planning: Flink can fail while parsing or resolving an expression before it reaches the connector.
The measured planning boundaries and normalization behavior are recorded in [ADR-0100]({{< param BookRepo >}}/blob/main/docs/adr/0100-the-bigquery-table-source-maps-ddl-rows-onto-the-bounded-source.md#predicate-depth).

A table that requires a partition filter is read only when the source's restriction, the translated
predicates and `scan.row-restriction` combined, constrains its partitioning column, alone or joined
to other conditions with `AND`; joined to another column with `OR`, it is refused.
A translated `WHERE` condition that bounds the column, such as `event_ts >= <timestamp>`, or the
same condition in `scan.row-restriction`, satisfies it.
Without one, the job fails when the source starts, with BigQuery's message, which names the column,
as the cause.
The source exposes neither `_PARTITIONTIME` nor `_PARTITIONDATE` (BigQuery defines the latter only
for daily partitioning), so a table partitioned on ingestion time is read through
`scan.row-restriction`.
Rows the Storage Write API wrote recently can still have a NULL `_PARTITIONTIME`, and a restriction
on the pseudocolumn alone leaves them out without an error: measured on 2026-11-17, a read
restricted to a recent `_PARTITIONDATE` right after a default-stream write returned none of its two
rows.
The same read restricted to `_PARTITIONTIME` from two days earlier `OR _PARTITIONTIME IS NULL`
returned both, so a restriction such as
`_PARTITIONTIME >= TIMESTAMP '2026-11-01' OR _PARTITIONTIME IS NULL` keeps them; inside a `WITH`
clause or an `OPTIONS` hint its quotes are doubled:
`'_PARTITIONTIME >= TIMESTAMP ''2026-11-01'' OR _PARTITIONTIME IS NULL'`.

For `scan.query`, the configured query text is never rewritten; both explicit and generated
restrictions apply only when Storage Read reads the materialized result table.

### Limit pushdown

A statement whose `LIMIT` sits directly above the scan, such as `SELECT * FROM t LIMIT 10`, lets the scan stop before the end of the table.
An `OFFSET` is added to the limit the scan reads, and Flink skips the offset and applies the limit again to what the scan returns.
Which rows come back is not specified, as in SQL without `ORDER BY`.

Storage Read has no row limit, so the source stops each read stream at the limit itself:

- A limit of up to 100,000 rows, its offset included, is read from one stream. `scan.max-stream-count` and `scan.preferred-min-stream-count` do not apply to it, but a value an unlimited scan would refuse is still refused.
- A larger limit asks for the streams an unlimited scan would and stops each at the limit. Every stream can read up to the limit, so the scan reads every stream to its end when none holds more rows than that.

BigQuery sends rows in responses of its own size, so even a small limit receives at least one response.
BigQuery [charges](https://cloud.google.com/bigquery/pricing) for the data read before a stream is cancelled, which can include data it read but did not return.

The limit is pushed only when nothing stands between it and the scan.
Any `WHERE` predicate stays with Flink, even one that is also pushed as a row restriction, so a filtered statement reads as it would without a limit.
`ORDER BY`, `GROUP BY` and `DISTINCT` below the limit keep it with Flink too.
`scan.row-restriction` does not: BigQuery applies it before the source counts a row, so a limited scan of such a table stops at the limit.

For `scan.query`, or a view read through `scan.materialize-views`, the limit bounds only the read of the result.
The query itself is not rewritten and costs the same.

## Lookup

A `bigquery` table can be the dimension table of a lookup join (`JOIN dim FOR SYSTEM_TIME AS OF p.proc_time`) only under Flink's full cache, `lookup.cache = 'FULL'`.
The Storage Read API has no point read, and a read session or a query per probe row would cost far more than the row is worth, so a lookup join over a table without `'FULL'`, the default `'NONE'` and `'PARTIAL'` included, is refused while the statement is planned, with a message naming `lookup.cache`.
A scan of the same table ignores `lookup.cache`, although `'FULL'` still needs a valid reload schedule, which is checked when any statement over the table is planned.

The full cache loads the table into memory through the scan's own read and answers every lookup from that copy, so a cache hit reads nothing from BigQuery.
A load reads the columns the join uses and applies `scan.row-restriction`, `scan.parent-project`, `scan.max-records-per-fetch`, `scan.max-bytes-per-fetch` and `scan.retry.max-attempts` as a scan of the same table would.
It reads a table's storage directly: a table that sets `scan.query`, or `scan.materialize-views` to `true`, is refused as a lookup table, because every reload would otherwise run the query, or check for a view and materialize it, again.
A table that is not a view is looked up with `scan.materialize-views` left at `false` and without `scan.query-location`, `scan.query-result-dataset`, `scan.query-result-kms-key-name`, `scan.query-priority` and `scan.reuse-query-result-within`, and with `scan.query-opentelemetry-tracing.enabled` not set to `true`, since these apply only to an explicit query or to view materialization and are refused on a direct table read.

Each load creates one read session and reads it to the end, so every row of one load comes from one snapshot, the table as it was when the session was created, and the next load reads a newer one.
`scan.snapshot-time` is refused with `'FULL'`: every load would read the same instant until it left the table's time travel window, and the load would then fail.
A load asks for one read stream and reads it on one thread, whatever `scan.max-stream-count` and `scan.preferred-min-stream-count` ask of the scan, so a large table takes correspondingly long to load.
A read session lives six hours from its creation; a load that outlives its session fails, which fails the lookups that follow until the job restarts and loads again with a new session.

In streaming mode, a condition on the looked-up table that is not a lookup key and that holds before the join, such as a `WHERE` or `ON` condition of an inner join, reaches the source as it does for a scan, so a condition the [Source](#source) section translates narrows every load, and Flink still applies it to the cached rows.
A condition that holds only after the join, such as `d.n IS NULL` in the `WHERE` clause of a left join, which a padded row satisfies, is evaluated after the join and does not narrow the load.
In batch mode the planner keeps a condition that holds before the join on the join as well, so a load reads the whole table unless `scan.row-restriction` narrows it (both measured on Flink 2.2.1).
A lookup join on a Flink view that filters the table with a `WHERE` fails to plan, with an error that does not name the view as the cause ([FLINK-21478](https://issues.apache.org/jira/browse/FLINK-21478)); join the table itself and write the condition in the join's `ON` clause.
A table that requires a partition filter is loaded only under a restriction on its partitioning column, as it is scanned; `scan.row-restriction` supplies one in both modes.

Flink indexes the loaded rows by the join's lookup keys, so the table needs no primary key, and a key that matches several rows joins all of them.
A key may be any top-level column of a type whose Flink value equality agrees with SQL `=`: `STRING`, `CHAR`, `BOOLEAN`, `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `DECIMAL`, `BYTES`, `BINARY`, `DATE`, `TIME`, `TIMESTAMP` or `TIMESTAMP_LTZ`.
A temporal key matches at its declared precision: a `DATETIME` stored as `12:34:56.123456` and read as `TIMESTAMP(3)` matches a probe of `12:34:56.123`, as it would in a regular join.
`FLOAT` and `DOUBLE` keys are rejected at planning, because Java equality tells `-0.0` from `0.0` and matches `NaN` to itself, and so are `ARRAY`, `MAP`, `MULTISET` and `ROW` keys, whose binary and generic Flink forms do not compare equal.
A column compared through a cast, such as one cast to another precision, is not a lookup key; a join whose every equality is such a column is rejected.
A row with a null key value is never matched, as SQL equality requires.

`lookup.full-cache.reload-strategy` selects `PERIODIC`, which needs `lookup.full-cache.periodic-reload.interval`, or `TIMED`, which needs `lookup.full-cache.timed-reload.iso-time`.

The cost moves from lookups to loads.
Each cache instance reads the projected table once when the job starts and once per reload, and BigQuery meters each load as a scan reads ([bytes-read accounting]({{< relref "docs/connectors/datastream/bigquery" >}}#source)): by the bytes its `ReadRows` calls scan, so the columns the join uses decide the cost, and a failed or cancelled load still pays for what it read before it stopped.
Flink keeps one instance per lookup join on each TaskManager, shared by that join's subtasks, so a reload every ten minutes of a 2 GB projection joined on four TaskManagers reads about 1.15 TB a day.
The loading TaskManagers create the read sessions, so their credentials need `bigquery.readsessions.create` on the `scan.parent-project` as well as read access to the table.
While a reload builds its new copy, the old copy keeps serving lookups, so a reload briefly needs memory for both.
The first load blocks lookups until it completes.
If a load fails, Flink keeps no partial result and fails the lookups that follow, so the job restarts and loads again.
After a failed first load, though, Flink can answer the lookups made in the moment before it records the failure from the still-empty cache, as no match: an inner join drops those rows and a left join pads them with NULL, without an error ([#2225](https://github.com/flink-gcp/flink-connector-gcp/issues/2225), measured on Flink 2.2.1 and 1.20.5).
`FULL` pays off when the table is small enough to hold twice per TaskManager and its reload interval is long enough for the bytes it reads.
The loader runs with no Flink metric group, so the scan's `rowsRead` and `bytesRead` counters report nothing for it; each load logs its read session, rows, bytes and retried attempts instead, and Flink's own cache metrics report the load count and the latest load time.

## Sink

The non-CDC sink accepts insert-only input and writes one BigQuery table per Flink table.
It offers the default stream, buffered exactly-once streams, and FILE_LOADS without changing the physical SQL schema.
The [Table sink example]({{< relref "docs/examples/bigquery" >}}#table-sink) shows the option differences without repeating the job.

### Inserts only, unless CDC is enabled

Without `sink.cdc.enabled`, the changelog mode is insert-only. An updating query — an aggregation
without a window, a non-windowed join — is rejected when the plan is built, because BigQuery's
append-only write paths cannot express a retraction and appending the `-U` and `-D` rows as ordinary
ones would corrupt the table silently.

Setting `sink.cdc.enabled` to `true`, with a [sequence metadata column](#change-data-capture) in the
sink DDL, makes the sink answer an updating query with an upsert changelog instead, so the same
query plans; an insert-only query still gets insert-only. That path augments
each row with BigQuery's CDC pseudocolumns, and it carries its own restrictions — it runs on
`storage-api-at-least-once` and no other write method. See
[Change data capture](#change-data-capture).

### Flink 2.3 may demand ON CONFLICT

Flink 2.3 ([FLIP-558](https://cwiki.apache.org/confluence/display/FLINK/FLIP-558%3A+Improvements+to+SinkUpsertMaterializer+and+changelog+disorder)) refuses to plan an updating statement into a table with `sink.cdc.enabled` unless the PRIMARY KEY contains an upsert key the planner infers for the query, or the statement carries one of the `ON CONFLICT DO DEDUPLICATE`, `DO ERROR` or `DO NOTHING` clauses that Flink 2.3 introduces.
A query keyed by other columns, such as an aggregation written into a table keyed by its result, is refused, and so is one whose upsert key the planner cannot infer.
The refusal is the planner's, not this connector's: rows with different upsert keys that map to one primary key reach the sink in no defined order, and Flink 2.3 asks the statement to say what that should mean instead of materializing silently, as Flink 1.20 does.
An aggregation grouped by the key columns plans with no clause, and so does an insert-only statement, `INSERT INTO .. VALUES` included, because the sink answers an insert-only input with an insert-only changelog.
`ON CONFLICT DO DEDUPLICATE`, or the planner-wide `table.exec.sink.require-on-conflict = false`, plans a refused statement with the materialization Flink 1.20 uses; `DO ERROR` and `DO NOTHING` plan it only when every table the statement scans declares a watermark, while a lookup join's dimension table needs none (measured on 2.3.0).
Flink 2.4 keeps this check but turns the setting off by default, so it plans a statement with no clause as if it said `ON CONFLICT DO DEDUPLICATE`; set it to `true` to have the statement refused there too.
Flink 1.20 does not parse the clause, and ignores the setting.
All of this is streaming behaviour: in batch execution Flink 2.3 plans such a statement with no clause, and accepts an `ON CONFLICT` clause without watermarks but drops it, so the rows reach the sink with no materializer and the clause has no effect (measured on 2.3.0).

### Commit order of a table's rows

Under `storage-api-at-least-once`, a table's rows can commit in a different order from the one in which the sink subtask received them.
The writer keeps several append requests in flight, and when one fails it re-sends that request on a rebuilt stream writer after later requests may already have committed.
The failure has to be one the writer repairs, such as a transient error or a row-level rejection whose surviving rows it re-sends.
The job keeps running, and the re-send shows only in the writer's metrics, such as `appendRetries`, and its log.

The order matters to a reader that observes commits, and to a [CDC](#change-data-capture) table only where two changes of one key carry equal [sequences](#what-the-sequence-value-looks-like) or, in an Iceberg managed table, where a key's `DELETE` commits before its row.
BigQuery applies one primary key's changes by their sequence, whatever order they commit in, and falls back to ingestion time for equal ones; an [Iceberg managed table]({{< relref "docs/connectors/datastream/bigquery" >}}#iceberg-managed-tables) keeps no delete retention window, so a `DELETE` that arrives before its row is discarded there.
A reader can still depend on the commit order of any table: a query over `APPENDS` that keeps the row with the latest `_CHANGE_TIMESTAMP` per key, or a reader that resumes after the highest value it has seen and never returns for a row that lands behind it.

`'sink.ordering-mode' = 'per-table'` makes each sink subtask commit a table's append requests in the order it sent them, so no row commits ahead of a row the subtask received earlier and sent in an earlier request.
The writer then sends the table's next append request only after the previous one has committed, or after its failed rows have been re-sent or handed to the failure handler, so a table has one request in flight at a time.
That bounds a table's throughput per subtask to one round trip per request of up to `sink.default-stream.max-append-request-bytes`; raising that size is how a job with the mode on regains throughput.
Measured from a workstation far from the dataset's region, 50 MB into one table took about 24 s at the default 512 KiB against about 3 s without the mode, roughly eight times as long, and about 6 s at 8 MiB, roughly twice; ADR-0192 records the runs.
The order is the order one subtask received, so rows whose order matters must reach the same subtask: the changes of one key in a CDC table that Flink shuffles by its `PRIMARY KEY`, for example.
For a CDC table the mode also keeps one primary key out of a request twice, because BigQuery falls back to ingestion time for two changes of a key whose [sequences](#what-the-sequence-value-looks-like) are equal, and, measured without a sequence, the first of a key's changes in one request won over the later ones every time.
Equal sequences are not only a source's choice: Flink's `ChangelogNormalize`, which Flink 1.20 always plans after an upsert source and Flink 2.x plans when the query reads a metadata column, filters on a non-key column or aggregates, completes a key-only `DELETE` from the last row it holds, so the delete carries the sequence of the change it deletes.
The Bigtable selected-cell and Spanner Change Streams sources can instead fill physical columns with a change's commit coordinates, a delete included, which on Flink 2.x keeps that operator out of a query that reads no metadata column ([Bigtable]({{< relref "docs/connectors/table/bigtable" >}}#a-deletes-own-commit-time), [Spanner]({{< relref "docs/connectors/table/spanner" >}}#a-deletes-own-coordinates)).
The writer reads the table's primary key when it opens the table and sends the pending request before a row whose key it already holds, so such changes commit in the order the subtask received them.
A key changed in quick succession therefore costs one request per change; 200 changes of one key took about 34 s from the same workstation, about 0.17 s per change.
The Table API writes every key type BigQuery accepts in an encoding the writer compares exactly, so only a repeated key ends a request early, with two exceptions.
A `STRING` key column the table declares with a collation makes every row its own request and logs a warning when the sink opens the table.
A `DECIMAL` key with a larger scale than an existing table's parameterized `NUMERIC` or `BIGNUMERIC` key column, such as `DECIMAL(6, 3)` into `NUMERIC(6, 2)`, is rounded by BigQuery, so a row whose value has more fractional digits than the column keeps goes in a request of its own; a table the sink creates takes the Flink type's scale and never meets this.
The writer keeps the key it read for as long as the table stays open, and a table the sink creates again after it was dropped gets the DDL's `PRIMARY KEY`, which is the one the writer holds.
A key changed on the BigQuery table while the job runs can go unseen until the job restarts, and requests are split by the old key until then; [Change data capture](#change-data-capture) says how to change one.
An attempt that timed out on the client can still be committed by the service after a later request, and a restart re-sends the rows written since the last completed checkpoint after the ones that had already landed, in the order the replay delivers them; in a CDC table, BigQuery applies a key's change with the larger sequence, and by default keeps a delete for 48 hours to resolve one that arrives out of order, except in an [Iceberg managed table]({{< relref "docs/connectors/datastream/bigquery" >}}#iceberg-managed-tables), which keeps none.

The option belongs to `storage-api-at-least-once` and is rejected with the other two write methods.
`storage-api-exactly-once` appends with offsets, so a failed append cannot be overtaken by a later one, and `file-loads` makes rows visible one checkpoint commit at a time, the finest order it offers.
[ADR-0192]({{< param BookRepo >}}/blob/main/docs/adr/0192-the-bigquery-default-stream-keeps-arrival-order-per-table-on-opt-in.md) records the decision and why Pub/Sub and Cloud Tasks take no such option.

### Column default values

A BigQuery column that declares a default expression receives it when the DDL leaves the column
out.
The sink's row schema is the DDL's physical columns, and BigQuery fills a column absent from it with
its default under either write method that appends through the Storage Write API.

A column the DDL declares receives `NULL` for a `NULL` value, or no elements in an `ARRAY`, `MAP` or
`MULTISET` column, unless
`sink.default-stream.missing-value-interpretation`, or `sink.buffered-stream.missing-value-interpretation`
under `storage-api-exactly-once`, is `default-value`, which writes the column's default expression
instead.
The matching `missing-value-interpretations` option maps named columns to `null-value` or
`default-value` and takes precedence.
A name matches a physical column ignoring case, and a name that matches none fails the sink when it
is planned.
Every `NULL` the sink writes to such a column takes the default, and so does an empty `ARRAY`, `MAP`
or `MULTISET`, which the row carries as no elements, as it does a `NULL` one.
Under [change data capture](#change-data-capture), an `UPSERT` replaces the whole row, so a column
it carries no value for takes its default on every upsert.
[Column default values]({{< relref "docs/connectors/datastream/bigquery" >}}#column-default-values)
on the DataStream page describes when BigQuery evaluates the expression.

## Change data capture

Experimental ([#706]({{< param BookRepo >}}/issues/706)), with the DataStream CDC surface it maps
onto: the feature's shape may still move with the upstream question, and a `sink.cdc.*` option
moves with it at a minor release with a release-notes entry — the promise the options class
carries.

Set `sink.cdc.enabled` to `true` to consume a Flink upsert changelog and write BigQuery `UPSERT`
and `DELETE` mutations through the Storage Write API default stream.
The option defaults to `false`, is rejected with `storage-api-exactly-once` or `file-loads`, and
requires the sink DDL to declare a `PRIMARY KEY ... NOT ENFORCED` and one
[sequence metadata column](#what-the-sequence-value-looks-like).
Under the default `create-if-needed`, the sink creates a missing table's schema and BigQuery
primary key through the Tables API.
Set `sink.cdc.max-staleness` when the sink should also manage that CDC policy, or set
`sink.cdc.clear-max-staleness=true` to remove a previous value.
Leaving both unset means that maximum staleness is unmanaged.
`INFORMATION_SCHEMA.TABLE_OPTIONS` exposes a never-set value as absent and a value cleared with
`NULL` as a zero interval; the sink accepts both as disabled.
BigQuery silently dropped `maxStaleness` through all three measured Tables API write methods on
2026-08-14, so the sink applies a configured value through `ALTER TABLE` and verifies it through
`INFORMATION_SCHEMA.TABLE_OPTIONS` before opening the first writer.
That optional path needs `bigquery.jobs.create` and table-update permission and submits metadata
query jobs; leaving both maximum-staleness options unset submits none.
The jobs run in the destination's project unless `sink.parent-project` names another, which then
needs the job permission instead; a table created `LIKE` a [catalog](#catalog-options) table copies
the catalog's value.
The default `sink.cdc.table-reconciliation=verify-only` checks existing tables without modifying
an unlabeled table.
Select `reconcile` to adopt an existing table and converge maximum staleness plus the connector
provisioning label.
Managing that label requires table-update permission even when maximum staleness is unmanaged;
the label-only path submits no query job.
Reconciliation never changes the primary key, partitioning, clustering, or schema.
`sink.create-disposition=create-never` still permits verification or reconciliation of an existing
table; it only denies creation when the table is missing.

The two options combine as follows:

| `sink.create-disposition` | `verify-only` (default) | `reconcile` |
|---|---|---|
| `create-if-needed` | Create a missing table; verify an existing table | Create a missing table; converge an existing table |
| `create-never` | Fail if the table is missing; verify an existing table | Fail if the table is missing; converge an existing table |

`verify-only` does not start adoption or drift repair.
If a table carries the matching connector-owned pending label, either policy resumes that partial
attempt, which may apply the required maximum-staleness DDL before completing the label.

The sink never changes a table's primary key, so an operator changes one with the job stopped,
because the writer can keep the old key until it restarts
([Commit order of a table's rows](#commit-order-of-a-tables-rows)).
The DDL's `PRIMARY KEY` changes with it: a declared key that differs from the table's fails the sink
when it opens the table.
A provisioning label on the table names the old key too.
A completed label, which `verify-only` refuses, makes the first start after the change run with
`reconcile`, which moves the label to the new key.
A pending label, left by an interrupted provisioning or repair, is refused under either policy, so
the sink completes it, by running the job with the old key, before the key changes.

See
[ADR-0112]({{< param BookRepo >}}/blob/main/docs/adr/0112-bigquery-cdc-auto-creation-combines-the-tables-api-with-verified-ddl.md)
for the service evidence, recovery protocol, and ownership boundary.

`INSERT` and `UPDATE_AFTER` become `UPSERT`, while `DELETE` becomes `DELETE`.
`UPDATE_BEFORE` is rejected instead of being guessed to be a delete, because an ordinary update
also carries an update-before row.
A primary-key change must therefore reach the sink as `DELETE` for the old key followed by
`INSERT` or `UPDATE_AFTER` for the new key.
Delete rows serialize only the declared primary-key fields, so a key-only delete does not need
values for `REQUIRED` non-key BigQuery columns.

On Flink 2.3, two Flink bugs fixed in 2.4.0 affect a key-only delete, whose non-key columns
are null.
Flink's not-null enforcer checks those columns and fails the job when the table declares one of them
`NOT NULL` ([FLINK-40477](https://issues.apache.org/jira/browse/FLINK-40477)); setting
`table.exec.sink.not-null-enforcer` to `DROP`, as the error suggests, drops the delete instead, so
the row is never deleted.
A projection between the source and the sink also evaluates its expressions over those columns,
which can fail the job when the source declares one of them `NOT NULL`
([FLINK-40528](https://issues.apache.org/jira/browse/FLINK-40528)).
Declare the non-key columns nullable, in this table and in the source table, when the input's
deletes carry the key alone.
A nullable declaration does not by itself change an existing `REQUIRED` BigQuery column, which a
key-only delete needs no value for, but a table the sink creates derives the column as `NULLABLE`.
A [catalog](#catalog) table carries `REQUIRED` over to Flink as `NOT NULL`, so write such an input
through a hand-written table that declares those columns nullable.

A CDC sink requires sequence metadata: exactly one of these writable metadata columns must appear
in the sink DDL, and a CDC table without one fails during planning.

| Metadata key | Data type | Meaning |
|---|---|---|
| `change-sequence-number` | `STRING` | An already formatted BigQuery `_CHANGE_SEQUENCE_NUMBER`: one to four slash-separated hexadecimal sections, each at most 16 digits |
| `debezium-source-properties` | `MAP<STRING, STRING>` | The Debezium format's source metadata map, normally forwarded from a source column declared `METADATA FROM 'value.source.properties' VIRTUAL`; built-in profiles accept `connector=postgresql`, `connector=mysql`, `connector=TiCDC`, `connector=spanner`, and `connector=bigtable` |
| `spanner-change-sequence` | `ROW<commit_timestamp TIMESTAMP_LTZ(9), record_sequence STRING, mod_number INT>` | The typed ordering metadata of one Spanner change-stream mod, normally forwarded from the native Spanner source's `commit-timestamp`, `sequence`, and `mod-number` metadata columns |

Writable metadata is appended to the runtime row by Flink and is not part of the physical
BigQuery schema.
Selecting more than one sequence source fails during planning.
Every emitted row must supply a non-null valid value; missing or invalid values enter the
configured row-failure path.
Flink fills a column an `INSERT` column list leaves out with `NULL`, so such a list must name the
sequence column, and one that leaves it out fails during planning.
An `INSERT` without a column list writes every column.

Without a sequence, BigQuery orders one primary key's changes by the time it ingests them, and its
[CDC documentation](https://docs.cloud.google.com/bigquery/docs/change-data-capture#manage_custom_ordering)
warns that this "might not be sufficient" for frequent upserts to one key.
Under the default ordering mode the sink does not make that time follow the order it received the
changes in, and measured against the service the first of a key's changes won when they shared an
append request, and in 22 of 30 keys also when they were in two requests sent back to back
([ADR-0193]({{< param BookRepo >}}/blob/main/docs/adr/0193-bigquery-cdc-writes-require-a-change-sequence-number.md)).
`'sink.ordering-mode' = 'per-table'` orders only what one subtask has in flight, at a round trip
per change of a key, and nothing across a restart or a rescale.

A Debezium-format source supplies its sequence through `debezium-source-properties` (a Debezium
Avro changelog needs the bridge described [below](#what-the-sequence-value-looks-like)).
Any other source supplies, through `change-sequence-number`, a value taken where each change is
made that never repeats for one primary key and grows with each of its changes, such as the
source's commit time in nanoseconds or an increasing ID.
A clock read in the pipeline, such as `NOW()` or `CURRENT_TIMESTAMP`, orders changes by when they
reached it, repeats within its precision, and restarts with the job, so it is not a sequence.
A value that repeats for one key, a constant above all, orders nothing: BigQuery applies two changes
of one key with equal sequences in ingestion order, which the sink keeps only per subtask under
`'sink.ordering-mode' = 'per-table'`, and not for an append that timed out on the client and
commits late (see [Commit order of a table's rows](#commit-order-of-a-tables-rows)).

A [catalog](#catalog) table has no column to carry the sequence, so a CDC write to it goes through a
table created `LIKE` it with the sequence column added:

{{< sql-snippet file="flink/BigQueryTableReference.sql" tag="catalog-cdc-sequence" >}}

`LIKE` copies the catalog table's `NOT NULL` columns, which a `REQUIRED` BigQuery column becomes, so
on Flink 2.3 an input whose deletes carry the key alone still needs the hand-written table
described above.

### What the sequence value looks like

Whichever route supplies it, the sink writes one string into BigQuery's `_CHANGE_SEQUENCE_NUMBER`
pseudocolumn, and every built-in profile writes each section as exactly 16 uppercase hexadecimal
digits:

```text
17306D33FB84D440/0000000000000001/0000000000000000
```

BigQuery accepts one to four sections separated by `/`, each at most 16 hexadecimal characters in
either case, spanning `0/0/0/0` to
`FFFFFFFFFFFFFFFF/FFFFFFFFFFFFFFFF/FFFFFFFFFFFFFFFF/FFFFFFFFFFFFFFFF`.
It compares the first section, and the next one only when the previous sections are equal.
Each section is compared as an unsigned number rather than as text, so a shorter section is the
smaller value: `FFF/B` precedes `FFF/ABC`.
The profiles pad to a fixed width anyway, which makes the strings sort identically whether a reader,
a log search, or BigQuery compares them.
A query that builds its own sequence formats each part the same way: `LPAD(HEX(id), 16, '0')` for a
non-negative increasing `BIGINT` ID, whose negative values would sort above every positive one, and
for a `TIMESTAMP_LTZ(9)` commit time the four-section expression of the
[Bigtable selected-cell example]({{< relref "docs/examples/bigtable" >}}#replicating-a-selected-cell-into-bigquery),
which keeps minutes since the epoch in a section of their own because Flink's `TIMESTAMPDIFF`
returns an `INT` that a count of seconds outgrows in 2038.

The pseudocolumn is write-only.
It travels with the append request and never becomes a table column, so no query reads it back;
project any ordering value a reader needs into an ordinary column as well.

The formatted route is immediately usable when the query can construct or forward a valid
sequence:

{{< sql-snippet file="flink/BigQueryTableReference.sql" tag="formatted-cdc-sequence" >}}

Flink's Debezium JSON format exposes connector-specific ordering fields through
`value.source.properties` when it is used as a value format, while its Debezium Avro format does
not retain those fields in the produced changelog.
The [Kafka-to-BigQuery CDC examples]({{< relref "docs/examples/bigquery" >}}#cdc-examples-by-source-connector)
separate PostgreSQL, MySQL, TiCDC, and Spanner ordering contracts.
The PostgreSQL and MySQL sections show how to retain a complete Avro envelope in DataStream and
hand it to either API, while the TiCDC section reads its JSON envelope through `debezium-json`,
which retains `value.source.properties` and needs no such bridge.

This page shows Kafka only to make Flink's `value.source.properties` hand-off explicit; this
repository does not ship a Kafka connector.
The BigQuery sink owns the public `debezium-source-properties` name because it is writable sink
metadata, while `value.source.properties` remains owned by the source format.
Connector profiles choose ordering fields from that map instead of falling back to `ts_ms`, which
can collide for changes in the same millisecond.

The PostgreSQL profile parses Debezium's `sequence` JSON array as the nullable last committed LSN
and required current LSN.
It writes both positions as two fixed-width unsigned 64-bit hexadecimal sections and verifies the
current position against `lsn` when that property is non-null.
A `sequence` of `["16","17"]` becomes `0000000000000010/0000000000000011`, and a snapshot row,
whose last committed position is null, becomes `0000000000000000/0000000000000010`.
Missing, malformed, or contradictory values fail the row through the configured failure handler.
DataStream applications can apply the same parser to a source-properties map with
`DebeziumPostgreSqlCdcSequenceNumberProvider`.
A replay of the same source event produces the same sequence, while a later position from the same
logical replication slot produces a larger sequence.

PostgreSQL primary failover therefore requires Debezium to continue from the same preserved and
synchronized logical replication slot.
Follow the
[Debezium PostgreSQL failover guidance](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
when configuring that slot.
A recreated slot or any transition that loses LSN continuity is unsupported because the source
metadata carries no ordering epoch that could distinguish the new LSN history.

The MySQL profile encodes four fixed-width unsigned hexadecimal sections: the configured source
UUID epoch, GTID transaction id, binlog event position, and zero-based row within that event.
Configure `sink.cdc.debezium-mysql.source-uuids` with the initial server UUID and append each
non-interleaved failover UUID in causal order.
Flink list options use semicolons, so a failover list is written as
`'sink.cdc.debezium-mysql.source-uuids' = '24bc7850-2c16-11e6-a073-0242ac110002;3e11fa47-71ca-11e1-9e33-c80aa9429562'`.
Never edit or reorder existing entries, because their positions define stable ordering epochs.
Initial snapshot rows use epoch zero and are safe only when loading an empty destination; ad hoc
snapshots into a populated target are unsupported.
A snapshot row is therefore `0000000000000000/0000000000000000/0000000000000000/0000000000000000`,
while the first configured UUID's GTID transaction 16 at binlog position 1081, row 2, becomes
`0000000000000001/0000000000000010/0000000000000439/0000000000000002`.
Streaming rows require an untagged single-source `UUID:transaction_id` GTID plus `pos` and `row`.
DataStream applications can use `DebeziumMySqlCdcSequenceNumberProvider` with the same ordered
UUID list.

### MySQL topology support

The profile has these topology boundaries:

| MySQL topology | Status | Ordering requirement |
|---|---|---|
| One source UUID | Supported | The UUID remains the only configured epoch |
| Non-interleaved failover to a new source UUID | Supported | Append the new UUID before consuming its events; no event from an earlier UUID may follow |
| Interleaved or multi-source GTID history | Unsupported | The source map has no causal epoch that can order concurrent or returning SIDs |
| Group Replication primary change | Unsupported | Group transactions retain one group UUID, so the source map does not identify a primary epoch |
| Group Replication multi-primary | Unsupported | Members reserve separate GTID transaction-number blocks, which do not provide a group-wide ordering coordinate |

Tagged GTIDs, multi-source GTID sets, incremental snapshots, unknown UUIDs, and malformed
coordinates fail explicitly.
Interleaved histories and Group Replication cannot be detected from every individual source map,
so applications must not send those topologies to this profile.
Group Replication can become supportable if MySQL and Debezium can expose a durable group-wide
ordering coordinate in source metadata.
Until then, use `change-sequence-number` with an application-provided total order for that topology.

### TiCDC commit timestamp oracle values

TiCDC emits TiDB row changes in a Debezium-compatible envelope whose source map carries
`connector=TiCDC`, the numeric `commit_ts`, and `cluster_id`.
Both TiDB fields are present from TiCDC v8.0.0 onwards.
The profile writes the commit timestamp oracle value as one fixed-width unsigned 64-bit
hexadecimal section, and rejects a missing, non-numeric, zero, or overflowing value.
A `commit_ts` of `449574614268182531` becomes `063D35BACF7D0003`; the next logical counter within
that same millisecond becomes `063D35BACF7D0004`, and the next physical millisecond
`063D35BAD0410001`.
The single section is what makes those two neighbours distinguishable at all.
It never substitutes the source object's `ts_ms`, which truncates that same timestamp oracle value
to milliseconds and so cannot order two transactions committed within one millisecond.
DataStream applications can apply the same encoding to a source-properties map with
`TiCdcSequenceNumberProvider`.

A commit TSO orders every transaction within one TiDB cluster, and it is read from the change log
rather than assigned by the process encoding it, so it survives a TiCDC process or node failover.
This profile therefore needs no failover epoch and no equivalent of the MySQL source-UUID list.
Configure `sink.cdc.ticdc.cluster-id` with the `cluster_id` the changefeed reports, and a row
change from any other cluster fails through the configured failure handler rather than being
ordered against an unrelated oracle.
That identifier is TiCDC's own cluster ID rather than TiDB's: it defaults to `default` and follows
`^[a-zA-Z0-9]+(-[a-zA-Z0-9]+)*$`, so give each TiCDC cluster its own before routing more than one
of them into one table.
Row changes of one transaction share its commit TSO and therefore its sequence, so the commit TSO
is not a unique total order over events.
TiDB writes each key at most once per transaction, but TiCDC splits an UPDATE that modifies a
primary or unique key into a DELETE and an INSERT, which is the default for every sink except
MySQL.
A transaction that moves one key's value onto another key, such as a primary-key swap, therefore
emits both a DELETE and an INSERT for one BigQuery primary key at one sequence, and BigQuery
resolves that pair by ingestion time rather than by TiCDC's emission order.
Applications that admit such transactions must supply their own tie-breaker through
`change-sequence-number` or a custom `CdcSequenceNumberProvider`.
See [TiCDC's UPDATE splitting behavior](https://docs.pingcap.com/tidb/stable/ticdc-split-update-behavior/)
for the transactions that produce a split.

This profile covers row changes only.
Which other events reach the topic depends on the TiCDC deployment rather than on this connector.
Before TiDB v9.0.0, TiCDC's classic architecture sends row changes only in this protocol, ignoring
DDL and watermark events, while its new architecture sends both from TiCDC v8.5.4-release.1.
From TiDB v9.0.0 that new architecture is the only one, so DDL events always reach the topic.
Watermark events additionally require the changefeed to set `enable-tidb-extension=true`.
Neither carries a row to write, and neither is a shape Flink's `debezium-json` format can
deserialize, so a topic carrying them needs `value.debezium-json.ignore-parse-errors` or a
changefeed that does not produce them.
Before v9.0.0 the two architectures are separate deployments, so which one is running is a
question for whoever operates the changefeed rather than something the topic reveals.
TiCDC provides no initial snapshot stream, so a populated destination needs a separate initial
load, taken at the changefeed's start timestamp.

### Spanner commit timestamps, record sequences, and mod numbers

Spanner reaches this sink through two routes that share one ordering contract.
Both encode three fixed-width unsigned 64-bit hexadecimal sections: the commit timestamp in
nanoseconds since the epoch, the record sequence within the transaction, and the mod number within
the change record.
A change committed at `2022-12-13T18:18:51.785Z`, first in its transaction and first in its record,
becomes `17306D33FB84D440/0000000000000001/0000000000000000`; the record after it in that
transaction becomes `…/0000000000000002/0000000000000000`, and the second mod of the first record
`…/0000000000000001/0000000000000001`.

Debezium's Spanner connector supplies those coordinates as `ts_ns`, `sequence`, and `mod_number`
under `connector=spanner`.
`ts_ns` inside the `source` object is Debezium's rendering of the Spanner commit timestamp, and it
keeps the nanoseconds `ts_ms` would truncate.
The identically named field beside `source` in the payload is the connector's own processing time
and never reaches a source-properties map.
DataStream applications can apply the same parser with `DebeziumSpannerCdcSequenceNumberProvider`.

The native Change Streams source of this repository already exposes those coordinates as typed
metadata, so it uses `spanner-change-sequence` instead and needs no Debezium-shaped map.
Forward the source's `commit-timestamp`, `sequence`, and `mod-number` metadata columns into that
row.
Declare the commit-timestamp column as `TIMESTAMP_LTZ(9)`: a watermark declaration forces precision
3, and a millisecond-truncated commit timestamp makes two changes of one key within one millisecond
compare equal on their first section.
DataStream applications reading the native source call `SpannerCdcSequenceNumber.of(...)` with the
same three values.
Both routes produce the same sequence for the same change; a record sequence is compared
numerically, so Spanner's zero-padded form and Debezium's unpadded form agree.

Missing, negative, non-numeric, and overflowing values fail through the configured failure handler.
The profile never substitutes a processing timestamp.
That matters because Debezium's Spanner connector writes low-watermark stamps into the same data
change topic when `gcp.spanner.low-watermark.enabled` is set: they carry `op` `m`, no row, and a
`source` object whose record sequence and mod number are absent and whose timestamps Debezium fills
from the connector's own clock.
This profile rejects such a record rather than ordering rows against that clock, and the example
adapter below rejects it one step earlier on its unsupported operation.
Leave that option at its default `false`, or give the reading job a failure policy for those
records, because Flink's `debezium-json` format cannot deserialize a row-less envelope either.
The profile needs no configuration, because Spanner assigns commit timestamps itself and a
change-stream reader inherits that order without a failover epoch.

The three sections order every record of one transaction, and order two transactions whose commit
timestamps differ.
Spanner assigns [distinct commit timestamps to transactions that write overlapping sets of
fields](https://cloud.google.com/spanner/docs/commit-timestamp), so repeated changes to one set of
columns are ordered by the first section alone.
Two transactions that write *disjoint* fields may share a commit timestamp, and a record sequence
counts within its own transaction rather than across transactions, so a pair like that can encode
to one sequence.
BigQuery then resolves it by ingestion order, in the same way it resolves the PostgreSQL profile's
shared LSN and the TiCDC profile's shared commit TSO.
A workload that updates one row from two transactions touching different columns, and that needs
those two ordered, must supply its own total order through `change-sequence-number` or a custom
`CdcSequenceNumberProvider`.

The `snapshot` property is ignored: the Spanner connector streams a change stream and has no
snapshot phase whose value could select a different ordering.

### Bigtable commit timestamps and tie breakers

The `bigtable` profile orders the
[Debezium-compatible records]({{< relref "docs/connectors/table/bigtable" >}}#debezium-records) of
this repository's Bigtable Change Streams source, whose `source` row carries `connector=bigtable`,
the commit timestamp as `ts_ns` and the service's tie breaker as `tie_breaker`.
Debezium itself has no Bigtable connector, so no other producer writes this profile.
It encodes four fixed-width unsigned 64-bit hexadecimal sections: minutes since the epoch, the
second within the minute, the nanosecond within the second, and the tie breaker plus 2^31, which
keeps the signed tie breaker's order in an unsigned section.
They are the sections the
[selected-cell replica example]({{< relref "docs/examples/bigtable" >}}#replicating-a-selected-cell-into-bigquery)
builds in SQL from the native `commit-timestamp` and `tie-breaker` values, so one mutation's
coordinates produce the same sequence on either route.
The routes can still differ for a delete on Flink 1.20.
There the native route's `ChangelogNormalize` gives a key-only delete the sequence of the change it
deletes, and drops the first delete of a key it holds no row for; this profile reads the delete's
own `source`.
A mutation committed at `2026-12-20T01:02:03.123456789Z` with tie breaker `-4` becomes
`0000000001C92F9E/0000000000000003/00000000075BCD15/000000007FFFFFFC`.

`ts_ns` inside `source` is the commit time; the `ts_ns` beside `source` is processing time and never
reaches a source-properties map.
Flink's `debezium-json` format exposes the map as `value.source.properties`; its
`debezium-avro-confluent` reader does not, so an Avro consumer copies `connector`, `ts_ns` and
`tie_breaker` from the full record's `source` into a map.
DataStream applications apply the same encoding with `DebeziumBigtableCdcSequenceNumberProvider`.
A missing, negative, non-numeric or overflowing `ts_ns`, and a `tie_breaker` outside the 32-bit
signed range, fail through the configured failure handler.
The profile needs no configuration, since Bigtable assigns both coordinates.

## Options

Every connector-owned runtime option maps onto the DataStream API, which stays the source of
truth; destination components are assembled together, and `scan.parent-project` overrides the
`project` fallback passed to `parentProject(...)`.
Flink's `scan.parallelism` and `sink.parallelism` configure the corresponding runtime provider
instead.
Except for the documented `project` fallback into `scan.parent-project`, leaving an optional
runtime option out of the DDL leaves its setter uncalled, so its default is whatever the connector
or SDK already uses. The full list of defaults is in the
[configuration reference]({{< relref "docs/reference/bigquery" >}}).

### Destination

| Option | Type | Maps to |
|---|---|---|
| `project` | String | The project part of `table(...)`; also the source billing project unless `scan.parent-project` overrides it. Required for sinks and direct sources; a query source may instead set `scan.parent-project` |
| `dataset` | String | The dataset part of `table(...)`; required for a sink or direct table source, unused by a query source |
| `table` | String | The table part of `table(...)`; required for a sink or direct table source. One SQL table writes to one BigQuery table: per-record routing has no SQL surface and stays on the DataStream API |
| `endpoint` | String | `endpoint(...)`, a production endpoint for the Storage Read and Write API, such as `bigquerystorage.us-central1.rep.googleapis.com`, reached over TLS with the table's credentials; `host`, `host:port`, `https://host` or `https://host:port`, with port 443 when it is left out. A query or view source and a Storage API sink require `rest-endpoint` beside it; a `file-loads` sink accepts it only beside `rest-endpoint` and `sink.file-loads.staging-endpoint`, and it has no effect there. *Unset ⇒ `bigquerystorage.googleapis.com`*. Rejected with either emulator endpoint. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/bigquery" >}}#regional-and-private-endpoints) |
| `rest-endpoint` | String | `restEndpoint(...)`, a production endpoint for the BigQuery API (REST), such as `bigquery.us-central1.rep.googleapis.com`, for source query/view materialization, sink table metadata and CDC tables, and `file-loads` jobs. Written as `endpoint` is. A query or view source and a Storage API sink require `endpoint` beside it, and a `file-loads` sink requires `sink.file-loads.staging-endpoint`. A direct table scan makes no REST call and leaves it unused, but refuses it without `endpoint`. Rejected with either emulator endpoint. *Unset ⇒ `bigquery.googleapis.com`* |
| `emulator-endpoint` | String | `emulatorEndpoint(...)`, the Storage Read or Write API's gRPC endpoint as `host:port`. Parsed when the statement is planned, so a malformed value fails on the client in either direction, and the rejection names `emulator-endpoint` — the key written in the DDL. Refused outright under `file-loads`, before its shape is looked at |
| `emulator-rest-endpoint` | String | `emulatorRestEndpoint(...)`, used for source query/view materialization and sink table metadata. Separate because BigQuery serves the two transports on different ports. Parsed and refused on the same terms as `emulator-endpoint`, under its own name. A direct table source leaves it unused — one `WITH` clause serves both directions — but a malformed value is still rejected |
| `service-account-key-file` | String | `serviceAccountKeyFile(...)`; a service-account JSON key-file path loaded on JobManagers and TaskManagers at runtime. Absent uses ADC; rejected with either emulator endpoint |

### Source options

| Option | Type | Maps to |
|---|---|---|
| `scan.parent-project` | String | `parentProject(...)`; the project that owns and is billed for the Storage Read session. *Unset ⇒ `project`*. Set it independently when the table belongs to another project, such as a public dataset |
| `scan.query` | String | `query(...)`; reads the query's result instead of the configured table |
| `scan.materialize-views` | Boolean | `materializeViews()`; checks a configured table name and materializes it when it is a logical or materialized view. Cannot be combined with `scan.query` |
| `scan.query-location` | String | `queryLocation(...)`; required with `scan.query` or `scan.materialize-views`, and refused on a direct table read |
| `scan.query-result-dataset` | String | `queryResultDataset(...)`; query or view materialization only. Absent uses BigQuery's anonymous dataset |
| `scan.query-result-kms-key-name` | String | `queryResultKmsKeyName(...)`; query or view materialization only. The Cloud KMS key that encrypts the result, in the result dataset or the anonymous one |
| `scan.query-priority` | Enum | `queryPriority(...)` — `interactive` (default) or `batch`; query or view materialization only |
| `scan.reuse-query-result-within` | Duration | `reuseQueryResultWithin(...)`; query or view materialization only |
| `scan.query-opentelemetry-tracing.enabled` | Boolean | `enableQueryOpenTelemetryTracing()`: the client library records [OpenTelemetry spans]({{< relref "docs/connectors/datastream/bigquery" >}}#opentelemetry-tracing) for the REST calls that run `scan.query` or `scan.materialize-views` into the JobManager's global instance, which an OpenTelemetry Java agent attached to the JobManager provides. *Unset ⇒ no spans*. `true` is refused on a direct table read, which makes no REST call, and in `flink-sql-connector-gcp-bigquery`, which relocates the OpenTelemetry API so that no agent can reach the instance its client would record into |
| `scan.row-restriction` | String | `rowRestriction(...)`; a BigQuery filter expression without the `WHERE` keyword. Combined with a translated SQL predicate using parenthesized `AND` |
| `scan.snapshot-time` | String | `snapshotTime(...)`; an ISO-8601 instant for a direct table read, incompatible with query or view materialization |
| `scan.max-stream-count` | Integer | `maxStreamCount(...)`; not applied to a scan whose [pushed limit](#limit-pushdown) is read from one stream |
| `scan.preferred-min-stream-count` | Integer | `preferredMinStreamCount(...)`; not applied to a scan whose [pushed limit](#limit-pushdown) is read from one stream |
| `scan.max-records-per-fetch` | Integer | `maxRecordsPerFetch(...)` |
| `scan.max-bytes-per-fetch` | MemorySize | `maxBytesPerFetch(...)` |
| `scan.retry.max-attempts` | Integer | `retryMaxAttempts(...)` |
| `scan.parallelism` | Integer | The bounded source's parallelism (Flink's own option) |

### Lookup options

These are Flink's standard lookup options; a lookup join over the table needs `lookup.cache = 'FULL'` ([Lookup](#lookup)).

| Option | Default | Meaning |
|---|---|---|
| `lookup.cache` | `NONE` | Flink's standard lookup cache mode; a lookup join requires `FULL`. A scan ignores the option, but `FULL` still needs a valid reload schedule |
| `lookup.full-cache.reload-strategy` | `PERIODIC` | Flink's standard full-cache reload strategy: `PERIODIC` or `TIMED` |
| `lookup.full-cache.periodic-reload.interval` | *unset* | Interval between periodic full-cache loads; required by `PERIODIC`, and at least 1 ms, because Flink schedules it in whole milliseconds |
| `lookup.full-cache.periodic-reload.schedule-mode` | `FIXED_DELAY` | Periodic schedule mode: `FIXED_DELAY` or `FIXED_RATE` |
| `lookup.full-cache.timed-reload.iso-time` | *unset* | Local ISO time of a timed full-cache load; required by `TIMED` |
| `lookup.full-cache.timed-reload.interval-in-days` | `1` | Days between timed full-cache loads |

### Sink options

| Option | Type | Maps to |
|---|---|---|
| `sink.write-method` | Enum | `writeMethod(...)` — `storage-api-at-least-once`, `storage-api-exactly-once` or `file-loads`. Each carries its own tuning family below (`sink.ordering-mode` belongs to the `storage-api-at-least-once` one), and a key of a family this option does not select is rejected rather than ignored |
| `sink.cdc.enabled` | Boolean | Enables BigQuery CDC mutations through `cdcOptions(...)`. Defaults to `false`; requires `storage-api-at-least-once`, a declared primary key and a sequence metadata column |
| `sink.cdc.debezium-mysql.source-uuids` | List&lt;String&gt; | Ordered MySQL GTID source UUIDs. The append-only order assigns failover epochs for the Debezium MySQL sequence profile |
| `sink.cdc.ticdc.cluster-id` | String | The TiCDC cluster ID whose commit timestamp oracle values order this table, as the changefeed reports it in `cluster_id`. A row change reporting another cluster is rejected rather than ordered against an unrelated oracle. TiCDC defaults this identifier to `default` |
| `sink.cdc.max-staleness` | Duration | `CdcTableOptions.maxStaleness(...)`. Absent means that the property is unmanaged |
| `sink.cdc.clear-max-staleness` | Boolean | `CdcTableOptions.clearMaxStaleness()`. Explicitly removes a previous value and is mutually exclusive with `sink.cdc.max-staleness` |
| `sink.cdc.table-reconciliation` | Enum | `cdcTableReconciliationPolicy(...)` — `verify-only` (default) or `reconcile`. Selects whether an existing table is only checked or has managed mutable CDC properties converged |
| `sink.create-disposition` | Enum | `createDisposition(...)` — `create-if-needed` or `create-never`. This controls only whether a missing table may be created; existing-table handling is independent |
| `sink.location` | String | `location(...)` |
| `sink.parent-project` | String | `parentProject(...)`; the project the sink's BigQuery jobs run in and are billed to: `file-loads` load, copy and query jobs, and the CDC maximum-staleness statements. *Unset ⇒ `file-loads` uses the project the client library resolves (the key file's with `service-account-key-file`), CDC the table's `project`*. Accepted under every write method; Storage Write API writes create no jobs, so it has no effect on them |
| `sink.opentelemetry-tracing.enabled` | Boolean | `enableOpenTelemetryTracing()`: the client library records [OpenTelemetry spans]({{< relref "docs/connectors/datastream/bigquery" >}}#opentelemetry-tracing) for the sink's REST calls into the TaskManager's global instance, which an OpenTelemetry Java agent attached to the TaskManagers provides. *Unset ⇒ no spans*. Refused in `flink-sql-connector-gcp-bigquery`, which relocates the OpenTelemetry API so that no agent can reach the instance its client would record into |
| `sink.schema-update.allow-new-fields` | Boolean | `SchemaUpdateOptions.allowNewFields()`. Accepted under every write method; their reconciliation boundaries differ as described under [Schema evolution](#schema-evolution) |
| `sink.schema-update.allow-field-relaxation` | Boolean | `SchemaUpdateOptions.allowFieldRelaxation()`. Accepted under every write method; BigQuery's native load/query option applies to `write-append` and `write-truncate-data`, while the connector also reconciles `file-loads` tables before `write-empty` jobs |
| `sink.derive-required-columns` | Boolean | Derives a `REQUIRED` column from a `NOT NULL` one; off, every derived column is `NULLABLE` |
| `sink.json-field-paths` | List&lt;String&gt; | Derives the named columns as BigQuery `JSON` |
| `sink.geography-field-paths` | List&lt;String&gt; | Derives the named columns as BigQuery `GEOGRAPHY` |
| `sink.parallelism` | Integer | The sink's parallelism (Flink's own option) |

### Table creation

Setting any one of these builds a `TableCreateOptions`; the rest stay at the connector's defaults.
Partitioning and clustering apply **only when the sink creates the table** — an existing table is
never repartitioned or reclustered by them, whatever the DDL says.

They do not *authorize* creation: `sink.create-disposition` does, and it defaults to
`create-if-needed`, so the settings alone configure the table an unconfigured DDL already creates.
Setting any of them beside an explicit `create-never` is rejected.

`sink.table-create.require-partition-filter` makes BigQuery refuse a query on a created table that
does not filter on its partitioning column, or on the `_PARTITIONTIME` pseudocolumn for a table
partitioned on ingestion time.
The sink's own writes need no such filter, under every write method, while this connector's
source does, as [above](#source) describes.
On ingestion-time partitioning, rows the Storage Write API methods wrote recently can still have a
NULL `_PARTITIONTIME`, and a query or a read that should include them filters with
`_PARTITIONTIME IS NULL` as well.
An existing table keeps its own requirement.
With `sink.cdc.enabled`, `'true'` is rejected when the table is planned: a query that has to merge
a CDC table's unapplied upserts prunes no partitions, so BigQuery would refuse it even with a
filter.
The DataStream page's
[Table auto-creation]({{< relref "docs/connectors/datastream/bigquery" >}}#table-auto-creation)
gives the measurement.

`sink.table-create.description` and `sink.table-create.labels` set the created table's description
and labels; an existing table keeps its own.
A label BigQuery rejects fails the job when the table is created, not when the DDL is planned.

`sink.table-create.kms-key-name` encrypts a created table with a customer-managed Cloud KMS key.
An existing table keeps its own encryption, except under `write-truncate` in the two cases the
DataStream page lists.
`file-loads` states the destination's own key on the jobs that fill its temporary tables and on
every job that truncates a table, so `write-truncate` does not reset a destination with a
customer-managed key to the default encryption.
The DataStream page's
[Customer-managed encryption keys]({{< relref "docs/connectors/datastream/bigquery" >}}#customer-managed-encryption-keys)
covers which key applies where, including the staged Cloud Storage objects.
Column `COMMENT`s in the DDL do not become BigQuery column descriptions.

A column BigQuery could not use is rejected at plan time rather than at the first record: one the
table does not declare, a partitioning column that is not `TIMESTAMP`, `TIMESTAMP_LTZ` or `DATE`,
an `hour` granularity over a `DATE` column (a `DATE` column has day, month and year granularity
only), and a repeated or nested clustering column — BigQuery clusters on top-level, non-repeated
columns of a scalar type, which an array, map, multiset or row column is not. Which *scalar* types
are clusterable is left to the service: that list has grown before, and a stale copy here would
refuse a table BigQuery would have created.

| Option | Type | Maps to |
|---|---|---|
| `sink.table-create.time-partitioning.type` | Enum | `TableCreateOptions.timePartitioning(...)` — `hour`, `day`, `month` or `year` |
| `sink.table-create.time-partitioning.field` | String | The `TIMESTAMP`, `TIMESTAMP_LTZ` or `DATE` column to partition on; a `DATE` column takes no `hour` granularity. Left out, the table is partitioned on **ingestion time** — the case `PARTITIONED BY` could not express. Requires the granularity above |
| `sink.table-create.time-partitioning.expiration` | Duration | `TableCreateOptions.timePartitioningExpiration(...)`. Requires the granularity above |
| `sink.table-create.require-partition-filter` | Boolean | `TableCreateOptions.requirePartitionFilter(...)`. `true` requires the granularity above and is rejected with `sink.cdc.enabled` |
| `sink.table-create.clustered-fields` | List&lt;String&gt; | `TableCreateOptions.clusteredFields(...)`, in precedence order; BigQuery takes at most four top-level columns |
| `sink.table-create.description` | String | `TableCreateOptions.description(...)` |
| `sink.table-create.labels` | Map | `TableCreateOptions.labels(...)`, written `'key1:value1,key2:value2'`. The key `flink_gcp_cdc` is reserved for CDC table provisioning |
| `sink.table-create.kms-key-name` | String | `TableCreateOptions.kmsKeyName(...)`, the Cloud KMS key's resource name. Encrypts a created table. Under `file-loads`, the jobs that fill temporary tables state the destination's own key, which is this one only for a table the sink created |

### Sink tuning — `storage-api-at-least-once`

Setting any one of these builds a `DefaultStreamOptions`; the rest stay at the connector's
defaults.

| Option | Type | Maps to |
|---|---|---|
| `sink.default-stream.max-append-request-bytes` | MemorySize | `maxAppendRequestBytes(...)` |
| `sink.default-stream.recovery.initial-backoff` | Duration | `recoveryInitialBackoff(...)` |
| `sink.default-stream.recovery.max-backoff` | Duration | `recoveryMaxBackoff(...)` |
| `sink.default-stream.recovery.max-attempts` | Integer | `recoveryMaxAttempts(...)` |
| `sink.default-stream.retry.initial-delay` | Duration | `retryInitialDelay(...)` |
| `sink.default-stream.retry.delay-multiplier` | Double | `retryDelayMultiplier(...)` |
| `sink.default-stream.retry.max-delay` | Duration | `retryMaxDelay(...)` |
| `sink.default-stream.retry.max-attempts` | Integer | `retryMaxAttempts(...)` |
| `sink.default-stream.retry.max-duration` | Duration | `maxRetryDuration(...)` |
| `sink.default-stream.max-inflight-requests` | Integer | `maxInflightRequests(...)` |
| `sink.default-stream.max-inflight-bytes` | MemorySize | `maxInflightBytes(...)` |
| `sink.default-stream.min-connections-per-region` | Integer | `minConnectionsPerRegion(...)` |
| `sink.default-stream.max-connections-per-region` | Integer | `maxConnectionsPerRegion(...)` |
| `sink.default-stream.destination-idle-timeout` | Duration | `destinationIdleTimeout(...)` |
| `sink.default-stream.flush-interval` | Duration | `flushInterval(...)` |
| `sink.default-stream.metrics.per-destination` | Boolean | `perDestinationMetrics(...)` |
| `sink.ordering-mode` | Enum: `none`, `per-table` | `orderingMode(...)` |
| `sink.default-stream.missing-value-interpretation` | Enum: `null-value`, `default-value` | `missingValueInterpretation(...)` |
| `sink.default-stream.missing-value-interpretations` | Map: column name to `null-value` or `default-value` | `missingValueInterpretations(...)` |

### Sink tuning — `storage-api-exactly-once`

The connector's own `BufferedStreamOptions`, which this write method **requires**. Unlike the
family above, a DDL that selects the write method and sets none of these still gets one, with every
knob at its default — so there is no key to remember beside `sink.write-method`.

Worth knowing before the first run of a job that auto-creates its table: each writer subtask creates
the stream itself, and on a missing table each one attempts the creation. Against BigQuery's
per-table metadata quota that is a race — measured at parallelism 10, and again by racing sixteen
creations directly, where the service answered HTTP 403 `rateLimitExceeded`, *"Exceeded rate limits:
too many table update operations for this table"*. The connector retries the creation itself within
`sink.buffered-stream.recovery.*`, so losing the race costs a backoff rather than the job. The
budget is still finite, so on a very large cluster the cheaper answer is to skip the race: create
the table first and use `'sink.create-disposition' = 'create-never'`, or cap `sink.parallelism` for
the run that creates it.

There is no connection-pool group here: unlike the default-stream path, these appenders never enter
the SDK's connection pool, so there is nothing for its sizing knobs to size.

| Option | Type | Maps to |
|---|---|---|
| `sink.buffered-stream.max-append-request-bytes` | MemorySize | `maxAppendRequestBytes(...)` |
| `sink.buffered-stream.destination-idle-timeout` | Duration | `destinationIdleTimeout(...)` |
| `sink.buffered-stream.recovery.initial-backoff` | Duration | `recoveryInitialBackoff(...)` |
| `sink.buffered-stream.recovery.max-backoff` | Duration | `recoveryMaxBackoff(...)` |
| `sink.buffered-stream.recovery.max-attempts` | Integer | `recoveryMaxAttempts(...)` |
| `sink.buffered-stream.retry.initial-delay` | Duration | `retryInitialDelay(...)` |
| `sink.buffered-stream.retry.delay-multiplier` | Double | `retryDelayMultiplier(...)` |
| `sink.buffered-stream.retry.max-delay` | Duration | `retryMaxDelay(...)` |
| `sink.buffered-stream.retry.max-attempts` | Integer | `retryMaxAttempts(...)` |
| `sink.buffered-stream.retry.max-duration` | Duration | `maxRetryDuration(...)` |
| `sink.buffered-stream.missing-value-interpretation` | Enum: `null-value`, `default-value` | `missingValueInterpretation(...)` |
| `sink.buffered-stream.missing-value-interpretations` | Map: column name to `null-value` or `default-value` | `missingValueInterpretations(...)` |

### Sink tuning — `file-loads`

The connector's own `FileLoadsOptions`, which this write method **requires**. So is
`sink.file-loads.staging-path`: it is the one *conditionally* required key on this page — no
default, and required by the write method rather than by the connector — and leaving it out under
`file-loads` is rejected when the plan is built, naming the key.

| Option | Type | Maps to |
|---|---|---|
| `sink.file-loads.staging-path` | String | `stagingPath(...)` — `gs://bucket` or `gs://bucket/prefix`. **Required** under this write method |
| `sink.file-loads.staging-endpoint` | String | `stagingEndpoint(...)`, a production Cloud Storage endpoint, such as `storage.us-central1.rep.googleapis.com`, for the staged files' uploads and deletion, written as `endpoint` is. Requires `rest-endpoint`. With it set, staged files are deleted one request per object, because regional endpoints refuse batch requests. *Unset ⇒ `storage.googleapis.com`*. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/bigquery" >}}#regional-and-private-endpoints) |
| `sink.file-loads.temp-dataset` | String | `tempDataset(...)`, holding leaf, intermediate and aggregate temporary tables when a load is too large for one job or replacement rows span staging formats. It must share the final destination's BigQuery location. Absent, each destination table's own dataset |
| `sink.file-loads.temp-table-expiration` | Duration | `tempTableExpiration(...)`, how long a temporary table lives after a commit attempt creates or extends it; at least 1 hour. A table that expires before a retry is created and filled again from the staged files. Absent, 1 day |
| `sink.file-loads.write-disposition` | Enum | `writeDisposition(...)` — `write-append`, `write-truncate`, `write-truncate-data` or `write-empty`. `write-truncate-data` preserves the existing table schema and constraints. Streaming execution accepts `write-append` only, since every checkpoint commits its own staged files |
| `sink.file-loads.min-checkpoint-interval` | Duration | `minCheckpointInterval(...)`, the smallest checkpoint interval streaming execution accepts. Lowering it is an explicit opt-in: each checkpoint consumes at least one destination-table modification, a direct load or an overflow copy, against BigQuery's daily limits |
| `sink.file-loads.max-staging-file-bytes` | MemorySize | `maxStagingFileBytes(...)`, the size at which an open staging file is finished and the next one opened. The default is measured — see [File loads]({{< relref "docs/connectors/datastream/bigquery" >}}#file-loads) — and raising it matters mainly for a very large volume to one destination, since the 10,000-URI per-load-job cap is a file count |
| `sink.file-loads.max-load-job-bytes` | MemorySize | `maxLoadJobBytes(...)`, the most staged bytes a commit groups into one load job, whole files at a time, so a larger file still loads alone; 1 GiB through 11 TiB. A destination whose files of one staging format take more than one load job loads through concurrent temporary-table loads and one final copy (one query under `write-truncate-data`), still one modification of the destination. The default is 11 TiB; see [File loads]({{< relref "docs/connectors/datastream/bigquery" >}}#file-loads) for when lowering it is worthwhile |
| `sink.file-loads.max-open-destinations` | Integer | `maxOpenDestinations(...)`, the maximum destination files each writer subtask holds open. The default is 16; opening another finishes the least recently used file |
| `sink.file-loads.max-pending-files` | Integer | `maxPendingFiles(...)`, the maximum finished and open staging files each writer subtask retains for the next commit. It must be at least `sink.file-loads.max-open-destinations`. The default is 10,000; reaching it fails the task before another file is opened |
| `sink.file-loads.staging-upload-chunk-bytes` | MemorySize | `stagingUploadChunkBytes(...)`, the Cloud Storage upload chunk each open staging file buffers; a multiple of 256 KiB. The default is 4 MiB |
| `sink.file-loads.background-staging-upload.enabled` | Boolean | `backgroundStagingUploadEnabled(...)`, whether each writer uploads its staging files on a background staging uploader. The default is `true`; see [File loads]({{< relref "docs/connectors/datastream/bigquery" >}}#file-loads) |
| `sink.file-loads.in-flight.max-upload-operations` | Integer | `maxInFlightUploadOperations(...)`, the upload operations (a full chunk, or a closing file's finalization with its last chunk) the background staging uploader may hold, queued or running. Rejected with `sink.file-loads.background-staging-upload.enabled` = `false`; the default is 2 |
| `sink.file-loads.max-concurrent-staging-delete-batches` | Integer | `maxConcurrentStagingDeleteBatches(...)`, the Cloud Storage delete batches of at most 100 staged files the committer sends at once; the default is 8 |
| `sink.file-loads.background-staging-delete.enabled` | Boolean | `backgroundStagingDeleteEnabled(...)`, whether a commit returns before its staged files are deleted. The default is `false`; see [File loads]({{< relref "docs/connectors/datastream/bigquery" >}}#file-loads) |
| `sink.file-loads.destination-idle-timeout` | Duration | `destinationIdleTimeout(...)`, after which a destination that received no records is finished and released. The default is 1 minute |
| `sink.file-loads.max-serialized-row-bytes` | MemorySize | `maxSerializedRowBytes(...)`, the serialized protobuf row limit before Avro conversion. The default is 15,000,000 bytes; larger rows go to the failure handler without opening a file |
| `sink.file-loads.staging-format` | Enum | `stagingFormat(...)` — `avro` (default) or `parquet`. Parquet needs `parquet-avro`, and a Hadoop runtime unless the compression is `none`, on the cluster's classpath; a destination whose schema has a `JSON` column stages Avro whatever this says |
| `sink.file-loads.parquet-compression` | Enum | `parquetCompression(...)` — `zstd` (default) or `none`. Rejected when the staging format is `avro` |
| `sink.file-loads.avro-compression` | Enum | `avroCompression(...)` — `zstd` (default) or `none`. Rejected when the staging format is `parquet` |
| `sink.file-loads.zstd-level` | Integer | `zstdLevel(...)`, the zstandard level of staging files of either format, from -131,072 to 19 but not 0. The default is 3; rejected when the selected codec is `none` |
| `sink.file-loads.load-job-poll.initial-backoff` | Duration | `loadJobPollInitialBackoff(...)` |
| `sink.file-loads.load-job-poll.max-backoff` | Duration | `loadJobPollMaxBackoff(...)` |
| `sink.file-loads.schema-reconcile.initial-backoff` | Duration | `schemaReconcileInitialBackoff(...)` |
| `sink.file-loads.schema-reconcile.max-backoff` | Duration | `schemaReconcileMaxBackoff(...)` |
| `sink.file-loads.schema-reconcile.max-attempts` | Integer | `schemaReconcileMaxAttempts(...)` |
| `sink.file-loads.staging-retry.initial-delay` | Duration | `stagingRetryInitialDelay(...)`, the first delay of the Cloud Storage client's retries of staging uploads |
| `sink.file-loads.staging-retry.delay-multiplier` | Double | `stagingRetryDelayMultiplier(...)` |
| `sink.file-loads.staging-retry.max-delay` | Duration | `stagingRetryMaxDelay(...)` |
| `sink.file-loads.staging-retry.max-attempts` | Integer | `stagingRetryMaxAttempts(...)` |
| `sink.file-loads.staging-retry.total-timeout` | Duration | `stagingRetryTotalTimeout(...)` |
| `sink.file-loads.staging-delete.initial-backoff` | Duration | `stagingDeleteInitialBackoff(...)`, the first backoff before the committer retries a transiently failed deletion of staged files |
| `sink.file-loads.staging-delete.max-backoff` | Duration | `stagingDeleteMaxBackoff(...)` |
| `sink.file-loads.staging-delete.max-attempts` | Integer | `stagingDeleteMaxAttempts(...)` |
| `sink.file-loads.metrics.per-destination` | Boolean | `perDestinationMetrics(...)` |

A Table API sink has one fixed destination, so it exposes neither the DataStream API's
`maxConcurrentDestinations(...)` nor `maxConcurrentCheckpointFinalizations(...)` control: one
destination has no committer or writer-finalization work to distribute.
It does expose the staging-upload options, because one busy destination is the case
`sink.file-loads.background-staging-upload.enabled` is for, and the staging-delete options, because
one destination's commit can still stage thousands of files.

## Delivery guarantees

`sink.write-method` decides them. **In streaming execution all three need checkpointing enabled**
(`execution.checkpointing.interval`), since a checkpoint is what makes rows durable, visible or
loaded; batch execution needs none, because the sink flushes or loads at end of input. See
[Delivery guarantees]({{< relref "docs/connectors/datastream/bigquery" >}}#delivery-guarantees-and-state)
on the DataStream page for the full statement; what a SQL user needs is:

- **`storage-api-at-least-once`** (the default) — rows are durable once a checkpoint completes, and
  a restart may re-append rows the previous attempt had already written. A table's append requests
  commit in the order a subtask sent them only with `sink.ordering-mode` = `per-table`, which does
  not order the rows of one request (see
  [Commit order of a table's rows](#commit-order-of-a-tables-rows)).
- **`storage-api-exactly-once`** — rows become visible only when a completed checkpoint commits
  them, so a restart **from a checkpoint or savepoint** neither loses nor duplicates. A *stateless*
  redeploy is the exception, and it loses: rows appended but not yet flushed stay invisible forever.
  The checkpoint interval is therefore the visibility latency as well. A schema change drains rows
  encoded with the old descriptor, widens the table when a `sink.schema-update.*` option permits it,
  and reconnects the same buffered stream at its next offset. It needs Flink's `EXACTLY_ONCE`
  checkpointing mode with checkpoints-after-tasks-finish enabled. Both are already Flink's defaults;
  a cluster that overrides either has the job refused when the graph is built.
- **`file-loads`** — exactly-once when a restart restores the whole job state from its latest
  checkpoint or savepoint and keeps the sink's options and BigQuery job project, by staging rows as
  files on Cloud Storage and importing them with load jobs. A *stateless* redeploy or a rewind to
  an older position is not such a restart; [Delivery guarantees and
  state]({{< relref "docs/connectors/datastream/bigquery" >}}#delivery-guarantees-and-state) on the
  DataStream page says what each can lose or repeat. In streaming execution
  each checkpoint that brings files for a table modifies it at least once, with a load or with the
  copy that follows temporary-table loads, against BigQuery's limit of **1,500 modifications per
  standard table per day**, so the checkpoint interval has a floor — two minutes — that
  `sink.file-loads.min-checkpoint-interval` lowers only as an explicit opt-in; and each checkpoint
  appends, so `write-truncate`, `write-truncate-data` and `write-empty` are refused there.
  Both refusals arrive when the plan is built, and each names the `sink.file-loads.*` key you
  would change. The quota is per *table* while the floor is checked per *job*, so two jobs writing
  one table, or two `INSERT INTO` statements in one `StatementSet`, each pass the check and
  together double the cadence.
  Batch execution, `SET 'execution.runtime-mode' = 'batch'`, loads everything at end of input and
  takes any disposition.

The [worked examples]({{< relref "docs/examples/bigquery" >}}) carry what neither of those bullets
can: how to redeploy an exactly-once job without losing the rows a discarded checkpoint was holding,
and why a FILE_LOADS staging bucket wants to be a dedicated one with a lifecycle rule sized above
the longest a staged file can wait for its load, and with soft delete disabled.

## Design decisions

**A row that fails to convert fails the job.** The failed-row handler is not exposed from SQL: there
is no way to name a dead-letter queue in a `WITH` clause, and a dropping policy is a decision to
make against a concrete need rather than in advance.

**`PARTITIONED BY` is rejected rather than consumed.** Flink's clause models Hive-style value
partitioning, which BigQuery time partitioning is not, and ingestion-time partitioning has no column
to name at all — so the clause could never cover the whole feature. The sink does not implement
`SupportsPartitioning`, which makes a partition spec fail at plan time instead of being silently
ignored. `INSERT OVERWRITE` is refused for the same reason. Partitioning and clustering are
configured by [`sink.table-create.*`](#table-creation) instead.

**A partitioning or clustering column BigQuery could not use fails at plan time.** The service
refuses such a table at creation, but the sink only gets there at the first record, from inside a
task — and the emulator accepts every one of these without complaint, so a test suite alone would
not notice. In SQL the DDL *is* the created table's schema, so the mistake is visible while the job
graph is being built, and that is where it is reported. The DataStream API makes no such check: its
schema comes from the serializer, per destination, and is not in hand when the options are
configured. Names are matched case-insensitively, and the value reaches BigQuery exactly as
written.

What is checked is the column's *shape*, never a list of types that could grow: existence, the
three types time-unit partitioning is defined over, the `DATE`-has-no-hour rule, and "top-level,
non-repeated, scalar" for clustering. A clustering column of a scalar type BigQuery happens not to
accept today — `DOUBLE`, `TIME` — still reaches the service, deliberately: encoding that list here
would buy an earlier failure at the risk of refusing a table a later BigQuery would create.

**A tuning key of a write method you did not select is rejected, not ignored.** Each write method
owns one options object on the DataStream API, and the builder already refuses a mismatched pair —
but its message names `bufferedStreamOptions(...)`, a method a SQL user never called and cannot
call. The connector therefore restates the rule in option keys, naming the offending ones.
The emulator endpoints remain a separate incompatibility under `file-loads`, which stages to Cloud
Storage that no emulator provides.

**The two required families are built from the write method, not from key presence.** Selecting
`storage-api-exactly-once` or `file-loads` and tuning nothing is a complete configuration: every
knob of `BufferedStreamOptions` has a default, and `FileLoadsOptions` needs only its staging path.
The `storage-api-at-least-once` family, `sink.default-stream.*` with `sink.ordering-mode`, is the
one family whose absence means absence, because its write method is chosen by not choosing.

**Metadata columns are CDC-only and write-only.** A BigQuery row has no envelope around it, so the
source exposes no readable metadata.
The sink exposes only the sequence metadata documented under
[Change data capture](#change-data-capture), and keeps it outside the physical BigQuery schema.

**One table per SQL table.** Per-record routing and per-destination creation options stay on the
DataStream API; a SQL `INSERT INTO` names one table, and a table-name pattern is deferred until a
concrete need appears.

**The catalog derives tables and never creates them.** It follows the JDBC connector's read-only
catalog, so a table's schema stays owned by BigQuery or by the sink that created it, and each table
it resolves is configured exactly as a hand-written one would be.
[ADR-0168]({{< param BookRepo >}}/blob/main/docs/adr/0168-connector-catalogs-are-read-only-views-of-the-service-schema.md)
records the shape every connector's catalog shares, and
[ADR-0169]({{< param BookRepo >}}/blob/main/docs/adr/0169-the-bigquery-catalog-maps-a-projects-datasets-and-rest-schemas-to-flink-tables.md)
the BigQuery mapping, the view answer and the declined statistics.

**Enum options carry their DDL spelling in `toString()`**, so `sink.write-method` takes
`storage-api-at-least-once` rather than the Java constant. Flink resolves an enum-valued option by
matching `toString()` case-insensitively and normalizing nothing else.

## Testing

The unit tests drive the factory without a planner and cover the Storage Read Avro-to-`RowData`
mapping with synthetic writer schemas and records. The integration tests run `CREATE TABLE`,
bounded `SELECT`, and `INSERT INTO` through the planner against the goccy/bigquery-emulator
container, with the two emulator endpoints interpolated into the `WITH` clause — so they exercise
the production factory rather than a test seam. That Table source round trip covers `INT64` and
`STRING`; the underlying DataStream source has gated real-GCP coverage, but it returns
`GenericRecord` and therefore does not independently prove the Table source's conversion of
emulator-unsupported types.

The catalog's unit tests drive it against a stubbed REST client, including a primary key over
nullable columns and every refused type. `BigQueryCatalogITCase` then runs it through the planner
against the emulator: `CREATE CATALOG`, listing, `DESCRIBE`, a read compared with a hand-written
table's, a write, a primary key, a view read through materialization, and a table the sink created
read back as the last column of the type mapping says.

`sink.table-create.*` needs both levels, and for a reason the emulator states by omission: it
stores a create request's partitioning and clustering verbatim and **validates nothing**, so
`BigQueryTableCreateOptionsITCase` can show the settings survive the mapper but not that BigQuery
would accept them. The gated `BigQueryTableCreationFidelityITCase` is what measures that, against
the real service.

**Neither write method beyond the default has a table-level round trip the emulator can carry**, so
both are gated: `BigQueryTableExactlyOnceITCase` and `BigQueryTableFileLoadsITCase`, against real
BigQuery and real Cloud Storage. `file-loads` stages to Cloud Storage, which nothing here
stands in for. `storage-api-exactly-once` was tried and dropped — the emulator assigns its own
append offsets instead of honoring the requested one, and keeps no flush cursor, so the writer's
offset check fails on the first append. What the emulator suite still covers is the plan-time
refusals, in the planner where a SQL user meets them.

The uber-jar is covered separately, in `flink-sql-connector-gcp-bigquery`.

- `BigQuerySqlConnectorPackagingITCase` reads the built jar: the factory SPI file SQL discovers the
  connector through, that every artifact on the runtime classpath contributed its classes, that no
  class outside the shaded prefix is missing from a short documented allow-list — and that no entry
  on that allow-list is dead, since an exemption matching nothing silently covers whatever arrives
  under it later — that the bundled Avro writes and reads a file with the bundled zstandard codec,
  that the netty native libraries were renamed to match their relocated package,
  that the relocated gRPC service file names the relocated provider, that no service file hands a
  relocated implementation to an interface this jar does not own — bar one documented exemption,
  netty's BlockHound integration, which is inert unless that test-time agent is present — that
  every licence text checked in reached the jar, and that the `NOTICE` claims no Apache provenance.
- `BigQuerySqlConnectorSmokeITCase` runs a SQL `INSERT` and bounded `SELECT` against the emulator
  **through the shaded classes** — the module's surefire configuration drops the connector artifact from the test
  classpath and adds the uber-jar, and the test asserts the factory really did load from there,
  because a regression in that setup would leave every other assertion about the wrong code. This
  is the only test that runs the connector through the relocated classes, and it lets the sink create its own table,
  so both transports are driven: the relocated REST client for the metadata half and the relocated
  gRPC one for the rows. The harness drives the emulator with the *stock*, unrelocated BigQuery
  client, so the two coexisting on one classpath is itself part of what is asserted.
- `BundledDependenciesNoticeTest` diffs `META-INF/NOTICE` against the runtime dependency tree
  recorded during the build, in both directions. The bundle is the whole runtime classpath, so a
  new transitive is bundled automatically; this test is what makes it fail the build until the
  NOTICE is regenerated to record it.

All three are shared with `flink-sql-connector-gcp-pubsub` rather than copied: the checks live in
`flink-connector-gcp-test-utils`, and each module contributes its artifact id, its shaded prefix,
its factory and its own package root.
