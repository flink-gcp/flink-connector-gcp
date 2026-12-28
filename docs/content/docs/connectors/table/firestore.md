---
title: Flink Firestore Connector for the Table API and SQL
linkTitle: Firestore
description: "Read and write Google Cloud Firestore collections in Native mode from Flink SQL: snapshot scans, lookup joins, and document writes."
type: docs
weight: 60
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

# Firestore SQL connector

The `firestore` connector reads and writes Table API and SQL rows in one collection of a Firestore database in Native mode, or reads every collection with one id, one document per row, through `flink-connector-gcp-firestore`.
It maps onto the [DataStream source and sink]({{< relref "docs/connectors/datastream/firestore" >}}), so snapshot, paging, recovery, throttling, batching, retry, delivery, metrics and failure behavior remain the same; a lookup join reads through its own client, with the retries its section describes.
A table with a PRIMARY KEY writes its rows under their key as the document id; a table without one creates a new document for every row.

{{< sql-snippet file="flink/FirestoreTableReference.sql" tag="overview" >}}

A scan reads the collection as a bounded snapshot, and a lookup join reads one document of it by id, or, under the [full lookup cache](#full-lookup-cache), joins against a copy of the collection held in memory.
A database in Datastore mode uses the [`datastore` connector]({{< relref "docs/connectors/table/datastore" >}}) instead.

Use `flink-sql-connector-gcp-firestore`, the relocated SQL uber-jar, for SQL deployments, and place it in Flink's `lib/` before starting the cluster.
It is on Maven Central and attached to the [GitHub releases]({{< param BookRepo >}}/releases), in the two version lines the [Quickstart]({{< relref "docs/quickstart" >}}) index describes.
The artifact bundles the connector and its runtime dependencies, for both Native mode and Datastore mode, while leaving Flink APIs provided by the cluster.
Its bundled dependency implementations are relocated so it can coexist with other connector jars and with application dependencies.
DataStream applications should depend on `flink-connector-gcp-firestore` instead of the SQL uber-jar.

## Lineage

The Table source and sink report their configured collection in the `gcp` facet of one logical SQL dataset, named by the table's catalog identifier.
A scan under `scan.collection-group` reports the group instead, as a `firestore-collection-group` resource named by the collection id.
The collection is a `firestore-collection` resource: namespace `firestore://{project}/{database}`, with the default database spelled `(default)`, and the collection path relative to the database as its name, such as `orders` or `users/alice/audit`.
It names the documents directly in that collection, not those of its subcollections.
Lookup joins are outside this extraction path and report no resource.
See [Lineage]({{< relref "docs/connectors/lineage" >}}) for the class loader configuration and what Flink 1.20 and 2.x each deliver.

## Credentials

`service-account-key-file` selects one service-account JSON key for the scan, the lookup and the sink.
When it and `emulator-endpoint` are absent, all three use Application Default Credentials.
The option stores only the path in the job graph: a scan reads the file on the JobManager, where it plans the read, and on each TaskManager that reads a split, while each lookup and sink subtask reads it on its TaskManager, so mount the same path in every container.
The option is mutually exclusive with `emulator-endpoint`, because the emulator channel carries no credentials.
See the [DataStream credentials]({{< relref "docs/connectors/datastream/firestore" >}}#credentials) for the `FIRESTORE_EMULATOR_HOST` variable, which a table without `emulator-endpoint` or `endpoint` follows as the client library would.

`endpoint` sends the scan, the lookup and the sink to a regional, multi-regional or Private Service Connect endpoint, such as `firestore.us-east1.rep.googleapis.com`, over TLS with the table's credentials.
It is checked when a statement over the table is planned, refused with `emulator-endpoint`, and makes a client fail to start where `FIRESTORE_EMULATOR_HOST` is set; [Regional and private endpoints]({{< relref "docs/connectors/datastream/firestore" >}}#regional-and-private-endpoints) covers the forms it takes and what it moves.
An endpoint decides where the table's credentials are presented, so an `OPTIONS` hint that sets one, on a table that carries a key file or under application-default credentials, sends that identity's access token to the host it names.
`table.dynamic-table-options.enabled = false`, set where users cannot change it in their session, refuses such hints on the tables a statement reads, but Flink 1.20.6 and 2.2.1 apply a hint on an `INSERT` target whatever the option's value, so a deployment that accepts statements from users it does not trust with that identity has to keep their hints from setting an endpoint on the tables they write to by other means, such as by checking their statements before they reach Flink.

## Schema and type mapping

A table names one collection with `collection`: a collection id such as `orders`, or a path that alternates collection and document ids and ends with a collection id, such as `users/alice/audit`.
A path with an even number of segments names a document and is refused.
Each row is one document of that collection (or, for a collection-group scan, of any collection with its id), and each column other than the PRIMARY KEY is one top-level field, named exactly as the column is: a column named `a.b` is a field whose name contains a dot.
A column or `ROW` field whose name starts and ends with `__` is refused when the statement is planned, because Firestore reserves such names and would refuse every document.

The PRIMARY KEY is the document id.
It must be one `STRING` column, declared `PRIMARY KEY (...) NOT ENFORCED`, and it is never stored as a field.
A row whose key is empty or contains `/` fails the job, because the path it would compose names another document, or a document in another collection.
A table without a PRIMARY KEY writes every row as a new document under an id the connector draws, 20 letters and digits, as the client library does for an added document.
The write is a `create`, so a row never replaces an existing document: if the drawn id names one, Firestore refuses the create, the document keeps its fields, and the sink creates the row again under a new id.
The client library's retry of a create that was applied but whose answer was lost is refused the same way, and the sink cannot tell the two apart without reading the document, so such a retry stores the row twice.

### Type mapping

| Flink type | Firestore value |
|---|---|
| `STRING`, `VARCHAR`, `CHAR` | String |
| `BIGINT` | Integer |
| `DOUBLE` | Floating-point number |
| `BOOLEAN` | Boolean |
| `BYTES`, `VARBINARY`, `BINARY` | Bytes |
| `TIMESTAMP_LTZ(p)` | Timestamp; Firestore keeps microseconds |
| `ARRAY<T>` | Array; an array directly inside an array needs an Enterprise-edition database (below) |
| `ROW<...>` | Map, one entry per field |
| `MAP<STRING, T>` | Map |
| `ROW<latitude DOUBLE, longitude DOUBLE>` named by `geo-point-field-paths` | Geographical point |
| `STRING` named by `reference-field-paths` | Reference to the document at that path |

Every other Flink type is refused when the statement is planned, naming the field: write an `INT` as a `BIGINT` and a `FLOAT` as a `DOUBLE`.
`DECIMAL` has no Firestore counterpart and is not mapped.
A SQL `NULL` is written as a Firestore null value, so the field exists and holds null.

An array directly inside an array, such as a column of type `ARRAY<ARRAY<BIGINT>>`, is supported only in an Enterprise-edition database.
A Standard-edition database may refuse a row whose value holds an array as an element with `INVALID_ARGUMENT: Nested arrays are not allowed`, as Google's documentation says; the table has no dead-letter path, so the job fails.
The emulator stores such a row.
The service's answer in a Standard-edition database has changed: it stored such a row on 2026-10-10, refused it on 2026-10-17 and stored it again on 2026-10-24, so a job that writes one there can start failing without a change of its own.
The table does not look up the database's edition, so it does not refuse the type when the statement is planned.

A geographical point and a reference share their Flink types with ordinary values, so the table names them with two markers, each a semicolon-separated list of field paths.
A path names a column, then a ROW field by `.name`; an `ARRAY` is passed through, so a path through an array names its elements, and a `MAP`'s values are `.value`.
A marker that names a path the table does not declare, a field of the wrong type, the PRIMARY KEY, or a path two fields share (a column named `a.b` beside a ROW `a` with a field `b`), is refused when the statement is planned.

{{< sql-snippet file="flink/FirestoreTableReference.sql" tag="markers" >}}

A reference's value is a document path relative to the same database, such as `staff/alice`; the connector stores it as a reference to that document in the database the table writes to, and a value that is not a document path fails the job.
A point's latitude and longitude must both be set and within range, or the row fails the job.

### Reading values back

A scan reads each column from the top-level field of its name, and the PRIMARY KEY column from the document id.
A field the document does not have reads as NULL, as does a field that holds null.
An integer reads into a `DOUBLE` column only when the `DOUBLE` represents it exactly, up to `2^53` in magnitude; a 32-bit BSON integer reads only into a `BIGINT`, and a table sink writes it back as a 64-bit integer.
A timestamp reads at the column's precision, truncated.
A string or bytes read whole, whatever length a `CHAR`, `VARCHAR`, `BINARY` or `VARBINARY` column declares: the scan neither checks the length nor pads a fixed-length value, so declare `STRING` and `BYTES` for values of any length.
A reference reads as its document path into a column `reference-field-paths` names, and a geographical point into a ROW `geo-point-field-paths` names.

A collection has no schema, so a document can hold, under a column's name, a value of another type: a string where the column is `BIGINT`, a reference where the column is an unmarked `STRING`, a reference into another database, or a value outside the mapping such as bytes of a BSON subtype, a vector or one of the BSON value types an Enterprise-edition database stores.
`type-mismatch-policy` decides what such a value does.
Under `fail` the read fails, naming the document and the field's path in the schema, with a map's values as `.value`.
Under `null` the innermost nullable field around the value reads as NULL instead; a `NOT NULL` field cannot, so the nearest nullable field around it does, which also covers a `NOT NULL` nested field the document lacks.
A `NOT NULL` column has no nullable field around it, so a mismatched or missing value there fails the read under either policy.

## Source

A scan reads the documents directly in the table's collection, as one query on one split, at one read time.
With `scan.collection-group` it reads every collection whose id is the last segment of `collection`, at any depth of the database, as a collection-group scan that the service partitions; `scan.partition.max-partitions` caps the partitions it asks for.
An Enterprise-edition database does not partition, so such a scan that asks for more than one partition fails when it is planned; set `scan.partition.max-partitions` to `1` ([DataStream source]({{< relref "docs/connectors/datastream/firestore" >}}#splits-pages-and-recovery)).
A pushed `LIMIT` reads the group as one query instead, as [Limit pushdown](#limit-pushdown) describes.
Both read a consistent snapshot at `scan.read-time` (truncated to the microsecond), or at the service's time when the read is planned.

{{< sql-snippet file="flink/FirestoreTableReference.sql" tag="scan" >}}

A scan reads only the fields of the columns it produces: the declared columns, or the projected ones when the planner pushes a projection down, so a document's undeclared top-level fields never travel.
A query that reads a field of a `ROW` column can read that field alone; [Projection pushdown](#projection-pushdown) gives the boundary.
Comparisons, `IN` and `IS NOT NULL` are pushed into a scan of one collection; [Filter pushdown](#filter-pushdown) gives the boundary.
A `LIMIT` directly above the scan bounds what it reads; [Limit pushdown](#limit-pushdown) gives the boundary.

A collection-group scan reads documents of many collections, whose ids repeat across them, so its table cannot declare a PRIMARY KEY: the planner trusts a declared key to be unique and removes a `GROUP BY` or a `DISTINCT` over it, so repeated ids would come back unaggregated.
The `document-path` metadata column, which is unique, identifies a document instead.

A scan or a lookup can read four metadata columns:

| Key | Type | Meaning |
|---|---|---|
| `document-path` | `STRING NOT NULL` | The document's path relative to the database, which tells the parents of a collection-group scan's documents apart |
| `create-time` | `TIMESTAMP_LTZ(6) NOT NULL` | When the document was created |
| `update-time` | `TIMESTAMP_LTZ(6) NOT NULL` | When the document was last updated |
| `read-time` | `TIMESTAMP_LTZ(6) NOT NULL` | The time the document was read at |

{{< sql-snippet file="flink/FirestoreTableReference.sql" tag="collection-group" >}}

The [DataStream source]({{< relref "docs/connectors/datastream/firestore" >}}#source) describes the snapshot's time window, paging and recovery.

### Projection pushdown

A query that reads only some fields of a `ROW` column asks the service for those fields, not for the whole map.
`SELECT r.a FROM t` reads `r.a` from each document, so a document whose `r` holds a wide map transfers one value instead of the map; against a Standard- and an Enterprise-edition database, a query for `r.a` over 100 documents each holding a 5,000-key map took a quarter to a fifth of the time of the same query for `r`.
A field is named by its path segments, so a column or `ROW` field whose name contains a dot is read as one segment.
This applies to a scan of one collection and to a collection-group scan.
A lookup reads whole columns, with one exception: a nested field that the join only compares for equality, beside the document id or as a key of the full lookup cache, is read as a scan reads it, within the limits below, when the query reads nothing else of its `ROW`.

The scan asks for a nested field only as far as the answer reads the same as the whole column would.
It does not descend into a `ROW` that `geo-point-field-paths` marks, because a geographical point is not a map, and it stops at a `NOT NULL` field: the service returns a nested field only when every field on its path is a map holding the next, so a missing field and a missing parent look alike, and only a nullable field reads the same in both cases.
Below where the path stops, the scan reads the rest of the path from the value the service returned.
A table that declares a `NOT NULL` field inside a nullable `ROW` reads whole columns on every Flink version: before 2.4, Flink would declare that field `NOT NULL` in the projected row although its `ROW` can be NULL, and a query such as `COALESCE(r.a, -1)` would then fail Flink's `NOT NULL` enforcer for a document without `r`.
Whatever the scan reads, Flink before 2.4 evaluates `r.a IS NULL` on such a field as false for a document without `r`, and `WHERE r.a IS NOT NULL` keeps that document; test `r IS NULL` instead, which every supported version evaluates correctly.
Flink 1.20 drops a `NOT NULL` that SQL DDL declares on a `ROW`'s field, so there only a table defined through the Table API keeps such a field, and a DDL table projects nested fields as nullable ones.
An `ARRAY` or `MAP` column is always read whole.

Type checking covers the fields read, as it already covers only the columns read.
A column that Flink projects whole is checked whole.
When Flink projects nested fields, the fields of a `ROW` that a query does not name are not checked, so a value in one of them no longer fails the scan: a mismatched value under `type-mismatch-policy = 'fail'`, and under either policy a missing or mismatched value in a `NOT NULL` field.
A value of another type at the field a query names is still seen, and follows the policy as it does in the whole column (under `fail` it fails the scan), but a value that is not a map on the way there is not seen where the scan asks the service for the nested field itself: for `SELECT r.a` with a nullable `r` and `a`, a document whose `r` holds the string `"hello"` reads `r.a` as NULL under either policy, as a document without `r` does.

### Filter pushdown

A scan of one collection hands the service the predicates it can evaluate, so documents that cannot match are not returned; a Standard-edition database bills only the documents a query returns.
A predicate is pushed when it compares a column, or a field of a `ROW` column such as `e.x`, with a literal by `=`, `<>`, `<`, `<=`, `>` or `>=` (`s = 'x'`, `n > 5`, and `BETWEEN`, which Flink presents as two comparisons), is a `BOOLEAN` one or its `NOT`, or is `IS NOT NULL`, and its type is `STRING`/`VARCHAR`, `BIGINT`, `DOUBLE`, `BOOLEAN`, `BYTES`/`VARBINARY` or `TIMESTAMP_LTZ`.
`CHAR` and `BINARY` push `=` and `IS NOT NULL` only.
`IN`, and an `OR` of equalities on one column, are pushed as one disjunction of at most 30 values; the disjunctions of one query together expand to at most 30, a `<>` counting as the two or three branches it is sent as.
A field of a `ROW` column is compared at its path in the map, so a document whose field is named by the whole path (`"e.x"`) does not match `e.x = 1`.
The PRIMARY KEY column pushes `=`, `IN` and the ranges as filters on the document id, unless the value cannot be an id in the collection (empty, `.`, `..`, `__…__`, over 1,500 bytes, or holding `/`).
Flink hands a `CHAR` or `BINARY` column to the source only beside a literal of the column's length; beside a literal of another length it arrives as a cast, which stays with Flink.
Under `AND`, each conjunct that qualifies is pushed, except a `<>` or `IS NOT NULL` after the first, so a query never carries two not-equal filters.

A `TIMESTAMP_LTZ` below precision 6 reads a stored timestamp truncated to the column's precision, so its comparisons are pushed as the bounds of the stored values that read so: `ts3 = L` becomes `L <= ts3 < L + 1 ms`, and `ts3 <= L` becomes `ts3 < L + 1 ms`; a `<>` on such a column stays with Flink.
A range on a string or the document id is pushed only when its literal holds no character from U+D800 up.
Flink compares two strings it holds as Java strings by UTF-16 code units and the service compares UTF-8 bytes, and the two orders differ only where a supplementary character, such as an emoji, meets a character from U+E000 to U+FFFF; a literal below U+D800 meets neither at the position that decides a comparison.

Everything else is evaluated by Flink alone: a column or field `reference-field-paths` names, a field of a geographical point, a `NOT NULL` field under a nullable `ROW` (Flink before 2.4 takes it to be never NULL), `IS NULL` (the service matches only a stored null, never a missing field), `IS NOT NULL` on an `ARRAY`, `MAP` or `ROW` (whether an empty one matches was not measured), an `OR` across columns or holding anything but equalities, a string or bytes literal over 1,500 bytes (or of 1,500 bytes, for any comparison but `=`), and an `ARRAY`, `MAP` or whole `ROW` value.
`ARRAY_CONTAINS` never reaches the source: no supported Flink version offers it for pushdown.

A pushed filter narrows what is read; it does not replace Flink's evaluation, so every predicate still runs in Flink afterwards.
The service compares numbers across types, so `n = 5` also reads a document holding `5.0`, and `n > 4` one holding `5.5`; the conversion and Flink's filter then decide that document as they would without pushdown.
A range matches only values of the literal's type, integers and doubles comparing as numbers, so it never leaves out a value the column reads.
`<>` is sent as the ranges either side of its value (and, on a `DOUBLE`, an equality on `NaN`, which Flink's `<>` keeps), and `IS NOT NULL` as a range from the lowest value of the column's type (and `NaN`, on a `DOUBLE`).
The service's own not-equal filter is not used: it also matches a value of every other type, which the scan would then read, and under `type-mismatch-policy = 'fail'` fail on.
A document that lacks the field, or whose value has another type, matches no pushed filter, so it is not read: under `type-mismatch-policy = 'fail'` its mismatched value no longer fails the scan, and under either policy neither does a `NOT NULL` column it lacks.
Type checking covers the documents read, as it already covers only the columns read.

An inequality orders the query by its field, so the scan also reads that field to resume after each page.
A Standard-edition database answers equalities on several fields, `IN` beside them, ranges on one field, and an id range beside a range on a field through the single-field indexes it creates by itself.
It needs a composite index for an equality on one field beside a range on another (`<>` and `IS NOT NULL` included, sent as ranges), for ranges on two fields, and for an `OR` holding a range, and refuses the query with `FAILED_PRECONDITION` without one; an Enterprise-edition database answers all of them.
Such a query, or one on a field exempted from indexing, fails when the job starts, not partway through the read: the read is planned with a one-document query of the same filters, and the service's message names the index to create.
Setting `scan.filter-push-down.enabled` to `false` reads the collection without those filters instead; the scan then pushes only an equality, or `IN`, on the document id, which needs no index.

A collection-group scan pushes nothing.
A Standard-edition database serves a filtered collection-group query only through an index of collection-group scope, which it does not create by itself, and refuses the query with `FAILED_PRECONDITION` without one.

### Limit pushdown

A statement whose `LIMIT` sits directly above the scan, such as `SELECT * FROM t LIMIT 10`, hands the limit to the service, so the scan emits at most that many documents and, while no read fails, its query reads at most that many instead of the whole collection.
Planning the read adds one-document queries of its own, two without `scan.read-time` and one with it.
A page's stream that the client library resumes after a failure asks again for that page's full size from the last document received, and the scan discards what exceeds the page, so each such retry can read up to one page more; a page holds at most the limit and at most `scan.max-rows-per-fetch` documents.
A Standard-edition database bills those reads on top of the limit.
An `OFFSET` is added to the limit the scan reads, and Flink skips the offset and applies the limit again to what the scan returns.
Which documents come back is not specified, as in SQL without `ORDER BY`.

A collection-group scan given a limit reads the group as one query instead of as partitions, so `scan.partition.max-partitions` does not apply to it.
Asking each partition for the limit would read up to the partition count times the limit; one query reads the limit alone, at the cost of reading serially, so a large limit over a large group takes longer than a parallel read of the same documents would.

The limit is pushed only when nothing stands between it and the scan.
Any `WHERE` predicate stays with Flink, even one [Filter pushdown](#filter-pushdown) also hands the service, so a filtered statement reads as it would without a limit: a limit beneath Flink's filter could stop before the documents the filter keeps.
`ORDER BY`, `GROUP BY` and `DISTINCT` below the limit keep it with Flink too.

## Lookup

Under the `NONE` and `PARTIAL` caches, a lookup join reads one document of the table's collection by the PRIMARY KEY column, its document id; the [full lookup cache](#full-lookup-cache) has keys of its own.
A point lookup also accepts equality keys on other top-level physical scalar columns, whether a constant such as `c.tier = 'gold'` appears in `ON` or `WHERE`, or an input column supplies the comparison value.
Only the document id addresses the read; the additional keys compare against the converted Flink row before it is returned, with binary values compared by content.
Nested key paths, metadata columns, and additional `ARRAY`, `MAP`, or `ROW` keys are rejected during planning.
A NULL lookup key or a failed additional equality joins no row.
A condition that is not an equality, such as `c.tier <> 'gold'`, stays a filter applied after the lookup.
A lookup join on a Flink view that filters the table with a `WHERE` fails to plan, with an error that does not name the view as the cause ([FLINK-21478](https://issues.apache.org/jira/browse/FLINK-21478)); join the table itself and write the condition in the join's `ON` clause.
A table without a PRIMARY KEY, which a collection-group table always is, cannot be looked up by a point read; the [full lookup cache](#full-lookup-cache) can join it.
A lookup that reaches the service reads the document as it is at that moment, and under a `PARTIAL` cache a hit returns the row as it was cached until it expires; `scan.read-time` and the other `scan.*` options do not apply to it.

{{< sql-snippet file="flink/FirestoreTableReference.sql" tag="lookup" >}}

A document that does not exist joins no row, so a `LEFT JOIN` fills its columns with NULL.
A key that cannot be a document id in the collection joins no row without a read: NULL, empty, `.`, `..`, a key matching `__.*__` (two underscores, anything, two underscores), one longer than 1,500 bytes, and any key holding a `/`, which would otherwise name another document (`a/` names `a`, and `a/sub/b` a document of a subcollection).
Every other key is sent to the service as it is.

A lookup reads only the fields of the columns the join uses, like a scan, and fills the metadata columns from the document it read; `read-time` is the time of that read.
`type-mismatch-policy` applies to a looked-up value as it does to a scanned one.

`lookup.async` runs the join as Flink's asynchronous lookup, with several reads in flight per subtask, instead of waiting for each read; both modes read through the same `BatchGetDocuments` call.
Flink's `lookup.cache` modes `NONE`, `PARTIAL` and `FULL` are supported, and Flink owns each cache.
The partial cache stores the filtered result under the complete lookup-key tuple, so different additional values for the same document id have separate entries.
An additional equality that fails follows the configured missing-key cache policy; expiry and size options keep their standard Flink meaning.
`lookup.max-retries` reads again after `UNAVAILABLE`, `INTERNAL` or `DEADLINE_EXCEEDED`, the statuses the client library already retries this call on, so it adds attempts on top of the library's rather than retrying anything the library does not; it counts retries after the first read, and every other failure fails the join at once.

### Full lookup cache

`lookup.cache = FULL` loads the table into memory through the bounded scan and answers every lookup from that copy, so a cache hit reads nothing from Firestore.
The load reads the fields of the columns the join uses, fills the metadata columns, and applies `type-mismatch-policy` and `scan.max-rows-per-fetch` as a scan of the same table would.
In streaming mode, a condition on the looked-up table that is not a lookup key and that holds before the join, such as a `WHERE` or `ON` condition of an inner join, reaches the source as it does for a scan, so a condition [Filter pushdown](#filter-pushdown) hands the service narrows every load, and Flink still applies it to the cached rows.
A condition that holds only after the join, such as `c.tier IS NULL` in the `WHERE` clause of a left join, which a padded row satisfies, is evaluated after the join and does not narrow the load.
In batch mode the planner keeps a condition that holds before the join on the join as well, so a load reads every document, and a mismatched value in a document the condition would exclude still fails the load under `type-mismatch-policy = 'fail'` (both measured on Flink 2.2.1 and 1.20.5).
A collection-group table loads every collection of the group as one query, whatever `scan.partition.max-partitions` asks of its scan.
A load reads its documents one page after another on one thread, so a large table takes correspondingly long to load.

Each load reads at the service's current time, taken when the load starts, so every document of one load comes from one snapshot and the next load reads a newer one.
`scan.read-time` names the scan's snapshot and does not apply to a load, as it does not apply to a point lookup.
A page request issued more than an hour after its load's read time fails, because the service keeps a version older than an hour only at whole minutes, and only with point-in-time recovery, while the load's read time is to the microsecond; a load is expected to finish well within the hour.

Flink indexes the loaded rows by the join's lookup keys, so the keys need not include the document id, and a key that matches several documents joins all of them.
A key may be any top-level column of the produced row, a metadata column included: `document-path` joins a collection-group table, which has no PRIMARY KEY, by each document's path.
A metadata column keys the cache only when it is declared in the type the metadata table under [Source](#source) lists, such as `TIMESTAMP_LTZ(6)` for `update-time`: a different precision makes the planner cast the column, and a cast column is not a lookup key.
Its type must be one whose Flink value equality agrees with SQL `=`: `STRING`, `CHAR`, `BOOLEAN`, `BIGINT`, `BYTES`, `BINARY` or `TIMESTAMP_LTZ`.
`DOUBLE` is rejected at planning, because Java equality tells `-0.0` from `0.0` and matches `NaN` to itself, and so are `ARRAY`, `MAP` and `ROW`, whose binary and generic Flink forms do not compare equal.
A row with a null key value is never matched, as SQL equality requires.
Unlike a point lookup, a load does not skip any key: a probe holding `/` matches no document id, which never holds one, but it matches the `document-path` of a document of that path.

`lookup.full-cache.reload-strategy` selects `PERIODIC`, which needs `lookup.full-cache.periodic-reload.interval`, or `TIMED`, which needs `lookup.full-cache.timed-reload.iso-time`.
`lookup.async = true` is rejected with `FULL` because Flink has no asynchronous full-cache provider.
`lookup.max-retries` does not apply to a load; the client library's own retries cover each page, as they do for a scan.

The cost moves from lookups to loads.
Firestore bills each document a query returns, so every load bills the documents it reads, the whole table unless a pushed filter narrows it, once per TaskManager and per lookup join that uses the table.
A periodic reload every ten minutes of a collection of 100,000 documents, joined on four TaskManagers, reads about 57.6 million documents a day.
Each TaskManager holds one copy of the table per lookup join, shared by that join's subtasks; while a reload builds its new copy, the old copy keeps serving lookups, so a reload briefly needs memory for both.
The first load blocks lookups until it completes.
If a load fails, Flink keeps no partial result and fails the lookups that follow, so the job restarts and loads again.
After a failed first load, though, Flink can answer the lookups made in the moment before it records the failure from the still-empty cache, as no match: an inner join drops those rows and a left join pads them with NULL, without an error ([#2225](https://github.com/flink-gcp/flink-connector-gcp/issues/2225), measured on Flink 2.2.1 and 1.20.5).
`FULL` pays off when the table is small enough to hold twice per TaskManager and the join's probes would otherwise read far more documents than the loads do, or when the join needs a field other than the document id, which a point lookup cannot address; otherwise `PARTIAL` reads only the documents the job asks for.
The loader runs with no Flink metric group, so the scan's `documentsRead` counter reports nothing for it; each load logs the number of documents it handed on, which leaves out what the bill also counts, such as the planner's probe reads and a page a client-library retry overfilled; Flink's own cache metrics report the load count and the latest load time.

## Sink

### Write modes

With a PRIMARY KEY, `sink.write-mode` says what an insert or an update does to the document:

- **`merge`**, the default, merges the row into the document, creating it if it is missing; fields the table does not declare keep their values, and a `ROW` or `MAP` column is merged key by key rather than replaced, as Firestore's own `merge` option does. A key removed from a `MAP` therefore stays stored, and an empty `MAP` leaves the stored map as it is; a `NULL` column, or an `ARRAY`, replaces the stored field.
- **`replace`** replaces the document with the row, creating it if it is missing; fields the table does not declare are removed.
- **`update`** replaces the table's fields of an existing document; a missing document fails the job. An `update` table takes inserts and updates but no deletes, and an input that carries deletes is refused when the statement is planned: an update reordered after a delete of its document, or replayed after a restart, would meet a missing document and fail the job again on every restart.
  The planner can still send a delete when the query's key differs from the table's PRIMARY KEY, as in an aggregation written into a table keyed by its result, because it then materializes the upsert and turns a retraction into a delete; such a delete fails the job without deleting anything, and the message says to key the query by the PRIMARY KEY or to use `merge` or `replace`.
  Flink 2.3 refuses such a statement while planning it, so nothing reaches the sink, as [Flink 2.3 may demand ON CONFLICT](#flink-23-may-demand-on-conflict) explains; with `ON CONFLICT DO DEDUPLICATE` or `table.exec.sink.require-on-conflict = false`, which is the default from Flink 2.4, the delete reaches the sink and fails the job as above without deleting anything (measured on the emulator).

Under `merge` and `replace`, a delete deletes the document; deleting a missing document succeeds.
The default keeps what other writers store in the collection: a job that maintains some fields of documents another application also writes leaves that application's fields in place, and so does a table that declares fewer fields than the documents hold.
Choose `replace` when the row is the whole document, so that a field the row no longer carries, or a key it removed from a `MAP`, does not stay stored.
`sink.write-mode` is refused on a table without a PRIMARY KEY, whose rows are always created as new documents.

{{< sql-snippet file="flink/FirestoreTableReference.sql" tag="replace" >}}

A table without a PRIMARY KEY accepts inserts only, and creates one document per row:

{{< sql-snippet file="flink/FirestoreTableReference.sql" tag="append" >}}

### Changelog and ordering

A table with a PRIMARY KEY consumes an upsert changelog: inserts, updates after and, except under `update`, deletes, keyed by the document id.
On Flink 2.x a delete may carry the key alone, which is all the sink reads from it.
On Flink 2.3, two Flink bugs fixed in 2.4.0 affect such a delete, whose non-key columns are null.
Flink's not-null enforcer checks those columns and fails the job when the table declares one of them `NOT NULL` ([FLINK-40477](https://issues.apache.org/jira/browse/FLINK-40477)); setting `table.exec.sink.not-null-enforcer` to `DROP`, as the error suggests, drops the delete instead, so the document is never deleted.
A projection between the source and the sink also evaluates its expressions over those columns, which can fail the job when the source declares one of them `NOT NULL` ([FLINK-40528](https://issues.apache.org/jira/browse/FLINK-40528)).
Declare the non-key columns nullable, in this table and in the source table, when the input's deletes carry the key alone.

By default the sink does not keep the order of two writes to one document.
It sends writes through the client library's `BulkWriter`, which sends several requests at once and applies the writes of one request in no guaranteed order, so a later change of a key can be applied before an earlier one.
That is harmless when every key changes at most once in a job, as when the input is a table's rows written once, but an input that updates a key repeatedly, such as an aggregation, can leave an older value in the document.

`'sink.ordering-mode' = 'per-key'` keeps that order: a change waits until the key's earlier change has been answered, so the document ends at the key's last change.
It costs one round trip per change that waits, and changes held back count against `sink.in-flight.max-writes` and `sink.in-flight.max-bytes`, so a key that changes faster than a round trip slows the sink subtask's other keys too.
The order kept is the order the sink subtask receives, so it is the changelog's order for a key only when every change of the key reaches one sink subtask.
They do when Flink shuffles the input by the PRIMARY KEY, which it does for an upsert changelog it materializes and when the sink's parallelism differs from the input's; an insert-only input carrying several rows per key at the same parallelism is not shuffled unless `table.exec.sink.keyed-shuffle` is `FORCE`, so its rows of one key can reach different subtasks, where no mode orders them.
A table without a PRIMARY KEY creates every row under a new id, so the mode has nothing to order there.
The Spanner and Bigtable Table sinks keep it with the same option ([#1618]({{< param BookRepo >}}/issues/1618)).

### Flink 2.3 may demand ON CONFLICT

Flink 2.3 ([FLIP-558](https://cwiki.apache.org/confluence/display/FLINK/FLIP-558%3A+Improvements+to+SinkUpsertMaterializer+and+changelog+disorder)) refuses to plan an updating statement into a table with a PRIMARY KEY, under any `sink.write-mode`, unless the PRIMARY KEY contains an upsert key the planner infers for the query, or the statement carries one of the `ON CONFLICT DO DEDUPLICATE`, `DO ERROR` or `DO NOTHING` clauses that Flink 2.3 introduces.
A query keyed by other columns, such as an aggregation written into a table keyed by its result, is refused, and so is one whose upsert key the planner cannot infer.
The refusal is the planner's, not this connector's: rows with different upsert keys that map to one primary key reach the sink in no defined order, and Flink 2.3 asks the statement to say what that should mean instead of materializing silently, as Flink 1.20 does.
An aggregation grouped by the key columns plans with no clause, and so does an insert-only statement, `INSERT INTO .. VALUES` included, because the sink answers an insert-only input with an insert-only changelog.
`ON CONFLICT DO DEDUPLICATE`, or the planner-wide `table.exec.sink.require-on-conflict = false`, plans a refused statement with the materialization Flink 1.20 uses; `DO ERROR` and `DO NOTHING` plan it only when every table the statement scans declares a watermark, while a lookup join's dimension table needs none (measured on 2.3.0).
Flink 2.4 keeps this check but turns the setting off by default, so it plans a statement with no clause as if it said `ON CONFLICT DO DEDUPLICATE`; set it to `true` to have the statement refused there too.
Flink 1.20 does not parse the clause, and ignores the setting.
All of this is streaming behaviour: in batch execution Flink 2.3 plans such a statement with no clause, and accepts an `ON CONFLICT` clause without watermarks but drops it, so the rows reach the sink with no materializer and the clause has no effect (measured on 2.3.0).

### What a `WITH` clause cannot set

A refused write fails the job: a `WITH` clause cannot name a serializable failure handler, so the DataStream sink's routing of refused writes to one is not available, and neither is `sink.max-consecutive-rejections`, which only bounds a handler that drops them.
No table write carries a precondition.

## Options

| Option | Default | What it does |
|---|---|---|
| `project` | **required** | The Google Cloud project containing the database |
| `database` | *unset ⇒ `(default)`* | The id of the Firestore database in Native mode |
| `collection` | **required** | The collection path the table's documents are in, relative to the database; an odd number of `/`-separated segments, each without leading or trailing whitespace |
| `endpoint` | *unset ⇒ `firestore.googleapis.com`* | Production endpoint reached over TLS with the table's credentials: a regional, multi-regional or Private Service Connect endpoint, as `host`, `host:port`, `https://host` or `https://host:port`, with port 443 when it is left out. Rejected with `emulator-endpoint`. See [Regional and private endpoints]({{< relref "docs/connectors/datastream/firestore" >}}#regional-and-private-endpoints) |
| `emulator-endpoint` | *unset ⇒ the real service, unless `FIRESTORE_EMULATOR_HOST` names a host* | `host:port` of a Firestore emulator (also as `dns:///host:port` or another gRPC `dns` target, or with an `http://` or `https://` scheme, which is removed); setting it also stops credential discovery. Parsed when a statement over the table is planned, not at `CREATE TABLE` |
| `service-account-key-file` | *unset ⇒ ADC for the real service* | Service-account JSON key-file path, read by the scan's JobManager and readers and by each lookup and sink subtask; rejected with `emulator-endpoint` |
| `opentelemetry-tracing.enabled` | `false` | `enableOpenTelemetryTracing()` on the scan's and the sink's builders, and the same for each lookup function and `FULL` cache load: the client records [OpenTelemetry spans]({{< relref "docs/connectors/datastream/firestore" >}}#opentelemetry-tracing) into the TaskManager's global instance, which an OpenTelemetry Java agent attached to the TaskManagers provides. Unset or `false`, every client is given the no-op instance and records no spans of its own; an attached agent's own gRPC instrumentation is outside this option. Planning a scan on the JobManager is not traced. Refused in `flink-sql-connector-gcp-firestore` |
| `geo-point-field-paths` | empty | Semicolon-separated field paths of `ROW<latitude DOUBLE, longitude DOUBLE>` values written as geographical points |
| `reference-field-paths` | empty | Semicolon-separated field paths of `STRING` values written as references to documents |
| `type-mismatch-policy` | `fail` | What a read does with a stored value whose type does not match its column: `fail` the read, or read the field as `null` |
| `scan.collection-group` | `false` | Scan every collection whose id is the last segment of `collection`, partitioned, rather than the one collection as a single split |
| `scan.partition.max-partitions` | *unset ⇒ the scan's parallelism* | Maps to `partitionCount`: the partitions a collection-group scan asks the service for; only with `scan.collection-group`; unused by a scan given a [pushed limit](#limit-pushdown); must be `1` for an Enterprise-edition database, which does not partition |
| `scan.read-time` | *unset ⇒ the service's time when the read is planned* | Maps to `readTime`: an ISO-8601 instant such as `2026-10-04T00:00:00Z`, truncated to the microsecond, within the past hour, or a whole minute within seven days with point-in-time recovery |
| `scan.max-rows-per-fetch` | `500` | Maps to `pageSize`: the documents one request asks for |
| `scan.filter-push-down.enabled` | `true` | Push predicates into a single-collection scan's query; when `false`, only an equality or `IN` on the document id is pushed; see [Filter pushdown](#filter-pushdown) |
| `scan.parallelism` | *unset ⇒ the planner's parallelism* | Flink's standard source parallelism override |
| `lookup.async` | `false` | Run the join as Flink's asynchronous lookup, with several reads in flight per subtask |
| `lookup.cache` | `NONE` | Flink's standard lookup cache mode: `NONE`, `PARTIAL` or `FULL` |
| `lookup.max-retries` | `3` | Reads after the first one, for `UNAVAILABLE`, `INTERNAL` and `DEADLINE_EXCEEDED` only |
| `lookup.partial-cache.expire-after-access` | *unset* | Flink's standard partial-cache access expiry |
| `lookup.partial-cache.expire-after-write` | *unset* | Flink's standard partial-cache write expiry |
| `lookup.partial-cache.cache-missing-key` | `true` | Whether the partial cache records a key that found no document |
| `lookup.partial-cache.max-rows` | *unset* | Maximum rows the partial cache keeps |
| `lookup.full-cache.reload-strategy` | `PERIODIC` | Flink's standard full-cache reload strategy: `PERIODIC` or `TIMED` |
| `lookup.full-cache.periodic-reload.interval` | *unset* | Interval between periodic full-cache loads; required by `PERIODIC`, and at least 1 ms, because Flink schedules it in whole milliseconds |
| `lookup.full-cache.periodic-reload.schedule-mode` | `FIXED_DELAY` | Periodic schedule mode: `FIXED_DELAY` or `FIXED_RATE` |
| `lookup.full-cache.timed-reload.iso-time` | *unset* | Local ISO time of a timed full-cache load; required by `TIMED` |
| `lookup.full-cache.timed-reload.interval-in-days` | `1` | Days between timed full-cache loads |
| `sink.write-mode` | `merge` | `merge`, `replace` or `update`, for a table with a PRIMARY KEY |
| `sink.throttling.enabled` | `true` | Maps to `throttlingEnabled`: whether the client library ramps the write rate up |
| `sink.throttling.initial-ops-per-second` | *unset ⇒ the client library's `500`* | Maps to `initialOpsPerSecond`, at least `1`; only with throttling enabled |
| `sink.throttling.max-ops-per-second` | *unset ⇒ `10000`, or the initial rate if that is higher* | Maps to `maxOpsPerSecond`, at least `1` and at least the initial rate; only with throttling enabled |
| `sink.write.max-attempts` | `11` | Maps to `writeMaxAttempts`: how many attempts the client library gives a write refused with a retryable status, the first included |
| `sink.retry.total-timeout` | *unset ⇒ the library's 60 s* | Maps to `retryTotalTimeout` |
| `sink.retry.initial-delay` | *unset ⇒ the library's 100 ms* | Maps to `retryInitialDelay`, at most `sink.retry.max-delay` |
| `sink.retry.delay-multiplier` | *unset ⇒ the library's ×1.3* | Maps to `retryDelayMultiplier` |
| `sink.retry.max-delay` | *unset ⇒ the library's 60 s* | Maps to `retryMaxDelay`, at least `sink.retry.initial-delay` |
| `sink.retry.initial-rpc-timeout` | *unset ⇒ the library's 60 s* | Maps to `retryInitialRpcTimeout`, at most `sink.retry.max-rpc-timeout` |
| `sink.retry.rpc-timeout-multiplier` | *unset ⇒ the library's ×1.0* | Maps to `retryRpcTimeoutMultiplier` |
| `sink.retry.max-rpc-timeout` | *unset ⇒ the library's 60 s* | Maps to `retryMaxRpcTimeout`, at least `sink.retry.initial-rpc-timeout` |
| `sink.retry.max-attempts` | *unset ⇒ the library's 5* | Maps to `retryMaxAttempts` |
| `sink.in-flight.max-writes` | `250` | Maps to `maxInFlightWrites`, at most `500` |
| `sink.in-flight.max-bytes` | `64 mb` | Maps to `maxInFlightBytes` |
| `sink.ordering-mode` | `none` | Maps to `orderingMode`: `per-key` applies changes to one document in the order the sink subtask received them, `none` does not order them |
| `sink.parallelism` | *unset ⇒ the input's parallelism* | Flink's standard sink parallelism override |

The [configuration reference]({{< relref "docs/reference/firestore" >}}#firestorewriteroptions) explains each writer option, and a refusal of a `scan.*`, `lookup.*` or `sink.*` value names the option key the `WITH` clause spells.

## Delivery guarantee

A scan restored from a checkpoint resumes each split just after the last document it passed, at the same read time, without reading a document twice or skipping one; if a failover rebuilds the split enumerator before a checkpoint has recorded the plan — none has completed, or only ones taken before planning finished — the read is planned again, at a new read time unless `scan.read-time` is set.

The sink is at-least-once: it waits for every write it has sent at each checkpoint, and a restart replays the records after the last completed one.
With a PRIMARY KEY, `merge`, `replace` and a delete are idempotent, so a replayed row writes the same document again; an `update` replayed after something outside the job deleted the document fails the job, and fails again after each restart until the document exists.
Without a PRIMARY KEY, a replayed row creates another document under a new id, so a restart can leave duplicates, and so can a retried write whose answer was lost; the `idsRedrawn` metric counts the second kind, together with drawn ids that named an existing document.
See the [DataStream delivery guarantee]({{< relref "docs/connectors/datastream/firestore" >}}#delivery-guarantee).

## Design decisions and testing

The table mapping, the markers and the declined alternatives are recorded in [ADR-0179]({{< param BookRepo >}}/blob/main/docs/adr/0179-the-firestore-table-sink-writes-one-collection-keyed-by-document-id.md), filter pushdown, with the service's matching measured on both editions, in [ADR-0197]({{< param BookRepo >}}/blob/main/docs/adr/0197-the-firestore-scan-pushes-equalities-as-necessary-conditions.md), and limit pushdown in [ADR-0201]({{< param BookRepo >}}/blob/main/docs/adr/0201-the-firestore-and-datastore-scans-push-a-limit-as-one-split.md).
The emulator integration tests write every type through SQL and read the documents back with the client library, read every type back through a SQL scan, and join against documents through blocking and asynchronous lookups and through the full lookup cache; the uber-jar's tests write through its relocated classes.
A filtered scan is compared with the same predicate over a collection-group table of the same documents, which pushes nothing, nested fields, fixed-length columns, ranges, `IN`, `IS NOT NULL` and millisecond timestamps included, read in pages of two so that every query resumes at a cursor, and a document-id equality and range with a filter on the document path.
The gated suite runs the pushed equalities against a Standard- and an Enterprise-edition database, an id and a map field's equality on a Standard-edition one, compares the ranges, `IN` and `IS NOT NULL` on both editions with the same scan with `scan.filter-push-down.enabled` off, a 32-bit integer on Enterprise included, and holds the Standard edition's refusal of a range beside an equality on another field.
