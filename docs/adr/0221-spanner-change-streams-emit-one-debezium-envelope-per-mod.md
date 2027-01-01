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

# ADR-0221: Spanner Change Streams emit one Debezium envelope per mod

- Status: Accepted
- Date: 2026-12-19; revised in place by [#2567](https://github.com/flink-gcp/flink-connector-gcp/issues/2567)
  (2026-12-20: every value capture type, images by capture type, `debezium` mode name) and by
  [#2624](https://github.com/flink-gcp/flink-connector-gcp/issues/2624) (2027-01-01: configurable
  prefix of the SQL key copies)
- Issues: [#2195](https://github.com/flink-gcp/flink-connector-gcp/issues/2195),
  [#2567](https://github.com/flink-gcp/flink-connector-gcp/issues/2567),
  [#2624](https://github.com/flink-gcp/flink-connector-gcp/issues/2624)
- Modules: spanner, docs-validation
- Current behavior: `docs/content/docs/connectors/table/spanner.md` § Debezium envelopes and
  § Images by capture type, and `docs/content/docs/connectors/datastream/spanner.md` § Debezium
  envelopes

## Context

Jobs that read topics written by the [Debezium Spanner connector](https://debezium.io/documentation/reference/stable/connectors/spanner.html) expect one record per change, with `before`, `after`, `op` and a `source` struct that carries the commit coordinates.
The BigQuery sink's `DebeziumSpannerCdcSequenceNumberProvider` orders changes by four of those coordinates: `connector`, `ts_ns`, `sequence` and `mod_number`.
Flink's own Debezium encoders cannot produce that shape from this connector's changelogs.
In Flink 2.2.1, `debezium-json` and `debezium-avro-confluent` write only `before`, `after` and `op`, with operations `c` and `d`, so an update becomes a delete followed by a create and no `source` reaches the topic.
On the reading side, Flink's `debezium-avro-confluent` decoder exposes no `source` metadata.
That reader gap is [FLINK-20454](https://issues.apache.org/jira/browse/FLINK-20454) upstream ("Allow to read metadata for debezium-avro-confluent format"), which [#2556](https://github.com/flink-gcp/flink-connector-gcp/issues/2556) tracks here.

What a Debezium-shaped image can hold depends on what Spanner sends, and that differs by value capture type.
Measured on real Spanner (Evidence), an update under `OLD_AND_NEW_VALUES` or `NEW_VALUES` lists only the key and the changed columns in its column types and sends values for those columns alone.
An update under `NEW_ROW` or `NEW_ROW_AND_OLD_VALUES`, and an insert or a delete under every capture type, lists every watched column.
Old values arrive only under the two old-value types: the changed columns' old values for an update, and every column's old value for a delete.
`NEW_ROW` and `NEW_VALUES` send no old values.

Debezium's Spanner connector does not distinguish capture types.
It builds `before` from the keys plus whatever `old_values` holds and `after` from the keys plus `new_values`, and it declares every non-key column optional.

## Decision

Where this record attributes a point, it names one of three sources.
The owner decided some points during [#2195](https://github.com/flink-gcp/flink-connector-gcp/issues/2195) on 2026-12-19, as [PR #2555](https://github.com/flink-gcp/flink-connector-gcp/pull/2555) records, and others in [#2567](https://github.com/flink-gcp/flink-connector-gcp/issues/2567) on 2026-12-20.
Other points were in #2195's scope as filed on 2026-11-18: a design consultation with Codex and Fable on 2026-12-19 agreed on them, as PR #2555 records, and the implementing session adopted them without asking the owner.
The third source is the implementing session, and each of its own choices says so.

The source offers an insert-only change-stream mode, `scan.change-stream.changelog-mode = 'debezium'` (`ChangeStreamChangelogMode.DEBEZIUM`), beside the `full` and `upsert` changelogs of [ADR-0105](0105-the-spanner-table-change-stream-source-emits-full-or-keyed-changelogs.md).
A separate insert-only mode was in #2195's scope as filed, the consultation agreed on it, and the implementing session adopted it.
The owner chose the value `debezium` in #2567; it is the value [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557) settles for Bigtable's Debezium output, so one value names the Debezium output of both connectors.
The source emits one envelope per mod: an insert becomes `c` with only an `after` image, an update becomes `u` with both images, and a delete becomes `d` with only a `before` image; the absent image is null.
A record from another table is skipped before any validation.
The converter stages every envelope of a record and collects them only after the last mod has converted, so a failing mod emits nothing from its record.
Each envelope keeps the original mod number.
The Table and DataStream APIs share one image mapping and one projection (`DebeziumEnvelopeLayout`).

### Images by capture type

The owner chose in #2567 to accept every value capture type, as Debezium does, and to build each image from what the record sends.
Requiring `NEW_ROW_AND_OLD_VALUES` was never the owner's decision: it was in #2195's scope as filed, a Codex and Fable consultation agreed on it, and the implementing session adopted it without asking the owner.
It is not part of this decision.

An image holds the record's keys plus the columns the record sends.
`after` takes the columns `new_values` holds, and `before` the columns `old_values` holds, with an absent `old_values` read as an empty one.
An insert's `after` therefore holds the keys and the inserted values under every capture type.
The owner kept one exception to Debezium's rule: an update under `NEW_ROW_AND_OLD_VALUES` gets a complete `before`, built by laying the old values over the complete new row.
A `before` that leaves a column out carries null where that column's old value belongs, so it cannot retract a downstream aggregation over that column (Evidence, measured with a key-only `before`), and under this capture type the complete new row is there to rebuild the old one.

| Capture type | Update `before` | Update `after` | Delete `before` |
| --- | --- | --- | --- |
| `NEW_ROW_AND_OLD_VALUES` | Old values over the complete new row | Complete new row | Keys and every column's old value |
| `OLD_AND_NEW_VALUES` | Keys and the changed columns' old values | Keys and the changed columns' new values | Keys and every column's old value |
| `NEW_ROW` | Keys only | Complete new row | Keys only |
| `NEW_VALUES` | Keys only | Keys and the changed columns' new values | Keys only |

Under `OLD_AND_NEW_VALUES` and `NEW_VALUES` the partial `after` is what Spanner sends and what Debezium forwards.
The owner accepted it as Debezium-compatible, on the condition that the documentation tells upsert consumers what it does to them (Consequences).

The capture type that decides a record's images is the one the record carries (owner, 2026-12-20).
An `ALTER CHANGE STREAM` that changes the capture type while a job runs therefore changes the images from the first record under the new type, as it does in Debezium.
The owner declined detecting such a change, either as a failure or as an opt-in setting: a change that breaks what consumers rely on is the responsibility of whoever makes it, and the connector does not second-guess it.
The documentation instead tells users that processing continues under the new type. It says that a change every consumer accepts can be made online, and that the job should be stopped first for any other change (owner).

### What a record may leave out

The owner chose in #2567 that a value may be absent only where Spanner sends part of a row.
Two cases qualify.
In an update under `OLD_AND_NEW_VALUES` or `NEW_VALUES`, a declared column the record does not list is null in both images; every column the record does list must carry its new value, and under `OLD_AND_NEW_VALUES` its old value as well.
Under `NEW_ROW` and `NEW_VALUES`, the non-key fields of every `before` are null, because those capture types send no old values.

Every other record lists every watched column and sends every value its capture type includes, so a declared column or value it omits fails the record, as it does in the `full` and `upsert` modes.
That refusal makes a misspelled column, or one the stream does not watch, fail the first complete record instead of reading as null forever.
The implementing session chose to verify key membership only when key copies in SQL or `primaryKey(...)` in DataStream name the key.
Then a record that omits a key column fails under every capture type, and the record's key columns must be exactly those.
Every column a record lists keeps its type check against the declared type.
This decision leaves the `full` and `upsert` modes, including their capture-type requirements, as ADR-0105 records them.

### Image nullability

A null non-key field in an image may mean that the record did not send the value rather than that the column is NULL, and in a partial image nothing tells the two apart.
The owner therefore chose in #2567, for this connector and for Bigtable's Debezium output in [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557), that the images' non-key fields are always nullable, whatever the table declares; Debezium's Spanner connector makes the same choice.
The owner also chose how each API applies the rule: the DataStream builder widens the non-key fields, and planning refuses a SQL table that declares one NOT NULL, with that reason.

`DebeziumEnvelopeFunction.Builder` makes every image field outside `primaryKey(...)` nullable itself, and the key fields keep their declared nullability.
A SQL table learns the key only from its key copies, so every image field without a copy counts as non-key, and the table factory refuses one declared NOT NULL when the table is planned.
The implementing session placed that check in the factory and wrote its message.
The message names the field and says why.
It also offers the alternative for a primary-key column: copy every primary-key column under the configured prefix (`key_<column>` by default), because the copies must cover the whole key and only records can check that they do.

### SQL layout

The user writes the whole envelope in the DDL and the connector validates it; the consultation agreed on a user-declared DDL, and the implementing session adopted it.
The implementing session chose that the connector matches the declared columns by name, in any order.
`before` and `after` are required, identical and nullable `ROW` types, and the watched schema is derived from them.
`op` is a required `STRING`.
An optional `source` row selects any subset of a closed catalogue of fields, in any order; the owner chose in #2195 that any subset may be declared.
`ts_ms`, `ts_us` and `ts_ns` are each an optional `BIGINT` column.
The source fills `op`, the timestamps and every `source` field on every envelope, so each accepts either nullability.

Optional `key_<column>` copies let a Kafka sink key its records by the primary key; the owner chose a fixed `key_` prefix in #2195, which 1.7.0 released.
The owner replaced the fixed prefix in #2624 with the option `scan.change-stream.debezium.key-prefix`, whose default is `key_`, so that a table whose key columns already follow another convention, such as `pk_`, needs no view to rename them.
Kafka's `key.fields-prefix` cannot do this, because it controls the message key the sink writes, not the columns the source accepts.
The prefix changes only the copies' names, and the modes without copies refuse the option.
The implementing session chose in #2624 to refuse a prefix under which a declared envelope column also names a copy, because the column would be filled with the envelope's value and never with the key: with the prefix `ts_` and an image field `ms`, a declared `ts_ms` would carry the processing time.
An explicit prefix on a table that declares no copies is accepted, because the copies are optional.
Each copy must match its image field's type and nullability, the copies must cover the whole key, and the reader checks the copied set against each record's key columns.
The copies take their values from `after` for creates and updates and from `before` for deletes.
A `debezium` table declares no SQL `PRIMARY KEY`, and the three coordinate options of [ADR-0194](0194-change-stream-sources-fill-physical-commit-coordinate-columns.md) stay exclusive to `upsert`; the implementing session adopted both refusals during #2195.
Readable metadata and `SOURCE_WATERMARK()` stay independent of the envelope.

### Source row and timestamps

The `source` catalogue follows the field spelling of Debezium 3.7.1.Final's Spanner `SourceInfo`, including `number_records_in_transaction`.
It preserves Spanner's zero-padded record sequence and the transaction tag, empty tags included.
It omits Debezium's `version`, `name`, `partition_token`, `low_watermark`, `read_at_timestamp` and `record_sequence_prefix`, a choice the implementing session adopted during #2195, and it leaves out this connector's `mod-type` metadata.

`source.ts_ms`, `source.ts_us` and `source.ts_ns` are commit time.
The owner chose in #2195 that the outer `ts_ms`, `ts_us` and `ts_ns` are processing time, sampled once per record.
They can therefore change on replay, and only the `source` timestamps suit replay-stable ordering.
Every conversion to epoch units uses checked arithmetic, and an overflow fails the record.

### DataStream adapter

On DataStream, `SpannerChangeStreamDeserializationSchema.identity()` reads the raw `DataChangeRecord` stream once, and one `DebeziumEnvelopeFunction` per table turns its branch into envelopes.
A per-table adapter was in #2195's scope as filed and the consultation agreed on it; the implementing session adopted it and chose the public identity deserializer that feeds it.
Each function has a known value type and a key type whose fields follow the configured `primaryKey(...)` order.
The owner chose in #2195 to offer a public key-projection serialization schema.
`DebeziumEnvelopeKeySerializationSchema`, which the function's `keySerializationSchema(...)` creates, projects the key from `after` for creates and updates and from `before` for deletes.
A wrapped Flink key serializer that returns null fails the write under [ADR-0001](0001-a-serializer-returning-null-skips-the-record.md), because the alternative is an unkeyed record.
Flink's table runtime describes the nested rows, and the application owns the serializers and the Kafka sink, so no format, registry or Kafka dependency enters the connector.

The identity factory, the function, the key serializer and `DataChangeRecord` are `@PublicEvolving` under the youth clause of [ADR-0141](0141-a-surfaces-stability-tier-is-set-by-what-can-reshape-its-inputs-and-outputs.md).

### DataStream package

The owner chose in #2195 the package `source.changestream.debezium` and the names `DebeziumEnvelopeFunction` and `DebeziumEnvelopeKeySerializationSchema`, from among naming proposals by Codex and Fable.
The two types turn a `DataChangeRecord` into a Debezium-shaped envelope and its key for downstream consumers.
Another adapter that gave the same record a different consumer-facing shape would belong in a sibling package, but none is planned, so the package does not pass the layer test of [ADR-0055](0055-connector-packages-follow-one-skeleton-and-a-layer-exists-only-where-a-sibling-can-arrive.md).
The package is an exception to that test.
It keeps the Debezium adapters apart from the change-stream source itself, beside the internal `enumerator` and `reader` subpackages, and it is not a precedent for single-use layers.
The identity factory stays on `SpannerChangeStreamDeserializationSchema`.
The sealed `ChangeStreamRowLayout` hierarchy, `DebeziumEnvelopeLayout` included, stays in `table.source` for package-private access to the shared conversion path.

## Evidence

- **Real Spanner**, 2026-12-20, recorded on
  [#2567](https://github.com/flink-gcp/flink-connector-gcp/issues/2567).
  A temporary 100-processing-unit instance, with one change stream per capture type, recorded an insert of `(1,'a1','b1')`, an update of column `a` only, and a delete.
  DML and mutations gave identical records.

  | Capture type | Update column types | Update `new_values` | Update `old_values` | Delete `old_values` |
  | --- | --- | --- | --- | --- |
  | `OLD_AND_NEW_VALUES` | id, a | `{"a":"a2"}` | `{"a":"a1"}` | all columns |
  | `NEW_VALUES` | id, a | `{"a":"a2"}` | `{}` | `{}` |
  | `NEW_ROW` | id, a, b | `{"a":"a2","b":"b1"}` | `{}` | `{}` |
  | `NEW_ROW_AND_OLD_VALUES` | id, a, b | `{"a":"a2","b":"b1"}` | `{"a":"a1"}` | all columns |

  Under all four capture types the insert and the delete listed every column (id, a, b), and the insert's `new_values` held `{"a":"a1","b":"b1"}`.
  A second run on another temporary instance inserted only `(id, a)`.
  Under all four capture types the insert still listed id, a and b and sent `new_values` `{"a":"a1","b":null}`, through DML and mutations alike, so an insert never omits a declared column.
  The emulator (1.5.59) differs: it lists every column for a DML update.
- **Debezium's Spanner connector** at v3.7.1.Final, read from source: `before` is the keys plus `old_values` and `after` the keys plus `new_values`, with no branch on capture type, and a missing `old_values` becomes an empty object.
  `KafkaSpannerTableSchemaFactory.buildValueSchema` makes every non-primary-key column optional.
- **Flink's Debezium decoders**, Flink 2.2.1 and 1.20.6, `debezium-json` and `debezium-avro-confluent`, measured on 2026-12-20 for
  [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557) with identical results on both versions.
  A null `before` on `u` or `d` throws, and `debezium-json.ignore-parse-errors=true` drops the change.
  A key-only `before` decodes as an `UPDATE_BEFORE` or `DELETE` whose non-key fields are null.
  A reader that declares a non-key field NOT NULL receives the null silently through `debezium-json` and fails through `debezium-avro-confluent`.
- **Downstream consumers of partial images**, measured on 2026-12-20 for
  [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557) with envelopes whose key-only `before` and partial `after` take the shapes this mode produces.
  Through `upsert-kafka`, a partial `after` left `[1, null, b@y]` for a key whose name an earlier change had set, and a key-only `before` did not retract a `GROUP BY` over a non-key column.
  The Debezium JDBC sink 3.7.1.Final with `primary.key.mode=record_key` accepted a key-only `before` for `u` and `d`, failed the task at the next record after a `d` with a null `before`, and wrote NULL into every field of a partial `after` that the record's schema contains.
- **Tests that hold the rules.**
  In the spanner module, `DebeziumEnvelopeCaptureTypeTest` runs both APIs over every capture type and mod type with the measured record shapes.
  It also holds the refusals: an omitted key column under every capture type, an omitted column or value where Spanner sends every column, a listed column without its value in a partial update, and the type check of every listed column, and it checks that `full` and `upsert` still refuse an omitted column.
  `SpannerDynamicTableFactoryTest` holds the SQL layout's refusals, including a NOT NULL image field outside the key copies.
  `DebeziumEnvelopeFunctionTest` holds the DataStream widening of non-key fields.
  `SpannerChangeStreamRowDataDeserializationSchemaTest` holds both clocks, every source field, composite key copies and the original mod number, and the capture types that `full` and `upsert` still refuse.
  `SpannerTableSourceITCase` runs a composite-key insert, update and delete through the emulator.
  In docs-validation, `SpannerDebeziumFormatTest` round-trips adapter output through `debezium-json` and registry-framed `debezium-avro-confluent` and checks the BigQuery sequence number from both.
  It also decodes a partial `NEW_VALUES` update and a key-only `NEW_ROW` delete through `debezium-json`, with null non-key fields.

## Alternatives declined

- **Accept only `NEW_ROW_AND_OLD_VALUES`, or refuse the capture types whose updates are partial.**
  Debezium accepts every capture type, and a job whose stream uses another one could not use the mode at all.
  A partial `after` does overwrite untouched columns in an upsert consumer, which is why the owner declined a Bigtable output with a partial `after` in [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557).
  Here, however, Spanner itself sends the partial row, so the owner chose to pass it on as Debezium does and to document the effect.
- **A null `before` where the record sends no old values.**
  Flink's Debezium decoders reject a `u` or `d` without `before`, `ignore-parse-errors` drops such a change silently, and the Debezium JDBC sink fails its task on one.
  A key-only `before` decodes and still identifies the row.
- **Debezium's partial `before` under `NEW_ROW_AND_OLD_VALUES`.**
  A downstream retraction would lose the unchanged non-key values, although the complete new row is available to rebuild the old row.
- **Treat a partial update like any other incomplete record.**
  The service omits every unchanged column from an update's record under `OLD_AND_NEW_VALUES` and `NEW_VALUES`, so every update under those capture types would fail.
- **Read every absent declared column as null.**
  A misspelled column, or one the stream does not watch, would read as null on every record and never fail.
- **Keep the declared nullability of non-key image fields.**
  A NOT NULL field would carry a null whenever a record does not send its value, which an Avro consumer fails on and a JSON consumer accepts silently.
- **`envelope` as the mode value or as an alias.**
  Bigtable already has a released `envelope` mode with another shape, and its Debezium output takes `debezium`.
  No release contains a Spanner `envelope` value, so no alias is needed.
- **A fixed, exact SQL `source` row.**
  A job that forwards the four ordering coordinates would have to declare the entire catalogue.
- **Unprefixed key copies.**
  A key column named `op` would collide with the envelope; Kafka can strip the prefix from the key and leave the copies out of the value.
- **No outer timestamps.**
  Consumers use processing time to measure lag, and SQL can omit each timestamp independently.
- **A `source` assembled from metadata columns.**
  Every job would have to supply the identifiers and implement unit conversion and field translation itself, and metadata would stop being independent of the format.
- **One multi-table deserializer.**
  Tables with different image and key schemas cannot share one concrete Flink row type without a union schema or an extra routing protocol.
- **`format.debezium`.**
  In Flink, a `formats.*.debezium` package holds a format factory, selected by `format`, `key.format` or `value.format`, and the byte-level schemas it creates.
  The adapter owns no wire format; the application chooses how to encode the rows.
- **`source.debezium`.**
  Beside the `batch` and `changestream` source families, the name would suggest a source that runs an embedded Debezium engine.
- **A module-root `debezium` package.**
  The module root holds types shared across the connector, and these adapters belong to the Change Streams source.
- **A `SpannerDebezium` type-name prefix.**
  The package already names the product, and naming the types for their shape follows `avro.AvroRecordSerializationSchema`.

## Consequences

A job moving from Debezium's Spanner connector publishes to new topics and Schema Registry subjects.
The images carry this connector's typed values where Debezium writes strings for TIMESTAMP, NUMERIC, DATE, JSON and TOKENLIST, and an update's `before` under `NEW_ROW_AND_OLD_VALUES` is complete where Debezium's is partial.

Under `OLD_AND_NEW_VALUES` and `NEW_VALUES` an update's `after` is partial, so a consumer that upserts it, such as the Debezium JDBC sink, a Flink upsert sink or a BigQuery CDC table, writes NULL into the columns the change did not touch.
The Table documentation warns about this and directs such consumers to `NEW_ROW` or `NEW_ROW_AND_OLD_VALUES`.
A key-only or partial `before` carries null for every column it leaves out, so it cannot retract a downstream aggregation over such a column, and `NEW_ROW_AND_OLD_VALUES` is the only capture type whose images are all complete.
A declared column that is misspelled or unwatched fails the first record that lists every watched column, such as an insert or a delete, rather than the first partial update.

The stream carries no snapshots, heartbeats, low watermarks or tombstones, so Kafka compaction retains a delete envelope instead of removing the key.
Flink's `debezium-json` decoder exposes the `source` map the BigQuery sequence provider reads.
An Avro consumer that needs the same coordinates reads the whole envelope as a `GenericRecord` through `ConfluentRegistryAvroDeserializationSchema.forGeneric` and extracts the nested `source` record; both paths yield the same sequence number for a mod.
Flink 2.2.1's registry Avro writer uses the legacy timestamp mapping and cannot encode `TIMESTAMP_LTZ`, the connector's mapping for a Spanner TIMESTAMP, so an image with such a column uses JSON.
`SpannerDebeziumFormatTest` exercises both formats on adapter output in docs-validation, which keeps every format, registry and Kafka dependency outside the connector.
