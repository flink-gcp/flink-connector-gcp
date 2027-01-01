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

# ADR-0226: Bigtable Change Streams emit Debezium-compatible records from every mutation or one selected cell

- Status: Accepted; refines
  [ADR-0106](0106-the-bigtable-table-change-stream-is-an-insert-only-mutation-envelope.md), whose
  selected-cell mode no longer fails on a garbage collection of the selected cell, which it now
  ignores by default or reads as a key-only delete, and
  [ADR-0194](0194-change-stream-sources-fill-physical-commit-coordinate-columns.md), whose
  coordinate options are refused under the new mode
- Date: 2026-12-20 (measured 2026-12-20; garbage collection decided 2026-12-26 after a measurement
  on 2026-12-24, and measured again on 2026-12-27; configurable prefix of the SQL key copy
  2027-01-01)
- Issues: [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557),
  [#2620](https://github.com/flink-gcp/flink-connector-gcp/issues/2620),
  [#2624](https://github.com/flink-gcp/flink-connector-gcp/issues/2624)
- Modules: bigtable (`table`, `table.source`, `source`, `source.changestream.debezium`),
  bigquery (`sink.cdc`, `table.sink`), docs-validation
- Current behavior: `docs/content/docs/connectors/table/bigtable.md` § Debezium records and
  § Garbage collection of the selected cell; `docs/content/docs/connectors/datastream/bigtable.md`
  § Debezium records; `docs/content/docs/reference/bigtable.md`
  § `DebeziumSelectedCellDeserializationSchema.builder()`;
  `docs/content/docs/connectors/table/bigquery.md` § Bigtable commit timestamps and tie breakers

## Context

A Bigtable Change Streams mutation says what the writer did, not what the row was before.
In google-cloud-bigtable 2.91.0 a `SetCell` carries the new value, a `DeleteCells` a timestamp range and a `DeleteFamily` a family, and none of them carries the previous value.
A before image could therefore come only from per-key state that remembers each row, which is the mechanism of Flink's `ChangelogNormalize`.

Debezium has no Bigtable connector.
That gap is the reason for the owner's goal: this connector itself provides Debezium-compatible output, as the Spanner source does under [ADR-0221](0221-spanner-change-streams-emit-one-debezium-envelope-per-mod.md).
The output is useful only if Flink's Debezium readers accept it.
Flink's `debezium-json` and `debezium-avro-confluent` decoders read a `c` record with a null `before` as an insert, and they reject `u` and `d` records whose `before` is null.
They accept a `before` that carries only the key, and decode it as a retraction holding the key and nulls (Evidence).

Flink's own writers cannot produce such records from the existing modes.
Given a table that declares the `selected-cell` upsert changelog, the planner puts a `ChangelogNormalize` in front of every Debezium route.
That route writes a later upsert as `d` followed by `c`, writes no `u` and no `source`, and drops the delete of a key the job has not seen (Evidence).
The source therefore has to build the record itself.

[ADR-0106](0106-the-bigtable-table-change-stream-is-an-insert-only-mutation-envelope.md) gave the source two released modes, and both serve as inputs here.
The `envelope` mode is a lossless log of every mutation's row key and ordered entries.
The `selected-cell` mode reads a producer protocol under which one cell holds the complete logical row, so every upsert already carries the full new row and every delete its key, without state.
Under that record a garbage-collection mutation affecting the selected cell failed the job.

## Decision

Each point names who decided it.
A point marked "owner" is one of the decisions the owner recorded in [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557) on 2026-12-20, or on 2026-12-26 for garbage collection, after design consultations with Codex and Fable 5.2 and the measurements under Evidence that preceded it; where such a decision adopts a model's proposal, the point says so.
A point marked as an implementation reading is a choice the implementing session (Claude) made while writing the code, which the owner has not decided.
A point that adopts a model's proposal without an owner decision names the model and the implementing session.
The last subsection records four points the implementing session proposed and the owner approved on 2026-12-20.

### A third changelog mode with an explicit input

- **Mode** (owner).
  `scan.change-stream.changelog-mode = 'debezium'` selects the Debezium-compatible output.
  It is the value Spanner's Debezium mode takes once [#2567](https://github.com/flink-gcp/flink-connector-gcp/issues/2567) renames that mode's unreleased `envelope` value.
  The released `envelope` and `selected-cell` modes keep their contracts, except for the garbage-collection change below.
- **Input** (owner; key name proposed by Fable).
  A required, default-less option `scan.change-stream.debezium.input-mode` chooses `envelope` or `selected-cell`.
  A user who wants every mutation chooses `envelope`; one who needs `u` and `d` for a specific cell chooses `selected-cell`.
  The enum `ChangeStreamDebeziumInputMode` that backs the option is an implementation reading.
  The option is refused under the other changelog modes, and like the other Change Streams options it is refused on bounded scans and on sinks (implementation reading).
- **Insert-only source** (implementation reading, following ADR-0221).
  Both inputs plan an insert-only source, so Flink adds no `ChangelogNormalize`, and neither takes a SQL primary key.
  Columns match by name in any order: identical nullable `before` and `after` rows, `op STRING`, an optional `source` row, and optional `ts_ms`, `ts_us` and `ts_ns` `BIGINT` columns.
  Readable metadata works as in the other modes.
  The outer timestamps sample processing time once per mutation (implementation reading, following ADR-0221).
- **Coordinate options** (owner, accepting a point Codex and Fable both proposed).
  `scan.change-stream.commit-timestamp-column` and `scan.change-stream.tie-breaker-column` of ADR-0194 are refused under `debezium`, because the `source` column carries the commit timestamp as `ts_ns` and the tie breaker as `tie_breaker` when it declares them.

### The envelope output

- **Record** (owner).
  Each mutation becomes one record with `op = c`, a null `before`, and the existing envelope image of `row_key` and `entries` as `after`.
  The operation is `c` because each mutation creates a new log record.
  The image must be exactly the envelope row of ADR-0106.
- **No message key** (owner, accepting a point Codex and Fable both proposed).
  The envelope output has no automatic message key.
  Two mutations of one row are distinct records, and a row-key key would let a compacted topic or an upsert sink discard the earlier ones.
  The envelope output also refuses a declared key copy (implementation reading), because Kafka's `key.fields` could otherwise make that copy the message key the owner's point rules out.
- **Options** (implementation reading).
  The envelope input decodes no cell, so it refuses the selected-cell options, `value.format` and `decode.trailing-bytes`, as the released `envelope` mode refuses `decode.trailing-bytes`.

### The selected-cell output

- **Record** (owner).
  A replacement under the producer protocol becomes `op = u`, with a key-only `before` and the decoded row as `after`.
  A full delete becomes `op = d`, with a key-only `before` and a null `after`.
  A key-only `before` holds the row key, decoded into its image field through `CellValueCodec`, and null in every other field.
  Mutations of other cells produce no record.
- **Key copy** (owner, accepting a point Codex and Fable both proposed).
  The row requires exactly one `key_<field>` copy naming the image field that receives the row key.
  The requirement that the copy has the same type and nullability as that field is an implementation reading.
  Kafka's `key.fields` and `key.fields-prefix` can make the copy the message key.
- **Key prefix** (owner, #2624).
  1.7.0 released the fixed prefix `key_`.
  `scan.change-stream.debezium.key-prefix` now sets it, with `key_` as the default, so that a table whose key columns follow another convention needs no view to rename them; [ADR-0221](0221-spanner-change-streams-emit-one-debezium-envelope-per-mod.md) records the same option for Spanner.
  The envelope input and the other modes refuse the option, because they take no key copy.
  A prefix under which a declared envelope column also names a copy, such as `ts_` with an image field `ms` and a declared `ts_ms`, is refused (implementation reading): the column has two meanings, and the source could fill only one of them.
- **Options** (implementation reading).
  The selected-cell input requires the family, Base64 qualifier and source cluster options of ADR-0106 and an insert-only `value.format`.
  It decodes the row key under `decode.trailing-bytes` as the keyed mode does; the last subsection records what the documentation recommends for it.
  The keyed mode and this input decode keys and payloads through one `SelectedCellDecoder`, so the two cannot disagree about a row (implementation reading).

### Image nullability

A null non-key field in `before` or `after` means the record did not send that value, not that the column is NULL (owner).
The non-key image fields are therefore always nullable, whatever the table declares.
A SQL table whose `before` or `after` declares a non-key field `NOT NULL` is refused at planning, naming the field and this reason.
The DataStream builder makes the non-key image fields nullable itself.
Debezium's Spanner connector does the same: `KafkaSpannerTableSchemaFactory.buildValueSchema` in 3.7.1.Final makes every non-primary-key column optional.

### The source row

The `source` row carries as much change-stream metadata as the mutation supplies (owner).
Its catalogue is closed, and a table may declare any subset of it in any order (implementation reading, following ADR-0221):

- **`connector`**: `bigtable`.
- **`snapshot`**: the string `false`.
- **`ts_ms`, `ts_us`, `ts_ns`**: the commit time in epoch milliseconds, microseconds and nanoseconds, computed with checked epoch arithmetic.
- **`project_id`, `instance_id`, `table`, `app_profile_id`**: the configured identifiers.
- **`mutation_type`**: `USER` or `GARBAGE_COLLECTION`.
- **`source_cluster_id`**: the cluster a user mutation was written on, and null for garbage collection.
- **`tie_breaker`**: the service's `INT` tie breaker among mutations committed at the same time.
- **`selected_cell_family`, `selected_cell_qualifier`**: the selected cell, under the selected-cell input only; the last subsection records them.

The row deliberately excludes the estimated low watermark, the continuation token and the partition range, aligned with Spanner, and the row key bytes (owner).
The first three are source protocol state, and the row key is already in the images.
A field filled on every record of the input accepts either nullability (implementation reading, following ADR-0221).
A SQL `source` row must declare `source_cluster_id` nullable, because a garbage-collection mutation leaves it null (implementation reading).
The reading follows the owner's image-nullability rule, under which a field the record can leave null is always nullable, and ADR-0221, under which only an always-populated `source` field accepts either nullability.

### Garbage collection

A garbage-collection mutation that deletes the selected column cannot say whether the column still holds a version (Evidence).
Garbage collection deletes each collected column over the timestamps up to just past the newest version it collects, so removing the column's only version and removing an older version below a version that stays produce the same mutation.
Reading every such collection as the row's removal, as this record first decided, would delete downstream a row the table still holds whenever the column held a second version.

- **A policy option** (owner; proposed by Codex and Fable 5.2).
  `scan.change-stream.selected-cell.garbage-collection`, and `garbageCollection(...)` on the DataStream selected-cell builder, choose what a garbage-collection mutation that deletes the selected column, over any timestamp range, or the selected family emits.
  The owner named the two uses it serves: a downstream that follows garbage collection, and one that ignores it.
  `delete` emits the key-only delete, `d` in the `debezium` mode's selected-cell output with `source.mutation_type = GARBAGE_COLLECTION` and a null `source.source_cluster_id`, and a key-only `DELETE` in the released `selected-cell` mode.
  `ignore` emits nothing.
  The option name, the enum `SelectedCellGarbageCollection` that backs both, and applying the choice to every collection of the selected cell rather than distinguishing an unbounded range are implementation readings.
- **`ignore` as the default** (owner).
  A collection reaches the change stream days after its data expired, so a delete from it is a late expiry in any case, and an ordinary Bigtable table carries a garbage-collection rule, so a default that stopped or deleted would act on most tables.
  The released `selected-cell` mode used to fail the job on such a mutation; it now emits nothing by default.
- **No `fail` value** (owner).
  Codex and Fable 5.2 proposed failing the job as the default, to keep the released behaviour.
  The owner found no use for it: a job stopped on a collection can only be restarted under `ignore` or `delete`, the same choice made earlier, and a stop longer than the change stream's retention cannot resume at all.
- The configured source cluster is not compared, because a garbage-collection mutation has none.
  A garbage-collection entry that sets or aggregates the selected cell fails the job under either setting, and a collection that touches only other cells produces nothing (implementation reading).
- In the envelope output a garbage-collection mutation is a `c` record like any other.

The output reflects a collection when the change stream delivers it, which can be days after a family's maximum age passes (owner).
Google's [garbage collection overview](https://docs.cloud.google.com/bigtable/docs/garbage-collection) says that collection "typically takes a few days but might take up to a week", and that "Until the data is deleted, it appears in read results".
Google's [Change Streams overview](https://docs.cloud.google.com/bigtable/docs/change-streams-overview) says that a change stream captures garbage-collection changes.
The connector builds no mechanism of its own to expire rows earlier.
The change stream's record is the service's statement that the data is gone, and only Google can shorten the delay before it arrives.
The user documentation states that a garbage-collection deletion is not delivered when the maximum age passes, cites both pages, and gives the measured delay.

### DataStream API

- **Two schemas** (owner; Codex's proposal).
  The DataStream API offers the two outputs through two deserialization schemas in `source.changestream.debezium`: `DebeziumMutationDeserializationSchema` for the envelope output and `DebeziumSelectedCellDeserializationSchema` for the selected-cell output.
  Separate types let the selected-cell output alone refuse entry filters.
- **Entry filters** (owner).
  `DebeziumSelectedCellDeserializationSchema#forSource(...)` refuses a source whose family or qualifier filters remove entries, which fails `BigtableChangeStreamSourceBuilder#build()`.
  A `DeleteFamily` survives a qualifier filter in `BigtableChangeStreamMutationConverter`, so a filter that removed the selected `SetCell` after it would turn a replacement into a false `d`.
- **Source description** (owner: no `instanceof` checks in the builder, and approval of this hook; Codex's suggestion: bind the identity from the source configuration; the details are implementation decisions).
  Neither schema takes a table or an application profile.
  `BigtableChangeStreamDeserializationSchema` gains a default method, `forSource(BigtableChangeStreamSourceDescription)`, which returns the deserializer unchanged.
  `BigtableChangeStreamSourceBuilder#build()` calls it on every deserializer with its own `TableDestination`, profile and whether entry filters are set.
  Both Debezium schemas override it to return a copy that reports the table and profile, so the `source` row cannot report another table, and the selected-cell schema refuses entry filters there.
  The builder therefore inspects no deserializer's type, and a user's wrapping deserializer can forward the call.
  A schema that never receives the call fails when it is opened and says to forward `forSource(...)`.
  A wrapper that never opens it is the user's own code.
  It replaces two `instanceof` checks in the builder: one found the schemas through an `@Internal` interface to bind them, and one found the selected-cell schema to refuse entry filters.
  The implementing session set aside two other shapes.
  Carrying the table and profile in `BigtableChangeStreamMutation` would change its public constructor and its serializer's state format.
  Checking in `open()` would move the filter refusal from the client's `build()` to TaskManager start-up.
  Before both, each schema builder took the identity and `build()` refused a mismatch.
- **Value and key layout** (implementation reading, following ADR-0221).
  `getValueType()` is fixed: `before`, `after`, `op`, the full `source` row, `ts_ms`, `ts_us`, `ts_ns`.
  The selected-cell schema exposes `getImageType()`, `getKeyType()` and `keySerializationSchema(...)`, which returns a `DebeziumSelectedCellKeySerializationSchema`.
  A wrapped key serializer returning null fails the write under [ADR-0001](0001-a-serializer-returning-null-skips-the-record.md).
  The mutation schema exposes no key serializer, which follows from the envelope output's no-key decision.
- **One conversion path** (implementation reading).
  Both APIs project through the `@Internal` `DebeziumRowLayout` and `DebeziumRowDataDeserializationSchema` in `table.source`, so both APIs fill each field by the same rule.
  A SQL table matches its columns by name and may declare a subset of `source`, while the DataStream row has the fixed order of `getValueType()`.
  The layout checks each image rule once; a refusal names the SQL options and columns, or the builder setters, according to the API that configured it.
  The selected-cell builder also refuses a value deserializer whose `InternalTypeInfo` declares a row other than the payload type, which `Builder#getPayloadType()` returns.
  Other type information names no row, so the decoder checks each emitted row's arity against the payload type instead, and a mismatch fails the read naming both counts.

### BigQuery ordering

`DebeziumCdcSequenceNumberResolver` gains a `bigtable` profile that reads `ts_ns` and `tie_breaker` from the source-properties map (owner).
It produces the same sequence as the native Change Streams SQL example: minutes since the epoch, the second within the minute, the nanosecond within the second, and the tie breaker plus 2^31, as four fixed-width hexadecimal sections.
One mutation's coordinates therefore produce the same sequence on either route.
The routes can still differ for a delete on Flink 1.20, where the native route's `ChangelogNormalize` gives a key-only delete the sequence of the change it deletes and drops the first delete of a key it holds no row for ([ADR-0194](0194-change-stream-sources-fill-physical-commit-coordinate-columns.md)); the `bigtable` profile reads the delete's own `source`.
`DebeziumBigtableCdcSequenceNumberProvider` applies the same encoding on the DataStream API (implementation reading).
It is `@Experimental`, like the other CDC providers under [ADR-0141](0141-a-surfaces-stability-tier-is-set-by-what-can-reshape-its-inputs-and-outputs.md).

### No excessive sharing with Spanner

The owner ruled out excessive sharing with the Spanner implementation, and the Bigtable code stays in the Bigtable module (owner).
The implementing session reads that as sharing nothing with Spanner through the base module (implementation reading).
The Spanner change and this one land in separate pull requests (owner).

### Stability tier

Each new public Bigtable type is `@PublicEvolving` (implementation reading, applying ADR-0141), for a reason that depends on the surface:

- **`DebeziumMutationDeserializationSchema` and `DebeziumSelectedCellDeserializationSchema`**: each takes a `BigtableChangeStreamMutation` in `deserialize`, so it exposes the record model that mirrors the vendor's `@InternalApi` change-stream model.
  ADR-0141's clause for a surface exposing a vendor-unstable type holds them at most at `@PublicEvolving`, like the rest of the change-stream surface.
- **`DebeziumSelectedCellKeySerializationSchema`**: it serializes a `RowData` and exposes no mutation.
  It takes `@PublicEvolving` by the youth clause, because it has not survived a published release, and the selected-cell schema returns it from `keySerializationSchema(...)`.
- **`BigtableChangeStreamSourceDescription`**: it is the parameter type of `forSource(...)` on the `@PublicEvolving` `BigtableChangeStreamDeserializationSchema`, so it cannot take a stabler tier, and it has not survived a published release.
- **`ChangeStreamDebeziumInputMode`**: it is the value type of a table option, and it follows `BigtableConnectorOptions` and `ChangeStreamChangelogMode`, which are `@PublicEvolving`; the youth clause applies too.

The conversion classes in `table.source` are `@Internal`.
A change to the public types is a minor-release change with a release-notes entry under [ADR-0199](0199-public-api-compatibility-follows-the-google-cloud-libraries.md).

### Points the implementing session proposed and the owner approved

The owner asked the implementing session to settle minor details itself, and on 2026-12-20 approved the four points below as [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557) records them.
Under each point, the first sentence paraphrases that record; the sentences after it are the implementing session's elaboration and reasons.

- **Entry filters with the mutation schema.**
  `DebeziumMutationDeserializationSchema` keeps accepting the source builder's entry filters, and `entries` then hold only the retained entries.
  A mutation whose entries are all filtered out is emitted with empty `entries` unless the source sets `skipMessagesWithoutChange(true)`, and the Javadoc, the DataStream page and this record say so.
  The user configures the projection explicitly, so nothing is lost silently, and the false `d` that forbids filters beside the selected-cell schema has no counterpart in a log of mutations.
- **The selected cell in `source`.**
  `source` gains `selected_cell_family` (`STRING`) and `selected_cell_qualifier` (`BYTES`) for the `selected-cell` input, null for `envelope`; Bigtable's `source` need not follow Spanner's, and has no `db` field.
  The qualifier is the decoded qualifier, and an empty qualifier stays an empty byte string, distinct from null.
  Because both fields are null on the envelope input's records, that input refuses them declared `NOT NULL`.
  SQL declares any subset by name, and the fixed DataStream layout appends both after `tie_breaker`.
- **The DataStream `trailingBytes` default.**
  The DataStream selected-cell builder's `trailingBytes` defaults to `REJECT`, while the released SQL option `decode.trailing-bytes` keeps `ignore`.
  The Table API page's Debezium section recommends `'reject'` for the selected-cell input.
  Under `IGNORE`, two distinct row keys that share a fixed-width field's leading bytes decode to one downstream key, so a `u` or `d` hits the wrong row, and the new builder has no released default to keep.
- **Zero-payload images.**
  A `selected-cell` image declaring only the row-key field is refused, as the released `selected-cell` mode refuses a table without payload columns.
  SQL refuses it when the table is planned, naming the two options and the `before` and `after` columns, and the DataStream builder refuses it naming its setters.
  A Debezium record without values most likely comes from a DDL mistake.

## Evidence

All measurements were taken on 2026-12-20 and are recorded in [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557), except garbage collection, which was observed from 2026-12-20 to 2026-12-27 and is recorded in [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557) and [#2620](https://github.com/flink-gcp/flink-connector-gcp/issues/2620).
Its first table was collected on 2026-12-24, before the garbage-collection decision, and its second on 2026-12-27, after it, with the same entry shapes.

- **Flink's own writers.**
  A throwaway probe on Flink 2.2.1 (flink-connector-kafka 5.0.0-2.2) and 1.20.6 (3.4.0-1.20), one run each, planned a `selected-cell` table through this connector's factory.
  It wrote records from a stand-in source with the same upsert changelog mode through a local broker, because the emulator has no Change Streams.
  The planner put `ChangelogNormalize(key=[profile_id])` in front of `upsert-kafka` and of `kafka` with either Debezium format, and refused `kafka` with `json`.
  The Debezium formats wrote `c` for a key's first upsert, `d` followed by `c` for a later one and `d` for a delete, with no `u` and no `source`.
  Every route dropped the delete of a key the job had not seen.
- **Decoders.**
  On Flink 2.2.1 and 1.20.6, with identical results for `debezium-json` and `debezium-avro-confluent`, a key-only `before` decoded as `-U(key, nulls)` and `+U(full)` for `u` and as `-D(key, nulls)` for `d`.
  A null `before` on `u` or `d` threw, and JSON `ignore-parse-errors=true` dropped the record.
  A reader declaring NOT NULL non-key fields received nulls in them through JSON and failed through Avro.
- **Mutation-log round trip.**
  The envelope image wrapped as `op = c` round-tripped exactly through both formats on both versions, with binary and empty qualifiers, all five entry kinds and the entry order preserved.
- **Partial images downstream.**
  A partial `after` written through `upsert-kafka` left `[1, null, b@y]` for a key whose name had been set earlier, so the untouched column was overwritten with NULL.
  A key-only `before` did not retract a non-key `GROUP BY`: `a@x` and `Ada` stayed counted.
- **Debezium JDBC sink.**
  These observations were measured with hand-written Kafka Connect JSON records that carry their schema, not with records this connector's Flink jobs wrote.
  With 3.7.1.Final and `primary.key.mode=record_key`, a key-only `before` worked for `u` and `d`, while a `d` with a null `before` failed the task at the next record.
  A partial `after` wrote NULL into the fields present in the schema, and the nested `entries` array was written as `jsonb[]`.
  The sink needs records that carry their schema, for example registry Avro; the documented Flink JSON writer writes schemaless JSON.
- **Real Bigtable entry shapes.**
  On a temporary instance a row deletion arrived as one `DeleteFamily` per family, which the selected-cell input reads as a delete of the selected family.
  A `SetCell` older than the live cell was delivered as written.
  A full-column delete arrived as `CLOSED(0)..OPEN(0)`, the form the 2026-09-06 refinement of ADR-0106 already reads as a full delete.
- **Garbage collection.**
  On a single-cluster free-trial instance, two tables were written with cells already eligible for collection.
  The first, written on 2026-12-20 at 14:29 UTC, had a maximum-age family (one hour) and a maximum-versions family (one version).
  The second, written at 14:38 UTC, had families with a maximum age, one version, two versions, the union of the age and one-version rules, and their intersection.
  In both tables, every family with a rule except the two-version one held a protocol replacement followed by an older-timestamp write of the same column.
  Neither change stream delivered a garbage-collection mutation before its table's collection ran, and a direct read two days after the writes, and every three hours afterwards, showed every cell of a table still stored until then.
  The first table's collection was committed on 2026-12-24 at 20:05:42 UTC, four days, five hours and 36 minutes after the write, and a poll about every twelve minutes read it within six minutes of the commit.
  The second table's was committed on 2026-12-27 at 12:13:27 UTC, six days, 21 hours and 35 minutes after the write.
  An open change-stream read received 3,118 of its 3,137 mutations within one second of their commit timestamps, and the last 19, which shared the final commit timestamp, after 34 seconds.
  Every mutation was `GARBAGE_COLLECTION` with tie breaker 0 and an empty source cluster.
  Each table's collection carried many commit timestamps within 0.11 seconds, 118 for the first table's 4,007 mutations and 153 for the second's 3,137.
  The first table's arrived as one mutation per row, while 114 of the second table's 3,000 bulk rows arrived as two mutations with different commit timestamps, each deleting different columns of the row.
  Under every rule kind, each collected column was one `DeleteCells` over `[0, t + 1)`, where `t` is the newest collected version's timestamp, so a two-version column of six versions lost its four oldest in one entry.
  A row whose every cell was collected, across two families, got one `DeleteCells` per column, never a `DeleteFamily` or a `DeleteFromRow`.
  For the protocol replacement under the one-version rule and the intersection, the collection removed only the older version, over `[0, older + 1)`, and the replacement stayed in the table, while a column whose only version was collected produced the same shape.
  Under the maximum-age and union rules, both versions had expired by the collection, which removed them over `[0, replacement + 1)`.
  A family with no rule produced nothing, and neither did a column with no more versions than a count rule or the intersection keeps.
  Some test mutations take the measured shape, beside other ranges and a `DeleteFamily` the code also reads.

These tests hold the rules:

- `BigtableDebeziumTableFactoryTest` holds the required and refused input option, the refused primary key, the envelope input's refusal of cell options, the refused coordinate options, the exact envelope image without a key copy, the single matching key copy, the `NOT NULL` refusal, the refused image of the row-key field alone, the refused `NOT NULL` `before` or `after` row, a selected-cell record decoded through a real `json` value format, and the closed `source` catalogue with the nullability of its `selected_cell_` fields under each input.
- `BigtableDebeziumPlanTest` holds that both inputs plan as insert-only sources.
- `DebeziumRowDataDeserializationSchemaTest` holds the record shapes of both inputs, including the measured row deletion of one `DeleteFamily` per family as `d` and a `CLOSED(0)..OPEN(0)` delete followed by a `SetCell` as `u`, the envelope's garbage-collection record, the selected-cell garbage-collection delete over any range under `delete` and the empty output under `ignore`, the `selected_cell_` fields on both inputs with an empty qualifier kept distinct from null, the outer timestamps sampled once per mutation and the epoch arithmetic.
- `SelectedCellMutationClassifierTest` and `SelectedCellRowDataDeserializationSchemaTest` hold the garbage-collection classification under both settings, including the measured `[0, t + 1)` shape, the refused garbage-collection `SetCell`, `AddToCell` and `MergeToCell` of the selected cell, and the key-only `DELETE` of the released `selected-cell` mode, including for the measured row deletion.
- `BigtableDynamicTableFactoryTest` and `BigtableDebeziumTableFactoryTest` hold, for the keyed mode and the Debezium selected-cell input respectively, the `ignore` default of the garbage-collection option, its `delete` value reaching the deserializer and surviving `copy()`, and its refusal outside the selected-cell inputs, on bounded scans and on sinks; `BigtableConnectorOptionsTest` holds it as a defaulted table-owned option; `BigtableChangeStreamDynamicSourceTest` holds the policy's part in equality and its refusal on an envelope source, and `ConnectorEnumOptionSpellingTest` holds the `ignore` and `delete` spellings.
- `DebeziumDeserializationSchemasTest` and `BigtableChangeStreamSourceBuilderTest` hold the DataStream layouts, the nullable non-key fields, the payload type and the refused value deserializer of another row, the arity check on a value deserializer whose type information names no row, the failing key serializer, the `REJECT` default of `trailingBytes`, the `IGNORE` default of `garbageCollection`, the refused image of the row-key field alone, the identity the source builder binds, the failure of an unbound schema in `open()` and the refused entry filters.
- `BigtableChangeStreamRecordEmitterTest` holds that the mutation schema sees only the entries the filters retain, and that a fully filtered mutation is a `c` with empty `entries` unless it is skipped.
- `BigtableDebeziumFormatTest` (docs-validation) feeds both outputs through both formats, with a local fake Schema Registry, and their source coordinates through the BigQuery provider; it also reads the `selected_cell_` fields back from both formats.
- `DebeziumBigtableCdcSequenceNumberProviderTest`, `RowDataCdcMetadataTest` and `DocumentedSequenceValuesTest` hold the `bigtable` profile.
- `BigtableDebeziumSequenceSqlTest` (docs-validation) evaluates the documented SQL expression in Flink and requires the provider's sequence for the same coordinates, the signed tie-breaker extremes included.

## Alternatives declined

- **A declared-column output with a partial `after`.**
  The owner rejected it because it overwrites untouched columns with NULL downstream, as both `upsert-kafka` and the Debezium JDBC sink, fed hand-written records, did under Evidence.
- **`c` for selected-cell upserts.**
  The owner's decision emits `u` for a replacement.
  A `c` would carry no information, because the producer protocol cannot tell an insert from an update: a replacement looks the same whether or not the row existed before.
- **A null `before` on `u` and `d`.**
  Flink's Debezium readers reject it, ignoring parse errors drops the change, and the Debezium JDBC sink failed the task on a hand-written record under Evidence.
- **A before image from per-key state.**
  It needs a bootstrap and an ownership policy for keys written before the start position, which ADR-0106 declined for the same reason.
  Flink's own state-based route, measured under Evidence, also writes no `u` and drops the delete of an unseen key.
- **Inferring or defaulting the input mode.**
  The owner chose a required option with no default.
  The two inputs answer different needs and produce different operations, images and keys, and only the user knows which one the consumers need.
- **A row-key message key for the envelope output.**
  Compaction or an upsert sink would keep only a row's last mutation.
- **Accepting `NOT NULL` non-key image fields.**
  A JSON reader then receives the null silently and an Avro reader fails, as measured.
- **Keeping the job failure on a garbage collection of the selected cell, as the default or as a value.**
  The owner declined it, for the reasons under Decision.
- **Reading every collection of the selected cell as a delete.**
  This record first decided it, on the premise that the selected cell holds one version.
  The measurement under Evidence showed that a collection of an older version carries the same entry, so the delete would remove a row the table still holds.
- **Telling a removal from an older version's collection without state.**
  Codex and Fable 5.2 found nothing in the mutation that tells them apart: the range ends just past the collected version in both cases, and the commit timestamp, tie breaker and family rule say nothing about a version that stays.
- **Reading the selected cell back when a collection arrives.**
  Codex and Fable 5.2 advised against it: a read sees the row as it is at lookup time, not at the collection, so a later write or delete changes the answer, replay can change the output, and the source would need a data client beside the change stream.
- **Per-key state downstream that remembers the selected cell's timestamp.**
  It would tell the two collections apart for keys seen since the job started, but it needs keyed state, a bootstrap for unseen keys and its own design; it was left out of this record.
- **An expiry mechanism of the connector's own for garbage collection.**
  The connector would claim a deletion the service has not recorded while Bigtable still returns the data, and only Google can shorten the delay.
- **The coordinate columns under `debezium`.**
  The values are already in `source`, and a second copy could drift from it.
- **One DataStream schema for both outputs.**
  The source builder could not tell which output a schema produces, so it could not refuse entry filters for the selected-cell output alone.
- **`IGNORE` as the DataStream `trailingBytes` default.**
  It matches SQL, but it lets two row keys decode to one downstream key, and the new builder has no released default to keep.
- **Images of the row-key field alone.**
  A record without values is most likely a DDL mistake, and the keyed `selected-cell` mode already refuses the equivalent row.
- **Refusing entry filters beside the mutation schema too.**
  The filters are an explicit projection, and a log of mutations has no false `d` for them to cause.
- **Sharing the projection with Spanner through the base module.**
  The owner ruled out excessive sharing, and the two sources share no record type.

## Consequences

The release notes owe these items:

- The released `selected-cell` mode no longer fails the job on a garbage collection of the selected cell: it emits nothing by default, and a key-only `DELETE` under the new option `scan.change-stream.selected-cell.garbage-collection` = `delete`, backed by the new enum `SelectedCellGarbageCollection`.
- `ChangeStreamChangelogMode.DEBEZIUM`, the option `scan.change-stream.debezium.input-mode` and its enum `ChangeStreamDebeziumInputMode` are new.
- The DataStream API gains `DebeziumMutationDeserializationSchema`, `DebeziumSelectedCellDeserializationSchema` and `DebeziumSelectedCellKeySerializationSchema`; `BigtableChangeStreamSourceBuilder#build()` binds its table and application profile into the first two.
- BigQuery gains the `bigtable` profile and `DebeziumBigtableCdcSequenceNumberProvider`.
- `flink-table-runtime` becomes a provided dependency of the Bigtable module, for `InternalTypeInfo`.
  Flink supplies it on a cluster and the SQL uber-jar does not bundle it, so a DataStream application running in an IDE or on the embedded MiniCluster adds it itself.

Consumers face these caveats:

- A key-only `before` cannot retract non-key values, so an aggregation over a non-key field keeps counting the value an update replaced; keying the computation by the row-key field avoids it.
- The envelope output carries no message key, and a consumer must not key it by row key for a compacted topic or an upsert sink.
- Under the default `ignore`, a row whose selected cell garbage collection removed stays downstream until a later write or delete of its key.
- Under `delete`, a garbage-collection deletion is visible downstream only when the change stream reports it, which can be days after the maximum age passes, and a collection of an older version deletes a row the table still holds until its next write.
- The outer `ts_ms`, `ts_us` and `ts_ns` are processing time and can change on replay; only the `source` timestamps suit replay-stable ordering.
- Flink's `debezium-avro-confluent` reader does not expose `source`, so an Avro consumer that needs the coordinates reads the full record as a `GenericRecord`.
