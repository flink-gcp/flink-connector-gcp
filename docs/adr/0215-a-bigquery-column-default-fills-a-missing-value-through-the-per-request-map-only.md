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

# ADR-0215: A BigQuery column default fills a missing value through the per-request map only

- Status: Accepted
- Date: 2026-12-11 (measured against the service the same day, dataset in `us-central1`)
- Issues: [#2011]
- Modules: bigquery (`sink`, `sink.storage`, `sink.storage.writer`, `table`, `table.sink`)
- Current behavior: `docs/content/docs/connectors/datastream/bigquery.md` § Column default values;
  `docs/content/docs/connectors/table/bigquery.md` § Column default values;
  `docs/content/docs/reference/bigquery.md` § `DefaultStreamOptions`, § `BufferedStreamOptions`

## Context

A BigQuery column can declare a default expression, and a table the sink creates keeps one the
serializer's schema declares.
The Storage Write API sinks never set a missing-value interpretation, so a column whose field is in
the row schema but has no value in the row received `NULL` even where it declared a default.
The API offers two settings for this: `default_missing_value_interpretation`, one value for every
column, and `missing_value_interpretations`, a map from top-level column name to a value.
storage.proto describes the first as applied to every later request on the connection until a
request sets another, and the second as applying to its own request only.
The SDK sends the first only when a writer sets it, and its connection pool multiplexes the
default-stream writers of a JVM over shared connections.

Measured on 2026-12-11 with the SDK alone, one row per table, the table holding a column `absent`
that the row schema leaves out and a column `present` that the row leaves without a value, both
with a default:

| Request | `absent` | `present` |
|---|---|---|
| no interpretation | default | `NULL` |
| table-wide `NULL_VALUE` | `NULL` | `NULL` |
| table-wide `DEFAULT_VALUE` | default | default |
| map `{present: DEFAULT_VALUE}` | default | default |
| map `{present: NULL_VALUE}` | default | `NULL` |
| map naming `absent`, or a column the table lacks | `INVALID_ARGUMENT` (`Invalid field in missing value map`) | |

With the pool held to one connection, a writer that set no interpretation, appending after a
writer that set the table-wide `DEFAULT_VALUE`, wrote the default into `present`; after a third
writer set the table-wide `NULL_VALUE`, its next row wrote `NULL` into `absent` as well.
The table-wide value therefore reaches other writers' rows, and setting `NULL_VALUE` explicitly
changes what a column absent from the row schema receives.

## Decision

`DefaultStreamOptions` and `BufferedStreamOptions` each take
`missingValueInterpretation(MissingValueInterpretation)` and
`missingValueInterpretations(Map<String, MissingValueInterpretation>)`, and the Table API maps
`sink.default-stream.missing-value-interpretation(s)` and
`sink.buffered-stream.missing-value-interpretation(s)` onto them.

- **The option decides only for a field in the row schema without a value.** A column absent from
  the row schema receives its default under either value, as it did before the option existed.
  The SDK's table-wide `NULL_VALUE`, which also writes `NULL` into such a column, is not offered:
  a column declares a default to receive it.
- **Only the per-request map is sent.** The writer computes, from the destination's row
  descriptor, the top-level fields whose effective interpretation is `DEFAULT_VALUE`, and names
  them in each request. It never sets the table-wide value, so no connector writer changes what
  another writer on its connection receives, and an unconfigured writer sends what it sent before.
  Measured on the same one-connection pool, a writer that set nothing wrote `NULL` into `present`
  on appends interleaved with a writer whose map named `present`, while a writer that set nothing
  after a table-wide `DEFAULT_VALUE` writer again received the default.
  The CDC pseudocolumns are not columns and are never named.
- **An override names a column ignoring case**, as BigQuery matches column names, and the map
  names each column as BigQuery does: by the field's `column_name` annotation where the column name
  is no valid protobuf field name, as `CdcRowKeys` reads it. Two names that differ only in case are refused at the setter.
  A name that matches no top-level field of a destination's row schema fails the writer when it
  opens the destination: computing the map from the descriptor would otherwise drop it without a
  word, which is ADR-0127's third clause. The Table factory checks the names against the physical
  columns as well, naming the option key, at planning time.
- **Both storage write methods, nested per method.** The options live in each method's options
  object, as the `retry*` knobs do (ADR-0016, ADR-0028), so `FILE_LOADS` has none and the Table
  factory's family check refuses them there. A key shared by both families would be refused by
  the other family's check.
- **Names.** The map takes the proto field's name (ADR-0137). The single value drops the SDK's
  leading `default`, which would sit beside a column's `DEFAULT` value and the default stream; the
  vendor's stem is kept. `MissingValueInterpretation` is a connector-owned `@Public` enum whose
  `toString` is the DDL spelling (`null-value`, `default-value`), as `QueryPriority` is; the SDK's
  enum carries `MISSING_VALUE_INTERPRETATION_UNSPECIFIED` and `UNRECOGNIZED`, which mean nothing
  here.
- **Exactly-once and CDC are allowed.** Measured the same day through the Table API:
  `STORAGE_API_EXACTLY_ONCE` fills defaults as the default stream does; an `ARRAY` and a `STRUCT`
  column without a value take their defaults, and a column named `ev-time`, which the row schema
  carries under a placeholder field, takes its default whether the table-wide value or an
  override by column name asks for it; a nullable row field over a `REQUIRED` column with a
  default receives the default, where without the option BigQuery refuses the row; an `UPSERT` replaces the whole row, so
  under `DEFAULT_VALUE` a column the change carries no value for takes its default, and under
  `NULL_VALUE` it becomes `NULL`; a key-only `DELETE` removes the row. A source `NULL` in a
  defaulted column becomes the default under CDC, which the per-column map limits to chosen
  columns; the docs state it rather than the sink refusing it.

`MissingValueInterpretationRequestsTest` reads the requests the emulator-path default-stream
writer and the buffered-stream writer send; the pooled production writer shares the code that
computes the map. `BigQueryMissingValueInterpretationRealGcpITCase` holds the service-side results
above that the Table API reaches.

## Declined alternatives

- **Sending the table-wide `NULL_VALUE` on every request**, the first draft, to keep another
  writer's value off this writer's connection: measured, it writes `NULL` into a column absent from
  the row schema, which every existing user receives as its default.
- **Sending the table-wide `DEFAULT_VALUE` with a `NULL_VALUE` entry for every field that takes
  `NULL`**, which reproduces the old behavior explicitly: every request of every sink would carry a
  map entry per column, to protect against a value only this feature's writers would otherwise
  set.
- **Setting the table-wide value only when configured**: an unconfigured sink sharing a connection
  with a configured one receives its defaults, as measured.

[#2011]: https://github.com/flink-gcp/flink-connector-gcp/issues/2011
