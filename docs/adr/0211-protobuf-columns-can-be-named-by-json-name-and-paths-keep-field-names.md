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

# ADR-0211: Protobuf columns can be named by JSON name, and configured paths keep field names

- Status: Accepted
- Date: 2026-12-02
- Issues: [#2422]
- Modules: bigquery (`sink.serializer.proto`)
- Current behavior: `docs/content/docs/connectors/datastream/bigquery.md` § Columns named by JSON
  name

## Context

A protobuf column took its field's name as declared, in the derived table schema and in the row
plan's pairing guard.
A table first created from JSON or Avro data usually has lowerCamelCase columns, so moving it to a
protobuf schema meant either lowerCamelCase field names, which `buf lint`'s
`FIELD_LOWER_SNAKE_CASE` rejects (a `BASIC` rule, so the default `STANDARD` category runs it), or
renaming the columns.

## Decision

`ProtoSchemaOptions.Builder#columnNaming(ColumnNaming)` chooses between `FIELD_NAME`, the default
and the earlier behavior, and `JSON_NAME`, which names a column by `FieldDescriptor.getJsonName()`.

- **One decision point.** `ProtoSchemaOptions.columnName(FieldDescriptor)` is the only place a
  field becomes a column name. `ProtoToTableSchemaConverter` names the column and runs its
  duplicate check through it, and `ProtoRowConverter`'s pairing guard compares the row descriptor's
  field with it. The row descriptor is derived from the table schema, and the FILE_LOADS Avro
  conversion reads that descriptor, so neither needed a change. Pairing stays positional
  (ADR-0024). A declared `json_name` may be non-ASCII, which a field name cannot, and `İ`
  lower-cases under `Locale.ROOT` to two characters, so the guard accepts the `Locale.ROOT`
  spelling `RowDescriptors` gave the descriptor's field beside the `equalsIgnoreCase` match; without
  it the serializer refused its own descriptor (found by the independent review, pinned by a test).
- **Uniform at every depth.** Nested messages, map entries and expanded well-known types are named
  the same way, so `Any`'s `type_url` becomes `typeUrl`. A carve-out for `Any` would make one
  column's spelling depend on its message type, and proto3 JSON does not print `Any` as
  `{typeUrl, value}` either, so no spelling is more faithful than the other.
- **Configured paths keep field names.** `jsonFieldPath` and `geographyFieldPath` name fields as
  the `.proto` declares them under either naming. The paths address the message, the error
  messages already report paths in those names, and a path whose meaning depended on another option
  would silently stop matching when that option changed; it fails loudly instead, as an unmatched
  path always has.
- **Collisions are checked on column names.** Two fields whose column names are equal or differ
  only by case are rejected at derivation, naming both fields. protobuf-java 4.33.6 builds a
  descriptor holding `user_id` beside `userId` (both `userId`) without complaint, in proto2 and
  proto3 alike (measured), so the connector cannot rely on the descriptor to refuse them. Under
  `FIELD_NAME` the message is unchanged.
- **No character check on a `json_name`.** A declared `json_name` may hold characters a BigQuery
  column cannot; the connector does not check it (ADR-0127). It parses nothing out of the name,
  and the failure is not silent: BigQuery refuses to create a table with such a column, and an
  existing table cannot have one, so the append fails the way the `FIELD_NAME` control below does.

The real-GCP `BigQueryProtoJsonColumnNamesRealGcpITCase` writes a lower_snake_case message into a
table created by hand with lowerCamelCase columns through `STORAGE_API_AT_LEAST_ONCE`,
`STORAGE_API_EXACTLY_ONCE` and `FILE_LOADS`, and the table is unchanged afterwards. With
`FIELD_NAME` instead, the at-least-once append fails with `INVALID_ARGUMENT: There is no matching
field found for the proto` (measured).

## Declined alternatives

- **A per-field column-name option**, like `jsonFieldOption`: more general, but it needs a custom
  option on every field of every `.proto`, while the naming strategy covers the common case with no
  `.proto` change. `json_name` already gives a per-field override under `JSON_NAME`. The two could
  coexist if a need for arbitrary names appears.
- **Paths in column names**: see above.
- **The same option on `AvroSchemaOptions`**: an Avro field has no second name to choose, so the
  option has nothing to select there.

[#2422]: https://github.com/flink-gcp/flink-connector-gcp/issues/2422
