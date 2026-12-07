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

# ADR-0212: Recursive message fields can be left out by BigQuery's Avro load rule

- Status: Accepted
- Date: 2026-12-07
- Issues: [#2426]
- Modules: bigquery (`sink.serializer.proto`, `sink.serializer.avro`)
- Current behavior: `docs/content/docs/connectors/datastream/bigquery.md` § Recursive fields

## Context

`ProtoToTableSchemaConverter` and `AvroToTableSchemaConverter` rejected any message or record whose
fields lead back to a type already on the path, since a BigQuery schema cannot nest without bound.
A schema that reuses a tree-shaped type therefore could not be written at all, even where the
recursive fields are always empty.

A BigQuery load job reading Avro files with such a schema does not fail.
It derives the table schema with the recursive fields left out, so tables loaded that way exist,
and moving their writer to this sink failed at startup.

Measured on 2026-12-07 with load jobs (`source_format=AVRO`, schema detected from the file), one
per shape:

| Avro schema | Columns BigQuery derived |
|---|---|
| `Tree{id, nodes: array<Node>}`, `Node{node_id, parent: Tree, children: array<Node>, leaf}` | `id`, `nodes{node_id, parent{id}, leaf}` |
| `Self{id, child: Self}` | `id`, `child{id}` |
| `Root{a: A}`, `A{x, b: B}`, `B{y, a: A, c: C}`, `C{z, b: B}` | `a{x, b{y, c{z}}}` |
| `Top{p: P, q: P, m: map<P>}`, `P{v, top: Top}` | `p{v, top{m{key}}}`, `q{v, top{m{key}}}`, `m{key, value{v, top{m{key}}}}` |
| `Root2{id, e: E}`, `E{e: E}` | `id`, `e{string_field_for_empty_message}` |

Every row follows one rule: a field is left out when its record type is one of the records
enclosing it below the root.
The root does not count, so a field of the root's type is expanded once.
An Avro map is no record, so a map whose value type encloses it keeps its `key` column.
The values of the fields left out were not loaded.

## Decision

`ProtoSchemaOptions.Builder#dropRecursiveFields()` and `AvroSchemaOptions.Builder#dropRecursiveFields()`
apply that rule; the default still rejects.

- **The same name and rule on both serializers**, as for `deriveRequiredColumns()` (ADR-0026). The
  precedent is the Avro load itself, and the protobuf mapping is the normative one, so neither
  side may diverge on which fields it leaves out.
- **A no-argument switch, not an enum.** The issue proposed `recursiveFields(RecursiveFields)` with
  `REJECT` and `DROP`. The other behaviors it considered were declined (below), so a third value
  has no candidate, and a switch adds no public type.
- **One decision point on the protobuf side.** `ProtoToTableSchemaConverter.isDroppedAsRecursive`
  decides, and `ProtoRowConverter` asks it with the same enclosing types while it pairs fields by
  position (ADR-0024), skipping each field the schema has no column for. The Avro row plan follows
  the derived table schema already, so it needed only a map entry without a `value` column. The
  row descriptor is derived from the table schema and the `FILE_LOADS` Avro conversion reads that
  descriptor, so neither needed a change.
- **A protobuf map entry type is never an enclosing type.** It is synthesized for its one field, and
  the way back to it passes through the message declaring the map, which is an enclosing type
  already. Counting it would leave out the inner map of the `Top` shape above, where the load job
  keeps it with its key; the offline test found this before any code shipped.
- **A marked field is not left out.** A protobuf field marked as `JSON` is printed rather than
  expanded, so marking a recursive field keeps its value. An Avro marking accepts strings only, so
  a marking on a recursive record stays an error rather than vanishing with the field.
- **A STRUCT left with no columns is rejected**, as `google.protobuf.Empty` already is, instead of
  receiving the load job's `string_field_for_empty_message`. Adding a placeholder column would
  start a column-naming convention this sink does not otherwise have, for a shape whose only
  content is recursion. Apart from a field the user marks as `JSON`, which is kept, this is the one
  shape where what the option leaves out differs from what the load job leaves out. Every field the
  option keeps is mapped as it is without the option, so a field whose mapping differs from the
  Avro file's, such as a wrapper type, differs as it always has.
- **One `INFO` line per derivation** names every path left out, rather than one line per path: the
  schema is derived again on every task manager, and a tree can leave out many paths.
- **Only the shapes the converter accepts are left out.** An Avro array's element is unwrapped with
  the checks an unrecursive one gets, so an array of nullable elements or of a multi-branch union
  stays a rejection rather than vanishing because its record happens to enclose it (found in round
  one of the self-review).
- **Fields left out still take part in the case-collision check.** A message whose recursive field
  differs only by case from a kept sibling is rejected though its columns would not collide. The
  rejection is loud, the shape rare, and what BigQuery's load does with it unmeasured.
- **A path under a field left out matches no field** and is rejected as any unmatched path is; the
  message lists the paths left out so the reason is visible.

`RecursiveFieldsTest` and `AvroRecursiveFieldsTest` pin each shape above. With
`deriveRequiredColumns()` the Avro side derives the measured schema of every shape but the last
exactly, modes included; the protobuf side matches it in names and types, its map `key` and `value`
being `NULLABLE` by default.
`BigQueryRecursiveFieldsRealGcpITCase` writes the `Tree` and `Top` shapes, with recursive fields
set on representative paths (`nodes.children`, `nodes.parent.nodes`, `p.top.p`, and the value of
`p.top.m`), through `STORAGE_API_AT_LEAST_ONCE`, `STORAGE_API_EXACTLY_ONCE` and `FILE_LOADS` into
tables created with the measured columns, and each table is unchanged afterwards.
`Top`'s table has the load job's `REQUIRED` map `key` and `value`, which the protobuf side derives
`NULLABLE`. With schema updates off, the default, the appends pass and leave the table unchanged:
a protobuf map entry always carries both fields, and `FILE_LOADS` appends with the live table's
schema. A load job given the relaxed schema instead fails (`Field p.top.m.key has changed mode from
REQUIRED to NULLABLE`, measured), so that fallback is what keeps the mode difference harmless. With
`allowFieldRelaxation()` or `WRITE_TRUNCATE` these columns are treated as on any table whose
`REQUIRED` column the derived schema has as `NULLABLE`.

## Declined alternatives

- **Writing a recursive field as a `JSON` column**: it keeps the data, but the schema then differs
  from the one BigQuery derives from the same data. A user who wants the data can mark the field
  as `JSON`, which this decision keeps working.
- **A depth limit**: BigQuery has no such precedent, and the schema would depend on an arbitrary
  number.
- **Counting the root as an enclosing type**: one level shorter where the root is the recursive
  type, but different from the load job's schema, which is the point of the option.

[#2426]: https://github.com/flink-gcp/flink-connector-gcp/issues/2426
