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
- Date: 2026-12-19
- Issue: [#2195](https://github.com/flink-gcp/flink-connector-gcp/issues/2195)
- Modules: spanner, docs-validation
- Current behavior: `docs/content/docs/connectors/table/spanner.md` and
  `docs/content/docs/connectors/datastream/spanner.md`, under Debezium envelopes

## Context

Jobs moving from the [Debezium Spanner connector](https://debezium.io/documentation/reference/stable/connectors/spanner.html)
need to publish both images of an update and its original commit coordinates.
The Flink 2.2.1 Debezium encoders write only before, after and op, and represent a change with
creates and deletes. They lose the update operation and the source properties required by the
BigQuery sequence provider.
Flink's `debezium-avro-confluent` reader also projects away the source metadata needed for
ordering. [FLINK-20454](https://issues.apache.org/jira/browse/FLINK-20454) tracks the upstream gap.

## Decision

The owner chose an insert-only envelope in addition to the two relational changelogs in
[ADR-0105](0105-the-spanner-table-change-stream-source-emits-full-or-keyed-changelogs.md).
Match the watched table before validation. Require `NEW_ROW_AND_OLD_VALUES` on every matching record.
Build the complete images once in the existing converter and stage the entire record before
collecting. An insert has an after image, an update has both images and a delete has a before image.
Their operations are `c`, `u` and `d` respectively. Both APIs use the same typed image mapping and
preserve the original mod number.

The owner chose a user-declared SQL layout. Resolve columns by name and derive the watched schema
from the two identical nullable images. An optional source row selects any subset of the closed
catalogue in any order. Always-populated fields accept either nullability. Key copies match image
field types including nullability and cover the whole key, checked against record metadata.
Envelope tables have no SQL primary key. The upsert coordinate options of
[ADR-0194](0194-change-stream-sources-fill-physical-commit-coordinate-columns.md) remain exclusive
to upsert. Metadata and watermarks remain independent of the envelope.

Match Debezium 3.7.1.Final's Spanner `SourceInfo` spelling, including
`number_records_in_transaction`. Preserve the original sequence and transaction tag.
The source timestamps are commit time. The outer timestamps sample processing time once per
record, so only the former are suitable for replay-stable ordering. Use checked epoch arithmetic.
Omit Debezium's `version`, `name`, `partition_token`, `low_watermark`, `read_at_timestamp` and
`record_sequence_prefix` fields. The source row also excludes this connector's `mod-type` metadata.

On DataStream, expose the raw record through an identity deserializer and branch it through one
`DebeziumEnvelopeFunction` per table. Each branch has a known value type and a key type
in configured order. Both APIs use `DebeziumEnvelopeLayout` to project the images and source fields.
Keep the identity factory, adapter and key serializer at `@PublicEvolving` under the youth clause
of [ADR-0141](0141-a-surfaces-stability-tier-is-set-by-what-can-reshape-its-inputs-and-outputs.md),
together with the raw record. Flink provides the table runtime used to describe nested rows.
The application owns the serializers and Kafka sink. A wrapped Flink key serializer returning null
fails the write under [ADR-0001](0001-a-serializer-returning-null-skips-the-record.md).

### DataStream package

The owner chose `source.changestream.debezium` for `DebeziumEnvelopeFunction` and
`DebeziumEnvelopeKeySerializationSchema`. They turn a `DataChangeRecord` into a Debezium-shaped
envelope and its key for downstream consumers. Another adapter that gives the same record a
different consumer-facing shape would belong in a sibling package. None is currently planned.
The package therefore does not pass the layer test of
[ADR-0055](0055-connector-packages-follow-one-skeleton-and-a-layer-exists-only-where-a-sibling-can-arrive.md)
on a sibling in prospect. It is the owner's exception, taken to keep the Debezium adapters apart
from the change-stream source itself, beside the internal `enumerator` and `reader` subpackages.
It is not a precedent for single-use layers.
The identity factory stays on `SpannerChangeStreamDeserializationSchema`.
The sealed `ChangeStreamRowLayout` hierarchy, including `DebeziumEnvelopeLayout`, stays in
`table.source` for package-private access to the shared conversion path.

## Alternatives declined

- **Null before for NEW_ROW.** Flink 2.2.1's Debezium JSON and Avro readers reject updates and
  deletes without a before image. Ignoring JSON parse errors silently drops the change.
- **Key-only before.** A downstream retraction would silently lose non-key values. Overlaying
  old values on the full new row also preserves unchanged fields that Debezium leaves null.
- **A fixed exact SQL source row.** A job forwarding four ordering properties would have to
  declare the entire source catalogue.
- **Unprefixed key copies.** A key named `op` would collide with the envelope. Kafka can strip
  `key_` and exclude the copies from the value.
- **Omit outer timestamps.** Consumers use processing time to measure lag. SQL can omit each
  timestamp independently.
- **Assemble source from metadata columns.** Every job would have to supply identifiers and
  implement unit conversion and field translation. Metadata should stay independent of the format.
- **One multi-table deserializer.** Different image and key schemas cannot share one concrete
  Flink row type without a union schema or an extra routing protocol.
- **`format.debezium`.** In Flink, a `formats.*.debezium` package holds a format factory,
  selected by `format`, `key.format` or `value.format`, and the byte-level schemas it creates.
  The adapter owns no wire format. The application chooses how to encode the rows.
- **`source.debezium`.** Alongside the `batch` and `changestream` source families this would
  suggest a source running an embedded Debezium engine.
- **Module-root `debezium`.** The module root holds types shared across the connector.
  These adapters belong to the Change Streams source.
- **Keep the `SpannerDebezium` prefix.** The package already identifies the product. Naming
  the types for the shape follows the same convention as `avro.AvroRecordSerializationSchema`.

## Consequences

Publish new topics and registry subjects. Typed images and complete retractions differ from
Debezium's wire schema. The stream contains no snapshots, heartbeats, low watermarks or tombstones,
so Kafka compaction retains deletes. Flink's Debezium JSON reader exposes the source map required
by BigQuery. Avro consumers that need the same coordinates read a complete `GenericRecord`
with `ConfluentRegistryAvroDeserializationSchema.forGeneric` and extract the nested `source`
record. Both paths supply the same sequence number for a given mod.
The legacy timestamp mapping in Flink 2.2.1's registry writer excludes Spanner TIMESTAMP columns.
`SpannerDebeziumFormatTest` exercises both formats using adapter output in docs-validation,
keeping all format, registry and Kafka dependencies outside the connector.
The Bigtable change-stream source has no counterpart, because Bigtable supplies no before image;
[ADR-0106](0106-the-bigtable-table-change-stream-is-an-insert-only-mutation-envelope.md) records
why it declines one.
