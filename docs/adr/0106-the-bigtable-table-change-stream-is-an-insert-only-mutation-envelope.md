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

# ADR-0106: The Bigtable table change stream preserves mutations or decodes one complete cell

- Status: Accepted; refined by
  [ADR-0194](0194-change-stream-sources-fill-physical-commit-coordinate-columns.md) (2026-10-31),
  which fills physical columns with the selected-cell mutation's commit timestamp and tie breaker
  on every row, a key-only delete included
- Date: 2026-08-13; revised by [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557) (2026-12-20)
- Issues: [#523](https://github.com/flink-gcp/flink-connector-gcp/issues/523), [#600](https://github.com/flink-gcp/flink-connector-gcp/issues/600), [#601](https://github.com/flink-gcp/flink-connector-gcp/issues/601), [#602](https://github.com/flink-gcp/flink-connector-gcp/issues/602), [#603](https://github.com/flink-gcp/flink-connector-gcp/issues/603), [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557)
- Modules: bigtable (`table`, `table.source`)
- Current behavior: [Change Streams](../content/docs/connectors/table/bigtable.md#change-streams)

## Context

Bigtable Change Streams report mutations rather than row images.
A mutation can set or delete cells and families, or apply aggregate operations, but it does not carry the complete row before or after the change.

Flink's row-level update and delete kinds would therefore overstate what the service supplied.
Reconstructing them requires an external row-image store with ordering, retention, and bootstrap rules that the source does not own.

The pinned Bigtable client 2.80.0 exposes five entry models with different value domains: `SetCell`, `DeleteCells`, `DeleteFamily`, `AddToCell`, and `MergeToCell`.
A table schema tied to only the first three would silently lose aggregate mutations when a table enables aggregate families.

## Decision

`scan.mode = change-stream` selects the existing DataStream Change Streams source and requires an explicit `scan.change-stream.changelog-mode`.

`envelope` emits one insert-only row per Bigtable mutation and preserves its row key plus the ordered entry list.
It declares no primary key because repeated mutations for one row are distinct log records.

The physical DDL is exact.
Each entry carries its zero-based index, kind, family, generic qualifier, generic timestamp, generic value, and delete range.
The generic value discriminates raw bytes, a raw timestamp in microseconds, and a signed 64-bit integer without coercing one domain into another.
Fields that do not apply to an entry kind are null.

The converter handles every entry and generic-value subtype in client 2.80.0.
An unknown future subtype fails the job with its class name instead of emitting a partial envelope.

The source exposes five scalar mutation fields through Flink's readable-metadata ability.
`mutation-type` is a non-null string, `source-cluster-id` is a nullable string, `commit-timestamp` and `estimated-low-watermark` are non-null `TIMESTAMP_LTZ(9)` values, and `tie-breaker` is a non-null integer.
The empty cluster identifier on a garbage-collection mutation becomes SQL null because that mutation has no source cluster.
The timestamp conversion retains all nine fractional digits carried by the SDK's `java.time.Instant`.

`selected-cell` is a separate, stateless interpretation for producers that store one complete logical row in one configured cell.
The DDL declares exactly one physical primary-key column, in any position, and at least one non-key physical column.
The mutation row key is decoded into that primary key with the HBase-compatible `CellValueCodec`; `value.format` decodes every non-key column from the selected cell.
The format must be insert-only and must emit exactly one non-null row for an upsert.
Format metadata is not exposed because a delete has no payload from which to obtain it.

The selected cell is identified by its family and canonical padded RFC 4648 Base64 qualifier, including an empty qualifier.
One configured source cluster is accepted so multi-cluster conflict resolution cannot reorder the keyed changelog.
The source emits `UPDATE_AFTER` when an atomic user mutation contains exactly one full selected-column or selected-family delete followed by exactly one selected `SetCell`.
It emits a key-only `DELETE` when that full delete has no following selected `SetCell`.
Entries for other cells and families emit nothing.

The source fails on a standalone, repeated, or out-of-order selected `SetCell`; a timestamp-bounded selected-column delete; a selected-cell garbage-collection mutation; an aggregate mutation that can affect the selected cell; a mutation from another cluster; or a value format that emits zero, multiple, or null rows.
It does not invent `INSERT`, perform a lookup, reconstruct an old value, or bootstrap a snapshot before the configured Change Streams start position.
This restriction is the state-and-bootstrap design: correctness comes from the producer replacing or deleting the complete logical value atomically, not from state hidden inside the source.

### Full-column timestamp bounds (2026-09-06 refinement)

The [RPC `TimestampRange` specification](https://docs.cloud.google.com/bigtable/docs/reference/data/rpc/google.bigtable.v2#timestamprange) defines the default inclusive lower bound as zero and the default exclusive upper bound as infinity.
The original entry-model decision above used client 2.80.0; this refinement checks the upgraded 2.82.0 client.
Bigtable client 2.82.0's `ChangeStreamStateMachine` passes both protobuf numeric fields to `Range.TimestampRange.create`, which exposes `CLOSED(0)` and `OPEN(0)` for an omitted range.
A real-service run of `BigtableTableSourceRealGcpITCase.readsKeepLatestJsonThroughSelectedCellChangeStreams` on 2026-09-06 reproduced that exact pair after the SQL keep-latest sink submitted a full-column delete followed by a set.
The previous classifier rejected it because it required two `UNBOUNDED` tags; synthetic tests constructed those tags directly and missed the SDK's received representation.

Selected-cell classification now interprets an inclusive zero lower bound and the zero sentinel for an infinite upper bound as a full-column delete, accepting either bound's explicit `UNBOUNDED` form too.
Positive lower bounds, finite upper bounds, and invalid bound types remain rejected with or without a following set.
The interpretation stays in the selected-cell classifier so the public mutation model and envelope retain the SDK's exact bound types and numeric values.
The keep-latest interoperability test wraps the sink's serialized mutations in a synthetic complete Change Streams response and feeds the pinned SDK's `ChangeStreamRecordMerger`, exercising its received-range conversion directly.
This test-only use of the SDK's internal merger makes a changed conversion visible during a client upgrade; the service test owns RPC acceptance.
The invalid-JSON assertions require a format diagnostic so an earlier protocol failure cannot satisfy them.

### Source position and table validation

Continuation tokens and partition ranges remain internal to the FLIP-27 source protocol.
The estimated low watermark belongs to the partition that produced the mutation and is readable data, not a Flink source watermark.
A stream-wide watermark requires a coordinated frontier across active, queued, and unassigned partitions.

Change Streams options map onto the DataStream builder.
An absent startup mode retains the builder's latest-position default; a restored checkpoint position takes precedence under ADR-0094, and an expired restored position fails unless the DDL explicitly configures a resume fallback.
An end timestamp makes the source bounded, and the per-subtask stream option retains ADR-0103's builder default when absent.

Bounded-scan row ranges, lookup settings, and the emulator are rejected in Change Streams mode.
Change Streams options are rejected in bounded mode.
Selected-cell options and `value.format` are rejected in envelope mode.
This prevents a valid-looking DDL from carrying options that no selected runtime consumes.

**A Change Streams table is source-only, and the sink enforces it.**
`scan.mode = change-stream` is rejected when the table is used as an `INSERT INTO` target, and a sink otherwise rejects the Change Streams options bounded mode rejects.
Neither the mode nor those options reach the sink runtime at all, so without these rules a write plans successfully against the named table while discarding the Change Streams configuration.
The sink's schema check refuses the shapes both published modes declare, but it names column shape and never the scan mode, so it is not this rule: it gives the wrong reason for the shapes it catches and admits any DDL of one atomic column and a `ROW<...>` family.
The scan and lookup options a sink cannot act on stay accepted, because one table legitimately scans and writes — under separate application profiles, since a Data Boost profile reads and cannot write.

## Evidence

- **Selected-cell changes through Flink's Kafka connectors** (2026-12-20, [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557); Flink 2.2.1 with flink-connector-kafka 5.0.0-2.2 and Flink 1.20.6 with 3.4.0-1.20, one run each).
  With this connector's selected-cell factory and physical commit columns, the planner put `ChangelogNormalize(key=[profile_id])` in front of `upsert-kafka` and of `kafka` with `debezium-json` or `debezium-avro-confluent`, and rejected `kafka` with `json`.
  Records came from a stand-in source declaring the same upsert changelog mode, because the emulator has no Change Streams, written through a local Kafka broker.
  From two upserts and a delete of one key, a delete of a key never seen and an upsert of another key, the Debezium formats wrote `c`, `d`, `c`, `d`, `c` with complete images and `upsert-kafka` wrote three values and one tombstone; none wrote anything for the unseen key.
  In `debezium-json` the delete's `d` carried the previous upsert's commit timestamp; the `debezium-avro-confluent` sink left the commit-timestamp column out, because that format rejects it.
  Flink's Debezium decoders read the records back as complete inserts and deletes, and `debezium-avro-confluent` rejected a `TIMESTAMP_LTZ(9)` column on both versions.
  Two upserts of one key that differ only in the commit timestamp, written to `debezium-json` without that column and without state TTL, wrote nothing for the second upsert on 2.2.1 and a `d`, `c` pair for it on 1.20.6.
- **No Debezium connector for Bigtable** (2026-12-20, [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557)).
  The [Debezium 3.8 connector index](https://debezium.io/documentation/reference/3.8/connectors/index.html) lists sixteen source connectors, stable and incubating; Spanner is the only Google Cloud one.

## Alternatives declined

- **Emit row-level updates and deletes from arbitrary mutations.**
  The service does not provide before or full after images, so those row kinds would describe state the source never observed.
- **Look up the row after every mutation or retain row images in source state.**
  A lookup is not ordered atomically with the Change Streams record, while retained state still needs a snapshot bootstrap and an ownership policy for records before the configured start position.
- **Emit a Debezium-shaped row envelope like the Spanner source's ([ADR-0221](0221-spanner-change-streams-emit-one-debezium-envelope-per-mod.md)).**
  The owner declined it on 2026-12-19 in [#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557).
  Flink's Debezium readers reject an update or delete without a before image, and the two alternatives above are why the source has none: no entry in client 2.91.0 carries the value it overwrites or deletes, and retained per-key state needs a bootstrap the source does not own.
  Cell history cannot supply one either, because the selected-cell protocol deletes every earlier version in the mutation that writes the new one.
  Per-key state built for this envelope would be Flink's `ChangelogNormalize` implemented again inside the source, plus a `source` block this project would invent: Debezium has no Bigtable connector whose topic layout or `source` vocabulary the envelope could match.
  Flink's own `upsert-kafka` connector and `debezium-json` and `debezium-avro-confluent` formats already write selected-cell changes to Kafka, with the limits the [Table connector page](../content/docs/connectors/table/bigtable.md#writing-selected-cell-changes-to-kafka) describes and [Evidence](#evidence) records.
  Revisit the decision when a concrete consumer needs complete row images and defines the bootstrap and recovery contract it expects.
- **Treat any selected `SetCell` as an upsert.**
  A single cell version does not prove that older versions were removed, so a replay or timestamp choice could expose a different logical value to readers.
- **Support only set and delete mutations.**
  Aggregate mutations are part of the pinned client surface and omitting them would make the same physical Bigtable table lose changes depending on its family type.
- **Flatten qualifier, timestamp, and value to byte strings.**
  Aggregate entries distinguish raw bytes, raw timestamps, and integers; flattening would either lose the discriminator or invent an encoding outside the service model.
- **Ignore options that belong to the other scan mode.**
  A typo or copied bounded-scan setting would then plan successfully while doing nothing.
- **Infer the envelope schema from arbitrary column names.**
  A fixed contract lets saved DDL, SQL queries, and downstream schemas agree on entry meaning and makes an SDK model addition fail visibly.
- **Expose continuation tokens as metadata.**
  They are checkpoint protocol state rather than mutation data, and a query must not take ownership of source resumption.
- **Treat the estimated low watermark as a Flink source watermark.**
  One mutation reports one partition's estimate, bounded reader concurrency can leave older partitions queued or unassigned, and Bigtable permits future records below a previously observed estimate.

## Consequences

- The envelope is lossless for the mutation entry models in client 2.80.0, but it is not a materialized Bigtable row.
- Consumers derive their own stateful interpretation from the ordered mutation log.
- SQL can select or cast the five readable metadata fields without changing the physical envelope.
- The source remains insert-only even when an entry deletes a cell or family.
- Selected-cell mode is a keyed upsert stream only for the documented atomic producer protocol; existing arbitrary Bigtable writers do not satisfy that contract automatically.
- A downstream keyed materialization interprets the first `UPDATE_AFTER` it sees as the current value; the source does not relabel it as `INSERT`.
- The SQL uber-jar does not bundle Flink formats, so a selected-cell deployment supplies its chosen format jar separately.
- The source deliberately omits native source watermarks because Bigtable does not guarantee that its partition estimate is non-early ([ADR-0109](0109-bigtable-change-stream-estimates-do-not-become-native-source-watermarks.md)).
- Gated real-GCP Table API acceptance uses the existing ephemeral-instance harness to exercise the
  envelope through SQL with timestamp bounds, a binary row key, binary qualifier and value, ordered
  user writes and deletes, and readable metadata.
  A selected-cell case writes complete JSON replacements through the SQL keep-latest sink, reapplies
  the nullable replacement, deletes the full selected column with the data client, and requires
  three `UPDATE_AFTER` rows followed by a key-only `DELETE` through the SQL source and an explicit
  upsert changelog stream.
  Ordinary SQL result collection normalized the first upsert into an insert, reconstructed an
  update-before row and the deleted value, and suppressed the identical replacement in the
  2026-09-06 service run; it cannot establish the original source changelog boundary.
  Reapplication submits a fresh completed job; it does not inject checkpoint failure or validate a
  downstream BigQuery materialization.
  Service-timed garbage collection and retention expiry remain outside that acceptance because
  neither is deterministic.
