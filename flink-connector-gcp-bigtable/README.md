# flink-connector-gcp-bigtable

Cloud Bigtable connector for Apache Flink.
The bulk sink applies one row mutation per record through the client's `MutateRows` batcher, into
a fixed table or one the record names.
The conditional sink and async helper atomically select a mutation branch with `CheckAndMutateRow`.
The read-modify-write sink and async helper apply ordered append and increment rules with `ReadModifyWriteRow`.
The bounded source splits a table by sampled row-key boundaries, while the Change Streams source
checkpoints the service's moving partition topology and continuation tokens.

| Feature | Status |
|---|---|
| Configured-table Source/Sink lineage, including bounded Change Streams and fixed destinations | Implemented ([#1272](https://github.com/flink-gcp/flink-connector-gcp/issues/1272)) |
| Checkpoint-owned row mutations with retained replay markers | Experimental implementation ([#1211](https://github.com/flink-gcp/flink-connector-gcp/issues/1211)); service recovery acceptance recorded 2026-09-14 ([#1319](https://github.com/flink-gcp/flink-connector-gcp/issues/1319)); Stage 2 declined the performance gate 2026-09-21 on visibility latency, so no supported workload is claimed ([#1327](https://github.com/flink-gcp/flink-connector-gcp/issues/1327)); at the default commit concurrency the visibility p95 was 3.5–7.6 s at a one-second interval on distinct rows on a four-processor host ([#1464](https://github.com/flink-gcp/flink-connector-gcp/issues/1464)) |
| SinkV2 at-least-once sink over the bulk mutation batcher; `RowMutationEntry` serialization SPI | Implemented ([#33](https://github.com/flink-gcp/flink-connector-gcp/issues/33)) |
| Conditional sink and async helpers over `CheckAndMutateRow`; connector-owned request and result types | Implemented ([#1179](https://github.com/flink-gcp/flink-connector-gcp/issues/1179)) |
| Read-modify-write sink and async helpers over `ReadModifyWriteRow`; ordered append/increment rules and changed-cell results | Implemented ([#1180](https://github.com/flink-gcp/flink-connector-gcp/issues/1180)) |
| Per-mutation failure policy (the shared `FailureHandler` SPI) | Implemented ([#33](https://github.com/flink-gcp/flink-connector-gcp/issues/33)) |
| Emulator integration tests | Implemented ([#33](https://github.com/flink-gcp/flink-connector-gcp/issues/33)) |
| DataStream bounded scan source | Implemented ([#216](https://github.com/flink-gcp/flink-connector-gcp/issues/216)) |
| Gated real-GCP integration tests | Implemented ([#218](https://github.com/flink-gcp/flink-connector-gcp/issues/218)) |
| Table and column-family auto-creation (`CREATE_IF_NEEDED`) | Implemented ([#233](https://github.com/flink-gcp/flink-connector-gcp/issues/233)) |
| Per-record table destinations (`destinationResolver`) | Implemented ([#232](https://github.com/flink-gcp/flink-connector-gcp/issues/232)) |
| Change Streams source | Implemented ([#35](https://github.com/flink-gcp/flink-connector-gcp/issues/35)) |
| Debezium-compatible Change Streams records, DataStream and Table API | Implemented ([#2557](https://github.com/flink-gcp/flink-connector-gcp/issues/2557)) |

<!-- readme-example file="BigtableReadmeExamples.java" tag="bigtable-readme-sink" -->
```java
Sink<OrderEvent> sink =
        BigtableSink.<OrderEvent>builder()
                .table(TableDestination.of("my-project", "my-instance", "orders"))
                .serializer(
                        (event, context) ->
                                RowMutationEntry.create("order#" + event.id())
                                        .setCell(
                                                "cf",
                                                "payload",
                                                event.timestampMicros(),
                                                event.body()))
                .build();
```

<!-- readme-example file="BigtableReadmeExamples.java" tag="bigtable-readme-source" -->
```java
Source<OrderEvent, ?, ?> source =
        BigtableSource.<OrderEvent>builder()
                .table(TableDestination.of("my-project", "my-instance", "orders"))
                // Zero or more records per row, so the schema declares its produced type
                // too.
                .deserializer(new OrderEventRows())
                .prefix("order#")
                .build();
```

## Table API / SQL

| Table API / SQL feature | Status |
|---|---|
| Physical table lineage for ordinary/Change Streams scans and all sink write modes (Flink 2.x extraction) | Implemented ([#1272](https://github.com/flink-gcp/flink-connector-gcp/issues/1272)) |
| Typed raw and INT64 SUM/MIN/MAX/HLL family provisioning; INSERT-only SQL aggregate contributions | Implemented ([#1176](https://github.com/flink-gcp/flink-connector-gcp/issues/1176)) |
| Result-emitting async SQL functions for conditional writes and mixed append/increment (Flink 2.x streaming only) | Implemented ([#1181](https://github.com/flink-gcp/flink-connector-gcp/issues/1181)) |
| `bigtable` table connector; the HBase-compatible DDL model, the cell codec, an upsert `DynamicTableSink` and table auto-creation | Implemented ([#458](https://github.com/flink-gcp/flink-connector-gcp/issues/458)) |
| `MAP<STRING, V>`/`MAP<BYTES, V>` column families beside `ROW` families, with merge or replace writes | Implemented ([#1215](https://github.com/flink-gcp/flink-connector-gcp/issues/1215)) |
| `MAP` column families in the `aggregate`, `append` and `increment` modes, one contribution or rule per entry | Implemented ([#1569](https://github.com/flink-gcp/flink-connector-gcp/issues/1569)) |
| Read-only `bigtable` catalog: an instance's tables as one database, each resolved as a `_key` row key and one `MAP` per column family | Implemented ([#1216](https://github.com/flink-gcp/flink-connector-gcp/issues/1216)) |
| Atomic `sink.write-mode = insert-if-absent` with INSERT-only input and whole-row existence checks | Implemented ([#1179](https://github.com/flink-gcp/flink-connector-gcp/issues/1179)) |
| DDL-defined `sink.write-mode = conditional` with named predicates and ordered mutation branches | Implemented ([#1226](https://github.com/flink-gcp/flink-connector-gcp/issues/1226)) |
| Atomic `sink.write-mode = keep-latest` replacement of each written cell | Implemented ([#1177](https://github.com/flink-gcp/flink-connector-gcp/issues/1177)) |
| Atomic `sink.write-mode = append` or `increment` with INSERT-only input | Implemented ([#1180](https://github.com/flink-gcp/flink-connector-gcp/issues/1180)) |
| `ScanTableSource` with column-family projection pushdown | Implemented ([#459](https://github.com/flink-gcp/flink-connector-gcp/issues/459)) |
| SQL filter pushdown for exact row-key ranges and best-effort cell existence | Implemented ([#518](https://github.com/flink-gcp/flink-connector-gcp/issues/518)) |
| `LookupTableSource`, sync and async, with the standard lookup caches | Implemented ([#460](https://github.com/flink-gcp/flink-connector-gcp/issues/460)) |
| Change Streams envelope and selected-cell changelog sources | Implemented ([#523](https://github.com/flink-gcp/flink-connector-gcp/issues/523)) |
| `flink-sql-connector-gcp-bigtable` shaded uber-jar | Implemented ([#461](https://github.com/flink-gcp/flink-connector-gcp/issues/461)) |

## Documentation

The connector documentation — what the connector is for, the serialization SPI, why the table is
resolved per record, delivery guarantees and what a cell timestamp decides about replays, why retries
belong to the client, tuning and the client's own flow controller, how failures are classified, how
the source splits a table by sampled row-key range and resumes by truncating it, and where the
emulator differs from the service — is in the
[Bigtable connector guide](https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/bigtable/).

Complete runnable jobs, one per direction, are in
[Quickstart](https://flink-gcp.github.io/flink-connector-gcp/docs/quickstart/bigtable/); several
mutations per record, dropping bad rows, reading a key range, filtering on the server and
emulator-backed local runs are worked through in
[Examples](https://flink-gcp.github.io/flink-connector-gcp/docs/examples/bigtable/). Every option the
sink and source take, with its default, is in the
[configuration reference](https://flink-gcp.github.io/flink-connector-gcp/docs/reference/bigtable/).

The Table API / SQL option surface, the DDL schema model and the cell encodings are documented in the
[Bigtable SQL connector guide](https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/table/bigtable/).

## Provenance and attribution

This module is an original implementation.
[google/flink-connector-gcp](https://github.com/google/flink-connector-gcp)
(Apache-2.0) is a **design reference** only: the serialization SPI's shape — returning a
`RowMutationEntry`, with `null` meaning skip — is shared with its `BaseRowMutationSerializer` so
that its users can migrate mechanically. Depending on that artifact, and vendoring its sources, were
both evaluated and rejected; the grounds are recorded on
[#33](https://github.com/flink-gcp/flink-connector-gcp/issues/33). Apache Beam's `BigtableIO`
(Apache-2.0) was read as a second design reference for driving the bulk mutation batcher, and the
design otherwise follows the Pub/Sub sink in this repository (the mailbox-based in-flight bounds,
the flush-on-checkpoint stateless writer).

No source code has been copied into this module.
