# flink-connector-gcp-firestore

Cloud Firestore connector for Apache Flink. A bounded source reads a Firestore database in Native
mode at one snapshot time, either a whole collection group cut into service-planned partitions or
one query of your own. The sink applies one document write per record through the client library's
`BulkWriter`, at-least-once, into the collections each write names. A second source and sink,
under the module's second package root, read a database in Datastore mode in key ranges cut by
the client library's query splitter and write one in non-transactional commits.

| Feature | Status |
|---|---|
| SinkV2 at-least-once sink over `BulkWriter`; `FirestoreWrite` serialization SPI | Implemented ([#1540](https://github.com/flink-gcp/flink-connector-gcp/issues/1540)) |
| Per-write failure policy (the shared `FailureHandler` SPI), with solo confirmation of `INVALID_ARGUMENT` and opt-in routing of failed preconditions | Implemented ([#1540](https://github.com/flink-gcp/flink-connector-gcp/issues/1540)) |
| Emulator integration tests | Implemented ([#1540](https://github.com/flink-gcp/flink-connector-gcp/issues/1540), [#1541](https://github.com/flink-gcp/flink-connector-gcp/issues/1541), [#1542](https://github.com/flink-gcp/flink-connector-gcp/issues/1542), [#1543](https://github.com/flink-gcp/flink-connector-gcp/issues/1543), [#1651](https://github.com/flink-gcp/flink-connector-gcp/issues/1651)) |
| DataStream bounded source (`PartitionQuery` cursor ranges or one query, at one read time; resume by cursor) | Implemented ([#1541](https://github.com/flink-gcp/flink-connector-gcp/issues/1541)) |
| Datastore-mode at-least-once sink over non-transactional commits; `DatastoreMutation` serialization SPI; ramp-up throttling | Implemented ([#1542](https://github.com/flink-gcp/flink-connector-gcp/issues/1542)) |
| Datastore-mode per-write failure policy, confirming a refused commit one write at a time | Implemented ([#1542](https://github.com/flink-gcp/flink-connector-gcp/issues/1542)) |
| Datastore-mode bounded source (a kind, a query or a GQL query; `QuerySplitter` key ranges at one read time; resume by cursor) | Implemented ([#1543](https://github.com/flink-gcp/flink-connector-gcp/issues/1543)) |
| Table API / SQL sink for Native mode (one collection keyed by document id; `merge` (the default), `replace` and `update` write modes; geo-point and reference markers) and the relocated SQL uber-jar | Implemented ([#1607](https://github.com/flink-gcp/flink-connector-gcp/issues/1607)) |
| Table API / SQL bounded scan for Native mode (one collection or a collection group; projection pushdown; readable metadata; `type-mismatch-policy`) | Implemented ([#1608](https://github.com/flink-gcp/flink-connector-gcp/issues/1608)) |
| Filter pushdown into a one-collection Native-mode scan (comparisons, `IN`, `IS NOT NULL`), the document id and `ROW` fields included; `scan.filter-push-down.enabled` turns it off | Implemented ([#1830](https://github.com/flink-gcp/flink-connector-gcp/issues/1830), [#2066](https://github.com/flink-gcp/flink-connector-gcp/issues/2066), [#2076](https://github.com/flink-gcp/flink-connector-gcp/issues/2076)) |
| Table API / SQL lookup for Native mode (by document id; blocking or asynchronous; `NONE` or `PARTIAL` cache) | Implemented ([#1609](https://github.com/flink-gcp/flink-connector-gcp/issues/1609)) |
| Table API / SQL full lookup cache for Native mode (loaded by the scan; any scalar field but `DOUBLE`, or the document path) | Implemented ([#1846](https://github.com/flink-gcp/flink-connector-gcp/issues/1846)) |
| Table API / SQL sink for Datastore mode (`datastore`; one kind keyed by key name or id; `merge` (the default), `replace` and `update` write modes; unindexed columns) | Implemented ([#1651](https://github.com/flink-gcp/flink-connector-gcp/issues/1651)) |
| Table API / SQL scan for Datastore mode (key ranges at one read time; key, version and time metadata; type-mismatch policy) | Implemented ([#1652](https://github.com/flink-gcp/flink-connector-gcp/issues/1652)) |
| Table API / SQL lookup for Datastore mode (one `Lookup` per key name or id; sync or async; partial cache; property mask) | Implemented ([#1653](https://github.com/flink-gcp/flink-connector-gcp/issues/1653)) |
| Table API / SQL full lookup cache for Datastore mode (loaded by the scan; any scalar column but `DOUBLE`, unindexed ones included, or the key metadata) | Implemented ([#1847](https://github.com/flink-gcp/flink-connector-gcp/issues/1847)) |
| Opt-in filter pushdown into a Datastore-mode scan (`scan.filter-push-down.enabled`, for indexed properties; comparisons, `IN`, `IS NOT NULL`), and a key equality or `IN` without the option | Implemented ([#1831](https://github.com/flink-gcp/flink-connector-gcp/issues/1831), [#2066](https://github.com/flink-gcp/flink-connector-gcp/issues/2066), [#2076](https://github.com/flink-gcp/flink-connector-gcp/issues/2076)) |
| Geographical points and key values in the Datastore-mode table (geo-point and reference markers; sink, scan and lookup) | Implemented ([#1730](https://github.com/flink-gcp/flink-connector-gcp/issues/1730)) |
| Gated real-GCP integration tests | Implemented ([#1546](https://github.com/flink-gcp/flink-connector-gcp/issues/1546)) |
| Opt-in per-document submission order (`orderingMode` / `sink.ordering-mode`) | Implemented ([#1556](https://github.com/flink-gcp/flink-connector-gcp/issues/1556)) |
| Change-stream source (the Firestore APIs have no change-stream read; reopen conditions recorded in [ADR-0170](../docs/adr/0170-firestore-and-datastore-share-one-module-with-two-package-roots.md#no-change-stream-source)) | Declined ([#355](https://github.com/flink-gcp/flink-connector-gcp/issues/355)) |

<!-- readme-example file="FirestoreReadmeOverview.java" tag="firestore-readme-overview" -->
```java
Sink<OrderEvent> sink =
        FirestoreSink.<OrderEvent>builder()
                .database(DatabaseDestination.of("my-project", "orders-db"))
                .serializer(
                        (event, context) ->
                                FirestoreWrite.set(
                                        "orders/" + event.getId(),
                                        Map.of("total", event.getTotal())))
                .build();
```

## Documentation

The connector documentation — how the source partitions a scan, holds one snapshot and resumes a
split after its last document, why the sink's destination is a database rather than a collection, the
values a write accepts and why the rest are rejected when it is built, what a replay does to each
operation, which refusals reach the failure handler and why an invalid write is confirmed alone first, how the client
library throttles and retries, the client-library defects the sink works around, how the
Datastore-mode source cuts a query into key ranges and the sink batches, confirms a refused commit
and paces its ramp-up, and where the
emulator differs from the service — is in the
[Firestore connector guide](https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/firestore/).

A complete runnable job is in
[Quickstart](https://flink-gcp.github.io/flink-connector-gcp/docs/quickstart/firestore/).
Merges, deletes, conditional updates, dropping refused writes and emulator-backed local runs are
worked through in
[Examples](https://flink-gcp.github.io/flink-connector-gcp/docs/examples/firestore/).
Every option the source and the sinks take, with its default, is in the
[configuration reference](https://flink-gcp.github.io/flink-connector-gcp/docs/reference/firestore/).

## Provenance and attribution

This module is an original implementation. Apache Beam's `FirestoreIO` (`FirestoreV1` and its
`RpcQosOptions`, Apache-2.0) was read as a **design reference** only, for its write batching and
ramp-up throttling and for its `PartitionQuery`-then-`RunQuery` read; this sink uses the client
library's own `BulkWriter` instead of a hand-rolled batcher, and the comparison is recorded in
[ADR-0171](../docs/adr/0171-the-firestore-sink-writes-through-bulkwriter-and-confirms-invalid-writes-alone.md).
The source's read design is recorded in
[ADR-0173](../docs/adr/0173-the-firestore-source-reads-partition-cursor-ranges-at-one-read-time.md).
The client library's `BulkWriter` and queries are called, not copied. Its partitioning call is
replaced by the source's own paging of `PartitionQuery`
([#2346](https://github.com/flink-gcp/flink-connector-gcp/issues/2346)), whose document-name order
(`QueryPartitions`) is adapted from the library's `BasePath.compareTo` and
`Order.compareUtf8Strings`
([googleapis/google-cloud-java, `java-firestore`](https://github.com/googleapis/google-cloud-java/tree/main/java-firestore),
Apache-2.0, Copyright 2017 Google LLC). Apache Beam's
`DatastoreIO` (`DatastoreV1` and its `RampupThrottlingFn`, Apache-2.0) was likewise read as a
design reference only, for the Datastore-mode sink's batch limits, its flush before a repeated key
and its ramp-up throttle, and for the source's statistics-based split count, its GQL parse and
its paging; the Datastore-mode sink's design is recorded in
[ADR-0175](../docs/adr/0175-the-datastore-sink-commits-batches-and-confirms-a-refusal-one-write-at-a-time.md)
and the source's in
[ADR-0177](../docs/adr/0177-the-datastore-source-reads-key-ranges-the-client-librarys-splitter-cuts.md).
The `datastore-v1-proto-client` library's `QuerySplitter` is called, not copied.

Apart from that order, no source code has been copied into this module.
