---
description: "Apache Flink connectors for Google Cloud: BigQuery, Pub/Sub, Cloud Tasks, Bigtable, Spanner, and Firestore, for the DataStream API, the Table API, and SQL."
type: docs
bookToc: false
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

# GCP Connectors for Apache Flink

Connectors for using Google Cloud services with [Apache Flink](https://flink.apache.org/).

> **Status: released.** Artifacts are on
> [Maven Central](https://central.sonatype.com/namespace/io.github.flink-gcp): `1.6.0` for the
> supported Flink 2.x range and `1.6.0-1.20` for the Flink 1.20 LTS. The
> [Quickstart]({{< relref "docs/quickstart" >}}) shows the coordinates; building from source
> is covered by [Development]({{< relref "docs/development" >}}).

The [Quickstart]({{< relref "docs/quickstart" >}}) puts the connectors on a job's classpath, sets up
credentials and runs one complete job per connector; [Examples]({{< relref "docs/examples" >}})
covers dynamic destinations, exactly-once, auto-creation and emulator-backed local runs; and the
[configuration reference]({{< relref "docs/reference" >}}) lists every option each connector takes,
with its default.

## Supported versions

| | Supported |
|---|---|
| Apache Flink | 2.2, 2.3, and 1.20 (LTS) |
| Java | 17, 21 |

The Flink range mirrors [Flink's own support policy](https://flink.apache.org/downloads/): the
current and the previous minor release. A new Flink minor therefore moves both ends of the
range, which is a deliberate change here rather than an automatic one — a weekly build covers
every supported version, so widening or moving the range is backed by a green matrix instead of
an assumption.

One artifact covers the whole 2.x range. The connectors are compiled against the oldest supported
minor, because compiling against the oldest and running on a newer one is the direction that
works. That this actually holds is measured, not assumed: Flink promises source compatibility
across minors for `@Public` API and nothing for `@PublicEvolving` or `@Experimental`, and only
about half the Flink API these connectors touch is `@Public`. The weekly build rebuilds against
the oldest supported minor and re-runs the entire test suite with the newest one on the
classpath without recompiling, and also builds against the next unreleased Flink so that
upstream changes surface before they ship.

Java 8 and 11 are not supported on either version line, because the jars are compiled for
Java 17.
That holds even though Flink 2.x supports Java 11 and Flink 1.20 supports Java 8 and 11.
They are built on JDK 21 against the Java 17 class library, so they load on Java 17 and 21 alike.
The weekly build tests every supported Flink version on Java 17, and runs the JDK 21-built 2.x
classes on Java 17 in the same rerun that checks the newest minor.

Flink 1.20, the 1.x LTS release, is supported from this same source rather than from a
dedicated branch: the connectors use only APIs that exist identically in 1.20 and 2.x, apart
from a small seam of per-major source files selected at build time, so the weekly build
compiles the whole suite against 1.20 as well. This is source-level support — a jar is
compiled per major, and the one-artifact claim above spans the 2.x range only. The 1.20 lane
is verified on Java 17; the Java 21 row above is a 2.x claim.

A 1.20 cluster therefore has to run on Java 17, which
[Flink 1.20 itself calls experimental](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/java_compatibility/)
and does not run by default.
The default `flink:1.20` Docker image runs Java 11, where loading a connector class fails with
`UnsupportedClassVersionError`.
Use the official `flink:1.20-java17` image, or another Java 17 runtime, instead.

Building for 1.20 means selecting that seam along with the version — `just verify-flink 1.20.6`
does both, and the raw Maven form is `./mvnw verify -Dflink.version=1.20.6
-Dflink.compat=flink1` (the `flink.compat` property's comment in the root `pom.xml` is where
the mechanism is documented). A 1.20 cluster does not need that build: the published
`X.Y.Z-1.20` version line is this same compilation, released.

## Connectors

| Connector | Documentation |
|---|---|
| BigQuery | [Source and sink]({{< relref "docs/connectors/datastream/bigquery" >}}) — bounded table and query reads over the Storage Read API; writes through the Storage Write API (at-least-once and exactly-once) and GCS-staged load jobs, with dynamic per-record table destinations. Experimental [CDC sink]({{< relref "docs/connectors/datastream/bigquery" >}}#change-data-capture) supports upserts and deletes on the at-least-once default stream. Source, sink, and CDC writes are also available [from SQL]({{< relref "docs/connectors/table/bigquery" >}}) |
| Cloud Pub/Sub | [Sink and source]({{< relref "docs/connectors/datastream/pubsub" >}}) — dynamic per-record topic destinations, and a FLIP-27 source with multi-subscription splits. Writable [from SQL]({{< relref "docs/connectors/table/pubsub" >}}) as well |
| Cloud Tasks | [Sink]({{< relref "docs/connectors/datastream/cloudtasks" >}}) — dispatch a stream as HTTP tasks the service executes later, paced by the queue's rate limit. Writable [from SQL]({{< relref "docs/connectors/table/cloudtasks" >}}) as well |
| Bigtable | [Sink and source]({{< relref "docs/connectors/datastream/bigtable" >}}) — one row mutation per record through the bulk `MutateRows` batcher, into a fixed table or one the record names; a bounded scan source splitting a table by sampled row-key range; and a Change Streams source over `ReadChangeStream`. Readable and writable [from SQL]({{< relref "docs/connectors/table/bigtable" >}}) as well |
| Spanner | [Sink and source]({{< relref "docs/connectors/datastream/spanner" >}}) — one `Mutation` per record through `batchWriteAtLeastOnce`; a bounded source reading a database at one snapshot on partitions the service planned; and a Change Streams source. Both dialects, GoogleSQL and PostgreSQL. Readable and writable [from SQL]({{< relref "docs/connectors/table/spanner" >}}) as well |
| Firestore | [Sink and source]({{< relref "docs/connectors/datastream/firestore" >}}) — one document write per record through the client library's `BulkWriter`, throttled to Firestore's ramp-up guidance, into the collections each write names; and a bounded source reading a collection group on partitions the service planned, or one query, at a single snapshot time. Native mode, plus a source and a sink for a database in Datastore mode: the source reads a kind, a query or a GQL query in key ranges at a single snapshot time, and the sink applies one entity write per record in non-transactional commits. Readable and writable [from SQL]({{< relref "docs/connectors/table/firestore" >}}) in Native mode, and readable and writable [from SQL]({{< relref "docs/connectors/table/datastore" >}}) in Datastore mode |

## API reference

The [Java API reference]({{< api-docs-url >}}) is generated from the source of every module. It
goes live with the rest of the site ([#93]({{< param BookRepo >}}/issues/93)).

Flink's API stability annotations mark what is safe to depend on, and this project applies them to
its own types.
`@Public` marks the surface the project intends to keep: entry classes, builders, and the
interfaces user code implements.
`@PublicEvolving` marks supported API that is still expected to move.
Either may change incompatibly at a minor release, and the release notes name every such change;
neither changes at a patch release.
This follows the Google Cloud client libraries the connectors are built on: many public signatures
name their types, and each minor release carries the new `libraries-bom` versions published since
the previous one, so the project cannot promise more than those libraries do
([ADR-0199]({{< param BookRepo >}}/blob/main/docs/adr/0199-public-api-compatibility-follows-the-google-cloud-libraries.md)).
`@Experimental` marks a type still taking shape, and `@Internal` implementation detail that may
change or disappear in any release. The reference
documents the internals rather than hiding them — the annotation appears on the class page, so a
type's tier is visible at the point where someone is deciding whether to depend on it.

The API reference describes the same connector version as the selected documentation.
Development follows the unreleased source on `main`.
See [documentation versions]({{< relref "docs/versions" >}}) for the retention policy.

The youngest surfaces sit below the `@Public` tier, each for a recorded reason
([ADR-0141]({{< param BookRepo >}}/blob/main/docs/adr/0141-a-surfaces-stability-tier-is-set-by-what-can-reshape-its-inputs-and-outputs.md)):
the Bigtable and Spanner Change Streams sources are `@PublicEvolving` — Bigtable's record model
mirrors a vendor model that is still growing, and neither source has yet survived a release under
real use — and the BigQuery CDC surface is `@Experimental` while the open upstream question in
[#706]({{< param BookRepo >}}/issues/706) can still reshape what its sequence-number providers
receive.

## Disclaimer

This is an independent open-source project, licensed under the
[Apache License 2.0]({{< param BookRepo >}}/blob/main/LICENSE). It is not affiliated with,
endorsed by, or supported by the Apache Software Foundation or Google. Apache Flink, Flink, and
the Flink logo are trademarks of the Apache Software Foundation.
