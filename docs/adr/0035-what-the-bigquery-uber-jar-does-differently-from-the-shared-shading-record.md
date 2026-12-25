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

# ADR-0035: What the BigQuery uber-jar does differently from the shared shading record

- Status: Accepted
- Date: 2026-08-07, revised by [#346] (2026-08-09) and [#2596] (2026-12-26)
- Issues: [#290] (under [#57]), [#346], [#2596]; the inherited general record is ADR-0015
- Modules: flink-sql-connector-gcp-bigquery
- Current behavior: `docs/content/docs/connectors/table/bigquery.md`; the module README

## Decision

The shading and licensing decisions are ADR-0015's, inherited wholesale. What is this tree's
own:

- **`org.slf4j:slf4j-api` is the artifact kept out of *this* bundle and not Pub/Sub's** (that
  tree carries no slf4j at all; this one gets it through Avro — and the later Bigtable jar, whose
  client declares slf4j-api directly, takes the same exclusion with this record's reasoning,
  recorded in its pom). The exclusion every tree
  takes, `javax.annotation-api`, is ADR-0015's. Bundling slf4j is wrong either way
  round: relocated, the connector's own `LoggerFactory` calls are rewritten with it, so they
  bind to a copy no Flink log configuration reaches and the connector goes silent under a green
  job; unrelocated, the jar puts a second `slf4j-api` on a classpath that already has
  flink-dist's. It leaves by an `<exclusion>` on the connector dependency rather than a shade
  filter, which is ADR-0015's rule for every exclusion and carries its reason.
- **The SQL module's runtime tree is not the connector module's** — 110 third-party artifacts
  against 114 — worth knowing before reading a relocation list against the wrong
  `dependency:tree`: `commons-lang3` and `commons-io` appear only in the connector's, and
  `commons-compress` resolves 1.24.0 here against 1.26.0 there, because their only path is
  `flink-core`, which is `provided` on the connector and contributes nothing transitively. The
  other two are the exclusions this pom declares — `slf4j-api`, this tree's, and
  `javax.annotation-api`, every tree's (ADR-0015). The relocation list is derived from the SQL
  module's own `runtime-classpath.txt`.
- **A relocation pattern rewrites *references*, so it must not be wider than the tree.**
  `org.apache.commons` was the tempting one line for a tree carrying only commons-codec and
  commons-compress, and it silently renamed httpclient's 113 references to
  `org.apache.commons.logging` — an artifact this tree does not have — into a name private to
  the jar, which no user can then satisfy by putting commons-logging in `lib/`. Two named
  patterns instead. `com.google` is the standing exception, wholesale in every SQL module, and
  it pays the same cost for `com.google.appengine` — an optional dependency already absent.
- **`com.github.luben.zstd` is not relocated**, because it cannot work under another package.
  zstd-jni's library exports `Java_com_github_luben_zstd_*`, and the JVM derives the symbol it looks
  up from the class's package, so a relocated class loads the library and then fails with
  `UnsatisfiedLinkError` on its first native call.
  Avro is built against zstd-jni by that name too, so the codec has no other way in.
  Every release from 1.0.0 through 1.6.0 relocated it, and FILE_LOADS with its default compression
  failed on the first staged block (measured on 1.6.0; the packaging test had asserted the relocation
  without compressing anything, [#2596]).
  The cost is that another jar in `lib/` bundling an unrelocated zstd-jni shares the package:
  each class comes from the first jar that has it, so the two versions have to be compatible.
  The packaging test now writes and reads a zstandard Avro file from the jar alone.
- **`org.apache.avro` is relocated, which makes the uber-jar's `AvroRecordSerializationSchema` unusable
  from a DataStream job** — its signature there takes a relocated `IndexedRecord`. Accepted
  rather than exempted: the same trade the Pub/Sub jar makes with `PubsubMessage`, and leaving
  Avro alone would put a second copy beside whatever `flink-avro` a SQL deployment carries. Both
  READMEs and the docs page point a DataStream user at the plain connector jar.
- **The shade filter list is not this module's**, though three of its entries were found here:
  the `META-INF/versions/**` exclusion (jackson-core's Java 11/17/21/22 variants, caught by the
  packaging test), the two JDK-interface SPI files (Woodstox's StAX factories and
  `java.time.chrono.Chronology`), and the `META-INF/LICENSE` non-exclusion that was reverted out
  of the list. All three are stated once, in ADR-0015, because a bundle-shape question the two
  poms could answer two ways is the failure that record exists to prevent.
- **Arrow, netty and flatbuffers are bundled for a code path this connector never runs** — the
  Storage *Read* API in `google-cloud-bigquerystorage`. Excluding them was weighed and declined:
  it reintroduces the enumerated include list ADR-0015 removed after measuring that an unlisted
  transitive is silently *dropped*, and [#64] would need them back. Priced before declining:
  3.2 MB of the 58 MB of compressed entries, about 5% (measured 2026-08-06) — a third of what
  the first estimate assumed. The [#64] half of that reasoning turned out to be wrong about
  Arrow specifically: the source landed reading Avro, and ADR-0090 declined the Arrow wire format
  outright, so those classes stay bundled and unrun. The decision is unchanged — the argument
  against an enumerated include list never depended on them being needed.
- The smoke ITCase lets the sink **create its own table**, so one job drives both relocated
  transports — REST for the metadata half, gRPC for the rows — the shape only this connector
  needs, since only it has two `emulator-*` options.
- This module discharged the [#26] trigger: the packaging/NOTICE/`ShadedJar` trio moved to
  `flink-connector-gcp-test-utils` instead of being copied.

[#26]: https://github.com/flink-gcp/flink-connector-gcp/issues/26
[#57]: https://github.com/flink-gcp/flink-connector-gcp/issues/57
[#346]: https://github.com/flink-gcp/flink-connector-gcp/issues/346
[#64]: https://github.com/flink-gcp/flink-connector-gcp/issues/64
[#290]: https://github.com/flink-gcp/flink-connector-gcp/issues/290
[#2596]: https://github.com/flink-gcp/flink-connector-gcp/issues/2596
