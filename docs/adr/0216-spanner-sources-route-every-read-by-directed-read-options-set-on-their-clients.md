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

# ADR-0216: Spanner sources route every read by directed-read options set on their clients

- Status: Accepted
- Date: 2026-12-11
- Issues: [#2012](https://github.com/flink-gcp/flink-connector-gcp/issues/2012)
- Modules: spanner (`connector.spanner`, `.source`, `.table`)
- Current behavior: `docs/content/docs/connectors/datastream/spanner.md` § Directed reads

## Context

Spanner's directed reads route a read-only request to chosen replicas or regions of a dual-region or multi-region instance, or of a regional one with read-only replicas.
The client library takes them in two places: `Options.directedRead(DirectedReadOptions)` on one request, and `SpannerOptions.Builder.setDirectedReadOptions` as a default for every read-only request the client sends, which a request-level option overrides.
Google documents them for single reads and queries and for read-only transactions, and names change-stream reads as a workload they isolate; it says nothing about partitioned reads or Data Boost.

Three source paths read data: the bounded source's partition reads (and the Table API's `FULL` lookup cache, which runs the bounded source), the change-stream source's partition queries, and the Table API's lookup point reads.
Each also makes metadata reads: the bounded planner resolves `scan.index` and key order, the change-stream coordinator checks the stream's definition and retention, and a lookup over a coarse timestamp key reads the key's sort order when it opens.

## Decision

**Directed-read options are the default of every client a source opens**, set through `SpannerClients.settings(..., DirectedReadOptions)`: the bounded source's planner and readers, the change-stream source's coordinator and readers, and the Table API lookup.
They therefore reach every read those clients make, metadata reads included.
Sinks and the catalog do not take them.

- **The bounded source does not put them on its partitions.**
  A `Partition` keeps the request options it was planned with, and the split serializer writes it into the checkpoint with Java serialization ([ADR-0085](0085-the-spanner-batch-source-splits-by-server-planned-partition.md)).
  A request-level option there would outrank the reader client's default, so a job restored after its operator moved the reads off a failed region would keep asking that region for every restored partition, and with `autoFailoverDisabled` would fail until the read was planned again.
  As a client default, the options follow the configuration the job is restored with.
  The priority rides the partitions only because `SpannerOptions` has no client-level priority; it is not a precedent here.
- **Metadata reads are routed with the data reads, not left out.**
  Routing them and the data reads apart would need request-level options on some calls and a different client on others, and leaving them on default routing buys nothing: with the selected replicas down, the data reads fail anyway.
  A lookup also needs no rewrite: `readRow` and `readRowAsync` take no options, so request-level routing would have meant replacing them with `read` calls.
- **The DataStream builders take the client library's `com.google.spanner.v1.DirectedReadOptions`**, on `SpannerSourceBuilder` (`@Public`) and `SpannerChangeStreamSourceBuilder` (`@PublicEvolving`).
  It is an immutable, Java-serializable GA proto.
- **The Table API takes one unprefixed key, `directed-read`**, whose value is the protobuf JSON form, the form the Spanner JDBC driver's `directed_read` property takes, parsed at planning time.
  It is read token by token as one strict JSON document before `JsonFormat` merges it: no name may repeat within an object, a `location` must be a JSON string or `null`, and a replica type number outside the enum is refused. `JsonFormat` reads through Gson in lenient mode, which drops whatever follows the first value, so `{...} {"autoFailoverDisabled":true}` would lose its failover choice without a word; it keeps only the last of a repeated name; and it turns `"location": true` into the text `"true"`, which Spanner would serve elsewhere. The JDBC driver accepts all three.
  It applies to every read of the table, so a `FULL` cache, which runs the bounded scan, cannot be routed apart from it.
  A sink accepts the key and has no reads for it.
- **A value that selects no replica is refused locally**: neither `includeReplicas` nor `excludeReplicas`, or an empty selection list.
  Spanner serves a read with either of the first two as if no option were set, and an empty exclude list excludes nothing, so the job's routing would silently never take effect ([ADR-0127](0127-a-configured-name-is-checked-for-what-this-project-will-do-with-it.md)'s silent-failure clause).
  A selection with neither a location nor a type is left to Spanner, which refuses it with `INVALID_ARGUMENT`.
  Whether a location or replica type belongs to the instance configuration is not checked: only an instance-admin call could tell, and Spanner serves such a read elsewhere instead of failing it, which the documentation states.
- **Data Boost and directed reads may be combined.**
  Spanner accepts the pair and the read still runs on Data Boost, with the same Data Boost processing units as without the options in the probe.
  Where it serves a partition read is not observable, so the documentation says that the routing of a bounded read is unmeasured rather than promising it.
- **Fallback is Spanner's.**
  The connector adds none: `autoFailoverDisabled` passes through as part of the value, and a read that fails reaches each path's existing failure handling.

## Evidence

Measured 2026-12-11 against a `nam3` Enterprise Plus instance and a `regional-us-central1` Standard instance through this change's production code; the protocol and raw counts are in [evidence/0216-spanner-directed-read-probe-2012.md](evidence/0216-spanner-directed-read-probe-2012.md).

- Lookups and change-stream queries, the coordinator's metadata queries included, were served in the selected region: `us-east1` when it was selected and `us-east4` when it was, against `us-east4` without options.
- Partition reads carried the options (`is_directed_read` true), with and without Data Boost, but Spanner's serving-location metrics leave their location empty, control included.
- Data Boost recorded 300 processing-unit seconds per boosted case with or without the options.
- The default instance and an empty selection list were served as undirected requests; a selection with neither field failed with `INVALID_ARGUMENT`; regions and a replica type `nam3` does not have, and its witness region, were served elsewhere even with `autoFailoverDisabled`; a regional instance served every case.

## Alternatives declined

- **Request-level options on every call**, as the priority is: freezes the bounded source's routing into checkpointed partitions, and needs a lookup rewrite away from `readRow`.
- **Data reads only, metadata on default routing**: splits one client's reads across two mechanisms for no benefit, as above.
- **`scan.directed-read` plus `lookup.directed-read`**: the `FULL` cache runs the scan, so the lookup key would be inert under it and need a refusal; no use case asks for scans and lookups on different replicas.
- **A connector-owned value type**, as `SpannerRpcPriority` mirrors the priority: three enum values are a small mirror, but ordered selections, a oneof, replica types and the failover flag would make a large one, and the Table API would still need the proto to parse JSON.
- **Refusing Data Boost with directed reads**: Spanner neither rejects the pair nor shows it ignoring one of them, and a refusal on "the service might not honour it" is the check ADR-0127 declines.
- **Checking each selection for a location or a type**: Spanner refuses such a value loudly.

## Consequences

- A restored job routes by the options it is restored with, in every path.
- A region the configuration does not have is served elsewhere without an error, which the connector cannot detect; the documentation tells the author to check each region against the instance configuration.
- The emulator has no replicas: it accepts the options and routes nothing, so the emulator tests show only that a client configured with them is not refused.
  That the client library copies the default onto each request is held instead by tests against a server that records what arrives: a restored partition's read, a coordinator metadata query and a lookup point read each carry the options, so a client-library upgrade that stopped doing so fails the build.
- Whether Spanner honours the options for a partition read stays unmeasured until a metric or a test reports where one was served.
