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

# ADR-0217: Bigtable reads and writes address an authorized view configured beside the table

- Status: Accepted
- Date: 2026-12-12; revised by [#2474](https://github.com/flink-gcp/flink-connector-gcp/issues/2474) (2026-12-12); materialized views pointed to ADR-0223 (2026-12-19); revised by [#2563](https://github.com/flink-gcp/flink-connector-gcp/issues/2563) (2026-12-20)
- Issues: [#1997](https://github.com/flink-gcp/flink-connector-gcp/issues/1997), [#2473](https://github.com/flink-gcp/flink-connector-gcp/issues/2473), [#2474](https://github.com/flink-gcp/flink-connector-gcp/issues/2474), [#2563](https://github.com/flink-gcp/flink-connector-gcp/issues/2563)
- Modules: base (`lineage.internal`), bigtable (`connector.bigtable`, `.source`, `.sink`, `.table`, `.table.function`)
- Current behavior: `docs/content/docs/connectors/datastream/bigtable.md` § Authorized views, and the `authorized-view-id` row of `docs/content/docs/connectors/table/bigtable.md` § Options

## Context

A Bigtable **authorized view** names a subset of one table (row-key prefixes, and per column family the qualifiers or qualifier prefixes) and carries IAM of its own, so a principal can read or write that subset without any permission on the table.
The data API addresses a view wherever it addresses a table, except for Change Streams: `ReadRowsRequest`, `SampleRowKeysRequest`, `MutateRowRequest`, `MutateRowsRequest`, `CheckAndMutateRowRequest` and `ReadModifyWriteRowRequest` carry `authorized_view_name` beside `table_name`, while `ReadChangeStreamRequest` and `GenerateInitialChangeStreamPartitionsRequest` carry only `table_name`.
The admin API (create a table, modify its families, read its schema) addresses tables only.
In google-cloud-bigtable 2.90.0 the client takes a `TargetId`, either a `TableId` or an `AuthorizedViewId`, on every data call the connector makes except the two Change Streams calls, and sends exactly one of the two names.

Before this record every read and write built a `TableId`, and two comments called views out of scope without a recorded decision.
Two places had to be settled: where the view is configured, and which connector features can honor it.

## Decision

**The view is a setting beside the table, not a component of `TableDestination`.**
`authorizedViewId(String)` sits on `BigtableSourceBuilder`, `BigtableSinkBuilder`, the conditional and read-modify-write sink and Async I/O builders, and the Table API takes one unprefixed key, `authorized-view-id`, for scan, lookup and sink alike.
The Flink 2 SQL write functions take `bigtable.functions.<name>.authorized-view-id`.
A sink applies the one view id to every table its destination resolver names, so a view of that name must exist on each.
One internal helper, `BigtableTargets.of(TableDestination, String)`, turns the pair into the client's `TargetId`, and every read and write a view can reach builds its target through it; the Change Streams calls and the staged committable, which a view never reaches, still name the table.
What holds that rule is the tests that assert the name each request carries, where a path has one (see Alternatives declined).

- **A view is a path to the table's cells, not another address.**
  A write through the view and a write to the table land on the same cell, the client labels a view request's metrics with the parent table, and the admin API, the catalog and lineage all name tables.
  `TableDestination` therefore keeps its identity of project, instance and table: destination-keyed writer state, per-destination metric labels, `PER_KEY` ordering over `TableRowKey` ([ADR-0190](0190-the-bigtable-sinks-keep-per-row-order-on-opt-in.md)), the async result serializers and the staged committable format are all unchanged.
- **The id is a resource-path component**, checked with `ResourceNames.checkComponent` at every setter and again in the table layer under its key ([ADR-0127](0127-a-configured-name-is-checked-for-what-this-project-will-do-with-it.md)): the client composes `.../tables/{table}/authorizedViews/{view}` from it.
- **Every read of a bounded source goes through the view**: the enumerator's row-key sample, each split's `ReadRows`, the lookup's point reads, the `FULL` cache's load, and the builder's filter-size check.
  None falls back to the table: a principal granted only the view cannot sample or read the table, and one granted both would read rows the job was configured not to see.
- **Every write goes through the view**: the MutateRows batcher, `CheckAndMutateRow` and `ReadModifyWriteRow`, from the sinks, the Async I/O operators and the SQL functions.
- **What a view cannot serve is refused where the job is assembled**, each in the vocabulary of its surface:
  - Change Streams: the Table key is rejected with `scan.mode` = `change-stream`, and the Change Streams builder has no setter, because neither of its requests can name a view.
  - `CREATE_IF_NEEDED`: a missing table or view cannot be created through a view, so the repair has nothing to do; a view's `NOT_FOUND` therefore never enters the table repair, and the writer re-states the check for a configuration that skipped the builder.
  - `sink.write-mode` = `aggregate`: the aggregate write checks its families' aggregate types in the table's schema, which a view-only principal cannot read, and without that check a declared SUM could be applied by a family of another aggregate type.
  - `EXACTLY_ONCE`: the staged sink checks the app profile's routing and the marker family's GC rule through `GetAppProfile` and `GetTable`, which a principal granted only the view cannot call; building a view path for it is declined below.
- **Failure messages name the view.**
  A `NOT_FOUND` through a view, which a principal holding table permissions can receive, reads "the table, the authorized view or one of its column families does not exist", because the service status does not say which.
  A principal granted only views receives `PERMISSION_DENIED` for a view that does not exist instead.
- **Lineage keeps the table's dataset and records the view in its identity**: kind `bigtable-table`, namespace `bigtable://{project}/{instance}`, name `{table}`, and an `authorizedView` identity component ([ADR-0160](0160-lineage-reports-configured-resources-through-a-shared-listener-contract.md)).
  A view scan then joins the table's writers in a lineage graph, and two views of one table stay distinct.
- **The catalog still lists tables only** ([ADR-0178](0178-the-bigtable-catalog-maps-an-instances-tables-and-column-families-to-flink-tables.md)).
  An `OPTIONS('authorized-view-id' = ...)` hint on a catalog table selects a view for its reads and writes, but the catalog derives the schema from the table's own families through `GetTable`, which a view-only principal cannot call; such a principal declares its table by hand.

## Evidence

- SDK, google-cloud-bigtable 2.90.0, from its bytecode: `Query.toProto`, `SampleRowKeysRequest`, `RowMutationEntry` batches, `ConditionalRowMutation` and `ReadModifyWriteRow` set `authorized_view_name` and leave `table_name` empty for an `AuthorizedViewId`.
  `ConditionalRowMutation.fromProto`, which the staged committer replays through, reads either name through `NameUtil.extractTargetId`.
- SDK, google-cloud-bigtable 2.91.0, from `javap` on 2026-12-20 ([#2563](https://github.com/flink-gcp/flink-connector-gcp/issues/2563)): each request a view can reach has a deprecated overload that takes the table id as a `String`: `Query.create(String)`, `readRow` and `readRowAsync(String, ...)`, `sampleRowKeysAsync(String)`, `newBulkMutationBatcher(String)`, `ConditionalRowMutation.create(String, ...)` and `ReadModifyWriteRow.create(String, ...)`.
- Emulator, `google-cloud-cli:594.0.1-emulators`, measured 2026-12-12 with a throwaway probe: `CreateAuthorizedView` and `GetAuthorizedView` answered `UNIMPLEMENTED: the emulator does not currently support authorized views`, and every view-scoped data call tried (read, point read, sample, mutate) answered `NOT_FOUND: table "" not found`, because the emulator reads only `table_name`.
  `BigtableEmulatorReadDeviationITCase` pins the `CreateAuthorizedView` answer and a `ReadRows` through a view.
  The connector's view targets are therefore proven against a recording gRPC service on the emulator-endpoint path (`AuthorizedViewWireTest`, `AuthorizedViewLookupWireTest`, `AuthorizedViewSinkTest`, `ConditionalAuthorizedViewTest`, `ReadModifyWriteAuthorizedViewTest`, `SqlWriteRuntimeAuthorizedViewTest`), which assert the view name on every request kind, with table-only controls.
- Service, measured 2026-12-12 by `BigtableAuthorizedViewRealGcpITCase` as the role-less `e2e-bigtable-view-only` account granted `roles/bigtable.user` on a view of the `a` rows and one of two families, through the connector's own sampler, row-stream opener, batcher factory and single-row client:
  - the scan read only the view's rows and family, and `SampleRowKeys` through the view answered `[b @ 805306368]`, the end of the view's row range;
  - batched, conditional and read-modify-write writes inside the view landed in the table, and `DeleteFromFamily` of the fully exposed family was applied while the hidden family's cells stayed;
  - a mutation outside the view's rows or families, and `DeleteFromRow` of any row, whether it held hidden cells or only cells the view exposes, answered `PERMISSION_DENIED` "the mutation contains cells outside the Authorized View"; a read filter or a condition naming the excluded family answered `PERMISSION_DENIED` "Family name secret is not present in this Authorized View";
  - the same principal's reads, samples and writes of the table answered `PERMISSION_DENIED` for the missing `bigtable.tables.*` permission, and a read of a view id that does not exist answered `PERMISSION_DENIED` for `bigtable.authorizedViews.readRows`, not `NOT_FOUND`;
  - a fresh grant on the view took effect after about 35 seconds (`UNAUTHENTICATED`, then `PERMISSION_DENIED`, while it propagated);
  - in a second measurement the same day: `roles/bigtable.reader` on the view was enough for the sample and the scan; a `DeleteFromColumn` of an exposed cell was applied; a view exposing only the qualifiers prefixed `q` took `q3` and refused `z` with the out-of-view message; a sample or a write naming a view that does not exist answered `PERMISSION_DENIED` for `bigtable.authorizedViews.sampleRowKeys` or `mutateRows`; and a `CheckAndMutateRow` with no condition on a row holding only hidden cells did not match and applied its false branch, so insert-if-absent's absence is absence from the view.
  Every refusal is `PERMISSION_DENIED`, which the sinks never route to a failure handler ([ADR-0042](0042-invalid-argument-alone-is-routed-and-both-halves-read-the-chain.md)), so a write that reaches outside the view fails the job.
- IAM, from `gcloud iam roles describe` on 2026-12-12: `roles/bigtable.reader` carries `bigtable.authorizedViews.readRows` and `sampleRowKeys`; `roles/bigtable.user` adds `mutateRows`; `roles/bigtable.admin` adds `setIamPolicy`, which the gated suite uses to grant its view-only principal ([#2473](https://github.com/flink-gcp/flink-connector-gcp/issues/2473)).

## Alternatives declined

- **A view component on `TableDestination`.**
  It would let a resolver send one record to view A and the next to view B, which no request named, at the cost of an incompatible `@Public` change, a new identity for one physical table in every destination-keyed map and metric, new serializer versions, and a refusal in every consumer that cannot use a view (Change Streams, the admin calls, the catalog, the staged sink), some of them only at run time for a per-record resolver.
  Different view names per resolved table can still be added later as a mapping without touching `TableDestination`.
- **One key per direction, like `scan.app-profile-id` and `sink.app-profile-id`.**
  The app profile is split because a Data Boost profile can read and cannot write, so one table legitimately reads and writes under different profiles.
  A view serves reads and writes alike, and the principal a job runs as is the same for both directions, so a second key would only let a table declare two views that its one principal must both hold; a job that reads one view and writes another declares two tables.
- **Sampling the table and reading the view.**
  A principal granted only the view cannot sample the table, so the job would fail to plan exactly where views are meant to help.
- **Validating a view's definition before writing.**
  `GetAuthorizedView` needs `bigtable.authorizedViews.get`, the service already refuses a request outside the view, and a definition read at startup can change while the job runs.
- **The staged `EXACTLY_ONCE` sink writing through a view** ([#2474](https://github.com/flink-gcp/flink-connector-gcp/issues/2474)).
  The staged guarantee rests on two checks a grant on the view cannot reach ([ADR-0163](0163-bigtable-checkpointed-writes-stage-immutable-mutations-and-retain-row-markers.md)): `GetAppProfile` shows that the profile routes every conditional write to one cluster with transactional writes, and `GetTable` shows that the marker family is raw and carries no GC rule, which the markers' retention requires.
  `GetAuthorizedView` returns neither a family's GC rule nor a profile's routing policy, so it cannot stand in for either check.
  The sink could keep both checks by requiring a metadata grant beside the view, `bigtable.appProfiles.get` on the instance and `bigtable.tables.get` on the table (both in `roles/bigtable.viewer`, which carries no data permission), but it would then no longer run on a grant on the view alone, as every write this record allows does.
  The view's own definition needs no check to keep the guarantee: a marker the view does not admit is written in the same row-atomic request as the record's mutations, so it should fail that whole request with `PERMISSION_DENIED`, as the separate condition and qualifier refusals measured above suggest; that composition is inferred, not measured as one request.
  What the build would add is narrow.
  The Table API would gain only `upsert` and `keep-latest`, because `aggregate` is refused with a view for its own reason, and a replay under them can add a writer-clock version or replace a newer value but cannot add a sum twice.
  On the DataStream API a serializer emitting `AddToCell` would gain the protection [ADR-0166](0166-bigtable-implementation-precedes-final-stage2-acceptance.md) names as the mode's use, a SUM contribution not applied twice, though whether the service accepts an aggregate mutation through a view is unmeasured.
  No user has asked for either, and the staged mode has no supported workload ([ADR-0166](0166-bigtable-implementation-precedes-final-stage2-acceptance.md)).
  The question reopens when a user needs a non-idempotent write through a view and can grant the metadata reads, or when the service exposes a profile's routing and a family's GC rule to a grant on the view.
  The staged mode leaving experimental status would not reopen it alone, because the conflict is between the checks and the view's permissions, not about performance.
- **A resolved table-target type shared by reads and writes** ([#2563](https://github.com/flink-gcp/flink-connector-gcp/issues/2563)).
  An internal value holding a `TableDestination` and the optional view id, built once per destination on the write paths and composed by `BigtableReadTarget`, would replace the write-side calls that hand the pair to `BigtableTargets`, failure reporting among them, which receives the table and the view as separate arguments.
  It would tidy the code but guard nothing.
  The conversion already lives in one helper, which the read target delegates to, and a materialized view already has no way onto a write path through configuration ([ADR-0223](0223-bigtable-sources-read-a-continuous-materialized-view-in-place-of-a-table.md)).
  The type would also leave `TableDestination.getTable()` callable, because writer state, metric labels and `PER_KEY` ordering key on the table, so a request built from the table alone would still compile.
  One target type for reads and writes that refused a materialized view on writes at run time was declined as well, because it would make an invalid write configuration representable.
- **A structural test of where SDK targets are built** ([#2563](https://github.com/flink-gcp/flink-connector-gcp/issues/2563)).
  A test that only `BigtableTargets` calls `TableId.of` and `AuthorizedViewId.of` would miss the likelier bypass.
  Every request a view can reach can also be built through a deprecated overload that takes the table id as a `String` (see Evidence), and the client builds the `TableId` itself.
  Forbidding those overloads as well would take resolved method signatures, from bytecode inspection such as ArchUnit or from compiler-assisted source analysis, neither of which the repository runs, and a list of SDK signatures to keep current; a plain text scan cannot tell `create(String, ...)` from `create(TargetId, ...)`.
  Even then the test would pass `BigtableTargets.of(table, null)` on a path that should carry the view, and a hand-built proto that sets `table_name`.
  A test that asserts the name a request carries catches each of these, because it observes the request rather than the code that built it; most such tests run against the recording service.
  The single-row sink writer is held in two halves: a writer test asserts the target each request is started on, and recording-service tests assert the name each single-row request kind sends.
  The profile checks, which run only at a production endpoint ([ADR-0213](0213-connectors-reach-a-configured-production-endpoint-over-tls.md)), have no such test, and a structural test would not guard them either, because dropping the view there takes no forbidden call.
- **Reporting the view as its own lineage dataset.**
  It would separate a view scan from the table's writers, though both touch the same cells.

## Consequences

- A view-only principal can run scans, lookups and at-least-once writes of every kind except the aggregate one.
- A whole-row delete through a view always fails the job, so a Table API sink whose input carries `DELETE` changes cannot write through a view.
- Absence is judged through the view: `insert-if-absent` writes a row that holds only cells the view hides.
  It changes no hidden cell, and a view-only principal cannot see the row either, so the documentation states it rather than the connector refusing it.
  The refusal is the service's and loud, so the connector adds no planning check of its own for it.
- A sink writing through a view needs the view on every table its resolver names; the service refuses a write to a table without it.
- Materialized views, which `ReadRowsRequest` can also name, are not covered here: they are instance-scoped, read-only and defined by a query, so they do not fit a setting that names a view of the configured table. [ADR-0223](0223-bigtable-sources-read-a-continuous-materialized-view-in-place-of-a-table.md) lets the bounded sources read one in place of the table.
- [ADR-0073](0073-bigtable-auto-creation-parks-not-found-and-repairs-through-an-ensure.md), [ADR-0080](0080-the-bigtable-scan-source-splits-by-sampled-row-key-range.md), [ADR-0092](0092-the-bigtable-table-source-serves-projection-as-a-family-filter.md), [ADR-0095](0095-the-bigtable-lookup-source-is-row-key-only-and-flink-owns-its-caches.md), [ADR-0160](0160-lineage-reports-configured-resources-through-a-shared-listener-contract.md), [ADR-0163](0163-bigtable-checkpointed-writes-stage-immutable-mutations-and-retain-row-markers.md) and [ADR-0178](0178-the-bigtable-catalog-maps-an-instances-tables-and-column-families-to-flink-tables.md) carry the parts of this decision that refine them.
