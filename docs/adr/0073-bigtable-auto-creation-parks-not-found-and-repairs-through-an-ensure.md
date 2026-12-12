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

# ADR-0073: Bigtable auto-creation parks `NOT_FOUND` and repairs through an idempotent add-only ensure

- Status: Accepted
- Date: 2026-08-09 (emulator behaviour measured 2026-08-08; reconciliation bound refined by [#414]; unrepairable-family detection refined by [#432] on 2026-08-11, and its description match corrected against the service by [#948] on 2026-08-17; admin requests built as protobufs since [#1622] on 2026-10-04); authorized views added by ADR-0217 (2026-12-12)
- Issues: [#233], [#414], [#432], [#948], [#1622]
- Modules: bigtable (`sink`, `sink.tables`, `sink.mutaterows.writer`)
- Current behavior: `docs/content/docs/connectors/datastream/bigtable.md` § Table auto-creation

## Context / Evidence

The sink created neither its table nor the table's column families; `NOT_FOUND` was classified
fatal (ADR-0042's table), and [#233] recorded why a Pub/Sub-style disposition alone would be the
wrong feature: a Bigtable table's schema *is* its column families and their garbage-collection
policies, so a table created bare rejects every mutation, and the GC policy is exactly what
decides whether an at-least-once sink's replayed duplicates accumulate forever.

Measured before the design was committed (2026-08-08, `google-cloud-cli:441.0.0-emulators`,
`google-cloud-bigtable` 2.80.0), and re-measured unchanged against
`google-cloud-cli:583.0.0-emulators` on 2026-09-03 when that pin moved ([#1196] rotated the old tag
out of the registry):

- **A missing table answers `NOT_FOUND`** ("table … not found"), fanned request-level over every
  entry — on the emulator, which is what lets the emulator suite drive the repair end to end,
  unlike the missing-*family* case the emulator answers `INTERNAL` (ADR-0044's deviation table).
  The service answers the same `NOT_FOUND` with different wording — "No tables found for
  instance …", measured 2026-08-09 against an instance holding no tables, pinned by
  `BigtableAutoCreationRealGcpITCase`, whose run also exercised the repair against real metadata
  propagation and the add-only reconcile; the sink classifies by status alone, so the wording
  difference costs nothing. The missing-family `NOT_FOUND` was already pinned against the
  service ("Requested column family not found") — as a *phrase*, which is the correction [#948]
  made on 2026-08-17: the service ends a longer description with it, "Error while mutating the row
  'row-1' (projects/…/tables/unrepairable-family) : Requested column family not found.", so the
  detector below matches by containment. Nothing but the service produces that shape — the emulator
  never answers `NOT_FOUND` here at all — which is why the detector spent the six days between the
  two dates comparing the phrase against whole descriptions that never equalled it.
- **That missing-family description carries no family id.** In `google-cloud-bigtable` 2.80.0,
  `MutateRowsAttemptCallable.createEntryError` builds the per-entry `ApiException` from the
  response status's code and message and does not carry its details forward. The cheaper #432
  detector therefore cannot name a family from the status alone; it needs the family-bearing
  mutations in the entry and the metadata snapshot the ensure already reads.
- **The emulator's admin surface behaves like the service's for what the repair needs**: a
  repeated `CreateTable` answers `ALREADY_EXISTS`; `ModifyColumnFamilies` with a `create` mod for
  an existing family answers `ALREADY_EXISTS` for the whole atomic request; created GC rules read
  back intact (`VersionRule`, `DurationRule`, nested `UnionRule`, and no-rule as `DefaultRule`).
- **The SDK retries neither `CreateTable` nor `ModifyColumnFamilies`** — both ship an empty
  retryable-code set (`BigtableTableAdminStubSettings`, read in 2.80.0) — the same no-layer-behind
  situation ADR-0071 found in BigQuery, minus the measured rate-limit shape, which for Bigtable is
  unmeasured.

## Decision

**The repair is the Pub/Sub sink's reactive shape, single-destination** (multi-destination since
ADR-0074, [#232]: `tableMissing` became a set, one repair ensures every table parked at the time,
and its budget is shared across them)**.** A mutation failing
`NOT_FOUND` under `CREATE_IF_NEEDED` is parked into a second queue (`pendingRepair`), and
`runRepair()` — from the next `write()` and inside `flush()` — drains the writer, ensures the
table and its declared families exist, re-applies the parked batch exempt from the capacity check
(a park cannot exceed `maxInFlightEntries`), and retries on the jittered recovery schedule until
the batch lands or the budget is spent. No `repairNeeded` flag: with no ordering keys, nothing can
owe a repair with an empty queue, so the queue's non-emptiness is the trigger. (That conclusion
rested on two premises when it was written; ADR-0074 removed the fixed table, and the *no ordering
keys* half carries it alone.)

**Creation needs a schema object, not a flag.** `createDisposition(CREATE_IF_NEEDED)` requires
`tableCreateOptions(...)` naming at least one column family, and the reverse combination —
options beside `CREATE_NEVER` — is rejected too, both at `build()`. The default stays
`CREATE_NEVER`: a table nobody declared is the liability [#233] names. The GC rules ride in the
sink's own `Serializable` model (`GcRule`: `maxVersions`, `maxAge`, `union`, `intersection`),
because the config ships in the job graph and the client's `GCRules` wrappers do not serialize.
The `maxAge` conversion is seconds-and-nanos to seconds-and-nanos (threeten then, a protobuf
`Duration` since [#1622]), never `toNanos()`,
so ADR-0068's setter ceiling is deliberately not applied. Since [#1622] the ensure builds the
`CreateTable` and `ModifyColumnFamilies` protobufs itself, field for field what the client's
request models sent: a raw family declared without a rule is an empty family on creation and
carries an empty rule on modification.

**The ensure is idempotent and add-only.** `TableAdmin.ensureTable` (SPI in `sink.tables`, the
BigQuery precedent; implementation short-lived-client-per-call, the `PubSubTopicAdmin` precedent)
tries `CreateTable` first — one RPC on the common path — and on `ALREADY_EXISTS` reconciles:
reads the live families, adds only the declared absentees in **one atomic**
`ModifyColumnFamiliesRequest` (a blind add of one existing family would fail the genuinely missing
ones with it), and on a lost family race re-reads and retries the remainder. An
existing family's rule is never compared or updated —
creation-only, per family, the `TopicCreateOptions` semantics carried down one level.

**A family that creation cannot repair fails after one post-ensure verdict, not after the recovery
budget.** `EnsureResult` returns the families known to exist when the ensure completes: the
declared set for a newly created table, or the live set plus this call's additions for an existing
one. When a re-applied entry receives a `NOT_FOUND` whose description **carries** the service's
specific "Requested column family not found" phrase, the writer compares its family-bearing
mutations with that snapshot. Any absent
referenced family is undeclared by construction — every declared family was ensured and is in the
snapshot — so the job fails immediately with the destination and family ids. A declared family
whose metadata is still propagating, an undeclared family that already exists, a missing table,
and any `NOT_FOUND` whose description does not carry that phrase retain the bounded retry. What
keeps the phrase from being read out of an unrelated failure is the status of the node carrying it
— checked on the raw gRPC cause and on the `ApiException` above it — not how much of that node's
description it accounts for; matching it against the whole description was [#948]. This avoids a
new metadata RPC and avoids guessing a family from a generic status message; per-table budgets stay
declined because they do nothing for the single-table delay and are unnecessary for the detectable
configuration error ([#432]).

**The reconciliation is bounded by what its own termination argument asserts** ([#414], refining
this ADR's original "unbounded under perpetual external churn, accepted rather than capped"). A
losing round means at least one family that round read as missing is now present, so the missing
set shrinks strictly and is a subset of the declared families: at most that many rounds can lose,
and one more either adds the remainder or finds nothing to add. `declared + 1` is therefore the
exact bound rather than a chosen cap, and spending it is not a slow ensure but a contradiction —
a declared family being deleted between the read and the modify, or a read not seeing what the
modify reports. Three reasons the argument moved from a comment to a `for` budget with a tripwire,
the shape ADR-0045's isolation pass already uses: the loop was the one pass in this design that
was not self-bounding, which is what the `flush()` paragraph below assumes of every pass; a loop
with no end holds the task thread and would be reported only as checkpoints that stop completing
and a task that will not cancel, never as the reconciliation behind them, whereas the tripwire's
`IllegalStateException` becomes the `IOException` the recovery schedule already spends an attempt
on, backoff and all — where the loop itself re-issued admin RPCs with no backoff between rounds;
and the bound is what made the round behaviour testable at all — the seam below has to stop
somewhere for a scripted contradiction to be an assertion rather than a hang.

**The ensure's three admin operations are taken as functional values** — `BigtableTableAdmin`
tries them through a `@VisibleForTesting ensureWith(...)`, and only `ensureTable` binds them to a
real client — because that is the only seam a test can drive ([#414]): the client is final, this
repository uses no mocking framework, and it is built inside the call and closed with it, so it
cannot be injected; and nothing short of interposing on the RPC stream times a *concurrent* family
addition to land between one call's read and its modify — a live emulator alone cannot, whatever
it is asked to do. ADR-0047's shape, one level down from an adapter object
because the client here is per-call. The read seam yields the live family ids rather than the
client's `Table`, whose only construction is an `@InternalApi fromProto` a test would have to
reach for; what that leaves outside the seam is one projection the emulator ITCase pins in both
directions, and the same ITCase covers the method references — this is not [#321]'s untested
wiring, since it drives `ensureTable` itself down the creation, addition and no-op paths.

**`NOT_FOUND` outranks everything in the classifier**, including the transient-anywhere check that
ADR-0042 puts first for routing: `PubSubErrorClassifier`'s precedence, adopted because acting on
`NOT_FOUND` is safe where a drop is not — the repair re-applies and never discards, and under
`CREATE_NEVER` the outcome is a job failure with the disposition named either way. Unlike Pub/Sub
(ADR-0006), **the disposition gates the parking itself**: there is no cascade or ordering-key
reason to park under `CREATE_NEVER` here. `tableMissing` still carries the repair's reason,
consumed per attempt (per table since ADR-0074) — ADR-0006(b)'s shape — so a later incident cannot inherit an earlier
repair's answer; once the ensure has succeeded it is not repeated within the repair, and an ensure
that *fails* spends an attempt from the recovery schedule rather than the job, because the admin
client retries neither of its RPCs and this loop is the only retry layer a transient admin
failure has.

**The two queues never drain each other, and repair runs before isolation.** A solo re-submission
of the isolation pass (ADR-0045) that meets `NOT_FOUND` migrates to the repair queue — never back
to `pendingIsolation`, so the pass's tripwire invariant survives verbatim — and a repair's
re-application that draws a request-level `INVALID_ARGUMENT` parks for isolation, which the pass
right after it confirms. `flush()` became a loop over both passes; it terminates because each is
self-bounding (recovery schedule; park size with every entry applied, routed or migrated), so
non-termination requires an unbounded stream of external incidents — the property
`PubSubWriter.flush()` already has. The declined alternative — an isolation pass that early-exits
wholesale on the first `NOT_FOUND` — was rejected for muddying the tripwire's invariant to save
at most park-size solo RPCs in the rare table-vanished-mid-pass case.

**The budget is the three Pub/Sub-named `recovery*` knobs on `BigtableWriterOptions`** (500 ms →
10 s, 10 attempts, `RetrySchedule.DEFAULT_JITTER_RATIO`), settled with the user over fixed
constants. This *refines* ADR-0041's "no retry knobs" rather than reversing it: that rule is about
RPC retries the client owns, and these knobs budget a sink-owned repair — the same
`recovery*`-versus-`retry*` naming line the BigQuery options draw (ADR-0028).

**Metrics**: `tablesCreated` counts created tables (their declared families ride along);
`columnFamiliesAdded` counts only families added to a pre-existing table — first contact and
schema drift are different signals to an operator. Both register whatever the disposition.
`parkedEntries` sums both queues (its meaning — held by the writer, in neither the in-flight
counters nor the handler — is true of both). A parked `NOT_FOUND` **is** counted under
`errorClass.NOT_FOUND.errors` per entry, unlike a parked row-level report (ADR-0043's exclusion):
a missing table leaves no identity to confirm, and Pub/Sub counts its parked `NOT_FOUND`s the
same way.

**Authorized views ([ADR-0217](0217-bigtable-reads-and-writes-address-an-authorized-view-configured-beside-the-table.md)).** A sink writing through an authorized view refuses `CREATE_IF_NEEDED`, and the writer re-checks it for a configuration that skipped the builder: no repair can create a view, so a view's `NOT_FOUND` never enters the park-and-ensure path.

## Consequences

- ADR-0041's "no auto-creation" bullet and ADR-0042's `NOT_FOUND`-is-fatal example are refined by
  this ADR; both carry a pointer rather than being rewritten.
- A failing ensure is retried on the recovery schedule, not per RPC: the budget covers a
  transient admin failure (the SDK gives these RPCs no retry layer of their own), and with the
  budget spent the ensure's own failure surfaces. A per-RPC `RetryingTableAdmin` tier — which
  would need its retriability verdict measured, the way ADR-0071's was for BigQuery's admin-plane
  rate limit — is deliberately deferred until such a shape is observed
  (widen-only-what-was-observed, ADR-0030's rule).
- A mutation naming an absent family `tableCreateOptions` does not declare is unrepairable by
  construction; after the ensure and one re-application, the failure names that table and family
  without spending the remaining shared budget. Ambiguous `NOT_FOUND` incidents still exhaust the
  budget with the generic hint.
- The repair extends checkpoint duration by up to the recovery budget (~1 minute at defaults),
  stated on the documentation page beside Pub/Sub's identical caveat.
- `FakeMutationBatcher` gained `tableMissing` (request-level `NOT_FOUND` fan-out, the measured
  shape) and a send-count trigger for the mid-flush table-vanished case; `FakeTableAdmin`'s
  `onEnsure` hook clears the fake's missing state so repair convergence emerges from the ensure
  rather than being scripted turn by turn. Its missing-*family* failure carries the service's whole
  description, not the phrase alone ([#948]): a fake that speaks a shape the service never sends
  leaves the only tier that can exercise this path — the gated suite — to find the defect.

[#232]: https://github.com/flink-gcp/flink-connector-gcp/issues/232
[#233]: https://github.com/flink-gcp/flink-connector-gcp/issues/233
[#321]: https://github.com/flink-gcp/flink-connector-gcp/issues/321
[#414]: https://github.com/flink-gcp/flink-connector-gcp/issues/414
[#432]: https://github.com/flink-gcp/flink-connector-gcp/issues/432
[#948]: https://github.com/flink-gcp/flink-connector-gcp/issues/948
[#1196]: https://github.com/flink-gcp/flink-connector-gcp/issues/1196
[#1622]: https://github.com/flink-gcp/flink-connector-gcp/issues/1622

## Refinement: typed family validation (2026-09-06, #1176)

[ADR-0156](0156-aggregate-table-writes-add-integer-contributions.md) adds raw and INT64 aggregate type declarations to the creation schema.
When options declare any aggregate type, the bounded reconciliation checks every declared existing type on each read, including raw declarations and after a lost creation race, and fails a mismatch without retry or row-level routing.
GC remains creation-only.
DataStream aggregate declarations inspect existing types before sending to a newly opened destination, allowing absent tables and families to reach this reactive repair.
Raw-only options retain their lazy admin path and reconcile existing families by name only.
SQL aggregate mode knows its fixed destination and validates it at writer startup; CREATE_IF_NEEDED ensures it there, while CREATE_NEVER only reads it.
Both validation paths require tables.get permission.
This refines the previous assumption that no admin call occurs until NOT_FOUND; the mutation repair and its bounded schedule remain unchanged.

## Refinement: a missing application profile is not a missing table (2026-11-20, #2215)

The service answers a request naming an application profile the instance lacks with the same `NOT_FOUND` a missing table answers.
Gated runs measured the description as "Profile no-such-profile not found." on `MutateRows` (`BigtableTableSinkRealGcpITCase`) and on `CheckAndMutateRow` (`BigtableConditionalRealGcpITCase`), with google-cloud-bigtable 2.88.0.
Classified by status alone, that failure was reported under `CREATE_NEVER` as a missing table, and under `CREATE_IF_NEEDED` it was parked: the repair ensured a table that already existed and re-applied into the same `NOT_FOUND` until the recovery budget ran out.

The classifier now gives a `NOT_FOUND` carrying that wording a class of its own, checked ahead of the missing-table class.
It is never parked and never routed, and the job fails under either disposition with a message naming the profile; the single-row request family words its failure from the same class.
Any other `NOT_FOUND` keeps the missing-table handling.

The declined alternative matched the missing-table wording and treated every other `NOT_FOUND` as fatal.
The service's missing-table wording is measured only on an instance holding no tables ("No tables found for instance …", recorded above) and the emulator words it differently, so that matcher would rest on cases nobody measured, and a wording it missed would stop the repair.
A profile wording the chosen matcher misses costs less: the job still fails, later and with the old message, which is what it did before this refinement.
Like the missing-family phrase ([#948]), the wording was measured against the service before it was matched.
Unlike that phrase, it must end the description and start it or follow a colon and a space (as after the `NOT_FOUND:` status prefix), because the missing-family description quotes the row key and a key carrying the wording would otherwise turn a repairable family into a phantom profile.
