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

# ADR-0149: The Table sink stamps its own writer-clock cell timestamp

- Status: Accepted
- Date: 2026-09-03 (the clock reading and its origin refined 2026-12-12 by [#1999])
- Issues: [#1199], [#1205], [#1999]
- Modules: bigtable (`table.sink`)
- Current behavior: `docs/content/docs/connectors/table/bigtable.md` § Cell timestamps

## Decision

When a row selects no writable `timestamp` metadata — or supplies a null one — the Table sink's
serializer stamps the cell itself with its own clock reading, per cell, instead of
calling the client library's timestamp-less `setCell` overload and inheriting whatever clock it
uses.

Until the [2026-12-12 refinement](#refinement-microsecond-granularity-tables-2026-12-12-1999) the
reading was `System.currentTimeMillis() * 1000`, sent `USER_SPECIFIED`: the value this connector
wrote before, so nothing a user read back changed, only where it came from. Since then it is the
current microsecond, sent `CLIENT_AUTO_GENERATED`, which the service stores at the table's
granularity. The rest of this record is the original decision; the refinement says what changed.

This applies where **the connector builds the mutation**. A DataStream serializer builds its own
`RowMutationEntry` and owns its timestamps: `BigtableWriter` sees a finished entry, and rewriting
cells there would mean parsing and mutating a proto the user handed over. So a DataStream user who
calls the timestamp-less `setCell` still gets the client library's clock, and will get microseconds
from it once the BOM reaches 2.82.0. That is the line, not an oversight.

## Context

`google-cloud-bigtable` 2.82.0, reached through `libraries-bom` 26.87.0, changed the writer-clock
overload:

```java
// 2.81.0
long timestamp = System.currentTimeMillis() * 1_000;          // always a multiple of 1000

// 2.82.0
Instant now = Instant.now();
long timestamp = now.getEpochSecond() * 1_000_000L + now.getNano() / 1_000;
return setCell(familyName, qualifier, timestamp, value, TimestampOrigin.CLIENT_AUTO_GENERATED);
```

`Mutation.timestamp_origin` is a wire field `data.proto` defines precisely: the server **truncates**
a `CLIENT_AUTO_GENERATED` timestamp to the table's granularity, and **rejects** a `USER_SPECIFIED`
one whose precision does not match.

**Measured 2026-09-03 against a real instance**, writing through the Table sink's writer-clock path
on a `MILLIS`-granularity table: the write is accepted and the cell is stored at
`1788435696071000` — truncated. So the client change is benign against the service, and doing
nothing would have been correct for production.

**Measured the same day against the pinned emulator** (`google-cloud-cli:583.0.0-emulators`): the
same write is rejected with `invalid timestamp 1788436014893729`. That image's `bttest` did not
implement the origin field at all, so it treated a client-generated timestamp as user-specified. That cost 63
errors across four emulator ITCases — including `BigtableTableSinkITCase`, where it is the sink's
own writes failing rather than the harness's seeding.

## Why stamp it here rather than leave it to the client

The emulator is why the question got asked, and it is not the answer. Settling what this connector
*sends* on what an emulator *accepts* would breach the rule this repository holds elsewhere. What
emulator coverage legitimately is, and what the declined alternatives below weigh, is an
engineering cost: which configurations can be tested without a billed run. That is a different
thing from evidence about the service, and the three reasons below stand without it:

- **Bigtable cell granularity is milliseconds** on every table this connector creates: its
  table-create path does not set granularity, so the server default applies. The sub-millisecond
  part the client now generates is then precision the wire carries and the table discards. A
  pre-existing `MICROS` table is the exception, and it is the cost this decision pays — recorded
  under Consequences rather than argued away here.
- **The value stops moving under a dependency upgrade.** It moved once, silently, in a patch-level
  BOM bump, and was caught only because a unit test happened to assert on it. A timestamp this
  connector writes is part of what a user reads back; inheriting it from a transitive clock means a
  future client release can change it again.
- **It is the value this connector already wrote.** Before 2.82.0 the client produced exactly
  `currentTimeMillis() * 1000`. Stamping it here reproduces 1.0.0's wire behaviour rather than
  changing it — the conservative option, not the novel one.

The clock is read **per cell**, not once per record, because that is what the client library did.
Reading it once would newly collapse a row's cells onto a single timestamp, which is a different
change wearing the same clothes.

## Consequences

- Against the pinned client the mutation carries no `timestamp_origin` at all: the field arrives
  with 2.82.0. Once it does, an explicitly stamped timestamp is `USER_SPECIFIED`, which the service
  **rejects** on a granularity mismatch rather than truncating — so the millisecond alignment
  becomes load-bearing at that moment, and is asserted rather than assumed.
- **The stamping is pinned by a clock seam, not by the value.** At 2.81.0 this connector and the
  client produce identical timestamps, so a bracket-and-alignment assertion passes whoever stamped
  the cell; it cannot tell the two apart, which is this change's blind spot. A package-private
  constructor takes a `CellClock` and the tests feed one no wall clock produces. It is a named
  `Serializable` type rather than a lambda, because this schema crosses the job graph and
  `crossesTheJobGraphWithoutItsCodecLambdas` pins that it carries no `SerializedLambda`.
- The same seam is what holds the per-cell reading. Without it the commitment would be
  unenforceable: three cells serialized in the same millisecond are indistinguishable whether the
  clock is read once or three times, so a refactor hoisting the read out of the loop would stay
  green.
- **A `MICROS`-granularity table loses precision it could have stored.** Resolved by the
  2026-12-12 refinement below, which also lets the connector create such a table. `Table.TimestampGranularity`
  admits `MICROS`, and `data.proto`'s `TimestampOrigin` comments say the server truncates a
  client-auto-generated timestamp *to the table's granularity* — so on such a table it would keep
  the microseconds. Read from the proto, not measured: the measurement above was taken on a
  `MILLIS` table, and this connector cannot create a `MICROS` one to test against.
  This connector neither creates one — its table-create path does not set granularity, so the
  server default applies — nor offers a DDL option asking for one, so reaching this needs a user to
  point the sink at a pre-existing `MICROS` table. Recorded rather than guarded: the guard would be
  an admin lookup on the write path, which costs more than the case is worth. A user who wants
  microsecond cell timestamps has the writable `timestamp` metadata column, which is passed through
  untouched.
- **No option, because nothing a user can express is lost.** The writable `timestamp` metadata
  column already is the escape hatch, and a per-row one rather than a job-level switch: a row that
  needs a specific timestamp supplies it and it is passed through untouched. A knob here would only
  choose between two spellings of "now".
- `sink.cell-timestamp.truncate-to-millis` keeps its meaning, and the asymmetry it now sits beside
  is deliberate: its default of `false` **refuses** to truncate an explicit value and lets the
  service reject it, while the writer-clock value is truncated unconditionally. One is a user's
  assertion about when a cell happened, which the connector does not quietly alter; the other is
  the connector's own clock, which it may round to what the table stores.
- **This does not fix the emulator**, and is not the reason it was done. Emulator images up to
  `587.0.0-emulators` refused a client-auto-generated timestamp, so the harness stamped an explicit
  one, tracked in [#1205]; the deviation was reported upstream as
  [googleapis/google-cloud-go#20468] and fixed by [googleapis/google-cloud-go#20469]. Since
  `588.0.0-emulators` the emulator truncates such a timestamp as the service does, the harness
  writes without one, and the deviation suite pins that parity. In google-cloud-bigtable 2.85.0
  `newBuilderForEmulator` also rounds such a timestamp on the client, which shields every client
  built that way from an image that lost the parity.

## Alternatives declined

- **Leave the client to stamp it.** Correct against the service and wrong nowhere in production,
  but it leaves the emulator unable to exercise the sink's default configuration — the loss is the
  most common DDL, the one with no `timestamp` metadata column — and leaves the written value
  hostage to a transitive clock.
- **Hold the BOM bump.** Considered first and rejected on measurement: `bttest` on `main` still
  rejects this case, so there was no *released* fix and no release date — a fix is open upstream as
  [googleapis/google-cloud-go#20469], but waiting on it would have held the bump indefinitely.
- **Work around it only in the tests**, setting an explicit timestamp in every emulator test that
  writes through the sink. Keeps the client's behaviour but permanently stops the emulator from
  covering the default path, and buys nothing production wants.

## Refinement: microsecond-granularity tables (2026-12-12, #1999)

Microsecond cell-timestamp granularity became generally available on Enterprise Plus instances on 2026-10-28, and `Table.TimestampGranularity.MICROS` is in the pinned admin API.
That removed the premise the original consequence rested on, that this connector cannot create such a table, and raised the question the consequence had only recorded: what the writer clock should send to one.

**Creation.**
`TableCreateOptions.Builder.timestampGranularity(...)` and `sink.table-create.timestamp-granularity` (`millis` or `micros`) set the granularity of a table the sink creates.
Left unset, the creation request carries no granularity and is byte-identical to the one sent before.
The value is sent only on creation, and an existing table's granularity is neither compared nor changed, as an existing family's garbage-collection rule is not.

**The writer clock.**
The reading is now the current instant in microseconds, and every writer-clock `SetCell` is sent with `timestamp_origin = CLIENT_AUTO_GENERATED`.
The service truncates such a timestamp to the table's granularity instead of rejecting it (`data.proto`; measured on a `MILLIS` table on 2026-09-03, above).
A `MILLIS` table therefore stores exactly the value it stored before, and a `MICROS` table, whether the connector created it or not, keeps the whole reading.
The three reasons above survive: the connector still reads its own clock, so the value does not move under a client upgrade; a `MILLIS` table stores what it always stored; and the clock is still read per cell, through the same transient `CellClock` seam.

The origin needs a mutation the client model's public API does not build.
Its timestamped `setCell` overloads all send `USER_SPECIFIED`, and the overload taking an origin is private.
The serializer therefore builds the entry with the model exactly as for an explicit timestamp, then rebuilds it through the `@BetaApi` `Mutation.fromProtoUnsafe` and `RowMutationEntry.createFromMutationUnsafe` with each `SetCell` re-marked.
That is sound because a row's timestamp is either its metadata value for every cell or the clock for every cell, and it leaves keep-latest's column deletes and a replaced map family's delete byte-identical.
Building the protobufs directly would avoid the first pass, but `fromProtoUnsafe` adds mutations without `addMutation`'s count and byte checks, and ADR-0041 records that the byte limit has no backstop; the model pass is what keeps both.
The rebuild reads the entry through `RowMutationEntry.toProto()`, which is `@InternalApi`, so it joins the call sites ADR-0041 lists for that method.
Its cost was measured on 2026-12-12 in one JVM: serializing a four-cell row and sizing its entry took about 138 ns with an explicit timestamp and about 223 ns through the writer clock, after warm-up.
The difference is small next to a MutateRows round trip; the measurement is a single-machine loop, not a benchmark of the sink.
The conditional path already built protobufs; `ConditionalMutation.setCellAtClientTime(...)` marks a clock-stamped cell there, used by `insert-if-absent`, a DDL-defined conditional `set-cell` without a timestamp binding, and the Flink 2 check-and-mutate function.

**Where it does not apply.**
An explicit timestamp, from metadata or a binding, keeps its origin: a user's assertion about when a cell happened is stored exactly or rejected, never truncated, which is `sink.cell-timestamp.truncate-to-millis`'s premise.
An aggregate contribution without a timestamp keeps the clock's millisecond and its origin: its timestamp addresses the cell the contribution merges into and is sent unchanged, a millisecond is valid at either granularity, and nothing establishes how the service treats a client-generated `AddToCell`.

**Alternatives declined.**

- **Keep the millisecond clock on every table.**
  Simplest, and correct on every table, but it defeats the feature on the most common DDL.
  Microsecond granularity exists so that two writes to one cell in one millisecond stay two versions, and the writer clock is where those writes come from.
  The `timestamp` metadata column reaches them from SQL only through a user-defined function or source data: Flink's built-in `CURRENT_TIMESTAMP`, `NOW()`, `CURRENT_ROW_TIMESTAMP()` and `PROCTIME()` are `TIMESTAMP_LTZ(3)`.
- **A microsecond `USER_SPECIFIED` clock when the creation option asks for `micros`.**
  The option describes the table the sink would create, not the table it writes to.
  A table created before the option was set, or by someone else, keeps its own granularity, and on a `MILLIS` one every write with a sub-millisecond reading is rejected per record.
  A pre-existing `MICROS` table under `create-never` could not ask for it at all, because the creation keys are rejected there.
- **A separate writer-clock precision option.**
  It fails per record whenever it disagrees with the table, as the previous alternative does, and with the client-generated origin the service already picks the right precision for every table without being told.

**Verification.**
Unit tests pin the reading, its origin, the unchanged deletes, the aggregate millisecond and the restored production clock.
The pinned `594.0.1-emulators` image honours both the granularity and the origin, and `BigtableEmulatorDeviationITCase` pins that it keeps a client-generated timestamp whole on a `MICROS` table.
Through the production client the writer clock's microseconds cannot be observed on the emulator: `newBuilderForEmulator` installs an interceptor that rounds every client-generated `SetCell` to the millisecond whatever the table's granularity.

The service-side claims were measured on 2026-12-12 with google-cloud-bigtable 2.90.0.
On an Enterprise instance, creating a `MICROS` table through the sink was refused with `FAILED_PRECONDITION` and "Microsecond granularity is only allowed on Enterprise Plus instances", and the job failed with that cause after the repair's recovery attempts (`BigtableTableSinkRealGcpITCase`).
On the same edition's `MILLIS` tables, a `CheckAndMutateRow` carrying a client-generated `SetCell` at `1788435696071123` was accepted and the cell stored at `1788435696071000` (`BigtableConditionalRealGcpITCase`), and the Table sink's writer-clock writes through MutateRows were accepted (`BigtableTableSinkRealGcpITCase`), as ADR-0149's own 2026-09-03 measurement of the client's client-generated timestamps predicted.
On an Enterprise Plus instance (`BigtableMicrosGranularityRealGcpITCase`), `sink.table-create.timestamp-granularity = 'micros'` created a `MICROS` table; an explicit `TIMESTAMP_LTZ(6)` value ending in `456` was stored exactly; writer-clock cells written through both the upsert sink and `insert-if-absent` kept sub-millisecond parts; and an aggregate contribution at the clock's millisecond was accepted.

[#1999]: https://github.com/flink-gcp/flink-connector-gcp/issues/1999
[#1199]: https://github.com/flink-gcp/flink-connector-gcp/issues/1199
[#1205]: https://github.com/flink-gcp/flink-connector-gcp/issues/1205
[googleapis/google-cloud-go#20468]: https://github.com/googleapis/google-cloud-go/issues/20468
[googleapis/google-cloud-go#20469]: https://github.com/googleapis/google-cloud-go/pull/20469
