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

# ADR-0080: The Bigtable scan source splits by sampled row-key range, and a checkpoint truncates the range

- Status: Accepted
- Date: 2026-08-09, revised by [#587] (2026-08-13), [#947] (2026-08-17), [#1012] (2026-08-22) and [#1139] (2026-08-29); authorized views added by ADR-0217 (2026-12-12)
- Issues: [#216], [#34], [#248], [#481], [#587], [#910], [#947], [#1012], [#1139]
- Modules: bigtable (module root, `source`, `source.readrows`, `table`, `sink`)
- Current behavior: `docs/content/docs/connectors/datastream/bigtable.md` § Source

## Context / Evidence

The connector could write and not read. [#34] settled the shape on 2026-08-02 and split it into
[#216] (this DataStream scan source) and #217 (Table API); the design references were Apache Beam's
`BigtableIO.read()` for split planning and flink-connector-hbase for the API surface, with no code
copied from either.

Checked against the pinned versions before the design was committed (`google-cloud-bigtable`
2.80.0, gax 2.82.0, protobuf-java 4.33.6), all on 2026-08-09:

- **`ByteStringRange` is mutable.** `startClosed`/`endOpen` and their siblings assign to the
  receiver and return it, despite javadoc reading "Creates a new Range" — verified by identity. Its
  `clone()` is `protected` on a package-private superclass, so a copy has to be rebuilt from the
  four accessors.
- **The SDK normalises an empty key on any bound to `UNBOUNDED`**, on both sides. So the connector
  never has to special-case the empty key on input — and *does* have to on output, where widening a
  truncated range to the whole table would replay a split forever.
- **`Query.shard(List<KeyOffset>)` is the client's own implementation of this design**: it drops
  empty sample keys, sorts and dedupes them, and cuts with the left piece ending exclusively at the
  boundary and the right piece starting inclusively at it.
- **`Query.shard` refuses a request carrying a row limit** (`IllegalStateException: Can't shard
  query with row limits`) — independent confirmation of [#216]'s deferral of `Query.limit()`.
- **`ByteStringRange.prefix` handles an all-`0xFF` prefix** by returning a range with an unbounded
  end, which a hand-rolled prefix conversion gets wrong.
- **A cancelled `ServerStream` is indistinguishable from an ended one at the iterator.**
  `cancel()` sets a flag after which `getNext()` always answers with the EOF marker, so `hasNext()`
  returns false exactly as at a clean end; and if the consumer was already blocked on the buffer,
  the cancellation instead arrives as a buffered error and `hasNext()` throws. Both paths, read out
  of gax's `QueuingResponseObserver` and `ServerStreamIterator`.
- **`ReadRowsResumptionStrategy` resumes a broken stream transparently** (`canResume()` is true, and
  it tracks the last key), so "retries stay in the client" — ADR-0041's rule for the write path —
  holds on the read path too, and the connector owns no retry loop.
- **A `Query` is serializable and round-trips with its trailing data intact**, in four shapes
  including a field followed by a later-sorting field: `ObjectInputStream`'s block-data framing ends
  the read its `mergeFrom` would otherwise run past. The trap the design anticipated does not exist.
- **The emulator this project pins answers `SampleRowKeys` for an empty table with no samples at
  all**, and for a populated one with the table's final key plus others at roughly one-in-a-hundred
  probability. (The first differs from the emulator's own current upstream source, which describes a
  single end-of-table marker — the pinned image is older.)
- **`roles/bigtable.admin`, which the E2E service account already holds, covers the source's whole
  RPC set** (`bigtable.tables.readRows`, `bigtable.tables.sampleRowKeys`) and the app-profile
  administration its gated test needs. No infrastructure change.
- **Real Bigtable refuses the two reads the gated suite first assumed it would answer empty**
  (measured 2026-08-10, on the suite's first contact with the service — [#481]): a `ReadRows` range
  whose start is exclusive at its own end key is `INVALID_ARGUMENT` ("start_key must be less than
  end_key" — while the closed-closed single-key range `[K, K]` is answered with that row alone, so
  the refusal is about a range empty by construction, not about `start == end`), and a read whose
  filter names a column family the table does not
  have is `NOT_FOUND`, whose description names the table and *ends* with that phrase — "Error while
  reading table 'projects/…/tables/…' : Requested column family not found", the full wording read
  from this class's own gated run on 2026-08-17, correcting the fragment this bullet quoted as the
  whole of it. Reading the mutate path's equivalent fragment as a whole description is what [#948]
  was. The emulator answers both empty with
  no error (measured the same day against the pinned image), so neither refusal could have been
  found anywhere but the gated suite.

## Decision

**A split is one row-key range, and the range is the remaining work.** The enumerator samples the
table once, cuts every configured range at each sampled boundary strictly inside it, and hands the
pieces out one per request. A reader checkpoints its split by truncating that range to start
*exclusively* at the last row it successfully deserialized, including a row that produced no
output, so a restore resumes rather than replays. `ReadRows` has no row offset to resume at — only a
range to ask for — which is what makes the range, and not a count, the unit of progress.

**The cut convention is the client library's**, so a connector split boundary and an SDK one agree:
`endOpen(k)` on the left, `startClosed(k)` on the right, and a boundary equal to a range's start is
not a cut in either bound type while one equal to an inclusive end is. `Query.shard` is used as a
test oracle rather than as the implementation, because a sharded segment may hold several disjoint
ranges when two configured ranges fall in one section, whereas a split holds exactly one — cutting
per range gives a strictly finer plan that never spans a gap the user excluded.

**Overlapping configured ranges are merged, not rejected.** Nested prefixes are easy to write by
accident, and left alone the shared rows land in two splits, which two subtasks read, so a single
*successful* run emits them twice. An **empty** configured range is rejected instead: a range that
reads nothing under a green job is indistinguishable from a job with nothing to read.

**A restore of a recorded plan never samples again.** Tablets split and merge while a job runs, so a
second sampling would produce different boundaries under the same ordinal split ids the readers
already hold, and `addSplitsBack` and the restored readers would disagree about which range each id
names. The checkpointed `planned` flag is what prevents it, and it is deliberately not the same
statement as "the pending queue is non-empty": a plan fully handed out must not be recomputed
either. (Since [#452] the assignment protocol around it — the queue, the parking, the closed-guard
on the sampling call — is `base.source.PullAssignmentSplitEnumerator`, shared with the BigQuery
source and recorded in ADR-0083. What stays here is the sampling and the plan.)

**The split reader keeps its own delivered key, beside the split state's emitted key.** They are
two clocks on two threads, and the rows between them are in the element queue: a reopen after a
wake-up must use the reader's, or every in-flight row is handed over twice inside one successful
run; a checkpoint must use the state's, or those rows are dropped on restore.

**The cancelled flag decides whether a stream ended, never the stream's behaviour** — because,
measured above, a cancelled stream both *can* report a clean end and *can* throw. A fetch that ends
either way while cancelled hands over what it read and reopens next time; the same shapes without
the flag are a finished split and a real failure respectively.

**A truncated range may be empty, and the reader finishes such a split without opening a stream.**
That is the normal state of a split whose inclusively-ended range had its last row successfully
deserialized before the checkpoint, and it is also what keeps an inverted range from ever reaching
the service. That
short-circuit is **load-bearing, not tidy**: the gated suite measured what Bigtable answers such a
range with ([#481]), and the answer is `INVALID_ARGUMENT` — a job that let one through would fail,
not read empty — so the unit test pinning the short-circuit asserts zero stream opens rather than
merely an empty fetch. Note the deliberate asymmetry with the builder, which *rejects* an empty
range: user error and normal end-of-split are different things.

**The deserialization SPI is collector-shaped**, as are the other row-oriented source SPIs.
A successfully deserialized row producing zero, one, or many outputs advances the source's input
progress by exactly one row: this source resumes at a row key, while BigQuery records a
consumed-input-row count and Spanner replays an interrupted partition from its start.
The shared synchronous invocation collector in ADR-0108 enforces that boundary before progress can
advance.
On deserialization or downstream failure, this source leaves the row-key progress unchanged; a
partial output can therefore be emitted again when the row is retried.
A Bigtable row is a whole row — many families, many qualifiers, many cell versions — so fanning one
out per qualifier or per cell is a mapping wide-table jobs want. `recordsSkipped` counts rows that
emitted nothing; ADR-0001 is unaffected, its scope being sink serialization SPIs.

**No `Query` in the configuration or the split, and no options object.** The `Query` rule survives
its own evidence collapsing: a checkpointed split must own a byte format this connector controls
rather than one a client upgrade can move; a `Query` cannot be read back (internal target-id
accessor, no row-set accessor, a lossy bound); and it is mutable with a transient builder. A
reflective test asserts no such field exists, because a serialization round-trip would now pass. An
empty-but-reserved `BigtableReadOptions` was declined for a mechanical reason on top of the usual
one: `check-option-docs` globs `*Options.java` and fails outright on a matched class declaring no
setter.

**The client settings both directions build are one helper at the module root.** The
emulator-versus-credentials branch is exactly the code that reads green on a developer machine and
red in CI — the failure ADR-0064 exists to describe — so the sink's batcher factory was refactored
onto it rather than left as a second copy.

### Refinement, [#947] (2026-08-17): a rendered range escapes every structural byte

`RowRanges.format` renders a range for a log line or a message, and `escape` shows printable ASCII
as itself so a text key stays recognisable. Three printable bytes carry structure in that output —
`\` introduces an escape, `*` is the sentinel for an absent bound, and `,` separates the two bounds
— and only the first was escaped. A key holding one of the other two made two different ranges
render as one string: `[a, b, c)` is both "from `a, b` to `c`" and "from `a` to `b, c`", and a
partition ending at the row key `*` rendered exactly like one running to the end of the table.

**This reverses a position the repository had recorded and tested.**
`PendingMergeAccumulatorTest.partitionKeysDoNotAliasLogRenderings` asserted the comma collision
*deliberately*, as the evidence for its real claim — that a partition key is a range and never a
rendering — and [#910] declined making the renderer injective for the same reason: correctness
should not depend on a display form. That reasoning still stands and is unchanged. What it did not
weigh is that these strings are also **what an operator reads to tell two ranges apart**, in the
`StartPositionResolver` retention-expiry warning and in four other messages, at exactly the moment
the distinction matters. Documenting the ambiguity was the alternative, and it costs about the same
work while delivering a caveat instead of a fix.

Escaping the comma is what leaves `", "` occurring exactly once, so the two halves can always be
told apart; with all three escaped the rendering is injective, asserted as a property over an
alphabet containing each of them rather than over bound shapes alone. Only keys *containing* one of
the three render differently.

The property is a readability guarantee and **not a licence to compare renderings**: nothing decides
identity from one, and [#910] is why.

### Refinement, [#1012] (2026-08-22): one key, and the three forms that are not this one

The escaping above was defined for a *range*. [#1012] extended it to a single key —
`RowRanges.format(ByteString)` — after finding **four** places that rendered a row key with
`toStringUtf8()`, which a row key does not survive: a key is arbitrary bytes, decoding invalid UTF-8
substitutes U+FFFD rather than failing, and so `0xFE` and `0xFF` arrive as one character. The value
is exposed and destroyed in the same breath. (A fifth site, `RowKeySample`, rendered `key=<n> bytes`
instead, which hid the key without identifying it.) Measured, the worst of the four named the row a
user has to go and fix as eight control characters:

```text
Every column family of the row with key '       ' is null, so the mutation would carry no cell.
```

What that work settled is not only *escape it* but **which of four forms a byte string takes, chosen
by who reads the result**. The table is in `RowRanges`' class javadoc, where a writer looking for
"how do I print a key" lands; the arms that were not obvious are decided here.

**A qualifier built from a DDL field name keeps `toStringUtf8()`.** It is valid UTF-8 by
construction and it is the identifier a reader must match against their own DDL. Escaping it was
tried and reverted: a column declared 名前 inside `state ROW<...>` reported
`Cell state:\xe5\x90\x8d...`, which no reader can map back to a column — and printed unlike the
family name beside it in the same sentence, which is the same identifier from the same `RowType`.
The test is *text by construction*, not *which package it is in*.

**A value type a user's own code logs keeps the key out of its own rendering.**
`FailedMutation.toString()` prints the size of the whole failed mutation, which is what `FailedTask`,
`FailedRow` and `FailedMessage` each measure and what Spanner's `FailedMutation` achieves by carrying
no key. Escaping it there was tried and reverted, and why the range argument does not carry over is
the part worth recording: a sample that cuts a configured range is *already* rendered escaped at
`INFO` through the split it becomes (one that cuts nothing reaches only a debugger or an assertion
message, since no production log renders a sample itself), whereas nothing renders a *mutation's*
row key into a log of its own.

**That bounds a `toString`, not an object graph, and the difference was measured rather than
assumed.** On a serialization failure `BigtableWriter` builds `FailedMutation.of(destination, null,
…, e)`, so `getRowKey()` is `null` and the cause is the only place the row can be named. Whether it
is named depends on which failure `e` was. The empty-mutation refusal carries the row key escaped —
correctly, a message being the one place that must — and `FailureHandlers.LogAndDrop` logs the
cause, so the key reaches the log through the object that does not render it: the message doing its
job, not a hole. The timestamp-overflow refusal names no row at all, so on that path nothing
identifies it. Reading the arm as a guarantee about the whole element is wrong in both directions,
which is why it is written about the rendering.

**Base64 stays the pattern-facing form**: `family:qualifierBase64`, which user regexes match against.
A pattern needs a form the user can *write*, and `\xNN` is not one. The row-key options accept
Base64 too, but only when `scan.row-key-encoding` asks for it, and its default is `UTF8` — so that is
an option declaring its own encoding rather than this rule reaching into input. Where output and
input meet, `RowRangeParser` is the precedent: it reports the entry number and does not echo the
value back in either form.

`RowRanges` moved to the module root in the same change. It serves both source directions and both
halves of the table layer — 26 importers in the main tree across ten packages — which is ADR-0055's
rule. Six packages do not import it, the DataStream `sink/` tree among them — which for that tree
follows from the arm above rather than being a rule of its own, and is not a statement about "the
sink": the *table* sink's empty-mutation refusal is one of the call sites listed.

[#1012]: https://github.com/flink-gcp/flink-connector-gcp/issues/1012

### Refinement, [#1139] (2026-08-29): count and decoded bytes bound each fetch hand-off

The original fixed cap of 1,000 rows was enough to return control before a whole range ended, but it was not a memory bound.
A Bigtable row can contain many cells and versions, and one input row can be tens of MiB while another is a few bytes.
The fetcher hands materialized SDK `Row` objects to Flink's element queue, so row count alone permits one batch's retained input to vary with the workload.

**Every bounded fetch is now limited by both input-row count and a decoded-content byte target.**
The public defaults are 1,000 rows and 8 MiB through `maxRowsPerFetch` and `maxBytesPerFetch`; Table API maps `scan.max-rows-per-fetch` and `scan.max-bytes-per-fetch` onto those setters only in bounded mode.
The first limit reached returns the batch to Flink.
This is not `Query.limit()`: every configured range is still read completely, and the SDK's refusal to shard a limited query remains relevant.

**The byte estimate is measured while the SDK materializes the row.**
The custom `RowAdapter` delegates construction to `DefaultRowAdapter` and adds the encoded sizes of the row key, family, qualifier, timestamp, labels, announced cell-value length, and cell values.
It does not traverse or rebuild the completed `Row`, and the application deserializer still receives the SDK type.
The estimate is stable decoded input content, not a claim about exact Java retained heap; transport buffers, object headers, application outputs, Flink's queue, and downstream state are separate allocations.

**The target admits one look-ahead row and one oversized row.**
When the next decoded row would cross a non-empty batch's byte target, the reader keeps that row for the following fetch.
A row larger than the target is handed over alone, so a valid range cannot livelock.
If a wake-up cancels the stream while that look-ahead is pending, the reader returns control first, then hands the pending row over and reopens strictly past it; dropping it loses data, while reopening before advancing the delivered key duplicates it.

The default selection compared row caps 64, 256, and 1,000 and byte targets 8, 16, 32, and 64 MiB against the old 1,000-row count-only behavior.
Each synthetic throughput value was the median after two warm-ups and five measured scans; retained heap was measured after GC while two fetched batches remained held.
The datasets were 32,768 rows of 1 KiB, one 96 MiB oversized row, and 128 variable-width rows cycling through 1 KiB, 64 KiB, 1 MiB, and 4 MiB.
The 1,000-row cap kept the narrow-row median at about 1,259 MiB/s, compared with 847 MiB/s at 64 and 1,234 MiB/s at 256.
At 1,000 rows, 8 MiB was the smallest byte candidate and exceeded the count-only median in all three shapes; on the variable-width shape it reduced held-batch retained heap from about 226 MiB to 21 MiB.
The 96 MiB row remained about 97 MiB retained under every candidate, which is the expected one-row progress exception rather than a false promise that the target is a hard heap ceiling.

The production client path was then measured against one ephemeral one-node Bigtable instance and a temporary table, with the same two warm-ups and five measured scans per shape for count-only and the selected default.
The 8 MiB default changed median throughput from 1.18 to 3.62 MiB/s for 1,024 one-KiB rows, 18.78 to 24.39 MiB/s for the 96 MiB row, and 22.07 to 27.04 MiB/s for 32 variable-width rows.
The variable-width held-batch measurement fell from about 56.6 MiB to 21.3 MiB, and the oversized row completed alone under both settings.
The instance was deleted in the benchmark's `finally` path, and a live project listing afterwards contained no instance.

The permanent regression is not the throughput benchmark.
A constrained 192 MiB child-JVM test reads 384 generated 256 KiB rows while holding four batches and pins the default to 31 rows in the largest batch; boundary unit tests separately pin exact-target, look-ahead, oversized-row, cancellation, and reopen behavior.

[#1139]: https://github.com/flink-gcp/flink-connector-gcp/issues/1139

**Authorized views ([ADR-0217](0217-bigtable-reads-and-writes-address-an-authorized-view-configured-beside-the-table.md)).** With an authorized view configured, the enumerator samples through the view and every split reads through it; nothing falls back to the table. Measured 2026-12-12 on a three-row table, `SampleRowKeys` through a view answered only the end of the view's row range and nothing of the table past it; the planner cuts the configured ranges at whatever comes back, as it does for a table.

## Alternatives declined

- **An offset-based split.** `ReadRows` has no row offset; there is nothing to count from.
- **A size-weighted planner**, cutting sections into equal byte budgets. The offsets are
  approximate and describe sections rather than rows, and a split finer than a tablet buys nothing
  the service will honour. The estimates are logged once and dropped instead, which is what surfaces
  a skewed table before any split is read.
- **A per-record last-in-split envelope**, so a reader could know a range had ended without a
  further call. It would put a field in every record to save one empty read per split.
- **A single-split fallback when sampling fails.** The client has already retried the transient
  codes under a total timeout of its own, so a failure reaching the enumerator is a permissions,
  quota or configuration problem — and a fallback would turn it into a job that reads the whole
  table on one subtask for reasons nothing reports.
- **A recurring Data Boost gate.** What the connector contributes is the `appProfileId`
  pass-through, which the gated suite already asserts reaches the wire. Whether the service then
  runs the read on Data Boost is the service's answer, observable only through Cloud Monitoring
  once the metrics are ingested, so a per-run gate would poll a monitoring API to re-measure a
  property the connector does not control. The one-time measurement below stands instead.

## Data Boost measurement ([#248], 2026-10-17)

Data Boost needs no special instance. Google offers it from the Enterprise edition, and the admin
API treats an unspecified edition as `ENTERPRISE`, so the one-node SSD instance the gated suite
creates can carry a Data Boost profile; the profile itself bills per request. The measurement ran
on such an instance for an hour.

- **The scan is eligible.** A four-tablet scan through a Data Boost profile, built from the
  DataStream source and from SQL, reported every `SampleRowKeys` and `ReadRows` call as
  `READ_ELIGIBLE` in `bigtable.googleapis.com/server/data_boost/eligibility_count`, with no
  ineligible reason recorded for any of them in `server/data_boost/ineligible_reasons`.
- **Recent writes are absent, not stale.** Google documents no guarantee for data written less
  than 35 minutes before the read. A scan finishing seven minutes after a 20,000-row write job
  ended returned 5,000 rows, one at eleven minutes returned 15,000, and a read at twenty minutes
  returned all of them. The eleven-minute scan was missing one whole tablet, and neither early scan
  reported an error.
- **Lookup point reads are served.** 400 NONE-mode lookups, synchronous and asynchronous, matched
  every row and were `READ_ELIGIBLE` (ADR-0095); PARTIAL issues the same point reads. Google still
  lists point-read-heavy traffic as unsupported and bills each request for at least 60
  SPU-seconds.
- **Writes and Change Streams are refused.** The at-least-once sink's `MutateRows` fails with
  `UNIMPLEMENTED` ("Databoost can only be used for reads"), which is not a data-shaped failure and
  so fails the job rather than reaching the failed-mutation handler. The Change Streams source
  fails at `GenerateInitialChangeStreamPartitions` with `UNIMPLEMENTED`.
- **Not measured.** The 1,000-requests-per-second-per-cluster ceiling was not approached, and a
  free-trial instance, which this project no longer has, was not tried.

## Consequences

- Parallelism is the service's decision, not the job's: a table stored in few tablets is read by
  few subtasks whatever the parallelism, and the enumerator warns when it plans fewer splits than
  there are subtasks.
- Split planning is exercised by a unit test and by the gated real-GCP suite over a pre-split table,
  and by nothing in between — the emulator models no tablets, so its plans are always one split.
  The failover coverage is scripted for the same reason: one split cannot show a reassignment.
- A fetch hand-off is bounded by public row and byte controls, with the documented one-row and
  one-look-ahead exceptions. The defaults come from [#1139]'s synthetic and real-service
  measurements rather than from the old test-only correctness floor.

[#34]: https://github.com/flink-gcp/flink-connector-gcp/issues/34
[#216]: https://github.com/flink-gcp/flink-connector-gcp/issues/216
[#248]: https://github.com/flink-gcp/flink-connector-gcp/issues/248
[#452]: https://github.com/flink-gcp/flink-connector-gcp/issues/452
[#481]: https://github.com/flink-gcp/flink-connector-gcp/issues/481
[#587]: https://github.com/flink-gcp/flink-connector-gcp/issues/587
[#910]: https://github.com/flink-gcp/flink-connector-gcp/issues/910
[#947]: https://github.com/flink-gcp/flink-connector-gcp/issues/947
[#948]: https://github.com/flink-gcp/flink-connector-gcp/issues/948
