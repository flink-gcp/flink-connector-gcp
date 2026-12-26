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

# ADR-0171: The Firestore sink writes through BulkWriter and confirms invalid writes alone

- Status: Accepted
- Date: 2026-09-27 (client library facts read in google-cloud-firestore 3.46.0 through
  libraries-bom 26.87.0; emulator behavior measured 2026-09-27 against
  `google-cloud-cli:583.0.0-emulators`, one run); revised 2026-10-10 by [#1680] (`add`) and by [#1706] (the rejection table measured against the
  service), and 2026-10-11 by [#1561] (the throttle defect measured and pinned; the defects reported
  upstream as issues, without fix pull requests) and by [#1747] (a value the library encodes is
  no longer refused for the synchronous-refusal defect's sake), and 2026-10-17 by [#1819] (a
  Standard-edition database refuses nested arrays), and 2026-10-24 by [#1895] (it stores them
  again), and 2026-10-27 by [#1556] (same-document order on opt-in, [ADR-0187]), and 2026-12-02 by [#2421]
  (the emulator stores nested arrays in `google-cloud-cli:594.0.1-emulators`), and 2026-12-26 by
  [#1748] (google-cloud-firestore 3.56.0 fixes two of the three defects; the rate floor drops to 1) and by
  [#2603] (the rate always has a ceiling)
- Issues: [#1540], [#355], [#1556], [#1561], [#1606], [#1680], [#1706], [#1747], [#1748], [#1819], [#1895], [#2421], [#2603]
- Modules: firestore (`sink`, `sink.writer`)
- Current behavior: `docs/content/docs/connectors/datastream/firestore.md` § Sink, § Error handling

## Context

[#355]'s design comment settled the shape of the Native-mode sink: a serializer SPI returning a connector-owned `FirestoreWrite`, a writer on the client library's `BulkWriter`, at-least-once delivery through a flush at each checkpoint barrier, and the shared `base.failure` SPI.
It left four decisions to the implementation: which statuses are routed, whether `FAILED_PRECONDITION` gets a policy, whether the sink or the library owns the retry loop, and what the value type carries.
Reading the library and measuring it against the emulator added facts the design comment had not known, three of them defects.

## Evidence

Read from google-cloud-firestore 3.46.0:

- `BulkWriter` sends a request when it holds 20 writes (10 once the open batch holds a retry), when a same-document write forces a new batch, or when `flush()` is called, and on no timer. A write it retries after a backoff joins whatever batch is open at that moment; the library sends that batch only if a flush is still outstanding when an earlier batch completes, so a retry arriving after the last flush waits for the next one.
- After `RESOURCE_EXHAUSTED` the library sets the full 60-second backoff from the first retry (`BulkWriterOperation.updateBackoffDuration`; the identity comparison holds because per-write statuses come from `Status.fromCodeValue`), so a throttled write can take about ten minutes to exhaust the default budget.
- Its throttle opens the first batch at 20 writes before lowering the batch size to a slower configured rate, and a full batch larger than the rate cannot pass it: `sendBatchLocked` reschedules itself with no delay until the ramp-up lifts the rate to 20, or without end when the ceiling is below 20.
  Past 500 pending operations it queues further writes in an unbounded list instead of sending them, and never blocks the caller.
- It retries a failed write through a replaceable error listener; the default retries `RESOURCE_EXHAUSTED`, `UNAVAILABLE` and `ABORTED` (the `BatchWrite` call settings' retryable codes) while at most ten attempts have failed.
  The transport also retries each `BatchWrite` call, within a 60-second total timeout.
- A failure of the whole `BatchWrite` request is reported to every write the request carried, with the request's status (`BulkCommitBatch.processExceptions`).
- `close()` flushes and waits without a bound. Given an executor through `BulkWriterOptions`, a `BulkWriter` owns no threads.
- Only `Precondition.updatedAt(Timestamp)` is public; `Precondition.exists(...)` is package-private. `set` takes no precondition, `create` implies that the document does not exist, and `update` implies that it does.
- `update(DocumentReference, Map)` splits each key on dots; the `FieldPath` overload does not.

Measured against the emulator, each shape sent as the only write of its request; then, inside a request with five valid writes, a create of an existing document, an update of a missing one, a stale update, and a reserved field name:

| Write | Status | Reported for |
|---|---|---|
| `create` of an existing document | `ALREADY_EXISTS` | the write |
| `update` of a missing document | `NOT_FOUND` | the write |
| `update` or `delete` with a stale update time, whether or not the document exists | `FAILED_PRECONDITION` | the write |
| `delete` of a missing document | applied | |
| a reserved field name or document id, a document over 1 MiB, nested arrays (Standard edition; up to `591.0.0-emulators`, applied in `594.0.1-emulators`), a map nested past 20 levels | `INVALID_ARGUMENT` | **every write of the request** (measured for the reserved field name; the others alone only) |
| twelve documents of 900 KiB in one request (about 10.5 MiB) | applied | the emulator does not enforce the 10 MiB request limit |

Measured against the service on 2026-10-10 by `FirestoreRejectionRealGcpITCase` (one run, Standard edition, google-cloud-firestore 3.49.0): every row above holds, including `FAILED_PRECONDITION` for a stale precondition on a missing document, with two exceptions.
Every `INVALID_ARGUMENT` shape answers every write of its request, not the reserved field name alone, which is what confirming alone guards against.
Nested arrays were stored, although Google's documentation says a Standard-edition database refuses them; the emulator refused them then.
By 2026-10-17 the service refused them too, with `INVALID_ARGUMENT: Nested arrays are not allowed`, and answers every write of the request like the other shapes; an Enterprise-edition database stores them ([#1819], one run each).
On 2026-10-24 the service stored them again in a Standard-edition database ([#1895], one run), so `FirestoreRejectionRealGcpITCase` accepts either answer: a refusal must name nested arrays, answer every write of its request and apply none of them, and a stored value must read back unchanged; nested arrays left the list of shapes it asserts are always refused.
The request of about 10.5 MiB is applied by the service too, so the writer's 9 MiB budget rests on the documented limit rather than on a refusal anyone has seen.
In the scheduled E2E run of 2026-11-07 the service accepted that request but answered five of its twelve writes `RESOURCE_EXHAUSTED` ("exceeded their maximum bandwidth for writes"), the throttle of a database created moments earlier rather than a size refusal; the test now sends those writes again with backoff, and takes a write as throttled only when its message names the write bandwidth, so any other answer, a `RESOURCE_EXHAUSTED` for the message size included, still fails it.
A database id that names no database, well formed or not, answers `NOT_FOUND` for every write, and a Datastore-mode database answers `FAILED_PRECONDITION` for every write.
Both are statuses this decision does not route for a write without a precondition, so either fails the job.

Three defects, all pinned by `BulkWriterDefectsITCase` until 3.56.0 fixed the last two (below); the first two were measured on 2026-09-27, the third on 2026-10-11 (google-cloud-firestore 3.49.0, `google-cloud-cli:587.0.0-emulators`, one run):

- **A failed write never releases its pending-operation slot.** The slot is released in a `catchingAsync` for `ApiException`, and a failed write completes with a `BulkWriterException`, which extends `FirestoreException` rather than `ApiException`. After 500 failed writes, a new write on the same `BulkWriter` never completed within the observation window, while the same write on a fresh `BulkWriter` did.
- **A synchronous refusal corrupts its request.** A value the library cannot encode (a `Short`) makes `set` throw after the operation has already been queued. The next write of the same request was applied to the database, and its future never completed.
- **A throttle ceiling below the batch size never sends a first batch holding more writes than the ceiling.** This is the throttle fact above, measured for a ceiling: with a ceiling of 10, none of 11 flushed writes was sent within 10 seconds while the executor ran about 68 million scheduled tasks, and a ceiling of 19 held 20 writes the same way; 10 writes under 10, and 20 under 20, were sent at once.

In the measurement of 2026-10-11, `flush()`'s future did not complete within 10 seconds after either of the first two defects.
On the same date, before the reports recorded under Consequences were filed, the fixes and reports this project had filed in `googleapis/google-cloud-java` since 2026-08, six pull requests and seven issues, were all still open.

**Refinement, 2026-12-26 (libraries-bom 26.97.0, [#1748]).** google-cloud-firestore 3.56.0 fixes the second and third defects ([googleapis/google-cloud-java#15486](https://github.com/googleapis/google-cloud-java/pull/15486)); a failed write still keeps its slot.
Read from its sources: a write is encoded before it is queued, the first batch opens at the starting rate when that is below 20, and a batch is sent before its serialized size would pass 10 MiB, a single larger write going alone.
The batch size is set once, from the starting rate, so a starting rate below 20 keeps batches that small while the rate ramps up.
Measured against the emulator, one run: with ceilings of 1, 5, 10 and 19, and with a starting rate of 5 with and without a higher ceiling, more writes than one second's rate were all answered, in 13 executor tasks each; after a refused `Short`, the next write and `flush()` completed; and thirteen documents of 900 KiB were split across batches.

**Refinement, 2026-12-26 ([#2603]).** The rate limiter counts tokens in an `int`, reported as [googleapis/google-cloud-java#15693].
Its refill computes `elapsed * rate / 1000`, narrows it, and adds it to the tokens left, so it overflows once `rate * (1 + seconds since the last refill)` reaches `2^31`, and refuses writes until the sum is positive again.
Measured on the limiter of google-cloud-firestore 3.56.0 with the time passed in (3.55.0 is the same):

| Rate | Result |
|---|---|
| No ceiling, starting rate 500 | no refusal 185 minutes in; about 31 refusals a minute at 190 and 240 minutes, each wait up to a second |
| Throttling disabled in the library, which makes the rate `Integer.MAX_VALUE` | the same, from the first writes |
| Ceiling 10,000 | sends after 59 idle hours; after 60 it sent the tokens it had left, then nothing for 59 hours |

A real `BulkWriter` on the emulator, one run each, agreed: 10 writes of a 20-second run waited, up to 1,007 ms, with throttling disabled, and up to 1,003 ms with the limiter's start moved back four hours; none did with it moved back three.
The stall ends when the narrowed sum comes round to positive again, so it shortens as the pause grows past that point: 23 hours after 96, none after 120 (computed).
Nothing fails when the limiter refuses, so the writer sees only writes that are not answered.

## Decision

### The writer

- **The writer sends through one `BulkWriter` per subtask, on an executor the writer owns.** It never calls `BulkWriter.close()`: on success a flush has already drained it, and on failure an unbounded flush is what a closing task must not do. Closing shuts the executor down, which cancels every send and retry still scheduled.
- **The writer runs the mailbox model** of the Bigtable and Pub/Sub writers: completions re-dispatch onto the task mailbox, and all logical state stays on the task thread. It bounds unanswered writes by count (`maxInFlightWrites`, at most 500, the library's pending ceiling, default 250) and by size (`maxInFlightBytes`), and every pass of a wait that finds the mailbox empty asks the library to send, because a retry can join a batch after any earlier request to send. The default leaves half the library's slots for failed writes, so a burst of refusals does not force a `BulkWriter` replacement, and its ramp-up restart, per refusal.
- **The writer asks the library to send before the bytes since the last send would pass 9 MiB**, a mebibyte under Firestore's documented 10 MiB request limit for the request's envelope. A write's bytes are the protobuf wire size of the `Write` the library sends for it, masks and preconditions included, computed from the values and held equal to the serialized message by a test; Firestore's storage-size formula was the first choice and was rejected on measurement: for 100,000 boolean fields of one to four characters the formula gives 552,064 bytes and the serialized `Write` 1,152,062, about 2.09 times (measured in self-review, 2026-09-27). A first-attempt batch never spans a send, so none grows past the budget; a retried write rejoins a later batch outside the count, where the library's own 10 MiB cap bounds the request since 3.56.0. That cap would bound first attempts too; the budget stays, because it keeps the margin under the documented limit in the connector rather than in a constant internal to the library.
- **Neither throttle rate may be below 1**: at a rate of zero the library would never send (revised 2026-12-26, [#1748]). The floor was 20, the library's batch size, until the library fixed the throttle defect, its only reason. A low ceiling lengthens checkpoints, which wait for every write in flight, and the docs say so rather than the options refusing it.
- **The library is always given a rate ceiling** ([#2603]): 10,000 operations per second when `maxOpsPerSecond` is unset, or the starting rate if that is higher. `throttlingEnabled(false)` is a constant 20,000, not the library's own switch. At these rates the limiter never overflows under steady traffic; a rate the user sets near 10^9 still can. The two values are a trade between speed and the pause they survive: 59 hours, and 29 hours, which covers a day's pause and is a rate that 500 writes in flight reach only if Firestore answers within 25 ms.
- **A pause past that is left to the job's restart** ([#2603]). If the stall outlasts the checkpoint timeout, the checkpoint that waits for the unanswered writes fails, and the restart builds a new limiter and replays the records.
- **The writer replaces its `BulkWriter` before a submission could reach the pending ceiling**, counting the slots its failed writes hold, and only once nothing is in flight. A fresh `BulkWriter` restarts the throttle's ramp-up, which `bulkWritersReplaced` counts.
- **`FirestoreWrite` rejects, when the write is built, every value the library would refuse**, so such a value is a routed serialization failure naming its field rather than a synchronous refusal; one that still reaches the writer fails the job. It accepts `null`, `String`, `Long` and `Integer`, `Double` and `Float`, `Boolean`, `Timestamp`, `Date` and `Instant`, `GeoPoint`, `Blob` of subtype 0, `VectorValue`, `FirestoreDocumentReference`, `List`, and `Map` with non-empty `String` keys, nested no deeper than the library's recursion bound. Until 3.56.0, rejecting what the library would refuse also kept the synchronous-refusal defect unreachable; the defect was never a reason to reject a value the library encodes (revised 2026-10-11, [#1747]; until then the accepted values were a closed list). An `Integer`, a `Float`, a `Date` and an `Instant` are converted when the write is built to the `Long`, `Double` and `Timestamp` they are sent as: the write then holds only types the request-size accounting already counts, and no mutable `Date` travels in an immutable write. The conversion is also the only way a `Date` before the epoch that is not a whole second is written correctly: the library sends one with negative `nanos`, which the emulator refuses with `INVALID_ARGUMENT` (measured 2026-10-11 on `587.0.0-emulators` and `588.0.0-emulators`; [googleapis/google-cloud-java#14635]). A `java.sql.Timestamp` keeps its nanoseconds, through `Math.floorDiv` rather than `Timestamp.of(java.sql.Timestamp)`, which returns a time one second late for a value less than a second before the epoch ([googleapis/google-cloud-java#14636]). A `VectorValue` is passed through: it is immutable and serializable, and the request-size accounting counts the reserved map the library sends it as. `FirestoreDocumentReference` joined on 2026-10-03 ([#1606]): it is a connector-owned, serializable document path that the writer replaces, at any depth, with a `DocumentReference` of its own client just before the write reaches `BulkWriter`, because the library's `DocumentReference` cannot travel in a serializable write. The replacement is not optional: the library encodes an object of a class it does not know as a bean (`CustomClassMapper`, google-cloud-firestore 3.49.0), so an unreplaced reference would be stored as a map with a `documentPath` field, without an error; `FirestoreWriterITCase` reads each operation's reference back as a `DocumentReference`. The subtype restriction dates from 2026-10-03: google-cloud-firestore 3.49.0, adopted with libraries-bom 26.90.0, made BSON binary `Blob`s of other subtypes constructible, and the library encodes them as a reserved map that the request-size accounting does not count ([#1589]).
- **Every field name is literal in every operation**; `update` goes through the `FieldPath` overload, so `a.b` never means a path in one operation and a name in another.
- **The library owns both retry loops.** The writer installs its own error listener, which keeps the library's retryable set (pinned by a test against the call settings) and makes the attempt count configurable as `writeMaxAttempts`, defaulting to the library's 11; that loop's backoff has no knobs because the library exposes none. The transport's retries of each `BatchWrite` call are set through `FirestoreOptions.setRetrySettings`, which the library applies to every call, and the sink exposes them as the Pub/Sub sink's `retry*` options, an unset one keeping the library's `BatchWrite` value (five attempts, which `GrpcFirestoreRpc` sets over the generated settings). Building the sink refuses a maximum retry delay or attempt timeout shorter than its initial value, counting an unset one as the library's, which gax would otherwise refuse with a message naming no option; and, because the library treats settings equal to gax's `ServiceOptions` defaults as unset, it refuses overrides that add up to exactly those. The write budget is not `retryMaxAttempts`, so that the name means the transport's attempts here as it does on the Pub/Sub sink.

### Routing

`INVALID_ARGUMENT` may reach a handler that might drop it because gRPC defines it as state-independent (ADR-0042). `ALREADY_EXISTS` for a create and a failed precondition are state-dependent, but on a state the write itself chose, its own earlier application or the precondition the pipeline set, which is ADR-0076's argument for routing `ALREADY_EXISTS`. ADR-0042's two halves apply to all of them: no transient status anywhere in the cause chain, and the first classifiable status decides.

- **`INVALID_ARGUMENT` is routed after solo confirmation** (ADR-0045 shape). Because the library reports a request's status against every write, the writer parks a write refused with it and, before the next record, re-sends each parked write alone through the same `BulkWriter`, after draining everything else. Only a refusal that repeats alone is routed; a write that succeeds alone is applied. `maxConsecutiveRejections` bounds a run of confirmed refusals.
- **`ALREADY_EXISTS` for an `add` is not routed: the writer sends the record again under a new id** (revised 2026-10-10, [#1680]). `FirestoreWrite.add(collectionPath, fields)` draws a 20-character id from a `SecureRandom`, the client library's `CollectionReference.add` shape, and sends a `create` of it, so a drawn id that names an existing document cannot replace it. The refusal is not the record's failure, so the writer parks the write and, before the next record or within the flush, sends it again through `FirestoreWrite.add` under a new id, waiting for room under the in-flight bounds like a record. The same refusal answers a retry of a create that was applied but whose answer was lost: the transport retries a `BatchWrite` on `RESOURCE_EXHAUSTED`, `UNAVAILABLE` and `ABORTED` (`retry_policy_6_codes`, google-cloud-firestore 3.49.0), and `BulkWriter` retries a write on the same set. The writer cannot tell a collision from its own retry without a read, so a retry stores the record twice; the owner accepted duplicates and refused silent replacement (2026-10-10). `idsRedrawn` counts the re-sends, and ten refusals in a row for one record fail the job. Measured on the emulator on 2026-10-10 (one run, `FirestoreWriterITCase`): the existing document kept its fields and the record was stored under a new id.
- **`ALREADY_EXISTS` is routed for any other `create`**, as it arrives. It is what a replayed create answers (ADR-0076's reasoning), and the measurement shows it for the write alone. Neither it nor a routed `FAILED_PRECONDITION` counts toward `maxConsecutiveRejections`: both are what a restart's replay answers for every create and conditional write it repeats, so counting them would fail a job again on each restart whose replay window is longer than the bound.
- **`FAILED_PRECONDITION` is the job's choice through `preconditionFailurePolicy`, defaulting to `FAIL_JOB`**, and only for a write that carries a `lastUpdateTime`. A pipeline writing conditionally may well want lost races captured, which is the ADR-0076 argument for an opt-in over a fixed rule. The status on a write without a precondition always fails the job, because it then describes the database; a database in Datastore mode is reported to refuse every Firestore API write with it (unmeasured; [#1546]). A missing database is likewise expected to answer `NOT_FOUND` for every write, which is why `NOT_FOUND` is never routed; the emulator cannot show it, and the gated suite will measure both.
- **`NOT_FOUND` is never routed.** A missing database and an update of a missing document share it, and routing it would drop every record of a misconfigured job.
- **Everything else fails the job**, including those statuses on any other write.

### What the sink does not have

- **No destination resolver and no create disposition.** A write names its own document path, collections are implicit, and creating a database is provisioning (ADR-0138's structural-difference rule).
- **No `batchesSent` metric.** The library exposes no hook for a request it sends.
- **No same-document ordering by default.** The library sends several requests at once and retries in later requests, and `BatchWrite` applies a request's writes in no guaranteed order. This matches the Spanner and Bigtable sinks. The opt-in per-document order of [#1556] holds a write until its document's earlier write is answered ([ADR-0187], revised 2026-10-27).
- **No flush or progress timeout.** Every attempt is bounded by the transport's total timeout (60 seconds by default) and the attempt budget; a wait silent for three minutes, a minute past the longest gap between two answers to a write the library keeps retrying, logs a warning instead. The library can still stall on a defect of its own (its rate limiter throws, unobserved, if the wall clock steps backwards); a streaming job's checkpoint timeout ends that, and a bounded job relies on the warning.

The public types enter at `@PublicEvolving` (ADR-0170).

## Consequences

- An `INVALID_ARGUMENT` costs one solo round trip per write of the refused request, sequentially on the task thread. A stream whose data is broken wholesale therefore slows to one write per round trip until `maxConsecutiveRejections` or the default `failJob()` handler stops it.
- Under the default `failJob()` handler, a stream of creates or conditional writes fails again on each restart whose replay reaches a write already applied. The docs say so beside the replay table.
- The workarounds of the two remaining defects are held by `BulkWriterDefectsITCase`, which fails when a library release fixes either, so its workaround is re-examined rather than kept on faith. The same test holds the two fixes of 3.56.0: the rate floor of 1 rests on one of them.
- The three defects are reported upstream as [googleapis/google-cloud-java#14630], [#14631][googleapis/google-cloud-java#14631] and [#14632][googleapis/google-cloud-java#14632], without fix pull requests: the owner's decision of 2026-10-11 ([#1561]), because the pull requests counted above were still unmerged. A failure of `BulkWriterDefectsITCase`, not the issues, is what reports a fix, since a BOM bump that brings one fails it.
- The emulator enforces no request size, and the service applied a request over the limit when measured, so the 9 MiB budget has been exercised against no refusal.

## Alternatives declined

- **Replacing the `BulkWriter` after a long pause** ([#2603]). It would spare the job one checkpoint timeout and one restart, in a case that takes days of silence at the default, and the writer would carry a clock and a second reason to replace for it.
- **A hand-rolled `BatchWrite` batcher on Apache Beam's `RpcQosOptions` shape** (batches of up to 500, adaptive sizing and throttling). Google's guidance for bulk entry is a bulk writer or parallel individual writes, and `BulkWriter` brings the ramp-up and retry schedule with it; Beam was read as a design reference only. Reopen if the library's 20-write batches measure as the throughput ceiling in the gated suite.
- **Solo confirmation through a single-write `Commit`** instead of the same `BulkWriter`. A `Commit` has its own retry settings and bypasses the throttle, and the confirmation should answer through the same RPC the write first failed on.
- **Solo confirmation for every routed status.** `ALREADY_EXISTS` and `FAILED_PRECONDITION` are answered for the write in the measurement, and confirming them would cost one round trip per replayed create after every restart.
- **Waiting on `BulkWriter.flush()`'s future.** A write the library mishandles keeps that future pending forever; the writer waits on its own ledger of answered writes instead.
- **Closing a replaced or finished `BulkWriter`.** `close()` waits without a bound; with a writer-owned executor there is nothing to release.
- **Accepting every value the library converts**: a `BigDecimal` and an enum constant, which it sends as a string, a POJO, which it sends as a map of its properties, and its own `DocumentReference`. The first two would be stored as a value of another type than the one written, which a pipeline can do in the open with `toString()` or `name()`; a POJO is a bean mapping this sink does not offer; and a `DocumentReference` is bound to a client instance and cannot travel in a serializable write. The values the library itself refuses (`Short`, `Byte`, `Character`, an array including `byte[]`, a `Collection` that is not a `List`) stay rejected. This alternative first also declined `Integer`, `Float` and `Date`, as conveniences a `Long`, `Double` or `Timestamp` already covers, on the ground that the closed list is what makes the synchronous-refusal defect unreachable. That ground holds only for a value the library refuses, so on 2026-10-11 they were admitted, with `Instant` and `VectorValue` ([#1747]). `FieldValue` transforms are additive later ([#355]); the reference type was added this way ([#1606]).
- **Accepting the library's `DocumentReference` in `FirestoreWrite` and keeping only its path** instead of a type of this connector's own ([#1606]). A serialization schema has no client to make a `DocumentReference` from, so a pipeline that builds writes from records would still need a path-only value; and a reference from another database would be silently re-pointed at the sink's database, which the write cannot detect because it does not know where it will be sent. `FirestoreDocumentReference` carries only the path, so that limit is part of the value's shape rather than a hidden rewrite.
- **Naming the reference value `FirestoreReference`, `DocumentReferenceValue` or `FirestoreDocumentPath`** ([#1606]). `FirestoreDocumentReference` is the product prefix on the client library's word, the shape `FirestoreWrite` and `DatastoreMutation` already take for a connector-owned stand-in of a vendor type ([ADR-0137]'s vendor's word at an SDK seam; [ADR-0175]). The prefix is required rather than decorative: a pipeline that copies documents imports the library's `DocumentReference` beside it, the import clash [ADR-0137] renamed `PubSubStartPosition` to avoid. `FirestoreReference` drops the library's word for no real difference, an unprefixed `DocumentReferenceValue` reads as one more library value beside `GeoPoint` and `Blob`, and a path-named type names the representation rather than what Firestore stores, and would read as a write's own target (`getDocumentPath()`).
- **Accepting the BSON values of google-cloud-firestore 3.49.0**: a `Blob` of a non-zero subtype, sized in its reserved-map form, and the seven BSON value classes (`MinKey`, `MaxKey`, `RegexValue`, `BsonObjectId`, `BsonTimestamp`, `Int32Value`, `Decimal128Value`), which the library also encodes as reserved maps. Measured on 2026-10-03 against temporary databases: a Standard-edition database stores such a `Blob` and refuses the seven classes ("Value type INT is not allowed"), as the emulator does, and an Enterprise-edition database stores all of them. They were still declined: no write this sink was built for needs them, accepting the `Blob` would mean sizing its map form, and admitting them later widens the accepted values without breaking a pipeline written against them. The cost is that a document the source reads can hold a value this sink refuses ([#1589]).
- **Reading the document after an `add`'s `ALREADY_EXISTS`**, to count a create whose stored fields equal the write's as applied rather than send it again ([#1680]). It would store a record twice only after a restart rather than also after a lost answer, but it adds a read path for a rare branch and needs field comparison that tolerates the service's normalization, such as timestamps cut to microseconds; the owner chose the simpler rule on 2026-10-10.
- **Service-assigned ids through `CreateDocument` with no `document_id`** for `add` ([#1680]). It is one RPC per document, outside `BatchWrite` and so outside `BulkWriter`'s throttle and solo confirmation, and the transport retries it on `RESOURCE_EXHAUSTED` and `UNAVAILABLE` (`retry_policy_0_codes`, 3.49.0), so a lost answer stores the document twice there too.
- **Failing a job whose `FIRESTORE_EMULATOR_HOST` is set without an emulator endpoint.** The library reads the variable itself and the connector cannot stop it; a warning names it, and failing would break a deployment that sets it deliberately. Since [#2343](https://github.com/flink-gcp/flink-connector-gcp/issues/2343) the connector follows the variable itself, on its own channel (ADR-0208), with the same warning. Beside a configured production endpoint the library would replace that endpoint with the emulator, so there the client fails to open instead ([ADR-0213](0213-connectors-reach-a-configured-production-endpoint-over-tls.md)); this decline covers a job with no endpoint configured.

[#355]: https://github.com/flink-gcp/flink-connector-gcp/issues/355
[#1540]: https://github.com/flink-gcp/flink-connector-gcp/issues/1540
[#1546]: https://github.com/flink-gcp/flink-connector-gcp/issues/1546
[#1556]: https://github.com/flink-gcp/flink-connector-gcp/issues/1556
[#1561]: https://github.com/flink-gcp/flink-connector-gcp/issues/1561
[#1589]: https://github.com/flink-gcp/flink-connector-gcp/issues/1589
[#1606]: https://github.com/flink-gcp/flink-connector-gcp/issues/1606
[#1680]: https://github.com/flink-gcp/flink-connector-gcp/issues/1680
[#1706]: https://github.com/flink-gcp/flink-connector-gcp/issues/1706
[#1747]: https://github.com/flink-gcp/flink-connector-gcp/issues/1747
[#1748]: https://github.com/flink-gcp/flink-connector-gcp/issues/1748
[#1819]: https://github.com/flink-gcp/flink-connector-gcp/issues/1819
[#1895]: https://github.com/flink-gcp/flink-connector-gcp/issues/1895
[#2421]: https://github.com/flink-gcp/flink-connector-gcp/issues/2421
[#2603]: https://github.com/flink-gcp/flink-connector-gcp/issues/2603
[googleapis/google-cloud-java#15693]: https://github.com/googleapis/google-cloud-java/issues/15693
[googleapis/google-cloud-java#14630]: https://github.com/googleapis/google-cloud-java/issues/14630
[googleapis/google-cloud-java#14631]: https://github.com/googleapis/google-cloud-java/issues/14631
[googleapis/google-cloud-java#14632]: https://github.com/googleapis/google-cloud-java/issues/14632
[googleapis/google-cloud-java#14635]: https://github.com/googleapis/google-cloud-java/issues/14635
[googleapis/google-cloud-java#14636]: https://github.com/googleapis/google-cloud-java/issues/14636
[ADR-0137]: 0137-a-cross-connector-name-diverges-only-to-name-a-real-difference.md
[ADR-0175]: 0175-the-datastore-sink-commits-batches-and-confirms-a-refusal-one-write-at-a-time.md
[ADR-0187]: 0187-the-firestore-sink-keeps-per-document-order-on-opt-in.md
