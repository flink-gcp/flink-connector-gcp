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

# ADR-0198: Pub/Sub restore deduplication records message ids, not acknowledgement ids

- Status: Accepted
- Date: 2026-11-06 (client library facts read in google-cloud-pubsub 1.158.0; Flink runtime facts read in 2.2.1 and flink-core 1.20.5; emulator behavior measured 2026-11-06); revised by [#2383] (2026-11-28), [#2507] (2026-12-13; Flink 2.2.1 and 1.20.5 runtime sources read; window widened the same day from the reported job's restore logs)
- Issues: [#2049], [#2383], [#2507]
- Modules: pubsub (`io.github.flink.gcp.connector.pubsub.source.streamingpull`)
- Refines: [ADR-0011] (readers now checkpoint ledger chunks, never consuming splits)
- Current behavior: `docs/content/docs/connectors/datastream/pubsub.md` § Restore deduplication
- Evidence: [reactive-mode trial findings](evidence/0198-pubsub-reactive-restore-deduplication-findings-2056.md), [restore-deduplication trial findings](evidence/0198-pubsub-restore-deduplication-trial-findings-2127.md)

## Context

The source acknowledges a checkpoint's messages when `notifyCheckpointComplete` reaches the reader, and Flink documents that notification as best effort (`CheckpointListener`).
A job cancelled between a checkpoint's completion and the notification restores that checkpoint, while the reader's close has nacked its messages, so they are processed again.
Under the AdaptiveScheduler the race is routine: a completed checkpoint is what triggers a rescale (`Executing.onCompletedCheckpoint` leads to `Restarting`, which cancels the graph), and the notification travels on a separate path from the checkpoint coordinator's thread.
[#2049] measured one lost race in three reactive-mode scale-outs, duplicating about 188,000 records, a whole two-minute interval; jobs writing through `FILE_LOADS` run longer intervals.
The Apache connector's legacy source keeps the acknowledgement ids of each checkpoint in operator state and acknowledges them after the restore; this repository's users migrated from it and lost that behavior.

## Decision

An opt-in setting, `restoreDeduplication(true)` (Table API `scan.restore-deduplication.enabled`), records with every checkpoint ids of messages it covers, and after a restore suppresses a redelivery whose id is in the restored ledger: it is not emitted, and it can be acknowledged at once rather than with a checkpoint.
What the setting promises is that a suppressed message is covered by the checkpoint the job restored, as long as the subscription keeps reading the same topic (message ids are unique only within a topic), so suppressing it loses nothing as long as downstream state is restored too; suppression itself is best effort, and a delivery the ledger does not suppress is processed as it would be without the setting.

- **Content.** The ids of messages bound to a checkpoint and not yet acknowledged when the snapshot is taken (`AckTracker.checkpointedMessageIds`), keyed by subscription.
  A message received but not yet processed, neither emitted nor dropped by `DROP`, is never included: its records are not in the checkpoint, so suppressing its redelivery would lose it.
  Since [#2383] a message `DROP` discarded is staged and bound like an emitted one, so its id can enter the ledger: the checkpoint holds whatever records the schema emitted from it, and a redelivery the live ledger matches is suppressed and counted in `redeliveriesSuppressed` rather than dropped again.
- **Encoding.** The proto defines `message_id` only as a string unique within a topic, so the codec assumes no alphabet: ids are sorted by UTF-8 bytes and front-coded into self-contained chunks of about 1 MiB.
  An id of at most 17 ASCII digits, the shape of every id the service assigned in the measurement below, is packed into a `long` (`DecimalMessageIds`) whose order is the ids' byte order, so the codec sorts primitives and the restored ledger holds an open-addressing table of them; any other id stays a string, so the packing is an optimization and never an assumption.
  A string holding an unpaired surrogate has no UTF-8 form, and encoding it would turn it into a different id, so it is left out rather than altered; protobuf decodes a delivered id from UTF-8, so a delivered id never holds one.
  A malformed chunk is rejected with an `IOException` before any allocation its lengths claim, and the reader ignores a chunk it cannot read, since failing would fail every restore of that checkpoint.
- **State home.** A ledger chunk is a second kind of `SubscriptionSplit` that consumes nothing.
  A reader's snapshot holds only chunks, so [ADR-0011]'s rule (no consuming split is ever checkpointed) still holds and the enumerator remains the only owner of consumption.
  The split serializer moved to version 2 with a kind byte; version 1 was never written into a checkpoint, so a job with the setting off writes the same bytes as before.
- **Routing.** A restored chunk lands on whatever reader the round-robin operator state gives it, while Pub/Sub picks the stream a redelivery reaches.
  The reader releases the chunk's source output at once (`SourceOperator` opens one per restored split, and one that never emits would pin the watermark), uploads the chunk to the enumerator with a `SourceEvent` from `start()`, and reports completion even when it holds none.
  The enumerator parks every restored reader until all of them have reported, or until two minutes after the first registers, then sends each reader the chunks of every subscription its plan gives it, before its split assignment on the same ordered gateway.
  Since [#2507] it sends them in batches of up to about 1 MiB, several chunks to a batch, and sends a reader its next batch only after the reader reports the previous one processed, with at most 32 batches in flight across all readers of the source by default.
  The window was first eight; the reported job's failed restores then showed 112 readers sent a ledger of 112 chunks of about 0.85 MiB each, one chunk to a batch, and a reader was measured on 2026-12-13 taking about 44 ms on one workstation core to add such a chunk to its ledger, so by that measurement eight places would serve the last reader more than a minute after the first, on a job that restarted every 10 to 15 minutes at night.
  Thirty-two places keep about 32 MiB of payload outstanding per source, whatever the parallelism, a small fraction of what restores of the same job sent in one go, from checkpoints of up to about 60 MB, finishing in 8 to 9 seconds without a heartbeat timeout.
  The bound is an option, `restoreDeduplicationMaxBatchesInFlight` (`'scan.restore-deduplication.max-batches-in-flight'`), at the owner's request: the right value depends on the network, the TaskManagers' CPU and the JobManager's heap, the default rests on one job's restores, and no value lets any one TaskManager's connection carry more than one batch for each of its readers, so a value an operator chooses risks how much the JobManager keeps outstanding on the gateway the heartbeat requests share, how long the restore takes, and, when more readers on one TaskManager build their ledgers at once, that TaskManager's transient heap peak while their tables grow; what each reader holds afterwards does not change.
  Each finished transfer logs its queue wait and its duration separately, and the forwarding logs a summary with the longest time a reader took to answer a batch, which is the figure to read before moving the window again.
  A batch also closes at 1,024 chunks: each chunk the enumerator holds is a separately deserialized object, so the batch serializes its subscription and split id once per chunk, about 1 KiB at Pub/Sub's longest names; measured on 2026-12-13, a full batch of such chunks serializes to about 2 MB, and without the count bound 16,384 one-id chunks from as many readers would fit one batch's payload and, by the same measurement, serialize to about 17 MB, past the 10 MiB RPC frame.
  The readers of one subscription that one wait releases share one unmodifiable chunk list, since a copy per reader holds readers × chunks references on the JobManager.
  A reader answers every batch, including one whose chunks it cannot read, and its assignment follows its last batch, so readers start consuming one after another as their own ledgers arrive.
  The forwarding has no timeout of its own: a batch or an answer that is lost fails the subtask (`SubtaskGatewayImpl.sendEvent` and the task-side gateway both fail over on a lost event), a TaskManager that stops answering is failed by its heartbeat, and the recovery then either recreates the enumerator with its forwarding (a global recovery restores coordinators through `resetToCheckpoint`, which recreates a source coordinator) or, for a regional one, reaches `addSplitsBack`, which cancels that reader's transfer and gives its place to the next.
  A restored enumerator awaits every subtask; a running one awaits each subtask that `addSplitsBack` resets, because a non-global recovery (`SchedulerBase.restoreState` with `isGlobalRecovery` false, the default scheduler's region failover) restores those subtasks' state without recreating the enumerator.
  The timeout counts from a registration, not from the enumerator's start, so slot allocation and the restore of chained operators' state stay out of it.
  The enumerator keeps every chunk it forwarded until a checkpoint completes outside a wait: a subtask that resets alone before then restores the same checkpoint, yet may have been forwarded chunks that lie in another subtask's state.
  A reader takes the payload out of each restored chunk split, because `SourceOperator` keeps the restored split objects for the execution's lifetime.
- **Lifetime.** The restored ledger lives in memory only, is never written into later checkpoints, and expires after a time-to-live counted from the reader's first consuming split, checked at every lookup and checkpoint.
  The default is the subscriber's `maxAckExtensionPeriod` (ten minutes when that is zero), capped at `Duration.ofNanos(Long.MAX_VALUE)` because that option has no upper bound of its own (ADR-0068); the owner chose the longest lease the previous execution could have held over the 600-second per-request maximum, since leases are extended.
  An entry stays after its first match, so a second copy that reaches the same reader on the same subscription while the ledger lives is also suppressed.
- **Scope.** A restore of the whole source, which every AdaptiveScheduler restart is, and any region failover for the subtasks it restores.
  A region that leaves some source subtasks running covers only redeliveries that reach a restored subtask: a running reader is not sent a restored ledger, and under `NONE` Pub/Sub may route a redelivery to it.
- **Flink versions.** Both the 1.20 and 2.x lines, since the relay uses no 2.x-only API.

## Alternatives declined

- **Checkpointing acknowledgement ids**, as the Apache connector does.
  The streaming-pull `Subscriber` hands its receiver a `PubsubMessage` and an `AckReplyConsumer` only; the id stays in the private `MessageDispatcher.AckHandler` (`MessageDispatcher.java:694-701`).
  Not nacking on close would not help either: `MessageDispatcher.stop()` nacks every outstanding message under both shutdown modes (`:337-384`).
  Owning the stream through the GAPIC `streamingPullCallable()` would mean re-implementing lease extension, flow control and ordered dispatch.
- **`SupportsSplitReassignmentOnRecovery`** (flink-core 2.2.1, absent from 1.20.5), which hands restored splits to the enumerator directly.
  It sends all of a reader's restored splits in one `ReaderRegistrationEvent`; a scale-in to one reader would put the whole job's ledger into one RPC past `pekko.framesize`, and a failed operator-event send fails the task (`RpcTaskOperatorEventGateway`, `TaskExecutor`), which restores the same state and sends the same event again.
  Whether the frame-size bound fails that send was not measured; the restart loop it would cause decided against relying on it.
- **Carrying unmatched entries into later checkpoints** until no redelivery is possible.
  No signal says when that is, so the ledger would grow with every restore; a missed entry costs today's duplicate, never loss.
- **A probabilistic set**: a false positive would acknowledge a message whose records no checkpoint holds.
- **Sending every reader its ledger at once**, the relay as first built ([#2507]).
  Under `NONE` the forwarded volume is the subscription's ledger once per reader.
  Each event is serialized on the coordinator thread and sent as its own RPC from the JobMaster's main thread, through the same TaskExecutor gateway as the heartbeat requests, with nothing bounding how many are queued.
  A job at a parallelism of about 100 forwarded about 10,000 events per restore for more than a minute, heartbeats timed out in both directions while it ran, and each restore that failed this way forwarded the same ledger again; the job left the loop only when it was redeployed without state.
  Whether the event count or the bytes held the heartbeats back was not measured, so the batches address both: coalescing bounds a reader's event count by its ledger's size, and the window bounds what is queued on any connection.
- **One batch in flight per TaskManager instead of a global window** ([#2507], raised in its review).
  The per-reader bound already limits a TaskManager's connection to one outstanding batch of a source per slot it runs, a few MiB, so a per-TaskManager key would add little for the heartbeats on it.
  The enumerator can identify a reader's TaskManager only by `ReaderInfo.getLocation()`, the TaskManager's external address without a port (`SourceOperatorFactory`, 2.2.1 and 1.20.5), so TaskManagers sharing a host would be served one reader at a time, which can make a restore slower than the global window does; and a per-location bound grows with the cluster unless a global cap is kept anyway.
- **One copy per TaskManager, shared by its readers** ([#2507]).
  A reader's location is a hostname, which does not identify a JVM; sharing needs JVM-wide state across the job's class loader, and the matched-entry bookkeeping is confined to each task thread.
  It saves nothing where each TaskManager runs one slot.
- **A file in checkpoint storage, with readers sent a reference** ([#2507]).
  The source API exposes no checkpoint storage, so it needs its own path option, credentials and cleanup, and every reader still reads the whole ledger.
- **Skipping deduplication when the forwarded volume passes a bound** ([#2507]).
  It turns the setting off for exactly the restores with the most to suppress, and once the forwarding is bounded, a large ledger no longer goes out in the unbounded burst that coincided with the heartbeat timeouts; what it costs instead is restore time.
  The enumerator logs the collected and forwarded bytes instead, so the cost is visible.
- **The enumerator looking ids up for the readers** ([#2507]): it would put a round trip on the record path for every delivery while the ledger lives.

## Consequences

Each checkpoint holds about one interval's message ids, encoded on the task thread during the synchronous snapshot.
Measured on 2026-11-06 with 20,000 ids that the service assigned to a fresh topic (17-digit decimal strings, not contiguous across publish batches), the front-coded encoding took 3.12 bytes per id against 17 as strings, and 3.85 for a random tenth of them, the shape one of several readers sharing a subscription holds.
The id format is still undocumented, so the codec keeps assuming nothing about it.
Measured on 2026-11-07 on one workstation core with synthetic 17-digit ids, the packed path encodes 200,000 ids in about 15 ms (20 ms sorting strings) and one million in about 75 ms (100 ms), held in arrival order as the tracker holds them; a large restored ledger takes 16 to 33 bytes per id against about 110 for a `HashSet<String>`, which matters because under `NONE` each reader a restore forwards the ledger to holds the whole subscription's ledger.
That range was corrected on 2026-12-13 from the table's own size, 8 bytes a slot plus a match bit, at a load between a quarter and a half because the table doubles when half full: 16.3 bytes per id just before a doubling, 32.5 just after, and 21.2 for 25.76 million ids (about 520 MiB, which a heap measurement of the same ledger matched); the figure first recorded here, about 40, overstated it.
The ids do not grow with publish time (twelve sequential publishes to one topic on 2026-11-07 came back in no order), so a range check cannot skip the lookup for a message published after the restore; a lookup costs about the same in either form, roughly 50 to 170 ns in the same measurement, depending on whether the id's table slot is in cache.
A checkpoint taken with the setting on holds ledger chunks in split serializer version 2, which a connector before 1.4.0 rejects, so that checkpoint cannot be restored by a downgrade; turning the setting off and completing one checkpoint empties the reader state again.
A restore transfers the ledger to the enumerator and on to each reader of its subscription, and each reader's consumption waits for its own transfer.
Under `NONE` the forwarded volume is the ledger once per reader: at a parallelism of 100, if each reader's share of the ledger is about 100,000 ids, about 40 MB of ledger becomes about 4 GB forwarded, and every reader holds the whole ledger in memory.
The bounded window limits how much of that volume is outstanding at once on the path the heartbeat requests share, which lowers the heartbeats' exposure to it without guaranteeing them anything, and neither the volume nor the memory shrinks; the setting can be turned off for a job where they are too large.
A seek inside the ledger's lifetime suppresses, rather than emits, replayed messages that are in it.
A restore that drops downstream state, such as a sink whose uid changed, can lose the output the ledger assumes committed; that is a state-compatibility break the connector cannot detect.

`PubSubSourceRestoreDeduplicationITCase` reproduces the lost notification deterministically with a savepoint that does not stop the job, which Flink never notifies to tasks (`CheckpointCoordinator` notifies checkpoints and synchronous savepoints only).
Its control run, with the setting off, shows the emulator redelivering the covered messages, and its scale-out and scale-in runs fail when the emitter's suppression is disabled.
The emulator delivered every redelivery to one stream, so the IT still passed with the ledger forwarded to subtask 0 alone; `PubSubSplitEnumeratorLedgerTest` pins forwarding to every reader of a subscription.

Deployed reactive-mode trials on 2026-11-07 and 2026-11-08 ([#2056]) observed the lost notification once, in a scale-out with the setting on: the job restored the checkpoint whose completion triggered the rescale, and the ledger suppressed 2,390 redeliveries against the 2,390 ids that checkpoint covered, with the ledger forwarded to all three restored readers, two of which shared a subscription, and no input lost ([findings](evidence/0198-pubsub-reactive-restore-deduplication-findings-2056.md)).
The matching scale-out with the setting off acknowledged its checkpoint before the cancellation, and the scale-in and TaskManager eviction trials restored a checkpoint that covered no unacknowledged message, so their ledgers were empty.

Those trials left the race to chance, so [#2126] made the relay hold the first replay-cohort record after each checkpoint, which keeps that checkpoint's notification queued, and the trials of [#2127] on 2026-11-09 met the case on every run ([findings](evidence/0198-pubsub-restore-deduplication-trial-findings-2127.md)).
A reactive scale-out, a TaskManager deleted without a grace period, and an AdaptiveScheduler scale-in that Operator 1.16.1 applied in place each restored a checkpoint whose notification had not run, from ledgers of 1,796, 2,590 and 3,268 distinct ids across two subscriptions.
In each, the source suppressed as many redeliveries as its ledger held distinct ids, no entry expired, and the oracle found every input with no repeated processing or duplicate, including where two restored readers shared a subscription.

[#2240] removed those three Tier-3 kinds and the relay's hold: proving that their case happened is the per-fault proof that [ADR-0204] declined, and they could not join its fault sequence, which runs in native mode and rescales through savepoint upgrades.
The IT above keeps the case, and the Pub/Sub fault sequence runs with the setting on, so every such run checks that the ledger suppresses nothing the restored checkpoint did not cover; the findings keep the interpretation of the revision that produced them.

[ADR-0011]: 0011-the-pubsub-source-is-flip27-streaming-pull-and-readers-checkpoint-no-splits.md
[#2049]: https://github.com/flink-gcp/flink-connector-gcp/issues/2049
[#2056]: https://github.com/flink-gcp/flink-connector-gcp/issues/2056
[#2126]: https://github.com/flink-gcp/flink-connector-gcp/issues/2126
[#2127]: https://github.com/flink-gcp/flink-connector-gcp/issues/2127
[#2240]: https://github.com/flink-gcp/flink-connector-gcp/issues/2240
[#2383]: https://github.com/flink-gcp/flink-connector-gcp/issues/2383
[#2507]: https://github.com/flink-gcp/flink-connector-gcp/issues/2507
[ADR-0204]: 0204-tier3-recovery-trials-tolerate-faults-and-fail-only-on-lost-data.md
