/*
 * Copyright 2026 The flink-gcp authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.github.flink.gcp.connector.pubsub.source.streamingpull.enumerator;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.pubsub.source.streamingpull.LedgerBatchEvent;
import io.github.flink.gcp.connector.pubsub.source.streamingpull.SubscriptionSplit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntConsumer;
import java.util.function.LongSupplier;

/**
 * Forwards restore-deduplication ledger chunks to readers with a bounded number of batches in
 * flight (#2507).
 *
 * <p>Under {@code OrderingMode.NONE} every reader of a subscription receives the subscription's
 * whole ledger, so a restore forwards the ledger's bytes once per reader. Sent all at once, that
 * volume goes to the TaskManagers through the same RPC gateway as the heartbeat requests with
 * nothing bounding it; in the restore that #2507 reports, heartbeats timed out while it ran and the
 * restore repeated with the same ledger. This class therefore sends each reader its chunks as
 * batches of at most {@code BATCH_BYTES} of payload (a chunk larger than that travels alone) and
 * {@code MAX_CHUNKS_PER_BATCH} chunks, the next only after the reader has reported the previous one
 * processed, and keeps at most {@code maxBatchesInFlight} batches outstanding across all readers.
 * What the forwarding has outstanding is then bounded however large the ledger or the parallelism,
 * which lowers the heartbeats' exposure to it without guaranteeing them anything.
 *
 * <p>Readers are served in the order they were handed over, up to {@code maxBatchesInFlight} at a
 * time, one batch each. A reader's consuming splits follow its last batch on the same ordered
 * gateway, so a reader starts consuming once its own ledger is in place, without waiting for the
 * others.
 *
 * <p>Each finished transfer logs how long its reader waited in the queue and how long its batches
 * then took, and the forwarding logs a summary once nothing is left queued or in flight, with the
 * longest time a reader took to answer a batch; those are what to read before changing the bound.
 *
 * <p>There is no timeout: a batch that never reaches its reader, or a report that never reaches the
 * enumerator, fails the subtask (a lost operator event triggers a failover), and a TaskManager that
 * stops answering is failed by its heartbeat. A global recovery then recreates the enumerator, and
 * this forwarder with it; a regional one resets the subtask, which cancels its transfer through
 * {@link #cancel(int)}.
 *
 * <p>Confined to the coordinator thread.
 */
@Internal
final class LedgerForwarder {

    private static final Logger LOG = LoggerFactory.getLogger(LedgerForwarder.class);

    /**
     * The payload size at which a batch is closed, the same as a reader's chunk size: far below the
     * RPC frame size, and a chunk that is larger on its own travels alone.
     */
    @VisibleForTesting static final int BATCH_BYTES = 1 << 20;

    /**
     * The chunk count at which a batch is closed. Every chunk also carries its subscription and
     * split id, which the event serializes once per chunk, because the enumerator holds each chunk
     * as its own deserialized copy; at Pub/Sub's longest project and subscription names that is
     * about 1 KiB a chunk, so this keeps the envelope near {@code BATCH_BYTES} too, however small
     * the chunks are.
     */
    @VisibleForTesting static final int MAX_CHUNKS_PER_BATCH = 1024;

    private final SplitEnumeratorContext<SubscriptionSplit> context;
    private final IntConsumer onForwarded;
    private final int maxBatchesInFlight;
    private final LongSupplier nanoClock;

    /** Transfers not started yet, in the order they were handed over. */
    private final Deque<Transfer> queued = new ArrayDeque<>();

    /** Started transfers by subtask, each with one batch outstanding. */
    private final Map<Integer, Transfer> inFlight = new LinkedHashMap<>();

    private long nextTransferId;

    /** What the forwarding has done since it was last idle, for the summary it logs then. */
    private Round round;

    /**
     * Creates the forwarder.
     *
     * @param context the enumerator context the batches are sent through
     * @param onForwarded called with a subtask right after its last batch is sent, to hand it its
     *     consuming splits
     * @param maxBatchesInFlight how many batches may be outstanding across all readers of the
     *     source; with one outstanding batch per reader, also how many readers are served at once,
     *     so a TaskManager's connection carries at most one of the source's batches per slot
     * @param nanoClock a monotonic clock in nanoseconds, for the durations it logs
     */
    LedgerForwarder(
            SplitEnumeratorContext<SubscriptionSplit> context,
            IntConsumer onForwarded,
            int maxBatchesInFlight,
            LongSupplier nanoClock) {
        Preconditions.checkArgument(
                maxBatchesInFlight > 0,
                "maxBatchesInFlight must be positive, but was %s",
                maxBatchesInFlight);
        this.context = context;
        this.onForwarded = onForwarded;
        this.maxBatchesInFlight = maxBatchesInFlight;
        this.nanoClock = nanoClock;
    }

    /**
     * Forwards chunks to a registered subtask, then calls {@code onForwarded} for it: at once when
     * there is nothing to forward, otherwise right after its last batch is sent.
     *
     * @param subtaskId the subtask
     * @param chunks the chunks to send, possibly none; kept, not copied, until the transfer ends,
     *     so readers of one subscription can share one list and must not change it
     */
    void forward(int subtaskId, List<SubscriptionSplit> chunks) {
        if (chunks.isEmpty()) {
            onForwarded.accept(subtaskId);
            return;
        }
        long now = nanoClock.getAsLong();
        if (round == null) {
            round = new Round(now);
        }
        queued.add(new Transfer(subtaskId, nextTransferId++, chunks, now));
        pump();
    }

    /**
     * Records that a subtask processed a batch, and sends it the next one, or starts another
     * subtask's transfer once its last batch is processed. A report for a transfer that is not the
     * subtask's current one, such as one from before a reset, is ignored.
     *
     * @param subtaskId the reporting subtask
     * @param transferId the transfer the processed batch belonged to
     */
    void processed(int subtaskId, long transferId) {
        Transfer transfer = inFlight.get(subtaskId);
        if (transfer == null || transfer.id != transferId) {
            return;
        }
        long now = nanoClock.getAsLong();
        round.answers++;
        round.longestAnswerNanos = Math.max(round.longestAnswerNanos, now - transfer.sentNanos);
        if (transfer.sent < transfer.batches.size()) {
            sendNext(transfer);
        } else {
            inFlight.remove(subtaskId);
            round.transfers++;
            round.bytes += transfer.bytes;
            round.batches += transfer.batches.size();
            LOG.info(
                    "Forwarded {} deduplication ledger chunk(s), {} bytes in {} batch(es), to"
                            + " source subtask {}: it waited {} ms in the queue, then took {} ms.",
                    transfer.chunks.size(),
                    transfer.bytes,
                    transfer.batches.size(),
                    subtaskId,
                    millis(transfer.startNanos - transfer.queuedNanos),
                    millis(now - transfer.startNanos));
        }
        pump();
    }

    /**
     * Drops a subtask's transfer, queued or started, because the subtask is being reset; its
     * outstanding batch no longer counts against the bound.
     *
     * @param subtaskId the subtask
     */
    void cancel(int subtaskId) {
        int cancelled = inFlight.remove(subtaskId) != null ? 1 : 0;
        for (Iterator<Transfer> it = queued.iterator(); it.hasNext(); ) {
            if (it.next().subtaskId == subtaskId) {
                it.remove();
                cancelled++;
            }
        }
        if (cancelled > 0) {
            round.cancelled += cancelled;
            LOG.info(
                    "Cancelled the deduplication ledger transfer to source subtask {}, which is"
                            + " being reset.",
                    subtaskId);
            pump();
        }
    }

    /** Returns whether no transfer is queued or in flight. */
    boolean isIdle() {
        return queued.isEmpty() && inFlight.isEmpty();
    }

    @VisibleForTesting
    int batchesInFlight() {
        return inFlight.size();
    }

    /** Returns the chunk list of every transfer not started yet, in queue order. */
    @VisibleForTesting
    List<List<SubscriptionSplit>> queuedChunkLists() {
        List<List<SubscriptionSplit>> lists = new ArrayList<>();
        for (Transfer transfer : queued) {
            lists.add(transfer.chunks);
        }
        return lists;
    }

    private void pump() {
        while (inFlight.size() < maxBatchesInFlight && !queued.isEmpty()) {
            Transfer transfer = queued.poll();
            if (!context.registeredReaders().containsKey(transfer.subtaskId)) {
                // It failed while queued; its reset re-registers it and hands it a new transfer.
                LOG.info(
                        "Source subtask {} is no longer registered; dropping its deduplication"
                                + " ledger transfer.",
                        transfer.subtaskId);
                round.cancelled++;
                continue;
            }
            inFlight.put(transfer.subtaskId, transfer);
            transfer.startNanos = nanoClock.getAsLong();
            // Batched only once started, so the queue holds no more than the shared chunk lists.
            transfer.batches = batches(transfer.chunks);
            transfer.bytes = bytesOf(transfer.chunks);
            sendNext(transfer);
        }
        if (round != null && isIdle()) {
            LOG.info(
                    "Deduplication ledger forwarding finished: {} bytes in {} batch(es) over {}"
                            + " completed transfer(s), {} transfer(s) cancelled or dropped for a"
                            + " failed subtask, {} ms after the first transfer was queued; {}.",
                    round.bytes,
                    round.batches,
                    round.transfers,
                    round.cancelled,
                    millis(nanoClock.getAsLong() - round.startNanos),
                    round.answers == 0
                            ? "no subtask answered a batch"
                            : "the longest a subtask took to answer a batch was "
                                    + millis(round.longestAnswerNanos)
                                    + " ms");
            round = null;
        }
    }

    private void sendNext(Transfer transfer) {
        if (!context.registeredReaders().containsKey(transfer.subtaskId)) {
            // It failed with a batch outstanding, and Flink unregisters a failed reader before it
            // resets the subtask. Until the reset cancels the transfer, the batch keeps its place
            // in the bound.
            return;
        }
        List<SubscriptionSplit> batch = transfer.batches.get(transfer.sent++);
        transfer.sentNanos = nanoClock.getAsLong();
        context.sendEventToSourceReader(
                transfer.subtaskId, new LedgerBatchEvent(transfer.id, batch));
        if (transfer.sent == transfer.batches.size()) {
            onForwarded.accept(transfer.subtaskId);
        }
    }

    /**
     * Groups chunks, in order, into batches of at most {@code MAX_CHUNKS_PER_BATCH} chunks whose
     * payloads stay within {@code BATCH_BYTES}; a chunk larger than that on its own forms a batch
     * alone.
     */
    @VisibleForTesting
    static List<List<SubscriptionSplit>> batches(List<SubscriptionSplit> chunks) {
        List<List<SubscriptionSplit>> batches = new ArrayList<>();
        List<SubscriptionSplit> current = new ArrayList<>();
        long currentBytes = 0;
        for (SubscriptionSplit chunk : chunks) {
            int bytes = chunk.getLedgerChunk().length;
            if (!current.isEmpty()
                    && (currentBytes + bytes > BATCH_BYTES
                            || current.size() == MAX_CHUNKS_PER_BATCH)) {
                batches.add(Collections.unmodifiableList(current));
                current = new ArrayList<>();
                currentBytes = 0;
            }
            current.add(chunk);
            currentBytes += bytes;
        }
        if (!current.isEmpty()) {
            batches.add(Collections.unmodifiableList(current));
        }
        return batches;
    }

    private static long millis(long nanos) {
        return nanos / 1_000_000;
    }

    /** Sums the payload bytes of ledger chunks. */
    static long bytesOf(Iterable<SubscriptionSplit> chunks) {
        long total = 0;
        for (SubscriptionSplit chunk : chunks) {
            total += chunk.getLedgerChunk().length;
        }
        return total;
    }

    private static final class Transfer {
        final int subtaskId;
        final long id;
        final List<SubscriptionSplit> chunks;
        List<List<SubscriptionSplit>> batches = Collections.emptyList();
        long bytes;
        final long queuedNanos;
        int sent;
        long startNanos;
        long sentNanos;

        Transfer(int subtaskId, long id, List<SubscriptionSplit> chunks, long queuedNanos) {
            this.subtaskId = subtaskId;
            this.id = id;
            this.chunks = chunks;
            this.queuedNanos = queuedNanos;
        }
    }

    private static final class Round {
        final long startNanos;
        int transfers;
        int cancelled;
        long bytes;
        long batches;
        long answers;
        long longestAnswerNanos;

        Round(long startNanos) {
            this.startNanos = startNanos;
        }
    }
}
