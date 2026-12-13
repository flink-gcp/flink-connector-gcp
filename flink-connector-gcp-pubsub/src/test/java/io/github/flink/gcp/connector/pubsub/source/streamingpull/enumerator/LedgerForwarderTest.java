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

import org.apache.flink.util.InstantiationUtil;

import io.github.flink.gcp.connector.pubsub.source.SubscriptionDestination;
import io.github.flink.gcp.connector.pubsub.source.streamingpull.LedgerBatchEvent;
import io.github.flink.gcp.connector.pubsub.source.streamingpull.SubscriptionSplit;
import io.github.flink.gcp.connector.testutils.LogCapture;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for how {@link LedgerForwarder} bounds what it has in flight. */
class LedgerForwarderTest {

    private static final SubscriptionDestination SUB =
            SubscriptionDestination.of("test-project", "subscription-a");

    /** The forwarder's bound on batches in flight; any positive value exercises the same paths. */
    private static final int PLACES = 4;

    /** Larger than half a batch, so that every batch holds exactly one of these. */
    private static final int LARGE = LedgerForwarder.BATCH_BYTES / 2 + 1;

    private final List<Integer> forwarded = new ArrayList<>();

    /** How many batches each subtask had been sent when its forwarding was reported done. */
    private final Map<Integer, Integer> batchesWhenForwarded = new HashMap<>();

    /** The forwarder's clock, in nanoseconds; tests move it by hand. */
    private long nanos;

    @Test
    void smallChunksShareABatch() {
        List<SubscriptionSplit> chunks = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            chunks.add(chunk(i, 1_000));
        }

        assertThat(LedgerForwarder.batches(chunks)).hasSize(1);
        assertThat(LedgerForwarder.batches(chunks).get(0)).isEqualTo(chunks);
    }

    @Test
    void aBatchClosesBeforeItWouldPassTheByteBound() {
        int quarter = LedgerForwarder.BATCH_BYTES / 4;
        List<SubscriptionSplit> chunks = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            chunks.add(chunk(i, quarter));
        }
        chunks.add(chunk(5, 1));

        List<List<SubscriptionSplit>> batches = LedgerForwarder.batches(chunks);

        // Four quarters fill a batch exactly; the fifth and the one-byte chunk go to the next.
        assertThat(batches).hasSize(2);
        assertThat(batches.get(0)).isEqualTo(chunks.subList(0, 4));
        assertThat(batches.get(1)).isEqualTo(chunks.subList(4, 6));
    }

    @Test
    void aBatchClosesAtTheChunkCountBoundHoweverSmallItsChunks() {
        List<SubscriptionSplit> chunks = new ArrayList<>();
        for (int i = 0; i < 2 * LedgerForwarder.MAX_CHUNKS_PER_BATCH + 1; i++) {
            chunks.add(chunk(i, 1));
        }

        List<List<SubscriptionSplit>> batches = LedgerForwarder.batches(chunks);

        assertThat(batches)
                .extracting(List::size)
                .containsExactly(
                        LedgerForwarder.MAX_CHUNKS_PER_BATCH,
                        LedgerForwarder.MAX_CHUNKS_PER_BATCH,
                        1);
    }

    @Test
    void aSerializedBatchStaysFarBelowTheRpcFrameSizeAtTheLongestNames() throws Exception {
        // Pub/Sub's longest project id (30) and subscription id (255), and the longest uid a
        // reader mints. Each chunk is cloned on its own, as the enumerator deserializes each
        // uploaded chunk separately, so the batch shares no string between chunks.
        SubscriptionDestination longest =
                SubscriptionDestination.of("p".repeat(30), "s".repeat(255));
        String uidPrefix = Long.MAX_VALUE + "-" + Integer.MAX_VALUE + "-";
        List<SubscriptionSplit> tiny = new ArrayList<>();
        List<SubscriptionSplit> full = new ArrayList<>();
        for (int i = 0; i < LedgerForwarder.MAX_CHUNKS_PER_BATCH; i++) {
            tiny.add(
                    InstantiationUtil.clone(
                            SubscriptionSplit.ledgerChunk(longest, uidPrefix + i, new byte[24])));
            full.add(
                    InstantiationUtil.clone(
                            SubscriptionSplit.ledgerChunk(
                                    longest,
                                    uidPrefix + i,
                                    new byte
                                            [LedgerForwarder.BATCH_BYTES
                                                    / LedgerForwarder.MAX_CHUNKS_PER_BATCH])));
        }

        for (List<SubscriptionSplit> chunks : List.of(tiny, full)) {
            List<List<SubscriptionSplit>> batches = LedgerForwarder.batches(chunks);
            assertThat(batches).hasSize(1);
            int serialized =
                    InstantiationUtil.serializeObject(new LedgerBatchEvent(0L, batches.get(0)))
                            .length;
            // The default RPC frame is 10 MiB; this leaves room for Flink's own envelope.
            assertThat(serialized).isLessThan(3 * LedgerForwarder.BATCH_BYTES);
        }
    }

    @Test
    void aChunkLargerThanTheBoundOnItsOwnIsOneBatch() {
        SubscriptionSplit large = chunk(0, LedgerForwarder.BATCH_BYTES + 5);

        assertThat(LedgerForwarder.batches(List.of(large))).containsExactly(List.of(large));
    }

    @Test
    void nothingToForwardHandsTheSubtaskItsSplitsAtOnce() {
        FakeSplitEnumeratorContext context = new FakeSplitEnumeratorContext(1);
        LedgerForwarder forwarder = forwarder(context);
        context.registerReader(0);

        forwarder.forward(0, List.of());

        assertThat(forwarded).containsExactly(0);
        assertThat(context.deliveries(0)).isEmpty();
        assertThat(forwarder.isIdle()).isTrue();
    }

    @Test
    void aChunkLargerThanTheBoundTravelsAlone() {
        SubscriptionSplit small1 = chunk(0, 10);
        SubscriptionSplit large = chunk(1, LedgerForwarder.BATCH_BYTES + 5);
        SubscriptionSplit small2 = chunk(2, 10);

        assertThat(LedgerForwarder.batches(List.of(small1, large, small2)))
                .containsExactly(List.of(small1), List.of(large), List.of(small2));
    }

    @Test
    void neverMoreThanTheBoundIsInFlightAndEveryReaderGetsItsWholeLedgerInOrder() {
        int readers = 3 * PLACES + 1;
        List<SubscriptionSplit> chunks = List.of(chunk(0, LARGE), chunk(1, LARGE), chunk(2, LARGE));
        FakeSplitEnumeratorContext context = new FakeSplitEnumeratorContext(readers);
        LedgerForwarder forwarder = forwarder(context);
        for (int subtask = 0; subtask < readers; subtask++) {
            context.registerReader(subtask);
            forwarder.forward(subtask, chunks);
        }

        // The first readers are served at once, the rest wait their turn.
        assertThat(outstanding(context, readers)).isEqualTo(PLACES);
        for (int subtask = 0; subtask < readers; subtask++) {
            assertThat(context.deliveries(subtask)).hasSize(subtask < PLACES ? 1 : 0);
        }

        // Answer the lowest subtask's outstanding batch until nothing is left.
        Map<Integer, Integer> answered = new HashMap<>();
        int rounds = 0;
        while (!forwarder.isIdle()) {
            assertThat(rounds++).isLessThan(readers * chunks.size() + 1);
            int subtask = firstUnanswered(context, readers, answered);
            List<Object> deliveries = context.deliveries(subtask);
            LedgerBatchEvent last = (LedgerBatchEvent) deliveries.get(deliveries.size() - 1);
            answered.merge(subtask, 1, Integer::sum);
            forwarder.processed(subtask, last.transferId());
            // Counted from what the readers were actually sent, not from the forwarder's books.
            int outstanding = 0;
            for (int reader = 0; reader < readers; reader++) {
                int unanswered =
                        context.deliveries(reader).size() - answered.getOrDefault(reader, 0);
                assertThat(unanswered)
                        .as("unanswered batches of subtask %d", reader)
                        .isLessThanOrEqualTo(1);
                outstanding += unanswered;
            }
            assertThat(outstanding).isLessThanOrEqualTo(PLACES);
        }

        for (int subtask = 0; subtask < readers; subtask++) {
            assertThat(chunksSentTo(context, subtask)).isEqualTo(chunks);
            // Handed its splits right after its last batch, not before and not twice.
            assertThat(batchesWhenForwarded.get(subtask)).isEqualTo(chunks.size());
        }
        // Served in the order the readers were handed over, each finishing before a waiting one
        // takes its place.
        assertThat(forwarded)
                .containsExactlyElementsOf(
                        IntStream.range(0, readers).boxed().collect(Collectors.toList()));
    }

    @Test
    void aReportForAnotherTransferSendsNothing() {
        FakeSplitEnumeratorContext context = new FakeSplitEnumeratorContext(1);
        LedgerForwarder forwarder = forwarder(context);
        context.registerReader(0);
        forwarder.forward(0, List.of(chunk(0, LARGE), chunk(1, LARGE)));
        long transfer = ((LedgerBatchEvent) context.deliveries(0).get(0)).transferId();

        forwarder.processed(0, transfer + 1);
        forwarder.processed(1, transfer);

        assertThat(context.deliveries(0)).hasSize(1);
        assertThat(forwarded).isEmpty();
    }

    @Test
    void cancellingAReaderGivesItsPlaceToTheNextOne() {
        int readers = PLACES + 2;
        FakeSplitEnumeratorContext context = new FakeSplitEnumeratorContext(readers);
        LedgerForwarder forwarder = forwarder(context);
        for (int subtask = 0; subtask < readers; subtask++) {
            context.registerReader(subtask);
            forwarder.forward(subtask, List.of(chunk(subtask, LARGE)));
        }
        int firstQueued = PLACES;
        assertThat(context.deliveries(firstQueued)).isEmpty();

        // A queued reader is reset: it is dropped without ever taking a place.
        forwarder.cancel(firstQueued + 1);
        // A served reader is reset with its batch unanswered: its place goes to the next one.
        forwarder.cancel(0);

        assertThat(context.deliveries(firstQueued)).hasSize(1);
        assertThat(forwarder.batchesInFlight()).isEqualTo(PLACES);
        for (int subtask = 1; subtask <= firstQueued; subtask++) {
            forwarder.processed(
                    subtask, ((LedgerBatchEvent) context.deliveries(subtask).get(0)).transferId());
        }
        assertThat(forwarder.isIdle()).isTrue();
        assertThat(context.deliveries(firstQueued + 1)).isEmpty();
    }

    @Test
    void aReaderThatWentAwayWhileQueuedIsSkipped() {
        int readers = PLACES + 2;
        FakeSplitEnumeratorContext context = new FakeSplitEnumeratorContext(readers);
        LedgerForwarder forwarder = forwarder(context);
        for (int subtask = 0; subtask < readers; subtask++) {
            context.registerReader(subtask);
            forwarder.forward(subtask, List.of(chunk(subtask, LARGE)));
        }
        int firstQueued = PLACES;
        context.unregisterReader(firstQueued);

        try (LogCapture capture = LogCapture.of(LedgerForwarder.class, LogCapture.Level.INFO)) {
            forwarder.processed(0, ((LedgerBatchEvent) context.deliveries(0).get(0)).transferId());

            // Sending to it would throw; the next registered reader is served instead.
            assertThat(context.deliveries(firstQueued)).isEmpty();
            assertThat(context.deliveries(firstQueued + 1)).hasSize(1);

            for (int subtask = 1; subtask < readers; subtask++) {
                if (subtask != firstQueued) {
                    answer(context, forwarder, subtask);
                }
            }
            // The summary counts the dropped transfer rather than passing over it.
            assertThat(capture.getMessages())
                    .filteredOn(m -> m.contains("forwarding finished"))
                    .singleElement()
                    .asString()
                    .contains(
                            "over "
                                    + (readers - 1)
                                    + " completed transfer(s), 1 transfer(s) cancelled or dropped");
        }
    }

    @Test
    void aReaderThatWentAwayWithABatchOutstandingKeepsItsPlaceUntilItsReset() {
        int readers = PLACES + 1;
        FakeSplitEnumeratorContext context = new FakeSplitEnumeratorContext(readers);
        LedgerForwarder forwarder = forwarder(context);
        for (int subtask = 0; subtask < readers; subtask++) {
            context.registerReader(subtask);
            forwarder.forward(subtask, List.of(chunk(0, LARGE), chunk(1, LARGE)));
        }
        long transfer = ((LedgerBatchEvent) context.deliveries(0).get(0)).transferId();

        // Flink unregisters a failed reader before it resets the subtask; an answer the failed
        // attempt sent just before then still arrives.
        context.unregisterReader(0);
        forwarder.processed(0, transfer);

        assertThat(context.deliveries(0)).hasSize(1);
        int queued = PLACES;
        assertThat(context.deliveries(queued)).isEmpty();

        forwarder.cancel(0);

        assertThat(context.deliveries(queued)).hasSize(1);
    }

    @Test
    void eachTransferLogsItsWaitAndItsDurationAndTheForwardingLogsASummaryOnceIdle() {
        int readers = PLACES + 1;
        int last = readers - 1;
        FakeSplitEnumeratorContext context = new FakeSplitEnumeratorContext(readers);
        LedgerForwarder forwarder = forwarder(context);
        try (LogCapture capture = LogCapture.of(LedgerForwarder.class, LogCapture.Level.INFO)) {
            for (int subtask = 0; subtask < readers; subtask++) {
                context.registerReader(subtask);
            }
            for (int subtask = 0; subtask < last; subtask++) {
                forwarder.forward(subtask, List.of(chunk(subtask, LARGE)));
            }
            // The last reader is handed over at 2 ms, and waits in the queue.
            advanceMillis(2);
            forwarder.forward(last, List.of(chunk(last, LARGE)));

            // Subtask 0 answers at 10 ms, which gives the last reader its place.
            advanceMillis(8);
            answer(context, forwarder, 0);
            // The others served at once answer at 25 ms; the last one, sent at 10 ms, at 40 ms.
            advanceMillis(15);
            for (int subtask = 1; subtask < last; subtask++) {
                answer(context, forwarder, subtask);
            }
            assertThat(capture.getMessages()).noneMatch(m -> m.contains("forwarding finished"));
            advanceMillis(15);
            answer(context, forwarder, last);

            assertThat(capture.getMessages())
                    .contains(
                            "Forwarded 1 deduplication ledger chunk(s), "
                                    + LARGE
                                    + " bytes in 1 batch(es), to source subtask 0: it waited 0 ms"
                                    + " in the queue, then took 10 ms.",
                            "Forwarded 1 deduplication ledger chunk(s), "
                                    + LARGE
                                    + " bytes in 1 batch(es), to source subtask "
                                    + last
                                    + ": it waited 8 ms in the queue, then took 30 ms.")
                    .containsOnlyOnce(
                            "Deduplication ledger forwarding finished: "
                                    + (long) readers * LARGE
                                    + " bytes in "
                                    + readers
                                    + " batch(es) over "
                                    + readers
                                    + " completed transfer(s), 0 transfer(s) cancelled or dropped"
                                    + " for a failed subtask, 40 ms after the first transfer was"
                                    + " queued; the longest a subtask took to answer a batch was 30"
                                    + " ms.");
        }
    }

    @Test
    void aForwardingThatEndsInACancellationStillLogsItsSummaryAndTheNextOneStartsAfresh() {
        FakeSplitEnumeratorContext context = new FakeSplitEnumeratorContext(2);
        LedgerForwarder forwarder = forwarder(context);
        context.registerReader(0);
        context.registerReader(1);
        try (LogCapture capture = LogCapture.of(LedgerForwarder.class, LogCapture.Level.INFO)) {
            // Nothing to forward opens no period: it logs nothing and times nothing.
            forwarder.forward(1, List.of());
            assertThat(capture.getMessages()).isEmpty();
            advanceMillis(50);

            forwarder.forward(0, List.of(chunk(0, LARGE)));
            advanceMillis(7);
            forwarder.cancel(0);

            advanceMillis(100);
            // Two batches: the second is sent when the first is answered, and its own answer is
            // timed from then, not from the start of the transfer.
            forwarder.forward(1, List.of(chunk(1, LARGE), chunk(2, LARGE)));
            advanceMillis(5);
            answer(context, forwarder, 1);
            advanceMillis(3);
            answer(context, forwarder, 1);

            assertThat(capture.getMessages())
                    .contains(
                            "Forwarded 2 deduplication ledger chunk(s), "
                                    + 2L * LARGE
                                    + " bytes in 2 batch(es), to source subtask 1: it waited 0 ms"
                                    + " in the queue, then took 8 ms.");
            assertThat(capture.getMessages())
                    .filteredOn(m -> m.contains("forwarding finished"))
                    .containsExactly(
                            "Deduplication ledger forwarding finished: 0 bytes in 0 batch(es) over"
                                    + " 0 completed transfer(s), 1 transfer(s) cancelled or dropped"
                                    + " for a failed subtask, 7 ms after the first transfer was"
                                    + " queued; no subtask answered a batch.",
                            "Deduplication ledger forwarding finished: "
                                    + 2L * LARGE
                                    + " bytes in 2 batch(es) over 1 completed transfer(s), 0"
                                    + " transfer(s) cancelled or dropped for a failed subtask, 8 ms"
                                    + " after the first transfer was queued; the longest a subtask"
                                    + " took to answer a batch was 5 ms.");
        }
    }

    @Test
    void rejectsAWindowThatWouldServeNoReader() {
        FakeSplitEnumeratorContext context = new FakeSplitEnumeratorContext(1);

        assertThatThrownBy(() -> new LedgerForwarder(context, subtask -> {}, 0, () -> nanos))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("maxBatchesInFlight must be positive, but was 0");
    }

    private void advanceMillis(long millis) {
        nanos += millis * 1_000_000;
    }

    /** Answers the last batch the subtask was sent, as its reader does. */
    private static void answer(
            FakeSplitEnumeratorContext context, LedgerForwarder forwarder, int subtask) {
        List<Object> deliveries = context.deliveries(subtask);
        forwarder.processed(
                subtask, ((LedgerBatchEvent) deliveries.get(deliveries.size() - 1)).transferId());
    }

    private LedgerForwarder forwarder(FakeSplitEnumeratorContext context) {
        return new LedgerForwarder(
                context,
                subtask -> {
                    forwarded.add(subtask);
                    batchesWhenForwarded.put(subtask, context.deliveries(subtask).size());
                },
                PLACES,
                () -> nanos);
    }

    private static int outstanding(FakeSplitEnumeratorContext context, int readers) {
        int total = 0;
        for (int subtask = 0; subtask < readers; subtask++) {
            total += context.deliveries(subtask).size();
        }
        return total;
    }

    /** The lowest subtask with a batch it has not answered yet. */
    private static int firstUnanswered(
            FakeSplitEnumeratorContext context, int readers, Map<Integer, Integer> answered) {
        Map<Integer, Integer> sent = new HashMap<>();
        for (int subtask = 0; subtask < readers; subtask++) {
            int delivered = context.deliveries(subtask).size();
            if (delivered > answered.getOrDefault(subtask, 0)) {
                return subtask;
            }
            sent.put(subtask, delivered);
        }
        throw new AssertionError(
                "The forwarder is not idle, but every batch it sent was answered; sent "
                        + sent
                        + ", answered "
                        + answered);
    }

    private static List<SubscriptionSplit> chunksSentTo(
            FakeSplitEnumeratorContext context, int subtask) {
        return context.deliveries(subtask).stream()
                .flatMap(event -> ((LedgerBatchEvent) event).chunks().stream())
                .collect(Collectors.toList());
    }

    private static SubscriptionSplit chunk(int index, int bytes) {
        return SubscriptionSplit.ledgerChunk(SUB, "9-0-" + index, new byte[bytes]);
    }
}
