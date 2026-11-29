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

package io.github.flink.gcp.connector.spanner.source.changestream.enumerator;

import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.spanner.source.changestream.ChangeStreamPartitionSplit;
import io.github.flink.gcp.connector.spanner.source.changestream.ChildPartitionsEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.PartitionLifecycleState;
import io.github.flink.gcp.connector.spanner.source.changestream.PartitionProgressEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.SpannerChangeStreamEnumeratorState;
import io.github.flink.gcp.connector.spanner.source.changestream.SpannerChangeStreamInitializationEvent;
import io.github.flink.gcp.connector.testutils.FakeSplitEnumeratorContext;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;

import static io.github.flink.gcp.connector.spanner.source.changestream.enumerator.SpannerChangeStreamSplitEnumeratorTest.child;
import static io.github.flink.gcp.connector.spanner.source.changestream.enumerator.SpannerChangeStreamSplitEnumeratorTest.configured;
import static io.github.flink.gcp.connector.spanner.source.changestream.enumerator.SpannerChangeStreamSplitEnumeratorTest.context;
import static io.github.flink.gcp.connector.spanner.source.changestream.enumerator.SpannerChangeStreamSplitEnumeratorTest.finishedInitial;
import static io.github.flink.gcp.connector.spanner.source.changestream.enumerator.SpannerChangeStreamSplitEnumeratorTest.initializationEvents;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The ledger generation a whole-ledger fallback starts (#2409): what the coordinator checkpoints
 * and sends, and which reader reports and returned splits it applies.
 */
class SpannerChangeStreamSplitEnumeratorLedgerGenerationTest {

    @Test
    void aFallbackStartsTheNextLedgerGenerationAndKeepsItAfterACompletedCheckpoint()
            throws Exception {
        Instant expired = Instant.now().minus(Duration.ofDays(8));
        ChangeStreamPartitionSplit initial = finishedInitial(expired.minusSeconds(1));
        ChangeStreamPartitionSplit unfinished =
                child("expired", expired, initial.splitId())
                        .withLifecycleState(PartitionLifecycleState.RUNNING);
        SpannerChangeStreamEnumeratorState checkpoint =
                new SpannerChangeStreamEnumeratorState(Arrays.asList(initial, unfinished));
        FakeSplitEnumeratorContext<ChangeStreamPartitionSplit> context = context(2);
        SpannerChangeStreamSplitEnumerator enumerator =
                configured(
                        context,
                        StartPosition.latest(),
                        StartPosition.at(Instant.now().minus(Duration.ofHours(1))),
                        null,
                        checkpoint);
        enumerator.start();
        context.runAsyncCalls();

        // #2409: from Flink 2.1 an unaligned checkpoint can complete with the discarded ledger's
        // splits in a reader's state, so a reader that registers after a completed checkpoint
        // must still learn the generation that tells it to drop them.
        enumerator.snapshotState(1);
        context.unregisterReader(1);
        context.registerReader(1);
        enumerator.addReader(1);
        SpannerChangeStreamEnumeratorState completed = enumerator.snapshotState(2);
        enumerator.notifyCheckpointComplete(2);
        context.unregisterReader(0);
        context.registerReader(0);
        enumerator.addReader(0);

        assertThat(initializationEvents(context, 1))
                .extracting(SpannerChangeStreamInitializationEvent::getLedgerGeneration)
                .containsExactly(1L, 1L);
        assertThat(initializationEvents(context, 0))
                .extracting(SpannerChangeStreamInitializationEvent::getLedgerGeneration)
                .containsExactly(1L, 1L);
        assertThat(completed.getLedgerGeneration()).isEqualTo(1L);
        assertThat(completed.getPartitions())
                .extracting(ChangeStreamPartitionSplit::getLedgerGeneration)
                .containsExactly(1L);
        enumerator.close();
    }

    @Test
    void aValidRestoreKeepsTheLedgerGenerationAndASecondFallbackStartsTheNext() throws Exception {
        Instant retained = Instant.now().minus(Duration.ofHours(2));
        ChangeStreamPartitionSplit running =
                ChangeStreamPartitionSplit.initial(retained, null, 2_000)
                        .withLifecycleState(PartitionLifecycleState.RUNNING)
                        .withLedgerGeneration(1L);
        SpannerChangeStreamEnumeratorState generationOne =
                SpannerChangeStreamEnumeratorState.snapshotOfCoordinatorLedger(
                        Collections.singletonList(running),
                        Collections.<String>emptySet(),
                        null,
                        Long.MIN_VALUE,
                        1L);

        FakeSplitEnumeratorContext<ChangeStreamPartitionSplit> validContext = context(1);
        SpannerChangeStreamSplitEnumerator valid =
                configured(
                        validContext,
                        StartPosition.latest(),
                        StartPosition.latest(),
                        null,
                        generationOne);
        valid.start();
        validContext.runAsyncCalls();
        assertThat(initializationEvents(validContext, 0))
                .extracting(SpannerChangeStreamInitializationEvent::getLedgerGeneration)
                .containsExactly(1L);
        assertThat(valid.snapshotState(1).getLedgerGeneration()).isEqualTo(1L);
        valid.close();

        Instant expired = Instant.now().minus(Duration.ofDays(8));
        SpannerChangeStreamEnumeratorState expiredGenerationOne =
                SpannerChangeStreamEnumeratorState.snapshotOfCoordinatorLedger(
                        Collections.singletonList(
                                ChangeStreamPartitionSplit.initial(expired, null, 2_000)
                                        .withLifecycleState(PartitionLifecycleState.RUNNING)
                                        .withLedgerGeneration(1L)),
                        Collections.<String>emptySet(),
                        null,
                        Long.MIN_VALUE,
                        1L);
        FakeSplitEnumeratorContext<ChangeStreamPartitionSplit> fallbackContext = context(1);
        SpannerChangeStreamSplitEnumerator fallback =
                configured(
                        fallbackContext,
                        StartPosition.latest(),
                        StartPosition.latest(),
                        null,
                        expiredGenerationOne);
        fallback.start();
        fallbackContext.runAsyncCalls();
        assertThat(initializationEvents(fallbackContext, 0))
                .extracting(SpannerChangeStreamInitializationEvent::getLedgerGeneration)
                .containsExactly(2L);
        assertThat(fallback.snapshotState(1).getPartitions())
                .extracting(ChangeStreamPartitionSplit::getLedgerGeneration)
                .containsExactly(2L);
        fallback.close();
    }

    @Test
    void reportsAndReturnsOfADiscardedLedgerGenerationDoNotMoveTheLedger() throws Exception {
        Instant expired = Instant.now().minus(Duration.ofDays(8));
        ChangeStreamPartitionSplit unfinished =
                child("expired", expired, ChangeStreamPartitionSplit.INITIAL_PARTITION_ID)
                        .withLifecycleState(PartitionLifecycleState.RUNNING);
        FakeSplitEnumeratorContext<ChangeStreamPartitionSplit> context = context(1);
        SpannerChangeStreamSplitEnumerator enumerator =
                configured(
                        context,
                        StartPosition.latest(),
                        StartPosition.at(Instant.now().minus(Duration.ofHours(1))),
                        null,
                        new SpannerChangeStreamEnumeratorState(
                                Arrays.asList(
                                        finishedInitial(expired.minusSeconds(1)), unfinished)));
        enumerator.start();
        context.runAsyncCalls();
        enumerator.handleSplitRequest(0, "localhost");
        ChangeStreamPartitionSplit initial = context.assignedSplits(0).get(0);
        Instant ahead = initial.getStartTimestamp().plusSeconds(30);
        Instant fresh = initial.getStartTimestamp().plusSeconds(5);

        // A snapshot that captured the discarded ledger's initial split reports it under the
        // same id when its checkpoint completes; only the current generation's entry applies.
        enumerator.handleSourceEvent(
                0,
                PartitionProgressEvent.committed(
                        Arrays.asList(
                                new PartitionProgressEvent.Progress(
                                        initial.splitId(), ahead, ahead, 0L))));
        assertThat(onlyPartition(enumerator.snapshotState(1)).getCurrentPosition())
                .isEqualTo(initial.getStartTimestamp());
        enumerator.handleSourceEvent(
                0,
                PartitionProgressEvent.committed(
                        Arrays.asList(
                                new PartitionProgressEvent.Progress(
                                        initial.splitId(), fresh, fresh, 1L))));
        assertThat(onlyPartition(enumerator.snapshotState(2)).getCurrentPosition())
                .isEqualTo(fresh);

        enumerator.addSplitsBack(
                Collections.singletonList(
                        initial.withProgress(ahead, ahead).withLedgerGeneration(0L)),
                0);
        assertThat(onlyPartition(enumerator.snapshotState(3)))
                .satisfies(
                        partition -> {
                            assertThat(partition.getCurrentPosition()).isEqualTo(fresh);
                            assertThat(partition.getLifecycleState())
                                    .isEqualTo(PartitionLifecycleState.RUNNING);
                        });
        enumerator.close();
    }

    @Test
    void aChildDiscoveredAfterAFallbackBelongsToTheFallbackLedgerGeneration() throws Exception {
        Instant expired = Instant.now().minus(Duration.ofDays(8));
        FakeSplitEnumeratorContext<ChangeStreamPartitionSplit> context = context(1);
        SpannerChangeStreamSplitEnumerator enumerator =
                configured(
                        context,
                        StartPosition.latest(),
                        StartPosition.at(Instant.now().minus(Duration.ofHours(1))),
                        null,
                        new SpannerChangeStreamEnumeratorState(
                                Collections.singletonList(
                                        ChangeStreamPartitionSplit.initial(expired, null, 2_000)
                                                .withLifecycleState(
                                                        PartitionLifecycleState.RUNNING))));
        enumerator.start();
        context.runAsyncCalls();
        enumerator.handleSplitRequest(0, "localhost");
        ChangeStreamPartitionSplit initial = context.assignedSplits(0).get(0);
        assertThat(initial.getLedgerGeneration()).isEqualTo(1L);

        enumerator.handleSourceEvent(
                0,
                new ChildPartitionsEvent(
                        initial.splitId(),
                        initial.getStartTimestamp().plusSeconds(1),
                        Collections.singletonList(
                                new ChildPartitionsEvent.ChildPartition(
                                        "child", Collections.singletonList(initial.splitId())))));

        assertThat(enumerator.snapshotState(1).getPartitions())
                .extracting(ChangeStreamPartitionSplit::getLedgerGeneration)
                .containsOnly(1L)
                .hasSize(2);
        enumerator.close();
    }

    private static ChangeStreamPartitionSplit onlyPartition(
            SpannerChangeStreamEnumeratorState state) {
        assertThat(state.getPartitions()).hasSize(1);
        return state.getPartitions().get(0);
    }
}
