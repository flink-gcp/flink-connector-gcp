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

package io.github.flink.gcp.connector.spanner.source.changestream.reader;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;
import org.apache.flink.util.Collector;

import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerMetricNames;
import io.github.flink.gcp.connector.spanner.source.changestream.ChangeStreamPartitionSplit;
import io.github.flink.gcp.connector.spanner.source.changestream.ChildPartitionsEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;
import io.github.flink.gcp.connector.spanner.source.changestream.Mod;
import io.github.flink.gcp.connector.spanner.source.changestream.ModType;
import io.github.flink.gcp.connector.spanner.source.changestream.PartitionFinishedAckEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.PartitionFinishedEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.PartitionLifecycleState;
import io.github.flink.gcp.connector.spanner.source.changestream.PartitionProgressEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.PartitionsRestoredEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.ReaderPolledEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.SpannerChangeStreamInitializationEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.SpannerChangeStreamRecordFilter;
import io.github.flink.gcp.connector.spanner.source.changestream.SpannerChangeStreamWatermarkEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.ValueCaptureType;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.testutils.FakeSourceReaderContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SpannerChangeStreamReaderTest {

    private static final DatabaseDestination DATABASE = DatabaseDestination.of("p", "i", "d");
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");

    private final MetricListener metrics = new MetricListener();
    private final InternalSourceReaderMetricGroup metricGroup =
            InternalSourceReaderMetricGroup.mock(metrics.getMetricGroup());
    private final FakeSourceReaderContext context = new FakeSourceReaderContext(metricGroup);
    private final ScriptedClient client = new ScriptedClient();
    private SpannerChangeStreamReader<String> reader;

    @AfterEach
    void closeReader() throws Exception {
        if (reader != null) {
            reader.close();
        }
    }

    @Test
    void fillsConcurrentCapacityOneAssignmentAtATimeAndReplacesFinishedQueries() throws Exception {
        reader = reader(2, new SequenceDeserializer());
        reader.start();
        assertThat(context.splitRequests()).isEqualTo(1);

        reader.addSplits(Collections.singletonList(split("a")));
        assertThat(client.openIds()).containsExactly("change-stream-token:a");
        assertThat(context.splitRequests()).isEqualTo(2);

        reader.addSplits(Collections.singletonList(split("b")));
        assertThat(client.openIds())
                .containsExactly("change-stream-token:a", "change-stream-token:b");
        assertThat(context.splitRequests()).isEqualTo(2);
        assertThat(counter("changeStreamQueriesStarted")).isEqualTo(2);
        assertThat(gauge("activeChangeStreamQueries")).isEqualTo(2);

        client.finish("change-stream-token:a");
        assertThat(reader.pollNext(new TrackingOutput<>()))
                .isEqualTo(InputStatus.NOTHING_AVAILABLE);
        assertThat(context.sourceEvents().get(0)).isInstanceOf(PartitionFinishedEvent.class);
        assertThat(context.splitRequests()).isEqualTo(3);
    }

    @Test
    void excessRestoredSplitsStayCheckpointedAndOpenOnlyAsCapacityReturns() throws Exception {
        reader = reader(2, new SequenceDeserializer());
        reader.addSplits(java.util.Arrays.asList(split("a"), split("b"), split("c")));
        reader.start();

        assertThat(client.openIds())
                .containsExactly("change-stream-token:a", "change-stream-token:b");
        assertThat(reader.snapshotState(1))
                .extracting(ChangeStreamPartitionSplit::splitId)
                .containsExactly(
                        "change-stream-token:a", "change-stream-token:b", "change-stream-token:c");
        assertThat(context.splitRequests()).isZero();

        client.finish("change-stream-token:a");
        reader.pollNext(new TrackingOutput<>());

        assertThat(client.openIds())
                .containsExactly(
                        "change-stream-token:a", "change-stream-token:b", "change-stream-token:c");
        assertThat(client.maximumOpen()).isEqualTo(2);
        assertThat(context.splitRequests()).isZero();
        assertThat(gauge("queuedChangeStreamPartitions")).isEqualTo(0);
        assertThat(gauge("activeChangeStreamQueries")).isEqualTo(2);
    }

    @Test
    void restoredSplitsWaitForCoordinatorValidation() throws Exception {
        reader =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, new SequenceDeserializer(), 2, client);
        reader.addSplits(java.util.Arrays.asList(split("a"), split("b")));
        reader.start();

        assertThat(client.openIds()).isEmpty();
        assertThat(context.splitRequests()).isZero();
        assertThat(reader.snapshotState(1))
                .extracting(ChangeStreamPartitionSplit::splitId)
                .containsExactly("change-stream-token:a", "change-stream-token:b");

        reader.handleSourceEvents(new SpannerChangeStreamInitializationEvent(0L, Long.MIN_VALUE));

        assertThat(client.openIds())
                .containsExactly("change-stream-token:a", "change-stream-token:b");
    }

    @Test
    void fallbackInitializationDiscardsReaderRestoredSplitsAndRequestsReplacement()
            throws Exception {
        reader =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, new SequenceDeserializer(), 2, client);
        reader.addSplits(java.util.Arrays.asList(split("a"), split("b")));
        reader.start();

        reader.handleSourceEvents(new SpannerChangeStreamInitializationEvent(1L, Long.MIN_VALUE));

        assertThat(client.openIds()).isEmpty();
        assertThat(reader.snapshotState(1)).isEmpty();
        assertThat(context.splitRequests()).isEqualTo(1);
        assertThat(gauge("queuedChangeStreamPartitions")).isEqualTo(0);
    }

    @Test
    void aFinishedSplitStaysCheckpointedWithItsChildReportsUntilTheCoordinatorAcknowledgesIt()
            throws Exception {
        reader = reader(1, new SequenceDeserializer());
        ChangeStreamPartitionSplit parent = split("a");
        reader.addSplits(Collections.singletonList(parent));
        reader.start();
        TrackingOutput<String> output = new TrackingOutput<>();

        client.record(
                parent.splitId(),
                new SpannerChangeStreamRecord.Data(data("1", START.plusSeconds(1))));
        reader.pollNext(output);
        client.record(
                parent.splitId(),
                new SpannerChangeStreamRecord.Children(
                        START.plusSeconds(2),
                        Collections.singletonList(
                                new SpannerChangeStreamRecord.Child(
                                        "child", Collections.singletonList("a"), false))));
        reader.pollNext(output);
        client.finish(parent.splitId());
        reader.pollNext(output);

        ChildPartitionsEvent forwarded =
                context.sourceEvents().stream()
                        .filter(ChildPartitionsEvent.class::isInstance)
                        .map(ChildPartitionsEvent.class::cast)
                        .findFirst()
                        .orElseThrow(AssertionError::new);
        assertThat(reader.snapshotState(1))
                .singleElement()
                .satisfies(
                        finished -> {
                            assertThat(finished.splitId()).isEqualTo(parent.splitId());
                            assertThat(finished.getLifecycleState())
                                    .isEqualTo(PartitionLifecycleState.FINISHED);
                            assertThat(finished.getFinishReport()).containsExactly(forwarded);
                            // The position stopped before the child-partitions record.
                            assertThat(finished.getCurrentPosition())
                                    .isEqualTo(START.plusSeconds(1));
                        });
        assertThat(client.openIds()).containsExactly(parent.splitId());

        reader.handleSourceEvents(new PartitionFinishedAckEvent(parent.splitId()));

        assertThat(reader.snapshotState(2)).isEmpty();
    }

    @Test
    void aRestoredFinishedSplitIsReportedAgainOnceTheCoordinatorIsInitializedAndNeverReopened()
            throws Exception {
        reader =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, new SequenceDeserializer(), 2, client);
        ChangeStreamPartitionSplit parent = split("a");
        ChildPartitionsEvent forwarded =
                new ChildPartitionsEvent(
                        parent.splitId(),
                        START.plusSeconds(2),
                        Collections.singletonList(
                                new ChildPartitionsEvent.ChildPartition(
                                        "child", Collections.singletonList(parent.splitId()))));
        ChangeStreamPartitionSplit finished =
                parent.withFinishReport(Collections.singletonList(forwarded));
        reader.addSplits(java.util.Arrays.asList(finished, split("b")));
        reader.start();
        // Only the unfinished restored split is named; the finished one reports its finish.
        assertThat(context.sourceEvents())
                .singleElement()
                .isInstanceOfSatisfying(
                        PartitionsRestoredEvent.class,
                        event ->
                                assertThat(event.getSplits())
                                        .extracting(
                                                PartitionsRestoredEvent.RestoredSplit::getSplitId)
                                        .containsExactly("change-stream-token:b"));

        reader.handleSourceEvents(new SpannerChangeStreamInitializationEvent(0L, Long.MIN_VALUE));

        assertThat(context.sourceEvents()).hasSize(3);
        assertThat(context.sourceEvents().get(1)).isEqualTo(forwarded);
        assertThat(context.sourceEvents().get(2))
                .isInstanceOfSatisfying(
                        PartitionFinishedEvent.class,
                        event -> {
                            assertThat(event.getSplitId()).isEqualTo(parent.splitId());
                            // What the earlier attempt emitted is downstream in the restored
                            // checkpoint already, so nothing is in flight for the children to
                            // overtake.
                            assertThat(event.hasEmittedRecords()).isFalse();
                        });
        assertThat(client.openIds()).containsExactly("change-stream-token:b");
        assertThat(reader.snapshotState(1))
                .extracting(ChangeStreamPartitionSplit::splitId)
                .containsExactly("change-stream-token:b", parent.splitId());

        reader.handleSourceEvents(new PartitionFinishedAckEvent(parent.splitId()));

        assertThat(reader.snapshotState(2))
                .extracting(ChangeStreamPartitionSplit::splitId)
                .containsExactly("change-stream-token:b");
    }

    @Test
    void fallbackInitializationAlsoDiscardsRestoredFinishedSplits() throws Exception {
        reader =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, new SequenceDeserializer(), 2, client);
        reader.addSplits(
                Collections.singletonList(
                        split("a")
                                .withFinishReport(Collections.<ChildPartitionsEvent>emptyList())));
        reader.start();

        reader.handleSourceEvents(new SpannerChangeStreamInitializationEvent(1L, Long.MIN_VALUE));

        assertThat(context.sourceEvents()).isEmpty();
        assertThat(reader.snapshotState(1)).isEmpty();
    }

    @Test
    void theOutputFlinkCreatesForARestoredFinishedSplitIsReleasedOnTheFirstPoll() throws Exception {
        reader =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, new SequenceDeserializer(), 2, client);
        ChangeStreamPartitionSplit finished =
                split("a").withFinishReport(Collections.<ChildPartitionsEvent>emptyList());
        reader.addSplits(java.util.Arrays.asList(finished, split("b")));
        reader.start();
        // Flink creates an output for every restored split before the reader's first poll.
        TrackingOutput<String> output =
                TrackingOutput.withFlinkOutputs(finished.splitId(), "change-stream-token:b");
        assertThat(reader.isAvailable()).isDone();

        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);

        assertThat(output.releasedSplits).containsExactly(finished.splitId());
        assertThat(output.watermarks).isEmpty();
        assertThat(reader.isAvailable()).isNotDone();

        long sourceWatermark = START.toEpochMilli();
        reader.handleSourceEvents(new SpannerChangeStreamInitializationEvent(0L, sourceWatermark));
        reader.handleSourceEvents(new PartitionFinishedAckEvent(finished.splitId()));
        reader.pollNext(output);

        assertThat(output.watermarks).containsExactly(sourceWatermark);
        assertThat(output.releasedSplits).containsExactly(finished.splitId());
        assertThat(client.openIds()).containsExactly("change-stream-token:b");
    }

    @Test
    void aFallbackReleasesTheOutputsOfTheRestoredSplitsItDiscards() throws Exception {
        reader =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, new SequenceDeserializer(), 2, client);
        ChangeStreamPartitionSplit finished =
                split("a").withFinishReport(Collections.<ChildPartitionsEvent>emptyList());
        reader.addSplits(java.util.Arrays.asList(finished, split("b")));
        reader.start();
        TrackingOutput<String> output =
                TrackingOutput.withFlinkOutputs(finished.splitId(), "change-stream-token:b");
        reader.pollNext(output);
        output.releasedSplits.clear();
        // Flink waits on this future after a poll that found nothing.
        CompletableFuture<Void> held = reader.isAvailable();
        assertThat(held).isNotDone();

        reader.handleSourceEvents(new SpannerChangeStreamInitializationEvent(1L, Long.MIN_VALUE));

        assertThat(held).isDone();
        reader.pollNext(output);
        assertThat(output.releasedSplits).containsExactly("change-stream-token:b");
    }

    @Test
    void aReplacementUnderARestoredSplitsIdKeepsTheOutputUntilItsOwnFinish() throws Exception {
        reader =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, new SequenceDeserializer(), 1, client);
        ChangeStreamPartitionSplit restored =
                ChangeStreamPartitionSplit.initial(START, null, 2_000)
                        .withLifecycleState(PartitionLifecycleState.RUNNING);
        reader.addSplits(Collections.singletonList(restored));
        reader.start();
        TrackingOutput<String> output = TrackingOutput.withFlinkOutputs(restored.splitId());
        reader.handleSourceEvents(new SpannerChangeStreamInitializationEvent(1L, Long.MIN_VALUE));
        assertThat(context.splitRequests()).isEqualTo(1);

        // The fallback's replacement is a null-token split again, so it has the discarded one's
        // id, and Flink hands it the output it already holds under that id.
        ChangeStreamPartitionSplit replacement =
                ChangeStreamPartitionSplit.initial(START.plusSeconds(10), null, 2_000);
        output.createOutputForSplit(replacement.splitId());
        reader.addSplits(Collections.singletonList(replacement));
        reader.pollNext(output);

        assertThat(output.releasedSplits).isEmpty();
        assertThat(client.openIds()).containsExactly(replacement.splitId());

        client.finish(replacement.splitId());
        reader.pollNext(output);
        reader.pollNext(output);

        assertThat(output.releasedSplits).containsExactly(replacement.splitId());
        assertThat(reader.isAvailable()).isNotDone();
    }

    @Test
    void aQueuedReplacementUnderARestoredSplitsIdKeepsTheOutputUntilItsOwnFinish()
            throws Exception {
        reader =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, new SequenceDeserializer(), 1, client);
        ChangeStreamPartitionSplit restored =
                ChangeStreamPartitionSplit.initial(START, null, 2_000)
                        .withLifecycleState(PartitionLifecycleState.RUNNING);
        reader.addSplits(Collections.singletonList(restored));
        reader.start();
        TrackingOutput<String> output = TrackingOutput.withFlinkOutputs(restored.splitId());
        reader.handleSourceEvents(new SpannerChangeStreamInitializationEvent(1L, Long.MIN_VALUE));

        // Behind another split at capacity, the replacement waits in the queue at the next poll.
        ChangeStreamPartitionSplit replacement =
                ChangeStreamPartitionSplit.initial(START.plusSeconds(10), null, 2_000);
        output.createOutputForSplit("change-stream-token:a");
        output.createOutputForSplit(replacement.splitId());
        reader.addSplits(java.util.Arrays.asList(split("a"), replacement));
        reader.pollNext(output);

        assertThat(output.releasedSplits).isEmpty();
        assertThat(client.openIds()).containsExactly("change-stream-token:a");

        client.finish("change-stream-token:a");
        reader.pollNext(output);
        client.finish(replacement.splitId());
        reader.pollNext(output);
        reader.pollNext(output);

        assertThat(output.releasedSplits)
                .containsExactly("change-stream-token:a", replacement.splitId());
    }

    @Test
    void initializationDropsOnlyTheRestoredSplitsOfAnotherLedgerGeneration() throws Exception {
        // #2409: the coordinator fell back to ledger generation 1; a reader whose checkpoint was
        // taken before it dropped the generation-0 splits restores them beside generation 1's.
        reader =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, new SequenceDeserializer(), 4, client);
        ChangeStreamPartitionSplit staleQueued = split("a");
        ChangeStreamPartitionSplit freshQueued = split("b").withLedgerGeneration(1L);
        ChangeStreamPartitionSplit staleFinished =
                split("c").withFinishReport(Collections.<ChildPartitionsEvent>emptyList());
        ChangeStreamPartitionSplit freshFinished =
                split("d")
                        .withFinishReport(Collections.<ChildPartitionsEvent>emptyList())
                        .withLedgerGeneration(1L);
        reader.addSplits(
                java.util.Arrays.asList(staleQueued, freshQueued, staleFinished, freshFinished));
        reader.start();
        assertThat(context.sourceEvents())
                .singleElement()
                .isInstanceOfSatisfying(
                        PartitionsRestoredEvent.class,
                        event ->
                                assertThat(event.getSplits())
                                        .extracting(
                                                PartitionsRestoredEvent.RestoredSplit::getSplitId,
                                                PartitionsRestoredEvent.RestoredSplit
                                                        ::getLedgerGeneration)
                                        .containsExactly(
                                                org.assertj.core.groups.Tuple.tuple(
                                                        staleQueued.splitId(), 0L),
                                                org.assertj.core.groups.Tuple.tuple(
                                                        freshQueued.splitId(), 1L)));
        TrackingOutput<String> output =
                TrackingOutput.withFlinkOutputs(
                        staleQueued.splitId(),
                        freshQueued.splitId(),
                        staleFinished.splitId(),
                        freshFinished.splitId());

        reader.handleSourceEvents(new SpannerChangeStreamInitializationEvent(1L, Long.MIN_VALUE));

        assertThat(client.openIds()).containsExactly(freshQueued.splitId());
        assertThat(context.sourceEvents())
                .filteredOn(PartitionFinishedEvent.class::isInstance)
                .extracting(event -> ((PartitionFinishedEvent) event).getSplitId())
                .containsExactly(freshFinished.splitId());
        assertThat(reader.snapshotState(1)).containsExactly(freshQueued, freshFinished);
        reader.pollNext(output);
        assertThat(output.releasedSplits)
                .containsExactlyInAnyOrder(
                        staleQueued.splitId(), staleFinished.splitId(), freshFinished.splitId());
    }

    @Test
    void twoRestoredFinishedSplitsUnderOneIdKeepTheCurrentGenerationsInEitherOrder()
            throws Exception {
        // After rescaling, one reader can restore the discarded ledger's finished initial split
        // and the current ledger's, which share an id.
        ChangeStreamPartitionSplit initial =
                ChangeStreamPartitionSplit.initial(START, null, 2_000)
                        .withLifecycleState(PartitionLifecycleState.RUNNING);
        ChildPartitionsEvent staleReport = childReport(initial, "stale-child");
        ChildPartitionsEvent freshReport = childReport(initial, "fresh-child");
        ChangeStreamPartitionSplit stale =
                initial.withFinishReport(Collections.singletonList(staleReport));
        ChangeStreamPartitionSplit fresh =
                initial.withFinishReport(Collections.singletonList(freshReport))
                        .withLedgerGeneration(1L);

        for (List<ChangeStreamPartitionSplit> restored :
                java.util.Arrays.asList(
                        java.util.Arrays.asList(stale, fresh),
                        java.util.Arrays.asList(fresh, stale))) {
            FakeSourceReaderContext attempt = new FakeSourceReaderContext(metricGroup);
            SpannerChangeStreamReader<String> restoredReader =
                    new SpannerChangeStreamReader<>(
                            attempt, DATABASE, new SequenceDeserializer(), 2, new ScriptedClient());
            try {
                restoredReader.addSplits(restored);
                restoredReader.start();
                TrackingOutput<String> output = TrackingOutput.withFlinkOutputs(initial.splitId());
                assertThat(restoredReader.snapshotState(1))
                        .containsExactlyInAnyOrderElementsOf(restored);

                restoredReader.handleSourceEvents(
                        new SpannerChangeStreamInitializationEvent(1L, Long.MIN_VALUE));

                assertThat(attempt.sourceEvents()).hasSize(2);
                assertThat(attempt.sourceEvents().get(0)).isEqualTo(freshReport);
                assertThat(attempt.sourceEvents().get(1))
                        .isInstanceOf(PartitionFinishedEvent.class);
                assertThat(restoredReader.snapshotState(2)).containsExactly(fresh);
                restoredReader.handleSourceEvents(new PartitionFinishedAckEvent(initial.splitId()));
                assertThat(restoredReader.snapshotState(3)).isEmpty();
                restoredReader.pollNext(output);
                restoredReader.pollNext(output);
                assertThat(output.releasedSplits).containsExactly(initial.splitId());
            } finally {
                restoredReader.close();
            }
        }
    }

    @Test
    void aDroppedSplitAndAKeptOneUnderOneIdReleaseTheirSharedOutputOnce() throws Exception {
        ChangeStreamPartitionSplit queued = split("a");
        ChangeStreamPartitionSplit finished =
                split("a").withFinishReport(Collections.<ChildPartitionsEvent>emptyList());
        // The discarded ledger's split queued and the current one's finished, then the reverse,
        // each with and without a poll before the initialization.
        List<List<ChangeStreamPartitionSplit>> cases =
                java.util.Arrays.asList(
                        java.util.Arrays.asList(queued, finished.withLedgerGeneration(1L)),
                        java.util.Arrays.asList(queued.withLedgerGeneration(1L), finished));
        for (int index = 0; index < cases.size(); index++) {
            List<ChangeStreamPartitionSplit> restored = cases.get(index);
            // Only the second case keeps the queued split, whose own finish releases the output.
            boolean keepsQueued = index == 1;
            for (boolean pollFirst : new boolean[] {true, false}) {
                ScriptedClient attemptClient = new ScriptedClient();
                SpannerChangeStreamReader<String> restoredReader =
                        new SpannerChangeStreamReader<>(
                                new FakeSourceReaderContext(metricGroup),
                                DATABASE,
                                new SequenceDeserializer(),
                                2,
                                attemptClient);
                try {
                    restoredReader.addSplits(restored);
                    restoredReader.start();
                    TrackingOutput<String> output =
                            TrackingOutput.withFlinkOutputs(queued.splitId());
                    if (pollFirst) {
                        restoredReader.pollNext(output);
                    }

                    restoredReader.handleSourceEvents(
                            new SpannerChangeStreamInitializationEvent(1L, Long.MIN_VALUE));
                    restoredReader.pollNext(output);
                    assertThat(attemptClient.openIds())
                            .as("restored %s, poll first %s", restored, pollFirst)
                            .isEqualTo(
                                    keepsQueued
                                            ? Collections.singletonList(queued.splitId())
                                            : Collections.emptyList());
                    if (keepsQueued) {
                        assertThat(output.releasedSplits).isEmpty();
                        attemptClient.finish(queued.splitId());
                        restoredReader.pollNext(output);
                        restoredReader.pollNext(output);
                    }

                    assertThat(output.releasedSplits)
                            .as("restored %s, poll first %s", restored, pollFirst)
                            .containsExactly(queued.splitId());
                } finally {
                    restoredReader.close();
                }
            }
        }
    }

    @Test
    void aSnapshotBeforeInitializationReportsItsPositionsUnderTheirGeneration() throws Exception {
        // From Flink 2.1 an unaligned checkpoint can snapshot the restored splits before the
        // initialization drops them, and its completion reports what that snapshot recorded.
        reader =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, new SequenceDeserializer(), 2, client);
        ChangeStreamPartitionSplit stale = split("a");
        reader.addSplits(Collections.singletonList(stale));
        reader.start();
        assertThat(reader.snapshotState(1)).containsExactly(stale);

        reader.handleSourceEvents(new SpannerChangeStreamInitializationEvent(1L, Long.MIN_VALUE));
        reader.notifyCheckpointComplete(1);

        assertThat(client.openIds()).isEmpty();
        assertThat(progressReports())
                .singleElement()
                .satisfies(
                        report ->
                                assertThat(report.getPartitions())
                                        .extracting(
                                                PartitionProgressEvent.Progress
                                                        ::getLedgerGeneration)
                                        .containsExactly(0L));
    }

    private static ChildPartitionsEvent childReport(
            ChangeStreamPartitionSplit parent, String childToken) {
        return new ChildPartitionsEvent(
                parent.splitId(),
                START.plusSeconds(2),
                Collections.singletonList(
                        new ChildPartitionsEvent.ChildPartition(
                                childToken, Collections.singletonList(parent.splitId()))));
    }

    /**
     * A source that a stop-with-savepoint stopped still snapshots but is never polled again, so
     * only the poll after a snapshot may tell the coordinator the reader still runs (#2404); an
     * idle reader wakes for it.
     */
    @Test
    void aSnapshotWakesTheReaderAndOnlyItsNextPollReportsIt() throws Exception {
        reader = reader(2, new SequenceDeserializer());
        reader.start();
        TrackingOutput<String> output = new TrackingOutput<>();
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
        CompletableFuture<Void> idle = reader.isAvailable();
        assertThat(idle).isNotDone();

        reader.snapshotState(1);
        reader.snapshotState(2);

        assertThat(idle).isDone();
        assertThat(reader.isAvailable()).as("asked again before the poll").isDone();
        assertThat(pollReports()).isEmpty();
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
        assertThat(pollReports())
                .extracting(ReaderPolledEvent::getCheckpointId)
                .containsExactly(2L);
        assertThat(reader.isAvailable()).isNotDone();
        reader.pollNext(output);
        assertThat(pollReports()).hasSize(1);
    }

    @Test
    void aCompletedCheckpointReportsThePositionsItsSnapshotRecorded() throws Exception {
        reader = reader(2, new SequenceDeserializer());
        reader.addSplits(Collections.singletonList(split("a")));
        reader.start();
        TrackingOutput<String> output = new TrackingOutput<>();
        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("1", START.plusSeconds(3))));
        reader.pollNext(output);
        reader.snapshotState(1);
        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("2", START.plusSeconds(4))));
        reader.pollNext(output);
        reader.snapshotState(2);

        // Neither 1's nor 2's notification comes; 3 completes, then 2's arrives late.
        reader.notifyCheckpointComplete(3);
        reader.notifyCheckpointComplete(2);
        reader.notifyCheckpointComplete(3);

        List<PartitionProgressEvent> reports = progressReports();
        assertThat(reports).singleElement().satisfies(r -> assertThat(r.isCommitted()).isTrue());
        assertThat(reports.get(0).getPartitions())
                .singleElement()
                .satisfies(
                        p -> {
                            assertThat(p.getSplitId()).isEqualTo("change-stream-token:a");
                            assertThat(p.getCurrentPosition()).isEqualTo(START.plusSeconds(4));
                        });
    }

    @Test
    void anAbortedCheckpointsPositionsAreNeverReported() throws Exception {
        reader = reader(2, new SequenceDeserializer());
        reader.addSplits(Collections.singletonList(split("a")));
        reader.start();
        TrackingOutput<String> output = new TrackingOutput<>();
        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("1", START.plusSeconds(3))));
        reader.pollNext(output);
        reader.snapshotState(1);
        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("2", START.plusSeconds(4))));
        reader.pollNext(output);
        reader.snapshotState(2);

        reader.notifyCheckpointAborted(2);
        reader.notifyCheckpointComplete(3);

        assertThat(progressReports())
                .singleElement()
                .extracting(r -> r.getPartitions().get(0).getCurrentPosition())
                .isEqualTo(START.plusSeconds(3));
    }

    @Test
    void liveProgressIsReportedAtMostOnceASecond() throws Exception {
        java.util.concurrent.atomic.AtomicLong clock = new java.util.concurrent.atomic.AtomicLong();
        reader =
                new SpannerChangeStreamReader<>(
                        context,
                        DATABASE,
                        new SequenceDeserializer(),
                        SpannerChangeStreamRecordFilter.none(),
                        false,
                        1,
                        client,
                        clock::get);
        reader.handleSourceEvents(new SpannerChangeStreamInitializationEvent(0L, Long.MIN_VALUE));
        reader.start();
        reader.addSplits(Collections.singletonList(split("a")));
        TrackingOutput<String> output = new TrackingOutput<>();

        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("1", START.plusSeconds(1))));
        reader.pollNext(output);
        clock.addAndGet(java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(999));
        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("2", START.plusSeconds(2))));
        reader.pollNext(output);
        assertThat(progressReports()).isEmpty();

        clock.addAndGet(java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(1));
        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("3", START.plusSeconds(3))));
        reader.pollNext(output);

        assertThat(progressReports())
                .singleElement()
                .satisfies(
                        r -> {
                            assertThat(r.isCommitted()).isFalse();
                            assertThat(r.getPartitions())
                                    .singleElement()
                                    .extracting(PartitionProgressEvent.Progress::getCurrentPosition)
                                    .isEqualTo(START.plusSeconds(3));
                        });

        // Once a checkpoint completes, the coordinator has committed positions and live ones stop.
        reader.snapshotState(1);
        reader.notifyCheckpointComplete(1);
        clock.addAndGet(java.util.concurrent.TimeUnit.SECONDS.toNanos(5));
        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("4", START.plusSeconds(4))));
        reader.pollNext(output);
        assertThat(progressReports()).filteredOn(r -> !r.isCommitted()).hasSize(1);
    }

    @Test
    void aReaderNamesTheUnfinishedSplitsItRestoredWhenItStarts() throws Exception {
        reader =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, new SequenceDeserializer(), 2, client);
        reader.addSplits(java.util.Arrays.asList(split("a"), split("b")));
        reader.start();
        reader.handleSourceEvents(new SpannerChangeStreamInitializationEvent(0L, Long.MIN_VALUE));
        reader.addSplits(Collections.singletonList(split("c")));

        assertThat(context.sourceEvents())
                .filteredOn(PartitionsRestoredEvent.class::isInstance)
                .singleElement()
                .satisfies(
                        event ->
                                assertThat(((PartitionsRestoredEvent) event).getSplits())
                                        .extracting(
                                                PartitionsRestoredEvent.RestoredSplit::getSplitId)
                                        .containsExactly(
                                                "change-stream-token:a", "change-stream-token:b"));
    }

    private List<PartitionProgressEvent> progressReports() {
        List<PartitionProgressEvent> reports = new ArrayList<>();
        for (SourceEvent event : context.sourceEvents()) {
            if (event instanceof PartitionProgressEvent) {
                reports.add((PartitionProgressEvent) event);
            }
        }
        return reports;
    }

    @Test
    void initializationAndUpdatesEmitOneMonotonicSourceWatermarkFromTheMainOutput()
            throws Exception {
        reader =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, new SequenceDeserializer(), 1, client);
        long initialWatermark = START.toEpochMilli() - 1;
        reader.handleSourceEvents(new SpannerChangeStreamInitializationEvent(0L, initialWatermark));
        reader.start();
        TrackingOutput<String> output = new TrackingOutput<>();

        assertThat(reader.isAvailable()).isCompleted();
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
        assertThat(output.watermarks).containsExactly(initialWatermark);
        assertThat(output.splitWatermarks).isEmpty();
        assertThat(output.mainIdleMarks).isZero();

        long advanced = START.plusSeconds(5).toEpochMilli() - 1;
        reader.handleSourceEvents(new SpannerChangeStreamWatermarkEvent(advanced));
        reader.handleSourceEvents(new SpannerChangeStreamWatermarkEvent(advanced));
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
        assertThat(output.watermarks).containsExactly(initialWatermark, advanced);
        assertThat(output.splitWatermarks).isEmpty();
        assertThat(output.mainIdleMarks).isZero();

        assertThatThrownBy(
                        () ->
                                reader.handleSourceEvents(
                                        new SpannerChangeStreamWatermarkEvent(advanced - 1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("moved backwards");
    }

    @Test
    void rejectsAFrontierUpdateBeforeCoordinatorInitialization() throws Exception {
        reader =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, new SequenceDeserializer(), 1, client);

        assertThatThrownBy(
                        () ->
                                reader.handleSourceEvents(
                                        new SpannerChangeStreamWatermarkEvent(
                                                START.toEpochMilli() - 1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("before initialization");
    }

    @Test
    void oneRecordHandoverPausesUntilTheMailboxDrainsIt() throws Exception {
        reader = reader(1, new SequenceDeserializer());
        reader.addSplits(Collections.singletonList(split("a")));
        reader.start();
        TrackingOutput<String> output = new TrackingOutput<>();

        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("7", START.plusSeconds(1))));

        assertThat(client.resumes("change-stream-token:a")).isZero();
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
        assertThat(output.records).containsExactly("7");
        assertThat(output.timestamps).containsExactly(START.plusSeconds(1).toEpochMilli());
        assertThat(output.recordSplits).containsExactly("change-stream-token:a");
        assertThat(output.mainRecords).isEmpty();
        assertThat(client.resumes("change-stream-token:a")).isEqualTo(1);
        assertThat(reader.snapshotState(1).get(0).getCurrentPosition())
                .isEqualTo(START.plusSeconds(1));
    }

    @Test
    void oneDataChangeCanEmitSeveralRecordsAtItsCommitTimestamp() throws Exception {
        reader = reader(1, new FanOutDeserializer());
        reader.addSplits(Collections.singletonList(split("a")));
        reader.start();
        TrackingOutput<String> output = new TrackingOutput<>();

        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("7", START.plusSeconds(1))));
        reader.pollNext(output);

        assertThat(output.records).containsExactly("before-7", "after-7");
        assertThat(output.timestamps)
                .containsExactly(
                        START.plusSeconds(1).toEpochMilli(), START.plusSeconds(1).toEpochMilli());
        assertThat(counter(SpannerMetricNames.RECORDS_SKIPPED)).isZero();
        assertThat(reader.snapshotState(1).get(0).getCurrentPosition())
                .isEqualTo(START.plusSeconds(1));
    }

    @Test
    void heartbeatReportsProgressBeforeTheCoordinatorAdvancesTheSourceWatermark() throws Exception {
        reader = reader(1, new SequenceDeserializer());
        ChangeStreamPartitionSplit initial =
                ChangeStreamPartitionSplit.initial(START, null, 2_000)
                        .withLifecycleState(PartitionLifecycleState.RUNNING);
        reader.addSplits(Collections.singletonList(initial));
        reader.start();
        TrackingOutput<String> output = new TrackingOutput<>();

        Instant heartbeat = START.plusSeconds(5);
        client.record(initial.splitId(), new SpannerChangeStreamRecord.Heartbeat(heartbeat));
        reader.pollNext(output);
        assertThat(output.watermarks).isEmpty();
        assertThat(output.splitWatermarks).isEmpty();
        assertThat(output.totalIdleMarks()).isZero();

        long sourceWatermark = heartbeat.toEpochMilli() - 1;
        reader.handleSourceEvents(new SpannerChangeStreamWatermarkEvent(sourceWatermark));
        reader.pollNext(output);
        assertThat(output.watermarks).containsExactly(sourceWatermark);
        assertThat(output.splitWatermarks).isEmpty();
        assertThat(output.totalIdleMarks()).isZero();

        client.record(
                initial.splitId(),
                new SpannerChangeStreamRecord.Children(
                        START.plusSeconds(6),
                        Collections.singletonList(
                                new SpannerChangeStreamRecord.Child(
                                        "child", Collections.singletonList("parent"), true))));
        reader.pollNext(output);
        client.finish(initial.splitId());
        reader.pollNext(output);

        assertThat(context.sourceEvents())
                .extracting(SourceEvent::getClass)
                .containsExactly(
                        PartitionsRestoredEvent.class,
                        ChildPartitionsEvent.class,
                        PartitionFinishedEvent.class);
        ChildPartitionsEvent childEvent = (ChildPartitionsEvent) context.sourceEvents().get(1);
        assertThat(childEvent.getChildren().get(0).getParentPartitionIds())
                .containsExactly(
                        ChangeStreamPartitionSplit.INITIAL_PARTITION_ID,
                        ChangeStreamPartitionSplit.idForToken("parent"));
    }

    @Test
    void emptyParentTokensOnInitialSplitNormalizeToInitialParent() throws Exception {
        reader = reader(1, new SequenceDeserializer());
        ChangeStreamPartitionSplit initial =
                ChangeStreamPartitionSplit.initial(START, null, 2_000)
                        .withLifecycleState(PartitionLifecycleState.RUNNING);
        reader.addSplits(Collections.singletonList(initial));
        reader.start();

        client.record(
                initial.splitId(),
                new SpannerChangeStreamRecord.Children(
                        START.plusSeconds(1),
                        Collections.singletonList(
                                new SpannerChangeStreamRecord.Child(
                                        "child", Collections.emptyList(), false))));
        reader.pollNext(new TrackingOutput<>());

        ChildPartitionsEvent childEvent = (ChildPartitionsEvent) context.sourceEvents().get(1);
        assertThat(childEvent.getChildren().get(0).getParentPartitionIds())
                .containsExactly(ChangeStreamPartitionSplit.INITIAL_PARTITION_ID);
    }

    @Test
    void emptyParentTokensOnTokenSplitRemainInvalid() throws Exception {
        reader = reader(1, new SequenceDeserializer());
        ChangeStreamPartitionSplit parent = split("a");
        reader.addSplits(Collections.singletonList(parent));
        reader.start();

        client.record(
                parent.splitId(),
                new SpannerChangeStreamRecord.Children(
                        START.plusSeconds(1),
                        Collections.singletonList(
                                new SpannerChangeStreamRecord.Child(
                                        "child", Collections.emptyList(), false))));

        assertThatThrownBy(() -> reader.pollNext(new TrackingOutput<>()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("parentPartitionIds must not be empty");
    }

    @Test
    void theFinishedEventSaysWhetherTheSplitEmittedARecord() throws Exception {
        // The coordinator holds a finished partition's children only when something of the
        // partition is downstream to be overtaken.
        reader = reader(2, new FirstOnlyDeserializer());
        reader.addSplits(Collections.singletonList(split("a")));
        reader.addSplits(Collections.singletonList(split("b")));
        reader.start();
        TrackingOutput<String> output = new TrackingOutput<>();

        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("1", START.plusSeconds(3))));
        reader.pollNext(output);
        client.finish("change-stream-token:a");
        reader.pollNext(output);
        client.record(
                "change-stream-token:b",
                new SpannerChangeStreamRecord.Data(data("2", START.plusSeconds(4))));
        reader.pollNext(output);
        client.finish("change-stream-token:b");
        reader.pollNext(output);

        assertThat(output.records).containsExactly("1");
        assertThat(context.sourceEvents())
                .filteredOn(PartitionFinishedEvent.class::isInstance)
                .map(PartitionFinishedEvent.class::cast)
                .extracting(finished -> finished.getSplitId() + "=" + finished.hasEmittedRecords())
                .containsExactly("change-stream-token:a=true", "change-stream-token:b=false");
    }

    @Test
    void zeroEmissionsAfterOutputSkipButStillCheckpointProgress() throws Exception {
        reader = reader(1, new FirstOnlyDeserializer());
        reader.addSplits(Collections.singletonList(split("a")));
        reader.start();
        TrackingOutput<String> output = new TrackingOutput<>();

        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("1", START.plusSeconds(3))));
        reader.pollNext(output);
        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("2", START.plusSeconds(4))));
        reader.pollNext(output);

        assertThat(output.records).containsExactly("1");
        assertThat(output.timestamps).containsExactly(START.plusSeconds(3).toEpochMilli());
        assertThat(
                        metrics.getCounter(SpannerMetricNames.RECORDS_SKIPPED)
                                .orElseThrow(AssertionError::new)
                                .getCount())
                .isEqualTo(1);
        assertThat(reader.snapshotState(1).get(0).getCurrentPosition())
                .isEqualTo(START.plusSeconds(4));
    }

    @Test
    void deserializerFailureDoesNotAdvanceSplitProgress() throws Exception {
        reader = reader(1, new FailingAfterEmitDeserializer());
        reader.addSplits(Collections.singletonList(split("a")));
        reader.start();
        TrackingOutput<String> output = new TrackingOutput<>();

        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("1", START.plusSeconds(4))));
        assertThatThrownBy(() -> reader.pollNext(output))
                .isInstanceOf(IOException.class)
                .hasMessage("broken deserializer");
        assertThat(output.records).containsExactly("partial-1");
        assertThat(reader.snapshotState(1).get(0).getCurrentPosition()).isEqualTo(START);
        assertThat(context.sourceEvents())
                .noneMatch(event -> event instanceof PartitionProgressEvent);
        assertThat(counter(SpannerMetricNames.RECORDS_SKIPPED)).isZero();
    }

    @Test
    void downstreamFailureDoesNotAdvanceSplitProgress() throws Exception {
        reader = reader(1, new SequenceDeserializer());
        reader.addSplits(Collections.singletonList(split("a")));
        reader.start();
        TrackingOutput<String> output = new TrackingOutput<>();
        output.failOnCollect(new IllegalStateException("downstream"));

        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("1", START.plusSeconds(4))));
        assertThatThrownBy(() -> reader.pollNext(output))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("downstream");

        assertThat(output.records).isEmpty();
        assertThat(reader.snapshotState(1).get(0).getCurrentPosition()).isEqualTo(START);
        assertThat(context.sourceEvents())
                .noneMatch(event -> event instanceof PartitionProgressEvent);
        assertThat(counter(SpannerMetricNames.RECORDS_SKIPPED)).isZero();
    }

    @Test
    void refusesACollectorUsedAfterItsDeserializeCall() throws Exception {
        AtomicReference<Collector<String>> retained = new AtomicReference<>();
        AtomicInteger calls = new AtomicInteger();
        reader =
                reader(
                        1,
                        new SpannerChangeStreamDeserializationSchema<String>() {
                            @Override
                            public void deserialize(
                                    DataChangeRecord record, Collector<String> out) {
                                if (calls.getAndIncrement() == 0) {
                                    retained.set(out);
                                } else {
                                    retained.get().collect("late");
                                }
                            }

                            @Override
                            public TypeInformation<String> getProducedType() {
                                return TypeInformation.of(String.class);
                            }
                        });
        reader.addSplits(Collections.singletonList(split("a")));
        reader.start();
        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("1", START.plusSeconds(4))));
        reader.pollNext(new TrackingOutput<>());

        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("2", START.plusSeconds(5))));
        assertThatThrownBy(() -> reader.pollNext(new TrackingOutput<>()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("only during its synchronous deserialize call");
    }

    @Test
    void rejectsANullCollectedRecordWithoutAdvancingSplitProgress() throws Exception {
        reader =
                reader(
                        1,
                        new SpannerChangeStreamDeserializationSchema<String>() {
                            @Override
                            public void deserialize(
                                    DataChangeRecord record, Collector<String> out) {
                                out.collect(null);
                            }

                            @Override
                            public TypeInformation<String> getProducedType() {
                                return TypeInformation.of(String.class);
                            }
                        });
        reader.addSplits(Collections.singletonList(split("a")));
        reader.start();
        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("1", START.plusSeconds(4))));

        assertThatThrownBy(() -> reader.pollNext(new TrackingOutput<>()))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("source deserializer must not collect null");
        assertThat(reader.snapshotState(1).get(0).getCurrentPosition()).isEqualTo(START);
        assertThat(context.sourceEvents())
                .noneMatch(event -> event instanceof PartitionProgressEvent);
        assertThat(counter(SpannerMetricNames.RECORDS_SKIPPED)).isZero();
    }

    @Test
    void inactivePathDoesNotInvokeTheFilterAndPreservesMetricsAndProgress() throws Exception {
        RecordingDeserializer deserializer = new RecordingDeserializer();
        reader = reader(1, deserializer, filter(null, null, null, "table\\.secret", true), false);
        reader.addSplits(Collections.singletonList(split("a")));
        reader.start();
        DataChangeRecord original = dataWithSecret("1", START.plusSeconds(4));

        client.record("change-stream-token:a", new SpannerChangeStreamRecord.Data(original));
        TrackingOutput<String> output = new TrackingOutput<>();
        reader.pollNext(output);

        assertThat(output.records).containsExactly("1");
        assertThat(deserializer.records).singleElement().isSameAs(original);
        assertThat(counter("changeStreamRecordsFilteredByTable")).isZero();
        assertThat(counter("changeStreamRecordsSkippedWithoutChange")).isZero();
        assertThat(counter("changeStreamColumnOccurrencesFiltered")).isZero();
        assertThat(counter(SpannerMetricNames.RECORDS_SKIPPED)).isZero();
        assertThat(reader.snapshotState(1).get(0).getCurrentPosition())
                .isEqualTo(START.plusSeconds(4));
        // Progress reaches the coordinator in reports, never per record.
        assertThat(context.sourceEvents())
                .noneMatch(event -> event instanceof PartitionProgressEvent);
    }

    @Test
    void tableFilteringBypassesTheDeserializerButStillCheckpointsProgress() throws Exception {
        RecordingDeserializer deserializer = new RecordingDeserializer();
        reader = reader(1, deserializer, filter("included", null, null, null, false));
        reader.addSplits(Collections.singletonList(split("a")));
        reader.start();

        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("1", START.plusSeconds(4))));
        TrackingOutput<String> output = new TrackingOutput<>();
        reader.pollNext(output);

        assertThat(deserializer.records).isEmpty();
        assertThat(output.records).isEmpty();
        assertThat(counter("changeStreamRecordsFilteredByTable")).isEqualTo(1);
        assertThat(counter("changeStreamRecordsSkippedWithoutChange")).isZero();
        assertThat(counter("changeStreamColumnOccurrencesFiltered")).isZero();
        assertThat(reader.snapshotState(1).get(0).getCurrentPosition())
                .isEqualTo(START.plusSeconds(4));
        // Progress reaches the coordinator in reports, never per record.
        assertThat(context.sourceEvents())
                .noneMatch(event -> event instanceof PartitionProgressEvent);
    }

    @Test
    void columnProjectionReachesTheDeserializerAndCountsRemovedOccurrences() throws Exception {
        RecordingDeserializer deserializer = new RecordingDeserializer();
        reader = reader(1, deserializer, filter(null, null, "table\\.visible", null, false));
        reader.addSplits(Collections.singletonList(split("a")));
        reader.start();

        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(dataWithSecret("1", START.plusSeconds(4))));
        TrackingOutput<String> output = new TrackingOutput<>();
        reader.pollNext(output);

        assertThat(output.records).containsExactly("1");
        assertThat(deserializer.records).singleElement().satisfies(this::assertEmptyProjection);
        assertThat(counter("changeStreamColumnOccurrencesFiltered")).isEqualTo(2);
        assertThat(counter("changeStreamRecordsSkippedWithoutChange")).isZero();
        assertThat(counter(SpannerMetricNames.RECORDS_SKIPPED)).isZero();
    }

    @Test
    void optInSkipsAnEmptyProjectionWithoutUsingTheDeserializerSkipMetric() throws Exception {
        RecordingDeserializer deserializer = new RecordingDeserializer();
        reader = reader(1, deserializer, filter(null, null, "table\\.visible", null, true));
        reader.addSplits(Collections.singletonList(split("a")));
        reader.start();

        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(dataWithSecret("1", START.plusSeconds(4))));
        TrackingOutput<String> output = new TrackingOutput<>();
        reader.pollNext(output);

        assertThat(output.records).isEmpty();
        assertThat(deserializer.records).isEmpty();
        assertThat(counter("changeStreamRecordsSkippedWithoutChange")).isEqualTo(1);
        assertThat(counter("changeStreamColumnOccurrencesFiltered")).isZero();
        assertThat(counter(SpannerMetricNames.RECORDS_SKIPPED)).isZero();
        assertThat(reader.snapshotState(1).get(0).getCurrentPosition())
                .isEqualTo(START.plusSeconds(4));
    }

    @Test
    void restoredProgressIsUnchangedWhileTheNewReaderUsesChangedFilters() throws Exception {
        MetricListener firstMetrics = new MetricListener();
        InternalSourceReaderMetricGroup firstMetricGroup =
                InternalSourceReaderMetricGroup.mock(firstMetrics.getMetricGroup());
        FakeSourceReaderContext firstContext = new FakeSourceReaderContext(firstMetricGroup);
        ScriptedClient firstClient = new ScriptedClient();
        SpannerChangeStreamReader<String> firstReader =
                new SpannerChangeStreamReader<>(
                        firstContext,
                        DATABASE,
                        new RecordingDeserializer(),
                        filter("other", null, null, null, false),
                        1,
                        firstClient);
        firstReader.handleSourceEvents(
                new SpannerChangeStreamInitializationEvent(0L, Long.MIN_VALUE));
        firstReader.addSplits(Collections.singletonList(split("a")));
        firstReader.start();
        firstClient.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("1", START.plusSeconds(4))));
        firstReader.pollNext(new TrackingOutput<>());
        List<ChangeStreamPartitionSplit> restored = firstReader.snapshotState(1);
        firstReader.close();

        assertThat(restored)
                .singleElement()
                .satisfies(
                        split ->
                                assertThat(split.getCurrentPosition())
                                        .isEqualTo(START.plusSeconds(4)));

        RecordingDeserializer restoredDeserializer = new RecordingDeserializer();
        reader = reader(1, restoredDeserializer, filter("table", null, null, null, false));
        reader.addSplits(restored);
        reader.start();
        client.record(
                "change-stream-token:a",
                new SpannerChangeStreamRecord.Data(data("2", START.plusSeconds(5))));
        TrackingOutput<String> output = new TrackingOutput<>();
        reader.pollNext(output);

        assertThat(output.records).containsExactly("2");
        assertThat(restoredDeserializer.records)
                .extracting(DataChangeRecord::getRecordSequence)
                .containsExactly("2");
        assertThat(reader.snapshotState(2).get(0).getCurrentPosition())
                .isEqualTo(START.plusSeconds(5));
    }

    @Test
    void queryFailureFailsTheTaskWithoutFinishingOrDroppingTheSplit() throws Exception {
        reader = reader(1, new SequenceDeserializer());
        reader.addSplits(Collections.singletonList(split("a")));
        reader.start();
        client.fail("change-stream-token:a", new IOException("broken stream"));

        assertThatThrownBy(() -> reader.pollNext(new TrackingOutput<>()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("change-stream-token:a")
                .hasMessageNotContaining("change stream was created")
                .hasRootCauseMessage("broken stream");
        assertThat(reader.snapshotState(1))
                .extracting(ChangeStreamPartitionSplit::splitId)
                .containsExactly("change-stream-token:a");
        assertThat(context.sourceEvents())
                .noneMatch(event -> event instanceof PartitionFinishedEvent);
        assertThat(gauge("activeChangeStreamQueries")).isEqualTo(0);
    }

    @Test
    void initialQueryFailureAddsStartPositionGuidanceWithoutClassifyingTheCause() throws Exception {
        reader = reader(1, new SequenceDeserializer());
        ChangeStreamPartitionSplit initial =
                ChangeStreamPartitionSplit.initial(START, null, 2_000)
                        .withLifecycleState(PartitionLifecycleState.RUNNING);
        reader.addSplits(Collections.singletonList(initial));
        reader.start();
        client.fail(initial.splitId(), new IOException("vendor wording may change"));

        assertThatThrownBy(() -> reader.pollNext(new TrackingOutput<>()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining(initial.splitId())
                .hasMessageContaining(START.toString())
                .hasMessageContaining("within retention")
                .hasMessageContaining("at or after the change stream was created")
                .hasMessageContaining("StartPosition.latest()")
                .hasRootCauseMessage("vendor wording may change");
        assertThat(reader.snapshotState(1)).containsExactly(initial);
    }

    @Test
    void boundedCompletionEndsOnlyAfterEveryAssignedQueryFinishes() throws Exception {
        reader = reader(2, new SequenceDeserializer());
        reader.addSplits(java.util.Arrays.asList(split("a"), split("b")));
        reader.start();
        reader.notifyNoMoreSplits();
        TrackingOutput<String> output = new TrackingOutput<>();

        client.finish("change-stream-token:a");
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
        client.finish("change-stream-token:b");
        reader.handleSourceEvents(new PartitionFinishedAckEvent("change-stream-token:a"));
        // The coordinator acknowledges every finish before it signals that no splits remain.
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
        java.util.concurrent.CompletableFuture<Void> waiting = reader.isAvailable();
        assertThat(waiting).isNotCompleted();
        reader.handleSourceEvents(new PartitionFinishedAckEvent("change-stream-token:b"));
        // The last acknowledgement wakes the mailbox that waits on the earlier future.
        assertThat(waiting).isCompleted();
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.END_OF_INPUT);
    }

    /**
     * It needs nothing more, and under a HybridSource the next source's coordinator would get it.
     */
    @Test
    void aReaderThatReadAllItsInputReportsNoPoll() throws Exception {
        reader = reader(2, new SequenceDeserializer());
        reader.start();
        reader.notifyNoMoreSplits();
        TrackingOutput<String> output = new TrackingOutput<>();
        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.END_OF_INPUT);

        reader.snapshotState(1L);

        assertThat(reader.pollNext(output)).isEqualTo(InputStatus.END_OF_INPUT);
        assertThat(pollReports()).isEmpty();
    }

    private List<ReaderPolledEvent> pollReports() {
        List<ReaderPolledEvent> reports = new java.util.ArrayList<>();
        for (SourceEvent event : context.sourceEvents()) {
            if (event instanceof ReaderPolledEvent) {
                reports.add((ReaderPolledEvent) event);
            }
        }
        return reports;
    }

    private SpannerChangeStreamReader<String> reader(
            int maximum, SpannerChangeStreamDeserializationSchema<String> deserializer) {
        SpannerChangeStreamReader<String> created =
                new SpannerChangeStreamReader<>(context, DATABASE, deserializer, maximum, client);
        created.handleSourceEvents(new SpannerChangeStreamInitializationEvent(0L, Long.MIN_VALUE));
        return created;
    }

    private SpannerChangeStreamReader<String> reader(
            int maximum,
            SpannerChangeStreamDeserializationSchema<String> deserializer,
            SpannerChangeStreamRecordFilter filter) {
        SpannerChangeStreamReader<String> created =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, deserializer, filter, maximum, client);
        created.handleSourceEvents(new SpannerChangeStreamInitializationEvent(0L, Long.MIN_VALUE));
        return created;
    }

    private SpannerChangeStreamReader<String> reader(
            int maximum,
            SpannerChangeStreamDeserializationSchema<String> deserializer,
            SpannerChangeStreamRecordFilter filter,
            boolean filtersActive) {
        SpannerChangeStreamReader<String> created =
                new SpannerChangeStreamReader<>(
                        context, DATABASE, deserializer, filter, filtersActive, maximum, client);
        created.handleSourceEvents(new SpannerChangeStreamInitializationEvent(0L, Long.MIN_VALUE));
        return created;
    }

    private void assertEmptyProjection(DataChangeRecord record) {
        assertThat(record.getColumnTypes())
                .extracting(DataChangeRecord.ColumnType::getName)
                .containsExactly("id");
        assertThat(record.getMods().get(0).getKeysJson()).isEqualTo("{\"id\":1}");
        assertThat(record.getMods().get(0).getNewValuesJson()).contains("{}");
    }

    private long counter(String name) {
        return metrics.getCounter(name).orElseThrow(AssertionError::new).getCount();
    }

    private Object gauge(String name) {
        return metrics.getGauge(name).orElseThrow(AssertionError::new).getValue();
    }

    private static ChangeStreamPartitionSplit split(String token) {
        return new ChangeStreamPartitionSplit(
                token,
                Collections.singletonList(ChangeStreamPartitionSplit.INITIAL_PARTITION_ID),
                START,
                null,
                2_000,
                START,
                PartitionLifecycleState.RUNNING,
                START);
    }

    private static DataChangeRecord data(String sequence, Instant timestamp) {
        return DataChangeRecord.builder()
                .commitTimestamp(timestamp)
                .recordSequence(sequence)
                .serverTransactionId("tx")
                .lastRecordInTransactionInPartition(true)
                .tableName("table")
                .columnTypes(
                        Collections.singletonList(
                                new DataChangeRecord.ColumnType(
                                        "id", "{\"code\":\"INT64\"}", true, 1)))
                .mods(Collections.singletonList(new Mod("{\"id\":1}", "{}", null)))
                .modType(ModType.UPDATE)
                .valueCaptureType(ValueCaptureType.NEW_VALUES)
                .numberOfRecordsInTransaction(1)
                .numberOfPartitionsInTransaction(1)
                .transactionTag("")
                .systemTransaction(false)
                .build();
    }

    private static DataChangeRecord dataWithSecret(String sequence, Instant timestamp) {
        return DataChangeRecord.builder()
                .commitTimestamp(timestamp)
                .recordSequence(sequence)
                .serverTransactionId("tx")
                .lastRecordInTransactionInPartition(true)
                .tableName("table")
                .columnTypes(
                        java.util.Arrays.asList(
                                new DataChangeRecord.ColumnType(
                                        "id", "{\"code\":\"INT64\"}", true, 1),
                                new DataChangeRecord.ColumnType(
                                        "secret", "{\"code\":\"STRING\"}", false, 2)))
                .mods(
                        Collections.singletonList(
                                new Mod("{\"id\":1}", "{\"secret\":\"hidden\"}", null)))
                .modType(ModType.UPDATE)
                .valueCaptureType(ValueCaptureType.NEW_VALUES)
                .numberOfRecordsInTransaction(1)
                .numberOfPartitionsInTransaction(1)
                .transactionTag("")
                .systemTransaction(false)
                .build();
    }

    private static SpannerChangeStreamRecordFilter filter(
            String tableInclude,
            String tableExclude,
            String columnInclude,
            String columnExclude,
            boolean skip) {
        return new SpannerChangeStreamRecordFilter(
                patterns(tableInclude),
                patterns(tableExclude),
                patterns(columnInclude),
                patterns(columnExclude),
                skip);
    }

    private static List<Pattern> patterns(String expression) {
        return expression == null
                ? Collections.emptyList()
                : Collections.singletonList(Pattern.compile(expression));
    }

    private static final class SequenceDeserializer
            implements SpannerChangeStreamDeserializationSchema<String> {

        private static final long serialVersionUID = 1L;

        @Override
        public void deserialize(DataChangeRecord record, Collector<String> out) {
            out.collect(record.getRecordSequence());
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return TypeInformation.of(String.class);
        }
    }

    private static final class FirstOnlyDeserializer
            implements SpannerChangeStreamDeserializationSchema<String> {

        private static final long serialVersionUID = 1L;
        private boolean emitted;

        @Override
        public void deserialize(DataChangeRecord record, Collector<String> out) {
            if (!emitted) {
                out.collect(record.getRecordSequence());
                emitted = true;
            }
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return TypeInformation.of(String.class);
        }
    }

    private static final class FanOutDeserializer
            implements SpannerChangeStreamDeserializationSchema<String> {

        private static final long serialVersionUID = 1L;

        @Override
        public void deserialize(DataChangeRecord record, Collector<String> out) {
            out.collect("before-" + record.getRecordSequence());
            out.collect("after-" + record.getRecordSequence());
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return TypeInformation.of(String.class);
        }
    }

    private static final class FailingAfterEmitDeserializer
            implements SpannerChangeStreamDeserializationSchema<String> {

        private static final long serialVersionUID = 1L;

        @Override
        public void deserialize(DataChangeRecord record, Collector<String> out) throws IOException {
            out.collect("partial-" + record.getRecordSequence());
            throw new IOException("broken deserializer");
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return TypeInformation.of(String.class);
        }
    }

    private static final class RecordingDeserializer
            implements SpannerChangeStreamDeserializationSchema<String> {

        private static final long serialVersionUID = 1L;

        private final List<DataChangeRecord> records = new ArrayList<>();

        @Override
        public void deserialize(DataChangeRecord record, Collector<String> out) {
            records.add(record);
            out.collect(record.getRecordSequence());
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return TypeInformation.of(String.class);
        }
    }

    private static final class ScriptedClient implements SpannerChangeStreamQueryClient {

        private final Map<String, Query> queries = new LinkedHashMap<>();
        private final List<String> openIds = new ArrayList<>();
        private int open;
        private int maximumOpen;

        @Override
        public QueryHandle open(
                ChangeStreamPartitionSplit split, SpannerChangeStreamQueryListener listener) {
            Query query = new Query(listener);
            queries.put(split.splitId(), query);
            openIds.add(split.splitId());
            open++;
            maximumOpen = Math.max(maximumOpen, open);
            return query;
        }

        List<String> openIds() {
            return openIds;
        }

        int maximumOpen() {
            return maximumOpen;
        }

        int resumes(String splitId) {
            return queries.get(splitId).resumes;
        }

        void record(String splitId, SpannerChangeStreamRecord record) {
            queries.get(splitId).listener.record(record);
        }

        void finish(String splitId) {
            queries.get(splitId).listener.finished();
        }

        void fail(String splitId, Throwable error) {
            queries.get(splitId).listener.failed(error);
        }

        @Override
        public void close() {}

        private final class Query implements QueryHandle {
            private final SpannerChangeStreamQueryListener listener;
            private int resumes;
            private boolean closed;

            private Query(SpannerChangeStreamQueryListener listener) {
                this.listener = listener;
            }

            @Override
            public void resume() {
                resumes++;
            }

            @Override
            public void cancel() {
                close();
            }

            @Override
            public void close() {
                if (!closed) {
                    closed = true;
                    open--;
                }
            }
        }
    }

    private static class TrackingOutput<T> implements ReaderOutput<T> {

        private final List<T> records = new ArrayList<>();
        private final List<Long> timestamps = new ArrayList<>();
        private final List<Long> watermarks = new ArrayList<>();
        private final List<T> mainRecords = new ArrayList<>();
        private final List<String> recordSplits = new ArrayList<>();
        private final Map<String, List<Long>> splitWatermarks = new LinkedHashMap<>();
        private final Map<String, Integer> splitIdleMarks = new LinkedHashMap<>();
        private final List<String> releasedSplits = new ArrayList<>();
        private final Set<String> flinkOutputs = new HashSet<>();
        private boolean releasesOnlyHeldOutputs;
        private int mainIdleMarks;
        private RuntimeException collectFailure;

        /**
         * An output that, like Flink's under a watermark strategy, holds the outputs it created and
         * fails on releasing one it does not hold.
         */
        private static <T> TrackingOutput<T> withFlinkOutputs(String... splitIds) {
            TrackingOutput<T> output = new TrackingOutput<>();
            output.releasesOnlyHeldOutputs = true;
            Collections.addAll(output.flinkOutputs, splitIds);
            return output;
        }

        private void failOnCollect(RuntimeException failure) {
            collectFailure = failure;
        }

        @Override
        public void collect(T record) {
            mainRecords.add(record);
        }

        @Override
        public void collect(T record, long timestamp) {
            mainRecords.add(record);
        }

        private void throwCollectFailure() {
            if (collectFailure != null) {
                throw collectFailure;
            }
        }

        @Override
        public void emitWatermark(Watermark watermark) {
            watermarks.add(watermark.getTimestamp());
        }

        @Override
        public void markIdle() {
            mainIdleMarks++;
        }

        @Override
        public void markActive() {}

        @Override
        public SourceOutput<T> createOutputForSplit(String splitId) {
            flinkOutputs.add(splitId);
            return new TrackingSplitOutput(splitId);
        }

        @Override
        public void releaseOutputForSplit(String splitId) {
            if (!flinkOutputs.remove(splitId) && releasesOnlyHeldOutputs) {
                throw new NullPointerException("No output is held for split " + splitId + ".");
            }
            releasedSplits.add(splitId);
        }

        private int totalIdleMarks() {
            return mainIdleMarks
                    + splitIdleMarks.values().stream().mapToInt(Integer::intValue).sum();
        }

        private final class TrackingSplitOutput implements SourceOutput<T> {

            private final String splitId;

            private TrackingSplitOutput(String splitId) {
                this.splitId = splitId;
            }

            @Override
            public void collect(T record) {
                collect(record, Long.MIN_VALUE);
                timestamps.set(timestamps.size() - 1, null);
            }

            @Override
            public void collect(T record, long timestamp) {
                throwCollectFailure();
                records.add(record);
                timestamps.add(timestamp);
                recordSplits.add(splitId);
            }

            @Override
            public void emitWatermark(Watermark watermark) {
                splitWatermarks
                        .computeIfAbsent(splitId, ignored -> new ArrayList<>())
                        .add(watermark.getTimestamp());
            }

            @Override
            public void markIdle() {
                splitIdleMarks.merge(splitId, 1, Integer::sum);
            }

            @Override
            public void markActive() {}
        }
    }
}
