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

package io.github.flink.gcp.connector.bigtable.source.changestream.enumerator;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.api.connector.source.SupportsIntermediateNoMoreSplits;
import org.apache.flink.connector.base.source.hybrid.HybridSource;
import org.apache.flink.connector.base.source.hybrid.HybridSourceEnumeratorState;
import org.apache.flink.connector.base.source.hybrid.HybridSourceSplit;
import org.apache.flink.connector.base.source.hybrid.SourceReaderFinishedEvent;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;

import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamEnumeratorState;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamEnumeratorStateSerializer;
import io.github.flink.gcp.connector.bigtable.source.changestream.ChangeStreamPartitionSplit;
import io.github.flink.gcp.connector.bigtable.source.changestream.ChangeStreamPartitionSplitSerializer;
import io.github.flink.gcp.connector.bigtable.source.changestream.ReaderCapacityEvent;
import io.github.flink.gcp.connector.bigtable.source.changestream.ReaderPolledEvent;
import io.github.flink.gcp.connector.testutils.FakeSplitEnumeratorContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;

import static io.github.flink.gcp.connector.bigtable.source.changestream.enumerator.BigtableChangeStreamSuccessorHoldTest.LEFT;
import static io.github.flink.gcp.connector.bigtable.source.changestream.enumerator.BigtableChangeStreamSuccessorHoldTest.RIGHT;
import static io.github.flink.gcp.connector.bigtable.source.changestream.enumerator.BigtableChangeStreamSuccessorHoldTest.WHOLE;
import static io.github.flink.gcp.connector.bigtable.source.changestream.enumerator.BigtableChangeStreamSuccessorHoldTest.client;
import static io.github.flink.gcp.connector.bigtable.source.changestream.enumerator.BigtableChangeStreamSuccessorHoldTest.emitted;
import static io.github.flink.gcp.connector.bigtable.source.changestream.enumerator.BigtableChangeStreamSuccessorHoldTest.successor;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The coordinator under Flink's own {@code HybridSourceSplitEnumerator}, which switches to it from
 * an earlier source (#2406).
 */
@Timeout(30)
class BigtableChangeStreamHybridSourceTest {

    @Test
    void aReplacementTheHybridReturnsNothingForCountsNoSplitItsPredecessorWasSent()
            throws Exception {
        HybridContext context = new HybridContext(2);
        SplitEnumerator<HybridSourceSplit, HybridSourceEnumeratorState> hybrid =
                hybrid(context, WHOLE);
        // Reader 0 has two slots. Reader 1 never reports its capacity, so nothing goes beyond the
        // free slots to hide a lost one.
        hybrid.handleSourceEvent(0, new ReaderCapacityEvent(2, 0, 0));
        ChangeStreamPartitionSplit whole = unwrap(context.events.assignedSplits(0).get(0));
        hybrid.handleSourceEvent(0, new ReaderCapacityEvent(1, 1, 1));
        // The partition splits, and once the reader drops the closed parent, it holds both
        // successors: three splits were sent to this attempt, of which it holds two.
        hybrid.handleSourceEvent(
                0, emitted(whole, successor(LEFT, "left"), successor(RIGHT, "right")));
        hybrid.handleSourceEvent(0, new ReaderCapacityEvent(1, 1, 2));
        hybrid.handleSourceEvent(0, new ReaderCapacityEvent(0, 2, 3));
        assertThat(context.events.assignedSplits(0)).hasSize(3);
        hybrid.snapshotState(1);
        hybrid.handleSourceEvent(0, new ReaderPolledEvent(1));
        hybrid.notifyCheckpointComplete(1);

        // Reader 0 fails after checkpoint 1, which holds both successors, so Flink returns
        // nothing and the HybridSource does not call this source's addSplitsBack. The restarted
        // reader restores the successors, so it reports the source before this one finished and
        // catches up at once. A HybridSource starts the reader before adding the restored splits,
        // so it reports its slots free, and then taken by two splits it counts as received.
        context.events.unregisterReader(0);
        hybrid.addSplitsBack(Collections.emptyList(), 0);
        context.events.registerReader(0);
        hybrid.addReader(0);
        hybrid.handleSourceEvent(0, new SourceReaderFinishedEvent(0));
        hybrid.handleSourceEvent(0, new ReaderCapacityEvent(2, 0, 0));
        hybrid.handleSourceEvent(0, new ReaderCapacityEvent(0, 2, 2));
        ChangeStreamPartitionSplit left = unwrap(context.events.assignedSplits(0).get(1));
        assertThat(left.getPartition()).isEqualTo(LEFT);

        // One successor splits again, and the reader frees the closed one's slot.
        hybrid.handleSourceEvent(
                0,
                emitted(
                        left,
                        successor(ByteStringRange.unbounded().endOpen("f"), "low"),
                        successor(ByteStringRange.create("f", "m"), "high")));
        hybrid.handleSourceEvent(0, new ReaderCapacityEvent(1, 1, 2));

        // The predecessor's third send would still count as in flight and leave that slot idle.
        assertThat(context.events.assignedSplits(0)).hasSize(4);
        hybrid.close();
    }

    @Test
    void aCapacityReportDeferredFromAReplacedAttemptIsNotReplayed() throws Exception {
        // A replacement registers without addSplitsBack, as under a HybridSource that returned
        // nothing, while initialization is outstanding.
        FakeSplitEnumeratorContext<ChangeStreamPartitionSplit> context =
                new FakeSplitEnumeratorContext<>(2);
        BigtableChangeStreamSplitEnumerator enumerator =
                new BigtableChangeStreamSplitEnumerator(
                        context,
                        client(LEFT, RIGHT),
                        StartPosition.latest(),
                        null,
                        null,
                        false,
                        false,
                        Clock.systemUTC(),
                        Duration.ZERO,
                        false);
        enumerator.start();
        context.registerReader(0);
        enumerator.addReader(0);
        enumerator.handleSourceEvent(0, new ReaderCapacityEvent(2, 0, 0));
        context.unregisterReader(0);
        context.registerReader(0);
        enumerator.addReader(0);

        // Initialization completes before the replacement reports, so the only report to replay
        // is its predecessor's.
        context.runAsyncCalls();
        assertThat(context.assignedSplits(0)).isEmpty();

        enumerator.handleSourceEvent(0, new ReaderCapacityEvent(2, 0, 0));
        assertThat(context.assignedSplits(0)).hasSize(2);
        enumerator.close();
    }

    /**
     * A hybrid of a finished bounded source and this one over the given partitions, switched to
     * this one.
     */
    private static SplitEnumerator<HybridSourceSplit, HybridSourceEnumeratorState> hybrid(
            HybridContext context, ByteStringRange... partitions) throws Exception {
        SplitEnumerator<HybridSourceSplit, HybridSourceEnumeratorState> hybrid =
                HybridSource.builder(new FinishedSource())
                        .addSource(new ChangeStreamSource(partitions))
                        .build()
                        .createEnumerator(context);
        hybrid.start();
        for (int subtask = 0; subtask < context.currentParallelism(); subtask++) {
            context.events.registerReader(subtask);
            hybrid.addReader(subtask);
            hybrid.handleSourceEvent(subtask, new SourceReaderFinishedEvent(-1));
        }
        for (int subtask = 0; subtask < context.currentParallelism(); subtask++) {
            hybrid.handleSourceEvent(subtask, new SourceReaderFinishedEvent(0));
        }
        context.events.runAsyncCalls();
        return hybrid;
    }

    private static ChangeStreamPartitionSplit unwrap(HybridSourceSplit split) throws Exception {
        return new ChangeStreamPartitionSplitSerializer()
                .deserialize(split.wrappedSplitSerializerVersion(), split.wrappedSplitBytes());
    }

    /**
     * The coordinator context a {@code HybridSource} needs: Flink's own context implements {@link
     * SupportsIntermediateNoMoreSplits} and the backlog status.
     */
    private static final class HybridContext
            implements SplitEnumeratorContext<HybridSourceSplit>, SupportsIntermediateNoMoreSplits {

        private final FakeSplitEnumeratorContext<HybridSourceSplit> events;

        private HybridContext(int parallelism) {
            this.events = new FakeSplitEnumeratorContext<>(parallelism);
        }

        @Override
        public SplitEnumeratorMetricGroup metricGroup() {
            return events.metricGroup();
        }

        @Override
        public void sendEventToSourceReader(int subtaskId, SourceEvent event) {
            events.sendEventToSourceReader(subtaskId, event);
        }

        @Override
        public int currentParallelism() {
            return events.currentParallelism();
        }

        @Override
        public Map<Integer, ReaderInfo> registeredReaders() {
            return events.registeredReaders();
        }

        @Override
        public void assignSplits(SplitsAssignment<HybridSourceSplit> newSplitAssignments) {
            events.assignSplits(newSplitAssignments);
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
            events.signalNoMoreSplits(subtask);
        }

        @Override
        public void signalIntermediateNoMoreSplits(int subtask) {}

        @Override
        public void setIsProcessingBacklog(boolean isProcessingBacklog) {}

        @Override
        public <T> void callAsync(Callable<T> callable, BiConsumer<T, Throwable> handler) {
            events.callAsync(callable, handler);
        }

        @Override
        public <T> void callAsync(
                Callable<T> callable,
                BiConsumer<T, Throwable> handler,
                long initialDelay,
                long period) {
            events.callAsync(callable, handler, initialDelay, period);
        }

        @Override
        public void runInCoordinatorThread(Runnable runnable) {
            events.runInCoordinatorThread(runnable);
        }
    }

    /** This module's change-stream coordinator, as the later source of a hybrid. */
    private static final class ChangeStreamSource
            implements Source<
                    String, ChangeStreamPartitionSplit, BigtableChangeStreamEnumeratorState> {

        private static final long serialVersionUID = 1L;

        private final ByteStringRange[] partitions;

        private ChangeStreamSource(ByteStringRange... partitions) {
            this.partitions = partitions;
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.CONTINUOUS_UNBOUNDED;
        }

        @Override
        public SplitEnumerator<ChangeStreamPartitionSplit, BigtableChangeStreamEnumeratorState>
                createEnumerator(SplitEnumeratorContext<ChangeStreamPartitionSplit> context) {
            return new BigtableChangeStreamSplitEnumerator(
                    context,
                    client(partitions),
                    StartPosition.latest(),
                    null,
                    null,
                    false,
                    false,
                    Clock.systemUTC(),
                    Duration.ZERO,
                    false);
        }

        @Override
        public SplitEnumerator<ChangeStreamPartitionSplit, BigtableChangeStreamEnumeratorState>
                restoreEnumerator(
                        SplitEnumeratorContext<ChangeStreamPartitionSplit> context,
                        BigtableChangeStreamEnumeratorState checkpoint) {
            throw new UnsupportedOperationException();
        }

        @Override
        public SimpleVersionedSerializer<ChangeStreamPartitionSplit> getSplitSerializer() {
            return new ChangeStreamPartitionSplitSerializer();
        }

        @Override
        public SimpleVersionedSerializer<BigtableChangeStreamEnumeratorState>
                getEnumeratorCheckpointSerializer() {
            return new BigtableChangeStreamEnumeratorStateSerializer();
        }

        @Override
        public SourceReader<String, ChangeStreamPartitionSplit> createReader(
                SourceReaderContext readerContext) {
            throw new UnsupportedOperationException();
        }
    }

    /** A bounded source with nothing to read, as the earlier source of a hybrid. */
    private static final class FinishedSource implements Source<String, NoSplit, Boolean> {

        private static final long serialVersionUID = 1L;

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.BOUNDED;
        }

        @Override
        public SplitEnumerator<NoSplit, Boolean> createEnumerator(
                SplitEnumeratorContext<NoSplit> context) {
            return new SplitEnumerator<NoSplit, Boolean>() {
                @Override
                public void start() {}

                @Override
                public void handleSplitRequest(int subtaskId, String requesterHostname) {}

                @Override
                public void addSplitsBack(List<NoSplit> splits, int subtaskId) {}

                @Override
                public void addReader(int subtaskId) {}

                @Override
                public Boolean snapshotState(long checkpointId) {
                    return Boolean.TRUE;
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public SplitEnumerator<NoSplit, Boolean> restoreEnumerator(
                SplitEnumeratorContext<NoSplit> context, Boolean checkpoint) {
            return createEnumerator(context);
        }

        @Override
        public SimpleVersionedSerializer<NoSplit> getSplitSerializer() {
            return new SimpleVersionedSerializer<NoSplit>() {
                @Override
                public int getVersion() {
                    return 1;
                }

                @Override
                public byte[] serialize(NoSplit split) {
                    return new byte[0];
                }

                @Override
                public NoSplit deserialize(int version, byte[] serialized) {
                    return new NoSplit();
                }
            };
        }

        @Override
        public SimpleVersionedSerializer<Boolean> getEnumeratorCheckpointSerializer() {
            return new SimpleVersionedSerializer<Boolean>() {
                @Override
                public int getVersion() {
                    return 1;
                }

                @Override
                public byte[] serialize(Boolean checkpoint) {
                    return new byte[0];
                }

                @Override
                public Boolean deserialize(int version, byte[] serialized) {
                    return Boolean.TRUE;
                }
            };
        }

        @Override
        public SourceReader<String, NoSplit> createReader(SourceReaderContext readerContext) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class NoSplit implements SourceSplit {
        @Override
        public String splitId() {
            return "none";
        }
    }
}
