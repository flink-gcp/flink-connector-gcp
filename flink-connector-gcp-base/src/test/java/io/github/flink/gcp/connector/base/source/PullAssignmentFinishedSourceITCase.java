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

package io.github.flink.gcp.connector.base.source;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource.NumberSequenceSplit;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What Flink calls on the enumerator of a bounded source that had finished before the checkpoint a
 * global failover restores, and that {@link PullAssignmentSplitEnumerator} plans nothing then.
 *
 * <p>Kept as a job rather than left to the unit test, because the unit test assumes what this one
 * measures on every supported Flink version: that the source gets a new enumerator, with no
 * restored state, and that no split request reaches it.
 */
@Timeout(120)
class PullAssignmentFinishedSourceITCase {

    /** Checkpoints to wait for after the bounded task closed, so one records it as finished. */
    private static final int CHECKPOINTS_AFTER_FINISH = 5;

    /** What happened to the bounded source's enumerators, in order. */
    private static final List<String> EVENTS = new CopyOnWriteArrayList<>();

    private static final AtomicInteger CHECKPOINTS = new AtomicInteger();
    private static final CountDownLatch BOUNDED_CLOSED = new CountDownLatch(1);
    private static final CountDownLatch UNBOUNDED_RESTORED = new CountDownLatch(1);

    @Test
    void aFinishedSourceIsNotPlannedAgainAfterAGlobalFailover() throws Exception {
        Configuration configuration = new Configuration();
        // One restart: the injected global failure recovers, anything further fails the test.
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 1);
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ZERO);
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setParallelism(1);
        env.enableCheckpointing(100);
        env.fromSource(new PlannedSource(), WatermarkStrategy.noWatermarks(), "bounded")
                .map(new ClosedSignal())
                .sinkTo(new DiscardingSink<>());
        env.fromSource(new FailingSource(), WatermarkStrategy.noWatermarks(), "unbounded")
                .map(new Throttle())
                .sinkTo(new DiscardingSink<>());

        JobClient client = env.executeAsync();
        // A resource, so that a failure to cancel does not replace the test's own failure.
        try (AutoCloseable cancel = () -> client.cancel().get()) {
            assertThat(UNBOUNDED_RESTORED.await(60, TimeUnit.SECONDS))
                    .as("the job restarted after the deliberate global failure")
                    .isTrue();
            while (Collections.frequency(EVENTS, "started") < 2) {
                // Bounded by the class timeout.
                Thread.sleep(10);
            }
            // Time for a split request, or planning in start(), to show up here.
            Thread.sleep(1000);

            assertThat(EVENTS)
                    .containsExactly("created", "started", "planned", "created", "started");
        }
    }

    /** A bounded source of one split whose enumerator is built on the class under test. */
    private static final class PlannedSource extends NumberSequenceSource {

        private static final long serialVersionUID = 1L;

        private PlannedSource() {
            super(0, 9);
        }

        @Override
        public SplitEnumerator<NumberSequenceSplit, Collection<NumberSequenceSplit>>
                createEnumerator(SplitEnumeratorContext<NumberSequenceSplit> context) {
            EVENTS.add("created");
            return new PlannedEnumerator(context);
        }

        @Override
        public SplitEnumerator<NumberSequenceSplit, Collection<NumberSequenceSplit>>
                restoreEnumerator(
                        SplitEnumeratorContext<NumberSequenceSplit> context,
                        Collection<NumberSequenceSplit> checkpoint) {
            EVENTS.add("restored");
            return new PlannedEnumerator(context);
        }
    }

    private static final class PlannedEnumerator
            extends PullAssignmentSplitEnumerator<
                    NumberSequenceSplit, Collection<NumberSequenceSplit>, NumberSequenceSplit> {

        private PlannedEnumerator(SplitEnumeratorContext<NumberSequenceSplit> context) {
            super(context, () -> {}, "split", "Failed to plan.", "Failed to close.");
        }

        @Override
        protected boolean restore() {
            EVENTS.add("started");
            return false;
        }

        @Override
        protected void onPlanningStarted() {
            // start() would call this right after restore(), on the same thread.
            EVENTS.add("planned");
        }

        @Override
        protected NumberSequenceSplit plan() {
            return new NumberSequenceSplit("0", 0, 9);
        }

        @Override
        protected void onPlanned(NumberSequenceSplit plan) {
            addPlannedSplits(Collections.singletonList(plan));
        }

        @Override
        protected EnumeratorCounters registerCounters(EnumeratorMetrics metrics) {
            return EnumeratorCounters.unregistered();
        }

        @Override
        public Collection<NumberSequenceSplit> snapshotState(long checkpointId) {
            return pendingSplits();
        }
    }

    /** Reports that the bounded source's task has run to its end. */
    private static final class ClosedSignal extends RichMapFunction<Long, Long> {

        private static final long serialVersionUID = 1L;

        @Override
        public Long map(Long value) {
            return value;
        }

        @Override
        public void close() {
            BOUNDED_CLOSED.countDown();
        }
    }

    /** Keeps the unbounded source slow, and reports its second opening. */
    private static final class Throttle extends RichMapFunction<Long, Long> {

        private static final long serialVersionUID = 1L;

        private static final AtomicInteger OPENED = new AtomicInteger();

        @Override
        public void open(OpenContext openContext) {
            if (OPENED.incrementAndGet() == 2) {
                UNBOUNDED_RESTORED.countDown();
            }
        }

        @Override
        public Long map(Long value) throws Exception {
            Thread.sleep(5);
            return value;
        }
    }

    /** An endless source whose coordinator fails the job once the bounded source has finished. */
    private static final class FailingSource extends NumberSequenceSource {

        private static final long serialVersionUID = 1L;

        private FailingSource() {
            super(0, Long.MAX_VALUE);
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.CONTINUOUS_UNBOUNDED;
        }

        @Override
        public SplitEnumerator<NumberSequenceSplit, Collection<NumberSequenceSplit>>
                createEnumerator(SplitEnumeratorContext<NumberSequenceSplit> context) {
            return new FailOnceEnumerator(context, super.createEnumerator(context));
        }
    }

    /** Delegates everything, and throws from a coordinator action, which fails the job globally. */
    private static final class FailOnceEnumerator
            implements SplitEnumerator<NumberSequenceSplit, Collection<NumberSequenceSplit>> {

        private final SplitEnumeratorContext<NumberSequenceSplit> context;
        private final SplitEnumerator<NumberSequenceSplit, Collection<NumberSequenceSplit>>
                delegate;

        private FailOnceEnumerator(
                SplitEnumeratorContext<NumberSequenceSplit> context,
                SplitEnumerator<NumberSequenceSplit, Collection<NumberSequenceSplit>> delegate) {
            this.context = context;
            this.delegate = delegate;
        }

        @Override
        public void start() {
            delegate.start();
        }

        @Override
        public void handleSplitRequest(int subtaskId, String requesterHostname) {
            delegate.handleSplitRequest(subtaskId, requesterHostname);
        }

        @Override
        public void addSplitsBack(List<NumberSequenceSplit> splits, int subtaskId) {
            delegate.addSplitsBack(splits, subtaskId);
        }

        @Override
        public void addReader(int subtaskId) {
            delegate.addReader(subtaskId);
        }

        @Override
        public Collection<NumberSequenceSplit> snapshotState(long checkpointId) throws Exception {
            return delegate.snapshotState(checkpointId);
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            if (BOUNDED_CLOSED.getCount() == 0
                    && CHECKPOINTS.incrementAndGet() == CHECKPOINTS_AFTER_FINISH) {
                context.callAsync(
                        () -> null,
                        (result, error) -> {
                            throw new IllegalStateException("deliberate global failure");
                        });
            }
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }
}
