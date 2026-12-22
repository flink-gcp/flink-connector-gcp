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

import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;
import org.apache.flink.util.FlinkRuntimeException;

import io.github.flink.gcp.connector.testutils.FakeSplitEnumeratorContext;
import io.github.flink.gcp.connector.testutils.LogCapture;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The assignment protocol every pull-assigned source shares.
 *
 * <p>Each case is an invariant a ledger-keeping enumerator breaks quietly — a split handed out
 * twice, a split handed to a subtask that went away, a subtask told there is nothing left and then
 * never served again — rather than the happy path with extras. What a connector adds on top (its
 * planning call, its state, its metric names) is tested in the connector.
 */
class PullAssignmentSplitEnumeratorTest {

    private static final String SPLITS_ASSIGNED = "splitsAssigned";
    private static final String SPLITS_RETURNED = "splitsReturned";
    private static final String PLANS_COMPLETED = "plansCompleted";

    private static final String PLAN_FAILURE_MESSAGE = "Failed to plan the test source.";
    private static final String CLOSE_FAILURE_MESSAGE = "Failed to close the test planner.";
    private static final String AFTER_CLOSE_PLAN_FAILURE =
            "The enumerator's start-up work failed after the enumerator closed, and that close may"
                    + " have caused the failure, so the job is not failed with it: "
                    + PLAN_FAILURE_MESSAGE;
    private static final String UNREPORTED_PLAN_FAILURE =
            PLAN_FAILURE_MESSAGE
                    + " The enumerator closed before it reported the failure, so this is its only"
                    + " trace.";

    @Test
    void parksRequestsThatArriveBeforeThePlanAndServesThemInArrivalOrder() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(2);
        try (TestEnumerator enumerator = enumerator(context, ScriptedPlanner.planning(2))) {
            context.registerReader(0);
            context.registerReader(1);
            enumerator.start();

            enumerator.handleSplitRequest(1, "localhost");
            enumerator.handleSplitRequest(0, "localhost");
            assertThat(context.events()).isEmpty();

            context.runAsyncCalls();

            assertThat(context.events()).containsExactly("assign:1", "assign:0");
        }
    }

    @Test
    void skipsARequestFromASubtaskThatWentAwayWhileItWasParked() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(2);
        try (TestEnumerator enumerator = enumerator(context, ScriptedPlanner.planning(1))) {
            context.registerReader(0);
            enumerator.start();
            enumerator.handleSplitRequest(0, "localhost");
            context.unregisterReader(0);

            context.runAsyncCalls();

            // The fake refuses an assignment to an unregistered subtask; the point is that the
            // enumerator checks first, and that the split stays available for whoever comes back.
            assertThat(context.events()).isEmpty();
            assertThat(enumerator.snapshotState(1L).splits).hasSize(1);
        }
    }

    @Test
    void tellsASubtaskThereAreNoMoreSplitsOnceTheQueueIsEmpty() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(2);
        try (TestEnumerator enumerator = started(context, 1)) {
            context.registerReader(0);
            context.registerReader(1);

            enumerator.handleSplitRequest(0, "localhost");
            enumerator.handleSplitRequest(1, "localhost");

            assertThat(context.readersToldNoMoreSplits()).containsExactly(1);
            assertThat(context.events()).containsExactly("assign:0", "noMoreSplits:1");
        }
    }

    @Test
    void servesAReaderThatWasAlreadyToldThereAreNoMoreSplits() throws Exception {
        // Nothing here records that a reader was told, which is the point: a returned split must be
        // assignable to whoever asks next. (Flink's coordinator does keep such a flag and clears it
        // when the subtask is reset — the reset that also returns the splits — so this enumerator's
        // job is only to not add a second, staler copy of the same fact.)
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(2);
        try (TestEnumerator enumerator = started(context, 1)) {
            context.registerReader(0);
            context.registerReader(1);
            enumerator.handleSplitRequest(0, "localhost");
            enumerator.handleSplitRequest(1, "localhost");
            assertThat(context.readersToldNoMoreSplits()).containsExactly(1);

            enumerator.addSplitsBack(context.assignedSplits(0), 0);
            enumerator.handleSplitRequest(1, "localhost");

            assertThat(context.assignedSplits(1)).hasSize(1);
            assertThat(context.events()).containsExactly("assign:0", "noMoreSplits:1", "assign:1");
        }
    }

    @Test
    void returnsSplitsToTheQueueAndAssignsNothingItself() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(2);
        try (TestEnumerator enumerator = started(context, 2)) {
            context.registerReader(0);
            enumerator.handleSplitRequest(0, "localhost");

            enumerator.addSplitsBack(context.assignedSplits(0), 0);

            assertThat(enumerator.snapshotState(1L).splits).hasSize(2);
            assertThat(context.events()).containsExactly("assign:0");
            assertThat(context.counter(SPLITS_RETURNED)).isEqualTo(1);
        }
    }

    @Test
    void keepsEverySplitInExactlyOnePlaceAcrossFailoverAndReassignment() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(2);
        try (TestEnumerator enumerator = started(context, 4)) {
            context.registerReader(0);
            context.registerReader(1);
            Set<String> handedOut = new HashSet<>();

            enumerator.handleSplitRequest(0, "localhost");
            enumerator.handleSplitRequest(1, "localhost");
            assertThat(enumerator.snapshotState(1L).splits).hasSize(2);

            enumerator.addSplitsBack(context.assignedSplits(0), 0);
            assertThat(enumerator.snapshotState(2L).splits).hasSize(3);

            enumerator.handleSplitRequest(0, "localhost");
            enumerator.handleSplitRequest(0, "localhost");
            enumerator.handleSplitRequest(1, "localhost");
            enumerator.handleSplitRequest(1, "localhost");

            context.assignedSplits(0).forEach(split -> handedOut.add(split.splitId()));
            context.assignedSplits(1).forEach(split -> handedOut.add(split.splitId()));
            assertThat(handedOut).hasSize(4);
            assertThat(enumerator.snapshotState(3L).splits).isEmpty();
            // Five assignments for four splits — the returned one and no other was handed out
            // twice. The distinct set alone would hide a split assigned to two readers at once.
            assertThat(context.events())
                    .filteredOn(event -> event.startsWith("assign:"))
                    .hasSize(5);
            assertThat(context.counter(SPLITS_ASSIGNED)).isEqualTo(5);
        }
    }

    @Test
    void assignsNothingWhenAReaderMerelyRegisters() throws Exception {
        // Assignment is pull-based, so registering is not a request: a reader that gets a split
        // here would get a second one when it then asks for one.
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        try (TestEnumerator enumerator = started(context, 1)) {
            context.registerReader(0);

            enumerator.addReader(0);

            assertThat(context.events()).isEmpty();
            assertThat(enumerator.snapshotState(1L).splits).hasSize(1);
        }
    }

    @Test
    void plansNothingUntilASplitIsRequested() throws Exception {
        // A finished source that Flink restores without enumerator state gets a new enumerator and
        // no request, so whatever start() planned would be planned for nobody.
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        ScriptedPlanner planner = ScriptedPlanner.planning(2);
        try (TestEnumerator enumerator = enumerator(context, planner)) {
            enumerator.start();
            context.registerReader(0);
            enumerator.addReader(0);
            context.runAsyncCalls();

            assertThat(planner.planCalls).isZero();
            assertThat(enumerator.planningStartedCalls).isZero();
            assertThat(enumerator.snapshotState(1L).planned).isFalse();

            enumerator.handleSplitRequest(0, "localhost");
            context.runAsyncCalls();

            assertThat(planner.planCalls).isEqualTo(1);
            assertThat(context.events()).containsExactly("assign:0");
        }
    }

    @Test
    void plansNothingForARequestThatArrivesAfterItWasClosed() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        ScriptedPlanner planner = ScriptedPlanner.planning(1);
        TestEnumerator enumerator = enumerator(context, planner);
        context.registerReader(0);
        enumerator.start();
        enumerator.close();

        enumerator.handleSplitRequest(0, "localhost");
        context.runAsyncCalls();

        assertThat(planner.planCalls).isZero();
        assertThat(enumerator.planningStartedCalls).isZero();
    }

    @Test
    void plansOnceForRequestsThatArriveWhilePlanning() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(2);
        ScriptedPlanner planner = ScriptedPlanner.planning(2);
        try (TestEnumerator enumerator = enumerator(context, planner)) {
            context.registerReader(0);
            context.registerReader(1);
            enumerator.start();

            enumerator.handleSplitRequest(0, "localhost");
            enumerator.handleSplitRequest(1, "localhost");
            context.runAsyncCalls();
            enumerator.handleSplitRequest(0, "localhost");
            context.runAsyncCalls();

            assertThat(planner.planCalls).isEqualTo(1);
            assertThat(enumerator.planningStartedCalls).isEqualTo(1);
            assertThat(context.counter(PLANS_COMPLETED)).isEqualTo(1);
        }
    }

    @Test
    void plansOnceOnAFreshStart() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        ScriptedPlanner planner = ScriptedPlanner.planning(2);
        try (TestEnumerator enumerator = enumerator(context, planner)) {
            context.startAndRequestPlan(enumerator);
            context.runAsyncCalls();

            assertThat(planner.planCalls).isEqualTo(1);
            assertThat(enumerator.planningStartedCalls).isEqualTo(1);
            assertThat(enumerator.snapshotState(1L).planned).isTrue();
            assertThat(context.counter(PLANS_COMPLETED)).isEqualTo(1);
        }
    }

    @Test
    void doesNotPlanWhenAPlanWasRestored() throws Exception {
        // The guard every one-shot plan needs: planning again would describe the source at a
        // second instant, under the split ids the readers are already holding.
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        ScriptedPlanner planner = ScriptedPlanner.planning(2);
        TestState restored = new TestState(true, Collections.singletonList(new TestSplit("7")));
        try (TestEnumerator enumerator = new TestEnumerator(context, planner, restored)) {
            context.registerReader(0);
            context.startAndRequestPlan(enumerator);
            context.runAsyncCalls();
            enumerator.handleSplitRequest(0, "localhost");

            assertThat(planner.planCalls).isZero();
            assertThat(enumerator.planningStartedCalls).isZero();
            assertThat(context.counter(PLANS_COMPLETED)).isZero();
            assertThat(context.assignedSplits(0))
                    .extracting(TestSplit::splitId)
                    .containsExactly("7");
        }
    }

    @Test
    void doesNotPlanWhenTheRestoredPlanIsEmpty() throws Exception {
        // "Planned" is not the same statement as "there is something pending": a plan fully handed
        // out must not be recomputed either.
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        ScriptedPlanner planner = ScriptedPlanner.planning(2);
        TestState restored = new TestState(true, Collections.emptyList());
        try (TestEnumerator enumerator = new TestEnumerator(context, planner, restored)) {
            context.registerReader(0);
            context.startAndRequestPlan(enumerator);
            context.runAsyncCalls();
            enumerator.handleSplitRequest(0, "localhost");

            assertThat(planner.planCalls).isZero();
            assertThat(context.readersToldNoMoreSplits()).containsExactly(0);
        }
    }

    @Test
    void failsTheJobWhenPlanningFails() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        ScriptedPlanner planner =
                ScriptedPlanner.failingWith(new IllegalStateException("permission denied"));
        try (TestEnumerator enumerator = enumerator(context, planner)) {
            context.startAndRequestPlan(enumerator);

            assertThatThrownBy(context::runAsyncCalls)
                    .isInstanceOf(FlinkRuntimeException.class)
                    .hasMessage(PLAN_FAILURE_MESSAGE)
                    .hasRootCauseMessage("permission denied");
        }
    }

    @Test
    void staysQuietWhenPlanningFailsAfterItWasClosed() throws Exception {
        // A teardown must not turn a cancellation into a job failure.
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        TestEnumerator enumerator =
                enumerator(context, ScriptedPlanner.failingWith(new IllegalStateException("late")));

        context.startAndRequestPlan(enumerator);
        enumerator.close();
        context.runAsyncCalls();
    }

    @Test
    void logsAPlanningFailureWhoseHandlerRunsOnlyAfterTheClose() throws Exception {
        // Flink runs the handler on the closed enumerator, which must not fail the job over its
        // own teardown; the failure, thrown while it was open, is then logged by the close.
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        IllegalStateException failure = new IllegalStateException("permission denied");
        TestEnumerator enumerator = enumerator(context, ScriptedPlanner.failingWith(failure));
        context.startAndRequestPlan(enumerator);
        List<Runnable> handlers = context.runAsyncCallsDeferringHandlers();

        try (LogCapture capture = LogCapture.of(TestEnumerator.class, LogCapture.Level.INFO)) {
            enumerator.close();
            handlers.forEach(Runnable::run);

            assertThat(capture.getEvents())
                    .singleElement()
                    .satisfies(
                            event -> {
                                assertThat(event.toString()).startsWith("WARN ");
                                assertThat(event.getMessage()).isEqualTo(UNREPORTED_PLAN_FAILURE);
                                assertThat(event.getThrowable()).isSameAs(failure);
                            });
        }
        assertThat(context.events()).isEmpty();
    }

    @Test
    void logsAPlanningFailureWhoseHandlerNeverRuns() throws Exception {
        // Flink's shutdownNow() of the coordinator executor drops the queued handler.
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        IllegalStateException failure = new IllegalStateException("permission denied");
        TestEnumerator enumerator = enumerator(context, ScriptedPlanner.failingWith(failure));
        context.startAndRequestPlan(enumerator);
        context.runAsyncCallsDeferringHandlers();

        try (LogCapture capture = LogCapture.of(TestEnumerator.class)) {
            enumerator.close();

            assertThat(capture.getEvents())
                    .singleElement()
                    .satisfies(
                            event -> {
                                assertThat(event.getMessage()).isEqualTo(UNREPORTED_PLAN_FAILURE);
                                assertThat(event.getThrowable()).isSameAs(failure);
                            });
        }
    }

    @Test
    void doesNotLogAPlanningFailureItReported() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        TestEnumerator enumerator =
                enumerator(
                        context,
                        ScriptedPlanner.failingWith(
                                new IllegalStateException("permission denied")));
        context.startAndRequestPlan(enumerator);
        assertThatThrownBy(context::runAsyncCalls).isInstanceOf(FlinkRuntimeException.class);

        try (LogCapture capture = LogCapture.of(TestEnumerator.class, LogCapture.Level.INFO)) {
            enumerator.close();

            assertThat(capture.getEvents()).isEmpty();
        }
    }

    @Test
    void logsAPlanningFailureAfterTheCloseAtInfo() throws Exception {
        // The close of the planner may have caused it, so it is not reported as the plan's own.
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        IllegalStateException failure = new IllegalStateException("channel closed");
        TestEnumerator enumerator = enumerator(context, ScriptedPlanner.failingWith(failure));
        context.startAndRequestPlan(enumerator);

        try (LogCapture capture = LogCapture.of(TestEnumerator.class, LogCapture.Level.INFO)) {
            enumerator.close();
            context.runAsyncCalls();

            assertThat(capture.getEvents())
                    .singleElement()
                    .satisfies(
                            event -> {
                                assertThat(event.toString()).startsWith("INFO ");
                                assertThat(event.getMessage()).isEqualTo(AFTER_CLOSE_PLAN_FAILURE);
                                assertThat(event.getThrowable()).isSameAs(failure);
                            });
        }
    }

    @Test
    void logsAPlanningFailureTheCloseOfThePlannerCausesAtInfo() throws Exception {
        // Planning is in flight when close() closes the planner, and fails because of it: the
        // reporter closed first, so the failure is not reported as the plan's own.
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        IllegalStateException failure = new IllegalStateException("planner closed");
        ScriptedPlanner planner = ScriptedPlanner.failingWith(failure);
        List<Runnable> handlers = new ArrayList<>();
        planner.onClose(() -> handlers.addAll(context.runAsyncCallsDeferringHandlers()));
        TestEnumerator enumerator = enumerator(context, planner);
        context.startAndRequestPlan(enumerator);

        try (LogCapture capture = LogCapture.of(TestEnumerator.class, LogCapture.Level.INFO)) {
            enumerator.close();
            handlers.forEach(Runnable::run);

            assertThat(handlers).hasSize(1);
            assertThat(capture.getEvents())
                    .singleElement()
                    .satisfies(
                            event -> {
                                assertThat(event.toString()).startsWith("INFO ");
                                assertThat(event.getMessage()).isEqualTo(AFTER_CLOSE_PLAN_FAILURE);
                                assertThat(event.getThrowable()).isSameAs(failure);
                            });
        }
    }

    @Test
    void plansNothingWhenPlanningSucceedsAfterItWasClosed() throws Exception {
        // The other half of the same guard: a plan landing after teardown must not be handed to a
        // context that is being torn down.
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        TestEnumerator enumerator = enumerator(context, ScriptedPlanner.planning(2));
        context.registerReader(0);

        enumerator.start();
        enumerator.handleSplitRequest(0, "localhost");
        enumerator.close();
        context.runAsyncCalls();

        assertThat(context.events()).isEmpty();
        assertThat(context.counter(PLANS_COMPLETED)).isZero();
        assertThat(enumerator.snapshotState(1L).planned).isFalse();
        assertThat(enumerator.snapshotState(1L).splits).isEmpty();
    }

    @Test
    void closesThePlannerItOwns() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        ScriptedPlanner planner = ScriptedPlanner.planning(1);
        TestEnumerator enumerator = enumerator(context, planner);

        enumerator.start();
        enumerator.close();

        assertThat(planner.closeCalls).isEqualTo(1);
    }

    @Test
    void reportsAPlannerThatRefusesToCloseAsAnIoException() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        ScriptedPlanner planner = ScriptedPlanner.planning(1);
        planner.failOnClose(new IllegalStateException("still in use"));
        TestEnumerator enumerator = enumerator(context, planner);

        context.startAndRequestPlan(enumerator);

        assertThatThrownBy(enumerator::close)
                .isInstanceOf(IOException.class)
                .hasMessage(CLOSE_FAILURE_MESSAGE)
                .hasRootCauseMessage("still in use");
    }

    @Test
    void logsAPlannerThatRefusesToCloseBeforeThrowing() throws Exception {
        // Flink's source coordinator closes an enumerator through IOUtils.closeQuietly, which drops
        // what close() throws, so at job shutdown the log line is the failure's only trace.
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        ScriptedPlanner planner = ScriptedPlanner.planning(1);
        IllegalStateException failure = new IllegalStateException("still in use");
        planner.failOnClose(failure);
        TestEnumerator enumerator = enumerator(context, planner);
        context.startAndRequestPlan(enumerator);

        try (LogCapture capture = LogCapture.of(TestEnumerator.class)) {
            assertThatThrownBy(enumerator::close).isInstanceOf(IOException.class);

            assertThat(capture.getEvents())
                    .singleElement()
                    .satisfies(
                            event -> {
                                assertThat(event.toString()).startsWith("WARN ");
                                assertThat(event.getMessage()).isEqualTo(CLOSE_FAILURE_MESSAGE);
                                assertThat(event.getThrowable()).isSameAs(failure);
                            });
        }
    }

    @Test
    void logsAnErrorFromThePlannersCloseAndThrowsItAsItself() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        ScriptedPlanner planner = ScriptedPlanner.planning(1);
        NoClassDefFoundError failure = new NoClassDefFoundError("released class loader");
        planner.failOnClose(failure);
        TestEnumerator enumerator = enumerator(context, planner);
        context.startAndRequestPlan(enumerator);

        try (LogCapture capture = LogCapture.of(TestEnumerator.class)) {
            assertThatThrownBy(enumerator::close).isSameAs(failure);

            assertThat(capture.getEvents())
                    .singleElement()
                    .satisfies(
                            event -> {
                                assertThat(event.toString()).startsWith("WARN ");
                                assertThat(event.getThrowable()).isSameAs(failure);
                            });
        }
    }

    @Test
    void closesThePlannerWhenAGaugeThrowsAnErrorOnItsLastRead() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        ScriptedPlanner planner = ScriptedPlanner.planning(1);
        TestEnumerator enumerator = enumerator(context, planner);
        context.startAndRequestPlan(enumerator);
        StackOverflowError failure = new StackOverflowError("gauge");
        enumerator.gaugeFailure = failure;

        assertThatThrownBy(enumerator::close).isSameAs(failure);

        assertThat(planner.closeCalls).isEqualTo(1);
    }

    @Test
    void aGaugeStopsReadingAnEnumeratorWhosePlannerRefusesToClose() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        context.registerReader(0);
        ScriptedPlanner planner = ScriptedPlanner.planning(2);
        planner.failOnClose(new IllegalStateException("still in use"));
        TestEnumerator enumerator = enumerator(context, planner);
        context.startAndRequestPlan(enumerator);
        context.runAsyncCalls();
        enumerator.handleSplitRequest(0, "localhost");

        assertThatThrownBy(enumerator::close).isInstanceOf(IOException.class);
        enumerator.addSplitsBack(context.assignedSplits(0), 0);

        assertThat(context.<Long>gauge("unassignedSplits")).isEqualTo(1L);
    }

    @Test
    void logsNothingWhenThePlannerCloses() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        TestEnumerator enumerator = enumerator(context, ScriptedPlanner.planning(1));
        context.startAndRequestPlan(enumerator);

        try (LogCapture capture = LogCapture.of(TestEnumerator.class)) {
            enumerator.close();

            assertThat(capture.getEvents()).isEmpty();
        }
    }

    @Test
    void reportsWhatItAssignedReturnedAndPlanned() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        try (TestEnumerator enumerator = started(context, 2)) {
            context.registerReader(0);
            enumerator.handleSplitRequest(0, "localhost");

            assertThat(context.counter(SPLITS_ASSIGNED)).isEqualTo(1);
            assertThat(context.counter(SPLITS_RETURNED)).isZero();
            assertThat(context.counter(PLANS_COMPLETED)).isEqualTo(1);
            assertThat(context.<Long>gauge("unassignedSplits")).isEqualTo(1L);

            enumerator.addSplitsBack(context.assignedSplits(0), 0);

            assertThat(context.counter(SPLITS_RETURNED)).isEqualTo(1);
            assertThat(context.<Long>gauge("unassignedSplits")).isEqualTo(2L);
        }
    }

    @Test
    void anEnumeratorBuiltOnTheSameGroupKeepsReportingThroughTheFirstRegistrations()
            throws Exception {
        // A coordinator reset builds the next enumerator on the group the first one registered
        // on, where Flink drops a second registration of a name (#1908).
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        context.registerReader(0);
        try (TestEnumerator first = started(context, 2)) {
            first.handleSplitRequest(0, "localhost");
        }

        try (TestEnumerator second = started(context, 3)) {
            second.handleSplitRequest(0, "localhost");

            assertThat(context.counter(SPLITS_ASSIGNED)).isEqualTo(2);
            assertThat(context.counter(PLANS_COMPLETED)).isEqualTo(2);
            assertThat(context.<Long>gauge("unassignedSplits")).isEqualTo(2L);
        }
    }

    @Test
    void aClosedEnumeratorsGaugeStopsReadingIt() throws Exception {
        // The group outlives the enumerator, so the gauge must let go of it at close.
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        context.registerReader(0);
        TestEnumerator enumerator = started(context, 2);
        enumerator.handleSplitRequest(0, "localhost");

        enumerator.close();
        enumerator.addSplitsBack(context.assignedSplits(0), 0);

        assertThat(context.<Long>gauge("unassignedSplits")).isEqualTo(1L);
    }

    @Test
    void anEnumeratorClosedBeforeItStartsLeavesNoGaugeReadingIt() throws Exception {
        // Flink queues start() on the coordinator thread and runs close() on its closer thread, so
        // a reset arriving at once can close an enumerator whose start() has not run yet.
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        TestEnumerator enumerator = enumerator(context, ScriptedPlanner.planning(2));

        enumerator.close();
        enumerator.start();
        enumerator.addSplitsBack(Collections.singletonList(new TestSplit("returned")), 0);

        assertThat(context.<Long>gauge("unassignedSplits")).isZero();
    }

    @Test
    void runsWithoutAMetricGroup() throws Exception {
        // Defensive, and cheap to hold: SplitEnumeratorContext#metricGroup() carries no nullability
        // annotation, and a context answering with nothing must not fail the job at startup.
        FakeSplitEnumeratorContext<TestSplit> delegate = new FakeSplitEnumeratorContext<>(1);
        WithoutMetrics context = new WithoutMetrics(delegate);
        try (TestEnumerator enumerator = enumerator(context, ScriptedPlanner.planning(1))) {
            delegate.registerReader(0);
            delegate.startAndRequestPlan(enumerator);
            context.runAsyncCalls();

            enumerator.handleSplitRequest(0, "localhost");
            enumerator.handleSplitRequest(0, "localhost");

            assertThat(delegate.events()).containsExactly("assign:0", "noMoreSplits:0");
        }
    }

    @Test
    void checkpointsACopyOfTheQueue() throws Exception {
        FakeSplitEnumeratorContext<TestSplit> context = new FakeSplitEnumeratorContext<>(1);
        try (TestEnumerator enumerator = started(context, 2)) {
            context.registerReader(0);
            TestState snapshot = enumerator.snapshotState(1L);

            enumerator.handleSplitRequest(0, "localhost");

            // A snapshot the enumerator kept handing out of would describe the queue as it is at
            // recovery time rather than as it was at the checkpoint.
            assertThat(snapshot.splits).hasSize(2);
        }
    }

    private static TestEnumerator enumerator(
            SplitEnumeratorContext<TestSplit> context, ScriptedPlanner planner) {
        return new TestEnumerator(context, planner, null);
    }

    /** An enumerator whose plan has completed, with the given number of splits. */
    private static TestEnumerator started(
            FakeSplitEnumeratorContext<TestSplit> context, int splitCount) {
        TestEnumerator enumerator = enumerator(context, ScriptedPlanner.planning(splitCount));
        context.startAndRequestPlan(enumerator);
        context.runAsyncCalls();
        return enumerator;
    }

    /** A split that is nothing but its id. */
    private static final class TestSplit implements SourceSplit {

        private final String id;

        private TestSplit(String id) {
            this.id = id;
        }

        @Override
        public String splitId() {
            return id;
        }

        @Override
        public String toString() {
            return "TestSplit{" + id + "}";
        }
    }

    /** What a checkpoint of the test enumerator holds. */
    private static final class TestState {

        private final boolean planned;
        private final List<TestSplit> splits;

        private TestState(boolean planned, List<TestSplit> splits) {
            this.planned = planned;
            this.splits = splits;
        }
    }

    /** The one asynchronous step, scripted: it answers with splits, or it fails. */
    private static final class ScriptedPlanner implements AutoCloseable {

        private final int splitCount;
        @Nullable private final Exception failure;
        @Nullable private Throwable closeFailure;
        @Nullable private Runnable closeHook;

        private int planCalls;
        private int closeCalls;

        private ScriptedPlanner(int splitCount, @Nullable Exception failure) {
            this.splitCount = splitCount;
            this.failure = failure;
        }

        static ScriptedPlanner planning(int splitCount) {
            return new ScriptedPlanner(splitCount, null);
        }

        static ScriptedPlanner failingWith(Exception failure) {
            return new ScriptedPlanner(0, failure);
        }

        void onClose(Runnable hook) {
            this.closeHook = hook;
        }

        void failOnClose(RuntimeException failure) {
            this.closeFailure = failure;
        }

        void failOnClose(Error failure) {
            this.closeFailure = failure;
        }

        List<TestSplit> plan() throws Exception {
            planCalls++;
            if (failure != null) {
                throw failure;
            }
            List<TestSplit> splits = new ArrayList<>();
            for (int i = 0; i < splitCount; i++) {
                splits.add(new TestSplit(String.valueOf(i)));
            }
            return splits;
        }

        @Override
        public void close() {
            closeCalls++;
            if (closeHook != null) {
                closeHook.run();
            }
            if (closeFailure instanceof Error) {
                throw (Error) closeFailure;
            }
            if (closeFailure != null) {
                throw (RuntimeException) closeFailure;
            }
        }
    }

    /** The least a connector has to supply to get the protocol. */
    private static final class TestEnumerator
            extends PullAssignmentSplitEnumerator<TestSplit, TestState, List<TestSplit>> {

        private final ScriptedPlanner planner;
        @Nullable private final TestState restoredState;

        private int planningStartedCalls;

        /** What the probe gauge throws when read, once a test sets it. */
        @Nullable private volatile Error gaugeFailure;

        private TestEnumerator(
                SplitEnumeratorContext<TestSplit> context,
                ScriptedPlanner planner,
                @Nullable TestState restoredState) {
            super(context, planner, "test split", PLAN_FAILURE_MESSAGE, CLOSE_FAILURE_MESSAGE);
            this.planner = planner;
            this.restoredState = restoredState;
        }

        @Override
        protected boolean restore() {
            if (restoredState == null || !restoredState.planned) {
                return false;
            }
            addPlannedSplits(restoredState.splits);
            return true;
        }

        @Override
        protected void onPlanningStarted() {
            planningStartedCalls++;
        }

        @Override
        protected List<TestSplit> plan() throws Exception {
            return planner.plan();
        }

        @Override
        protected void onPlanned(List<TestSplit> plan) {
            addPlannedSplits(plan);
        }

        @Override
        protected EnumeratorCounters registerCounters(EnumeratorMetrics metrics) {
            metrics.gauge(
                    "probe",
                    (Gauge<Integer>)
                            () -> {
                                Error failure = gaugeFailure;
                                if (failure != null) {
                                    throw failure;
                                }
                                return 0;
                            });
            return new EnumeratorCounters(
                    metrics.counter(SPLITS_ASSIGNED),
                    metrics.counter(SPLITS_RETURNED),
                    metrics.counter(PLANS_COMPLETED));
        }

        @Override
        public TestState snapshotState(long checkpointId) {
            return new TestState(isPlanned(), pendingSplits());
        }
    }

    /**
     * A context that offers no metric group, which the shared fake cannot express and Flink's own
     * contexts never do.
     */
    private static final class WithoutMetrics implements SplitEnumeratorContext<TestSplit> {

        private final FakeSplitEnumeratorContext<TestSplit> delegate;

        private WithoutMetrics(FakeSplitEnumeratorContext<TestSplit> delegate) {
            this.delegate = delegate;
        }

        void runAsyncCalls() {
            delegate.runAsyncCalls();
        }

        @Override
        @Nullable
        public SplitEnumeratorMetricGroup metricGroup() {
            return null;
        }

        @Override
        public void sendEventToSourceReader(int subtaskId, SourceEvent event) {
            delegate.sendEventToSourceReader(subtaskId, event);
        }

        @Override
        public int currentParallelism() {
            return delegate.currentParallelism();
        }

        @Override
        public Map<Integer, ReaderInfo> registeredReaders() {
            return delegate.registeredReaders();
        }

        @Override
        public void assignSplits(SplitsAssignment<TestSplit> newSplitAssignments) {
            delegate.assignSplits(newSplitAssignments);
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
            delegate.signalNoMoreSplits(subtask);
        }

        @Override
        public <T> void callAsync(Callable<T> callable, BiConsumer<T, Throwable> handler) {
            delegate.callAsync(callable, handler);
        }

        @Override
        public <T> void callAsync(
                Callable<T> callable,
                BiConsumer<T, Throwable> handler,
                long initialDelayMillis,
                long periodMillis) {
            delegate.callAsync(callable, handler, initialDelayMillis, periodMillis);
        }

        @Override
        public void runInCoordinatorThread(Runnable runnable) {
            delegate.runInCoordinatorThread(runnable);
        }
    }
}
