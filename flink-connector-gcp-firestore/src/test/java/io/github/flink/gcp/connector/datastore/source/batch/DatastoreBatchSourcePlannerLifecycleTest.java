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

package io.github.flink.gcp.connector.datastore.source.batch;

import org.apache.flink.api.connector.source.SplitEnumerator;

import io.github.flink.gcp.connector.datastore.source.TestSources;
import io.github.flink.gcp.connector.datastore.source.batch.enumerator.ScriptedQueryPlanner;
import io.github.flink.gcp.connector.testutils.FakeSplitEnumeratorContext;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Pins that one planner belongs to one enumerator ({@code docs/adr/0128}): the JobManager keeps one
 * source object across every coordinator reset under the default scheduler, and a coordinator reset
 * builds the next enumerator from it, so a planner carried on the configuration would already be
 * closed. Two enumerators over one source object, with a teardown between them.
 */
class DatastoreBatchSourcePlannerLifecycleTest {

    private static DatastoreBatchSource<String> source(ScriptedQueryPlanner.Factory planners) {
        return TestSources.source(
                builder -> TestSources.withPlannerFactory(builder.kind("Task"), planners));
    }

    @Test
    void eachEnumeratorPlansThroughItsOwnPlanner() throws Exception {
        ScriptedQueryPlanner.Factory planners = ScriptedQueryPlanner.Factory.answering("a");
        DatastoreBatchSource<String> source = source(planners);

        FakeSplitEnumeratorContext<QuerySplit> firstContext = new FakeSplitEnumeratorContext<>(1);
        try (SplitEnumerator<QuerySplit, DatastoreBatchEnumeratorState> first =
                source.createEnumerator(firstContext)) {
            firstContext.startAndRequestPlan(first);
            firstContext.runAsyncCalls();
        }
        FakeSplitEnumeratorContext<QuerySplit> context = new FakeSplitEnumeratorContext<>(1);
        try (SplitEnumerator<QuerySplit, DatastoreBatchEnumeratorState> second =
                source.createEnumerator(context)) {
            context.startAndRequestPlan(second);
            context.runAsyncCalls();

            assertThat(second.snapshotState(1L).isPlanned())
                    .as("the second enumerator plans instead of meeting a closed planner")
                    .isTrue();
        }

        assertThat(planners.minted()).hasSize(2);
        assertThat(planners.minted().get(0).closeCalls()).isOne();
        assertThat(planners.minted().get(1).parallelisms()).hasSize(1);
    }

    @Test
    void aRestoreFromAPlannedCheckpointMintsItsOwnPlannerAndPlansNothing() throws Exception {
        ScriptedQueryPlanner.Factory planners = ScriptedQueryPlanner.Factory.answering("a");
        DatastoreBatchSource<String> source = source(planners);

        FakeSplitEnumeratorContext<QuerySplit> context = new FakeSplitEnumeratorContext<>(1);
        try (SplitEnumerator<QuerySplit, DatastoreBatchEnumeratorState> restored =
                source.restoreEnumerator(
                        context,
                        new DatastoreBatchEnumeratorState(true, Collections.emptyList()))) {
            context.startAndRequestPlan(restored);
            context.runAsyncCalls();
        }

        assertThat(planners.minted()).hasSize(1);
        assertThat(planners.minted().get(0).parallelisms()).isEmpty();
        assertThat(planners.minted().get(0).closeCalls()).isOne();
    }

    /**
     * The enumerator plans on the JobManager, where the instance the job configures for its
     * TaskManagers need not exist, so neither a created nor a restored one calls the supplier or
     * hands its planner an instance (ADR-0224).
     */
    @Test
    void neitherCreatingNorRestoringAnEnumeratorResolvesTheTracingSupplier() throws Exception {
        ScriptedQueryPlanner.Factory planners = ScriptedQueryPlanner.Factory.answering("a");
        DatastoreBatchSource<String> source =
                TestSources.source(
                        builder ->
                                TestSources.withPlannerFactory(builder.kind("Task"), planners)
                                        .enableOpenTelemetryTracing(
                                                () -> {
                                                    throw new AssertionError(
                                                            "the enumerator resolved the supplier");
                                                }));

        FakeSplitEnumeratorContext<QuerySplit> created = new FakeSplitEnumeratorContext<>(1);
        try (SplitEnumerator<QuerySplit, DatastoreBatchEnumeratorState> enumerator =
                source.createEnumerator(created)) {
            created.startAndRequestPlan(enumerator);
            created.runAsyncCalls();
            assertThat(enumerator.snapshotState(1L).isPlanned())
                    .as("the created enumerator planned without calling the tracing supplier")
                    .isTrue();
        }
        FakeSplitEnumeratorContext<QuerySplit> restored = new FakeSplitEnumeratorContext<>(1);
        try (SplitEnumerator<QuerySplit, DatastoreBatchEnumeratorState> enumerator =
                source.restoreEnumerator(
                        restored, new DatastoreBatchEnumeratorState(false, List.of()))) {
            restored.startAndRequestPlan(enumerator);
            restored.runAsyncCalls();
            assertThat(enumerator.snapshotState(1L).isPlanned())
                    .as("the restored enumerator planned without calling the tracing supplier")
                    .isTrue();
        }

        assertThat(planners.minted()).hasSize(2);
        assertThat(planners.minted())
                .allSatisfy(planner -> assertThat(planner.openTelemetries()).isEmpty());
    }

    @Test
    void theSourceClosesAPlannerItCouldNotHandOver() {
        ScriptedQueryPlanner.Factory planners = ScriptedQueryPlanner.Factory.answering("a");
        DatastoreBatchSource<String> source = source(planners);

        assertThatThrownBy(() -> source.createEnumerator(null))
                .isInstanceOf(NullPointerException.class);

        assertThat(planners.minted()).hasSize(1);
        assertThat(planners.minted().get(0).closeCalls()).isOne();
    }
}
