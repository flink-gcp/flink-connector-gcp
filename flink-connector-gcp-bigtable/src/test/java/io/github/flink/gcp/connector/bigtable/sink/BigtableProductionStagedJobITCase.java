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

package io.github.flink.gcp.connector.bigtable.sink;

import org.apache.flink.api.connector.sink2.Sink;

import com.google.cloud.bigtable.data.v2.models.RowMutationEntry;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigtable.SpanRecorder;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.opentelemetry.api.OpenTelemetry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(120)
class BigtableProductionStagedJobITCase {
    /** Read by the supplier in the committer, which runs in this JVM. */
    private static SpanRecorder spans;

    @TempDir Path directory;

    private static OpenTelemetry openTelemetry() {
        return spans.openTelemetry();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    void stopSavepointRescalesProductionEnvelopesWithoutSerializingThemAgain(int parallelism)
            throws Exception {
        try (var service = new StagedRpcTestService();
                var run =
                        new LocalStagedHarness(
                                TableDestination.of("p", "i", "t"),
                                "127.0.0.1:1",
                                32,
                                true,
                                true,
                                2)) {
            String savepoint;
            try (var job = job(run, service, 2, LocalStagedJob.HELD_INTERVAL_MILLIS, null, false)) {
                job.awaitAdmissions(24);
                assertThat(applied(service)).isZero();
                savepoint = job.savepoint(directory.resolve("stop"), true);
                assertThat(applied(service)).isEqualTo(24);
            }
            int serializations = run.staged.get();
            try (var restored = job(run, service, parallelism, 1000, savepoint, false)) {
                restored.finish();
                assertThat(run.staged.get()).isEqualTo(serializations);
                synchronized (service.probe) {
                    assertThat(service.probe.applied).isEqualTo(24);
                    assertThat(totalSum(service)).isEqualTo(24);
                    assertThat(service.probe.deduplicated).isEqualTo(24);
                }
            }
        }
    }

    /**
     * The committer records its calls inside a job, and a processor that throws as each attempt
     * starts, which without the isolation fails the call (ADR-0230), fails neither a commit nor the
     * savepoint that waits for it.
     */
    @ParameterizedTest
    @EnumSource(
            value = SpanRecorder.Fault.class,
            names = {"NONE", "ATTEMPT_START"})
    void theCommitterRecordsItsCallsWhetherOrNotTheInstanceFails(SpanRecorder.Fault fault)
            throws Exception {
        try (var recorder = new SpanRecorder(fault);
                var service = new StagedRpcTestService();
                var run = ProductionRecoveryJob.newRun(TableDestination.of("p", "i", "t"))) {
            spans = recorder;
            try (var job =
                    new LocalStagedJob(
                            run,
                            directory,
                            true,
                            false,
                            2,
                            24,
                            LocalStagedJob.HELD_INTERVAL_MILLIS,
                            true,
                            null,
                            false,
                            sink(run, service, BigtableProductionStagedJobITCase::openTelemetry))) {
                job.awaitAdmissions(24);
                assertThat(recorder.started()).as("staging makes no call").isZero();
                job.savepoint(directory.resolve("stop"), true);
            }

            assertThat(applied(service)).isEqualTo(24);
            if (fault == SpanRecorder.Fault.NONE) {
                recorder.awaitAllEnded();
                assertThat(recorder.attempts())
                        .hasSizeGreaterThanOrEqualTo(24)
                        .containsOnly("Bigtable/CheckAndMutateRow/attempt");
            } else {
                assertThat(recorder.thrown()).isGreaterThanOrEqualTo(24);
            }
        } finally {
            spans = null;
        }
    }

    /**
     * The replay oracle the native gated class relies on must reject a restore whose committer
     * sends nothing, and a restore that produces no commit requests at all, because the readback
     * alone cannot tell a skipped replay from an absorbed one.
     */
    @Test
    void replayOracleRejectsARestoreThatSendsNothing() throws Exception {
        try (var service = new StagedRpcTestService();
                var run = ProductionRecoveryJob.newRun(TableDestination.of("p", "i", "t"))) {
            var sink =
                    ProductionRecoveryJob.sink(
                            run,
                            "127.0.0.1:" + service.server.getPort(),
                            false,
                            LocalStagedHarness.PROFILE);
            String savepoint;
            try (var job = productionJob(run, sink, 2, LocalStagedJob.HELD_INTERVAL_MILLIS, null)) {
                job.awaitAdmissions(24);
                savepoint = job.savepoint(directory.resolve("stop"), true);
            }
            var inventory = ProductionRecoveryJob.requireCommitted(run.productionCommits, 0, 24);

            // The suppressed restore runs first and stops with a savepoint, because releasing the
            // held source for a finish() is a run-wide flag that would end every later job at once.
            int suppressed = run.productionCommits.size();
            try (var restored = productionJob(run, sink.suppressingCommits(), 1, 1000, savepoint)) {
                restored.savepoint(directory.resolve("stop-suppressed"), true);
            }
            synchronized (service.probe) {
                assertThat(service.probe.deduplicated).as("nothing reached the service").isZero();
            }
            // Asserted before the successful restore adds its observations, so the phase holds
            // only the suppressed requests, and an outcome check that stopped working could not
            // hide behind a duplicate-identity rejection of the later replay.
            int afterSuppressed = run.productionCommits.size();
            assertThat(afterSuppressed - suppressed)
                    .as("the suppressed restore replayed each retained envelope once")
                    .isEqualTo(24);
            assertThatThrownBy(
                            () ->
                                    ProductionRecoveryJob.requireReplayed(
                                            run.productionCommits, suppressed, inventory))
                    .hasMessageContaining("not a deduplicated replay")
                    .hasMessageContaining("=UNSENT");
            int none = run.productionCommits.size();
            assertThatThrownBy(
                            () ->
                                    ProductionRecoveryJob.requireReplayed(
                                            run.productionCommits, none, inventory))
                    .as("a restore that produced no commit request at all")
                    .hasMessageContaining("Restore replayed 0 of 24");

            int mark = run.productionCommits.size();
            try (var restored = productionJob(run, sink, 3, 1000, savepoint)) {
                restored.awaitRunning();
                restored.finish();
            }
            ProductionRecoveryJob.requireReplayed(run.productionCommits, mark, inventory);
            synchronized (service.probe) {
                assertThat(service.probe.deduplicated).isEqualTo(24);
            }
        }
    }

    private LocalStagedJob productionJob(
            LocalStagedHarness run,
            ProductionRecoveryJob.MappedSink<?> sink,
            int parallelism,
            long interval,
            String restore)
            throws Exception {
        return new LocalStagedJob(
                run, directory, true, false, parallelism, 24, interval, true, restore, false, sink);
    }

    private LocalStagedJob job(
            LocalStagedHarness run,
            StagedRpcTestService service,
            int parallelism,
            long interval,
            String restore,
            boolean restart)
            throws Exception {
        return new LocalStagedJob(
                run,
                directory,
                true,
                false,
                parallelism,
                24,
                interval,
                true,
                restore,
                restart,
                sink(run, service, null));
    }

    private static Sink<Long> sink(
            LocalStagedHarness run,
            StagedRpcTestService service,
            @Nullable OpenTelemetrySupplier tracing) {
        String runId = run.id;
        BigtableSinkBuilder<Long> builder =
                BigtableSink.<Long>builder()
                        .table(TableDestination.of("p", "i", "t"))
                        .emulatorEndpoint("127.0.0.1:" + service.server.getPort())
                        .appProfileId("transactional")
                        .deliveryGuarantee(BigtableDeliveryGuarantee.EXACTLY_ONCE)
                        .stagedOptions(
                                BigtableStagedOptions.builder()
                                        .markerFamily("flink_commit")
                                        .build())
                        .serializer(
                                (number, context) -> {
                                    LocalStagedHarness active = LocalStagedHarness.run(runId);
                                    active.admitted(number);
                                    active.staged.incrementAndGet();
                                    var input = active.input(number);
                                    return RowMutationEntry.createFromMutationUnsafe(
                                            input.row(),
                                            com.google.cloud.bigtable.data.v2.models.Mutation
                                                    .fromProtoUnsafe(input.mutations()));
                                });
        if (tracing != null) {
            builder.enableOpenTelemetryTracing(tracing);
        }
        return builder.build();
    }

    private static long totalSum(StagedRpcTestService service) {
        synchronized (service.probe) {
            return service.probe.cells.values().stream()
                    .mapToLong(cells -> Long.parseLong(cells.get("agg:count").toStringUtf8()))
                    .sum();
        }
    }

    private static int applied(StagedRpcTestService service) {
        synchronized (service.probe) {
            return service.probe.applied;
        }
    }
}
