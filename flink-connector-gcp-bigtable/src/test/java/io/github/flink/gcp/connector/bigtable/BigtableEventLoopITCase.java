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

package io.github.flink.gcp.connector.bigtable;

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.bigtable.admin.v2.GetAppProfileRequest;
import com.google.cloud.bigtable.admin.v2.BigtableInstanceAdminClientV2;
import com.google.cloud.bigtable.data.v2.models.RowMutationEntry;
import com.google.cloud.bigtable.data.v2.models.TableId;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.bigtable.sink.BigtableWriterOptions;
import io.github.flink.gcp.connector.bigtable.sink.mutaterows.writer.DefaultMutationBatcherFactory;
import io.github.flink.gcp.connector.bigtable.sink.mutaterows.writer.MutationBatcher;
import io.github.flink.gcp.connector.bigtable.sink.tables.BigtableTableAdmin;
import io.github.flink.gcp.connector.bigtable.source.readrows.enumerator.DataClientRowKeySampler;
import io.github.flink.gcp.connector.bigtable.source.readrows.enumerator.RowKeySample;
import io.github.flink.gcp.connector.testutils.EventLoopObserver;
import io.github.flink.gcp.connector.testutils.GrpcEventLoopThreads;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The connector's Bigtable clients run on its own gRPC event-loop group and stop it when they close
 * (ADR-0208, #2264).
 *
 * <p>gRPC's shared group is destroyed a second after its last channel closes, which for a job-jar
 * deployment can be after Flink has closed the job's class loader; under {@code
 * cluster.uncaught-exception-handling: FAIL} that exits the TaskManager or JobManager. The emulator
 * arms are the ones a test can reach; the production arms apply the same lease to the SDK's own
 * provider, which {@code BigtableClientsTest} covers. The harness's own clients run on gRPC's
 * group, not this one.
 */
class BigtableEventLoopITCase extends AbstractBigtableEmulatorITCase {

    /**
     * How long a check before a test waits for a group an earlier class left running: a MiniCluster
     * job that class cancelled closes its clients after it has returned, each within its own
     * shutdown budget.
     */
    private static final Duration LEFTOVER_TEARDOWN = Duration.ofSeconds(60);

    /**
     * A group left running by an earlier class in this reused fork would make the checks below pass
     * or fail for the wrong reason, so it is ruled out first.
     */
    @BeforeEach
    void noGroupIsRunning() throws InterruptedException {
        assertThat(EventLoopObserver.awaitNoGroup(GrpcEventLoops::isRunning, LEFTOVER_TEARDOWN))
                .as(
                        "no lease and no %s* thread before the test: an earlier class in this fork"
                                + " left the group running",
                        GrpcEventLoopThreads.PREFIX)
                .isTrue();
    }

    @Test
    void theSinksClientRunsOnTheGroupAndStopsItOnClose() throws Exception {
        TableDestination destination = createTable("event-loop-sink");
        EventLoopObserver.LoopStarts starts =
                EventLoopObserver.loopStartsFromNow(
                        GrpcEventLoops::isRunning, GrpcEventLoops::loopsStartedWhileRunning);
        DefaultMutationBatcherFactory factory =
                new DefaultMutationBatcherFactory(
                        null,
                        BigtableWriterOptions.builder().build(),
                        ClientEndpoint.emulator(endpoint()),
                        null);
        try {
            MutationBatcher batcher = factory.create(destination);
            try {
                var written = batcher.add(RowMutationEntry.create("k1").setCell(FAMILY, "q", "v"));
                batcher.sendOutstanding();
                written.get(30, TimeUnit.SECONDS);

                assertThat(starts.anyStarted())
                        .as("a group event loop started while the sink's client is open")
                        .isTrue();
                assertThat(GrpcEventLoops.isRunning())
                        .as("the sink's client still holds its lease")
                        .isTrue();
            } finally {
                batcher.close();
                factory.release(destination);
            }
        } finally {
            factory.close();
        }

        assertThat(GrpcEventLoopThreads.awaitNone())
                .as("no %s* thread once the factory closed", GrpcEventLoopThreads.PREFIX)
                .isTrue();
        assertThat(readRows(destination)).hasSize(1);
    }

    @Test
    void aReadersClientRunsOnTheGroupAndStopsItOnClose() throws Exception {
        TableDestination destination = createTable("event-loop-reader");
        seedRows(destination, "k1");
        EventLoopObserver.LoopStarts starts =
                EventLoopObserver.loopStartsFromNow(
                        GrpcEventLoops::isRunning, GrpcEventLoops::loopsStartedWhileRunning);
        LazyBigtableDataClient holder =
                new LazyBigtableDataClient(
                        "event-loop reader", null, ClientEndpoint.emulator(endpoint()), true);
        try {
            assertThat(holder.get(destination).readRow(TableId.of(destination.getTable()), "k1"))
                    .isNotNull();

            assertThat(starts.anyStarted())
                    .as("a group event loop started while the reader's client is open")
                    .isTrue();
            assertThat(GrpcEventLoops.isRunning())
                    .as("the reader's client still holds its lease")
                    .isTrue();
        } finally {
            holder.close();
        }

        assertThat(GrpcEventLoopThreads.awaitNone())
                .as("no %s* thread once the reader's client closed", GrpcEventLoopThreads.PREFIX)
                .isTrue();
    }

    /**
     * The JobManager-side rule: the sampler's client closes when the sample returns, not when the
     * enumerator closes the sampler, so nothing is left open on the group however late that is.
     */
    @Test
    void theSamplersClientClosesWhenTheSampleReturns() throws Exception {
        TableDestination destination = createTable("event-loop-sampler");
        seedRows(destination, "k1", "k2");
        DataClientRowKeySampler sampler =
                new DataClientRowKeySampler(null, ClientEndpoint.emulator(endpoint()));
        try {
            AtomicBoolean heldAtReturn = new AtomicBoolean();
            assertThat(
                            EventLoopObserver.sawGroupDuring(
                                    GrpcEventLoops::isRunning,
                                    GrpcEventLoops::loopsStartedWhileRunning,
                                    () -> {
                                        List<RowKeySample> keys =
                                                sampler.sample(
                                                        BigtableReadTarget.table(
                                                                destination, null));
                                        heldAtReturn.set(GrpcEventLoops.isRunning());
                                        assertThat(keys).isNotEmpty();
                                    }))
                    .as("a group event loop started while the sample ran")
                    .isTrue();

            // Nothing else holds a lease, so a lease open when the sample returned is its own.
            assertThat(heldAtReturn.get())
                    .as("the sampler's client was still holding the group when the sample returned")
                    .isFalse();
            assertThat(GrpcEventLoopThreads.awaitNone())
                    .as("no %s* thread once the sample returned", GrpcEventLoopThreads.PREFIX)
                    .isTrue();
        } finally {
            sampler.close();
        }
    }

    /**
     * The admin clients' emulator arm runs on a plaintext channel opened on the group for the
     * client, and closing the client releases it with the call.
     */
    @Test
    void theTableAdminsClientRunsOnTheGroupAndClosesWithTheCall() throws Exception {
        TableDestination destination = createTable("event-loop-table-admin");
        BigtableTableAdmin admin = new BigtableTableAdmin(ClientEndpoint.emulator(endpoint()));

        AtomicBoolean heldAtReturn = new AtomicBoolean();
        assertThat(
                        EventLoopObserver.sawGroupDuring(
                                GrpcEventLoops::isRunning,
                                GrpcEventLoops::loopsStartedWhileRunning,
                                () -> {
                                    admin.validateFamilies(destination, Map.of(), false);
                                    heldAtReturn.set(GrpcEventLoops.isRunning());
                                }))
                .as("a group event loop started while the table was read")
                .isTrue();
        assertThat(heldAtReturn.get())
                .as("the admin's client was still holding the group when the read returned")
                .isFalse();
        assertThat(GrpcEventLoopThreads.awaitNone())
                .as("no %s* thread once the read returned", GrpcEventLoopThreads.PREFIX)
                .isTrue();
    }

    /**
     * The instance admin has the same arm. The emulator serves no application profiles, so the call
     * fails; reaching the emulator is what puts the channel on the group. The call's failure is
     * caught inside the client's block, so a failure of the close is not suppressed onto it.
     */
    @Test
    void theInstanceAdminsClientRunsOnTheGroupAndStopsItOnClose() throws Exception {
        String profile = "projects/" + PROJECT + "/instances/" + INSTANCE + "/appProfiles/default";
        AtomicReference<ApiException> answer = new AtomicReference<>();
        assertThat(
                        EventLoopObserver.sawGroupDuring(
                                GrpcEventLoops::isRunning,
                                GrpcEventLoops::loopsStartedWhileRunning,
                                () -> {
                                    try (GrpcEventLoops.LeasedClient<BigtableInstanceAdminClientV2>
                                            client =
                                                    BigtableClients.openInstanceAdmin(
                                                            BigtableClients.instanceAdminSettings(
                                                                    ClientEndpoint.emulator(
                                                                            endpoint()),
                                                                    null),
                                                            ClientEndpoint.emulator(endpoint()))) {
                                        try {
                                            client.client()
                                                    .getAppProfile(
                                                            GetAppProfileRequest.newBuilder()
                                                                    .setName(profile)
                                                                    .build());
                                        } catch (ApiException expected) {
                                            answer.set(expected);
                                        }
                                    }
                                }))
                .as("a group event loop started while the instance admin was open")
                .isTrue();
        assertThat(GrpcEventLoopThreads.awaitNone())
                .as("no %s* thread once the instance admin closed", GrpcEventLoopThreads.PREFIX)
                .isTrue();
        // The emulator's answer, which Bigtable itself would not give: the call reached it.
        assertThat(answer.get()).as("the emulator's answer").isNotNull();
        assertThat(answer.get().getStatusCode().getCode()).isEqualTo(StatusCode.Code.UNIMPLEMENTED);
    }

    private static EmulatorEndpoint endpoint() {
        return EmulatorEndpoint.parse(emulatorEndpoint(), "emulatorEndpoint");
    }
}
