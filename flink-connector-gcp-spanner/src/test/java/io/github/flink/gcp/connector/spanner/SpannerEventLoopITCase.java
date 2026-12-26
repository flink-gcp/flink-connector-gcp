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

package io.github.flink.gcp.connector.spanner;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.catalog.Catalog;

import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Partition;
import com.google.cloud.spanner.PartitionOptions;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.TimestampBound;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.spanner.sink.SpannerWriterOptions;
import io.github.flink.gcp.connector.spanner.sink.writer.DefaultSpannerDatabaseAccessFactory;
import io.github.flink.gcp.connector.spanner.sink.writer.SpannerDatabaseAccess;
import io.github.flink.gcp.connector.spanner.source.SpannerReadOperation;
import io.github.flink.gcp.connector.spanner.source.batch.enumerator.BatchClientPartitionPlanner;
import io.github.flink.gcp.connector.spanner.source.batch.enumerator.PartitionPlan;
import io.github.flink.gcp.connector.spanner.source.batch.reader.BatchClientStructStreamOpener;
import io.github.flink.gcp.connector.spanner.source.batch.reader.StructStream;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.DefaultSpannerChangeStreamCoordinatorClientFactory;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.SpannerChangeStreamCoordinatorClient;
import io.github.flink.gcp.connector.spanner.source.changestream.reader.DefaultSpannerChangeStreamQueryClientFactory;
import io.github.flink.gcp.connector.spanner.source.changestream.reader.SpannerChangeStreamQueryClient;
import io.github.flink.gcp.connector.testutils.EventLoopObserver;
import io.github.flink.gcp.connector.testutils.GrpcEventLoopThreads;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The connector's Spanner clients run on the connector's own event-loop group and stop it when they
 * close (docs/adr/0208, #2265).
 *
 * <p>gRPC's shared group is destroyed a second after its last channel closes, which for a job-jar
 * deployment can be after Flink has closed the job's class loader; under {@code
 * cluster.uncaught-exception-handling: FAIL} that exits the TaskManager or JobManager. The emulator
 * arm is the one a test can reach, and the one {@code SpannerOptions.Builder.build()} replaces the
 * channel configurator on; the production arm sets the same configurator without that replacement,
 * which {@code SpannerClientsTest} covers. The harness's own client is built without {@link
 * SpannerClients} and runs on gRPC's group, so it never shows up here.
 */
class SpannerEventLoopITCase extends AbstractSpannerEmulatorITCase {

    /**
     * How long a check before a test waits for a group an earlier class left running: a MiniCluster
     * job that class cancelled closes its clients after it has returned, each within its own
     * shutdown budget.
     */
    private static final Duration LEFTOVER_TEARDOWN = Duration.ofSeconds(60);

    private static DatabaseDestination database;
    private static EmulatorEndpoint endpoint;

    @BeforeAll
    static void createSchema() throws Exception {
        database =
                createDatabase(
                        Dialect.GOOGLE_STANDARD_SQL,
                        "CREATE TABLE singers (id INT64 NOT NULL, name STRING(MAX))"
                                + " PRIMARY KEY (id)",
                        "CREATE CHANGE STREAM changes FOR singers");
        client(database)
                .write(
                        Collections.singletonList(
                                Mutation.newInsertBuilder("singers")
                                        .set("id")
                                        .to(1)
                                        .set("name")
                                        .to("Ada")
                                        .build()));
        endpoint = EmulatorEndpoint.parse(emulatorEndpoint(), "emulatorEndpoint");
    }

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
    void theWritersClientRunsOnTheGroupAndStopsItOnClose() throws Exception {
        EventLoopObserver.LoopStarts starts = loopStartsFromNow();
        SpannerDatabaseAccess access =
                new DefaultSpannerDatabaseAccessFactory(
                                database,
                                SpannerWriterOptions.defaults(),
                                ClientEndpoint.emulator(endpoint))
                        .create();
        try {
            access.readPrimaryKeys("singers");

            assertThat(starts.anyStarted())
                    .as("a group event loop started while the writer's client is open")
                    .isTrue();
            assertThat(GrpcEventLoops.isRunning())
                    .as("the writer's client still holds its lease")
                    .isTrue();
        } finally {
            access.close();
        }

        assertThat(GrpcEventLoopThreads.awaitNone())
                .as("no %s* thread once the writer's client closed", GrpcEventLoopThreads.PREFIX)
                .isTrue();
    }

    /**
     * The planner's client runs on the group and closes when the plan returns, and the reader's on
     * close. The plan must start one of the group's event loops while the group is running, since
     * finding none afterwards alone would pass for a client whose channels ran on gRPC's group too
     * ({@link EventLoopObserver}).
     */
    @Test
    void thePlannerRunsOnTheGroupAndClosesItsClientWhenThePlanReturnsAndTheReaderOnClose()
            throws Exception {
        SpannerReadOperation query =
                SpannerReadOperation.query(Statement.of("SELECT id, name FROM singers"));
        AtomicReference<PartitionPlan> planned = new AtomicReference<>();
        AtomicBoolean heldAtReturn = new AtomicBoolean();
        try (BatchClientPartitionPlanner planner =
                new BatchClientPartitionPlanner(
                        database, ClientEndpoint.emulator(endpoint), true, null)) {
            assertThat(
                            EventLoopObserver.sawGroupDuring(
                                    GrpcEventLoops::isRunning,
                                    GrpcEventLoops::loopsStartedWhileRunning,
                                    () -> {
                                        PartitionPlan plan =
                                                planner.plan(
                                                        query,
                                                        TimestampBound.strong(),
                                                        PartitionOptions.getDefaultInstance(),
                                                        false,
                                                        null);
                                        heldAtReturn.set(GrpcEventLoops.isRunning());
                                        planned.set(plan);
                                    }))
                    .as("a group event loop started while the plan ran")
                    .isTrue();

            // Nothing else holds a lease, so the planner's own close of its client, before the
            // plan returned, stopped the group, before the enumerator that owns the planner closes
            // it.
            assertThat(heldAtReturn.get())
                    .as("the planner's client was still holding the group when the plan returned")
                    .isFalse();
            assertThat(GrpcEventLoopThreads.awaitNone())
                    .as("no %s* thread once the plan returned", GrpcEventLoopThreads.PREFIX)
                    .isTrue();
        }
        PartitionPlan plan = planned.get();
        assertThat(plan.getPartitions()).isNotEmpty();

        // The planner's group is released, so a loop that starts from here on is the reader's.
        EventLoopObserver.LoopStarts starts = loopStartsFromNow();
        BatchClientStructStreamOpener opener =
                new BatchClientStructStreamOpener(
                        database, ClientEndpoint.emulator(endpoint), true, null);
        int rows = 0;
        try {
            // The readers rejoin the snapshot by its id, after the planner's client is gone.
            for (Partition partition : plan.getPartitions()) {
                try (StructStream stream = opener.open(plan.getBatchTransactionId(), partition)) {
                    while (stream.next() != null) {
                        rows++;
                    }
                }
            }
            assertThat(starts.anyStarted())
                    .as("a group event loop started while the reader's client is open")
                    .isTrue();
            assertThat(GrpcEventLoops.isRunning())
                    .as("the reader's client still holds its lease")
                    .isTrue();
        } finally {
            opener.close();
        }
        assertThat(rows).as("rows read through the plan").isOne();

        assertThat(GrpcEventLoopThreads.awaitNone())
                .as("no %s* thread once the reader's client closed", GrpcEventLoopThreads.PREFIX)
                .isTrue();
    }

    @Test
    void theChangeStreamClientsRunOnTheGroupAndStopItOnClose() throws Exception {
        EventLoopObserver.LoopStarts coordinatorStarts = loopStartsFromNow();
        try (SpannerChangeStreamCoordinatorClient coordinator =
                new DefaultSpannerChangeStreamCoordinatorClientFactory(
                                database,
                                "changes",
                                Duration.ofDays(7),
                                ClientEndpoint.emulator(endpoint),
                                null,
                                true,
                                null)
                        .create((io.github.flink.gcp.connector.base.metrics.ClientMetrics) null)) {
            assertThat(coordinator.initialize()).isPositive();
            assertThat(coordinatorStarts.anyStarted())
                    .as("a group event loop started while the coordinator's client is open")
                    .isTrue();
            assertThat(GrpcEventLoops.isRunning())
                    .as("the coordinator's client still holds its lease")
                    .isTrue();
        }
        assertThat(GrpcEventLoopThreads.awaitNone())
                .as(
                        "no %s* thread once the coordinator's client closed",
                        GrpcEventLoopThreads.PREFIX)
                .isTrue();

        EventLoopObserver.LoopStarts readerStarts = loopStartsFromNow();
        try (SpannerChangeStreamQueryClient reader =
                new DefaultSpannerChangeStreamQueryClientFactory(
                                database,
                                "changes",
                                SpannerRpcPriority.HIGH,
                                1,
                                ClientEndpoint.emulator(endpoint),
                                null,
                                true,
                                null)
                        .create(null, null)) {
            assertThat(readerStarts.anyStarted())
                    .as("a group event loop started while the reader's client is open")
                    .isTrue();
            assertThat(GrpcEventLoops.isRunning())
                    .as("the reader's client still holds its lease")
                    .isTrue();
        }
        assertThat(GrpcEventLoopThreads.awaitNone())
                .as("no %s* thread once the reader's client closed", GrpcEventLoopThreads.PREFIX)
                .isTrue();
    }

    @Test
    void theCatalogsClientRunsOnTheGroupUntilTheCatalogCloses() throws Exception {
        EventLoopObserver.LoopStarts starts = loopStartsFromNow();
        TableEnvironment table =
                TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        table.executeSql(
                "CREATE CATALOG sp WITH ("
                        + "'type' = 'spanner', "
                        + "'project' = '"
                        + database.getProject()
                        + "', 'instance' = '"
                        + database.getInstance()
                        + "', 'default-database' = '"
                        + database.getDatabase()
                        + "', 'emulator-endpoint' = '"
                        + emulatorEndpoint()
                        + "')");
        Catalog catalog = table.getCatalog("sp").orElseThrow(IllegalStateException::new);
        try {
            assertThat(catalog.listTables(database.getDatabase())).contains("singers");
            assertThat(starts.anyStarted())
                    .as("a group event loop started while the catalog is open")
                    .isTrue();
            assertThat(GrpcEventLoops.isRunning()).as("the catalog still holds its lease").isTrue();
        } finally {
            catalog.close();
        }
        assertThat(GrpcEventLoopThreads.awaitNone())
                .as("no %s* thread once the catalog closed", GrpcEventLoopThreads.PREFIX)
                .isTrue();
    }

    /**
     * Takes a baseline of the group's count of event loops started while it runs, before a client
     * opens its lease ({@link EventLoopObserver}).
     */
    private static EventLoopObserver.LoopStarts loopStartsFromNow() {
        return EventLoopObserver.loopStartsFromNow(
                GrpcEventLoops::isRunning, GrpcEventLoops::loopsStartedWhileRunning);
    }
}
