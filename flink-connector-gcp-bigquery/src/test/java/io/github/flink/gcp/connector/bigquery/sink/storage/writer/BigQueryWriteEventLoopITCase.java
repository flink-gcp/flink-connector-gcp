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

package io.github.flink.gcp.connector.bigquery.sink.storage.writer;

import com.google.cloud.bigquery.storage.v1.ProtoRows;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.storage.BufferedStreamOptions;
import io.github.flink.gcp.connector.testutils.EventLoopObserver;
import io.github.flink.gcp.connector.testutils.GrpcEventLoopThreads;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The Storage Write API clients run on the connector's own gRPC event-loop group and stop it when
 * they close (#2237).
 *
 * <p>gRPC's shared group is destroyed a second after its last channel closes, which for a job-jar
 * deployment is after Flink has closed the job's class loader; under {@code
 * cluster.uncaught-exception-handling: FAIL} that exits the TaskManager. What makes the connector
 * immune is that its channels never use that group and that its own group has stopped by the time
 * {@code close()} returns. These tests observe that the client's channels run on the connector's
 * group through base's count of the group's event loops started while the client is open ({@link
 * EventLoopObserver}), and that the group stopped through its thread names once the client closed.
 * The emulator path is the one a test can reach; the production default-stream path builds its
 * transport provider in {@code StreamWriterRowAppenderFactory.productionChannelProvider}, which
 * {@code StreamWriterRowAppenderFactoryTest} covers.
 */
class BigQueryWriteEventLoopITCase extends AbstractBigQueryEmulatorITCase {

    @Test
    void theDefaultStreamAppenderRunsOnTheGroupAndStopsItOnClose() throws Exception {
        NameColumnSerializer serializer = new NameColumnSerializer();
        TableDestination destination = TableDestination.of(PROJECT, DATASET, "event_loop_default");
        createTable("event_loop_default", serializer.getTableSchema(destination));
        assertThat(
                        EventLoopObserver.awaitNoGroup(
                                GrpcEventLoops::isRunning, Duration.ofSeconds(60)))
                .as(
                        "no lease and no %s* thread before the client opens",
                        GrpcEventLoopThreads.PREFIX)
                .isTrue();
        EventLoopObserver.LoopStarts starts =
                EventLoopObserver.loopStartsFromNow(
                        GrpcEventLoops::isRunning, GrpcEventLoops::loopsStartedWhileRunning);

        try (RowAppender appender =
                emulatorAppenderFactory()
                        .create(destination, serializer.getDescriptor(destination), null)) {
            appender.append(
                            ProtoRows.newBuilder()
                                    .addSerializedRows(serializer.serialize("alice"))
                                    .build())
                    .get(30, TimeUnit.SECONDS);

            assertThat(starts.anyStarted())
                    .as("a group event loop started while appending")
                    .isTrue();
            assertThat(GrpcEventLoops.isRunning())
                    .as("the appender still holds its lease")
                    .isTrue();
        }

        assertThat(GrpcEventLoopThreads.awaitNone())
                .as("no %s* thread once the appender closed", GrpcEventLoopThreads.PREFIX)
                .isTrue();
    }

    @Test
    void theBufferedStreamServiceRunsOnTheGroupAndStopsItOnClose() throws Exception {
        NameColumnSerializer serializer = new NameColumnSerializer();
        TableDestination destination = TableDestination.of(PROJECT, DATASET, "event_loop_buffered");
        createTable("event_loop_buffered", serializer.getTableSchema(destination));
        assertThat(
                        EventLoopObserver.awaitNoGroup(
                                GrpcEventLoops::isRunning, Duration.ofSeconds(60)))
                .as(
                        "no lease and no %s* thread before the client opens",
                        GrpcEventLoopThreads.PREFIX)
                .isTrue();
        EventLoopObserver.LoopStarts starts =
                EventLoopObserver.loopStartsFromNow(
                        GrpcEventLoops::isRunning, GrpcEventLoops::loopsStartedWhileRunning);

        try (BufferedStreamService service =
                new WriteClientBufferedStreamService(
                        null,
                        BufferedStreamOptions.builder().build(),
                        ClientEndpoint.emulator(
                                EmulatorEndpoint.parse(grpcEndpoint(), "emulatorEndpoint")))) {
            String streamName = service.createBufferedStream(destination);
            try (OffsetRowAppender appender =
                    service.openAppender(streamName, serializer.getDescriptor(destination))) {
                appender.append(
                                ProtoRows.newBuilder()
                                        .addSerializedRows(serializer.serialize("bob"))
                                        .build(),
                                0)
                        .get(30, TimeUnit.SECONDS);
            }

            assertThat(starts.anyStarted())
                    .as("a group event loop started while the service is open")
                    .isTrue();
            assertThat(GrpcEventLoops.isRunning()).as("the service still holds its lease").isTrue();
        }

        assertThat(GrpcEventLoopThreads.awaitNone())
                .as("no %s* thread once the service closed", GrpcEventLoopThreads.PREFIX)
                .isTrue();
    }
}
