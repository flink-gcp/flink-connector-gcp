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

package io.github.flink.gcp.connector.spanner.table.source;

import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;

import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.TestPartitions;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.StallingSpannerServer;
import io.github.flink.gcp.connector.spanner.TestDirectedReads;
import io.github.flink.gcp.connector.spanner.source.batch.reader.BatchClientStructStreamOpener;
import io.github.flink.gcp.connector.spanner.source.batch.reader.StructStream;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.DefaultSpannerChangeStreamCoordinatorClientFactory;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.SpannerChangeStreamCoordinatorClient;
import io.github.flink.gcp.connector.spanner.table.SpannerClientMetricsConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that directed-read options set as a client's default reach the requests a source's
 * components send, which neither the emulator (it has no replicas) nor the settings tests can show:
 * the client library, not this connector, copies the default onto each read-only request.
 *
 * <p>Each component reads from a server that holds the read open, and the test inspects the request
 * that arrived.
 */
class DirectedReadRequestTest {

    private static final DatabaseDestination DATABASE = DatabaseDestination.of("p", "i", "d");

    @AfterEach
    void noLeaseIsLeftOpen() {
        assertThat(GrpcEventLoops.isRunning()).as("a lease was left open").isFalse();
    }

    @Test
    @Timeout(60)
    void aRestoredPartitionIsReadByTheReadersOptions() throws Exception {
        // The partition carries no directed-read options of its own, as one the planner made does
        // not (DirectedReadPartitionRestoreITCase), so the options on the request are the reader
        // client's default.
        StallingSpannerServer server = StallingSpannerServer.startAnsweringSessions();
        BatchClientStructStreamOpener opener =
                new BatchClientStructStreamOpener(
                        DATABASE,
                        ClientEndpoint.emulator(server.endpoint()),
                        true,
                        TestDirectedReads.US_EAST1_READ_ONLY);
        StructStream stream = null;
        try {
            stream =
                    opener.open(
                            TestPartitions.batchTransactionId(),
                            TestPartitions.queryPartition("token", "SELECT id FROM t"));
            CompletableFuture.runAsync(stream::next);

            assertThat(server.awaitStalledCall(30)).as("a read reached the server").isTrue();
            assertThat(server.queries())
                    .singleElement()
                    .satisfies(
                            request -> {
                                assertThat(request.getPartitionToken())
                                        .isEqualTo(ByteString.copyFromUtf8("token"));
                                assertThat(request.getDirectedReadOptions())
                                        .isEqualTo(TestDirectedReads.US_EAST1_READ_ONLY);
                            });
        } finally {
            // The server goes first, so the held read fails at once rather than holding the close.
            try {
                server.close();
            } finally {
                try {
                    if (stream != null) {
                        stream.close();
                    }
                } finally {
                    opener.close();
                }
            }
        }
    }

    @Test
    @Timeout(60)
    void theCoordinatorsMetadataQueriesCarryTheOptions() throws Exception {
        try (StallingSpannerServer server = StallingSpannerServer.startAnsweringSessions()) {
            SpannerChangeStreamCoordinatorClient client =
                    new DefaultSpannerChangeStreamCoordinatorClientFactory(
                                    DATABASE,
                                    "orders",
                                    Duration.ofDays(7),
                                    ClientEndpoint.emulator(server.endpoint()),
                                    null,
                                    true,
                                    TestDirectedReads.US_EAST1_READ_ONLY)
                            .create((ClientMetrics) null);
            try {
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                client.initialize();
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

                assertThat(server.awaitStalledCall(30)).as("a query reached the server").isTrue();
                assertThat(server.queries())
                        .singleElement()
                        .satisfies(
                                request ->
                                        assertThat(request.getDirectedReadOptions())
                                                .isEqualTo(TestDirectedReads.US_EAST1_READ_ONLY));
            } finally {
                client.close();
            }
        }
    }

    @Test
    @Timeout(60)
    void aLookupsPointReadCarriesTheOptions() throws Exception {
        StallingSpannerServer server = StallingSpannerServer.startAnsweringSessions();
        SpannerDatabaseRowLookup lookup =
                new SpannerDatabaseRowLookup(
                        DATABASE,
                        "people",
                        Collections.singletonList("id"),
                        null,
                        server.endpoint().getTarget(),
                        null,
                        SpannerClientMetricsConfig.unset(),
                        null,
                        null,
                        TestDirectedReads.US_EAST1_READ_ONLY,
                        null);
        try {
            lookup.open(new UnregisteredMetricsGroup());
            CompletableFuture.runAsync(() -> lookup.read(Key.of(1L)));

            assertThat(server.awaitStalledCall(30)).as("a read reached the server").isTrue();
            assertThat(server.reads())
                    .singleElement()
                    .satisfies(
                            request ->
                                    assertThat(request.getDirectedReadOptions())
                                            .isEqualTo(TestDirectedReads.US_EAST1_READ_ONLY));
        } finally {
            // The server goes first, so the held read fails at once rather than holding the close.
            try {
                server.close();
            } finally {
                lookup.close();
            }
        }
    }
}
