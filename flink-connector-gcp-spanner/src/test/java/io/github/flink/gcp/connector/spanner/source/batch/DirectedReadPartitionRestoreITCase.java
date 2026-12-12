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

package io.github.flink.gcp.connector.spanner.source.batch;

import org.apache.flink.util.InstantiationUtil;

import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.KeySet;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Partition;
import com.google.cloud.spanner.PartitionOptions;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.TestPartitions;
import com.google.cloud.spanner.TimestampBound;
import com.google.spanner.v1.DirectedReadOptions;
import com.google.spanner.v1.DirectedReadOptions.IncludeReplicas;
import com.google.spanner.v1.DirectedReadOptions.ReplicaSelection;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.spanner.AbstractSpannerEmulatorITCase;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.StallingSpannerServer;
import io.github.flink.gcp.connector.spanner.TestDirectedReads;
import io.github.flink.gcp.connector.spanner.source.SpannerReadOperation;
import io.github.flink.gcp.connector.spanner.source.batch.enumerator.BatchClientPartitionPlanner;
import io.github.flink.gcp.connector.spanner.source.batch.enumerator.PartitionPlan;
import io.github.flink.gcp.connector.spanner.source.batch.reader.BatchClientStructStreamOpener;
import io.github.flink.gcp.connector.spanner.source.batch.reader.StructStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that a bounded read restored with changed directed-read options reads by the new ones.
 *
 * <p>A partition the planner makes is checkpointed with whatever request options it carries, and a
 * request option outranks the reading client's default. The planner routes its own client by the
 * options but must not put them on the partitions; what the client library puts there is outside
 * this connector, so the test plans for real, against the emulator, rather than building a
 * partition by hand.
 */
class DirectedReadPartitionRestoreITCase extends AbstractSpannerEmulatorITCase {

    /** The options the plan was made under. */
    private static final DirectedReadOptions PLANNED =
            DirectedReadOptions.newBuilder()
                    .setIncludeReplicas(
                            IncludeReplicas.newBuilder()
                                    .addReplicaSelections(
                                            ReplicaSelection.newBuilder().setLocation("us-east4")))
                    .build();

    @Test
    @Timeout(120)
    void aPartitionPlannedUnderOneRoutingIsReadByTheRestoredReadersRouting() throws Exception {
        DatabaseDestination database =
                createDatabase(
                        Dialect.GOOGLE_STANDARD_SQL,
                        "CREATE TABLE singers (id INT64 NOT NULL, name STRING(MAX))"
                                + " PRIMARY KEY (id)");
        client(database)
                .write(
                        Collections.singletonList(
                                Mutation.newInsertBuilder("singers")
                                        .set("id")
                                        .to(1)
                                        .set("name")
                                        .to("Ada")
                                        .build()));
        EmulatorEndpoint emulator = EmulatorEndpoint.parse(emulatorEndpoint(), "emulatorEndpoint");

        PartitionPlan query;
        PartitionPlan read;
        try (BatchClientPartitionPlanner planner =
                new BatchClientPartitionPlanner(
                        database, ClientEndpoint.emulator(emulator), true, PLANNED)) {
            query =
                    planner.plan(
                            SpannerReadOperation.query(Statement.of("SELECT id FROM singers")),
                            TimestampBound.strong(),
                            PartitionOptions.getDefaultInstance(),
                            false,
                            null);
        }
        try (BatchClientPartitionPlanner planner =
                new BatchClientPartitionPlanner(
                        database, ClientEndpoint.emulator(emulator), true, PLANNED)) {
            read =
                    planner.plan(
                            SpannerReadOperation.read(
                                    "singers", KeySet.all(), Arrays.asList("id", "name")),
                            TimestampBound.strong(),
                            PartitionOptions.getDefaultInstance(),
                            false,
                            null);
        }
        assertThat(query.getPartitions()).isNotEmpty();
        assertThat(read.getPartitions()).isNotEmpty();
        for (Partition partition : query.getPartitions()) {
            assertThat(TestPartitions.carriesDirectedReadOptions(partition))
                    .as("a planned query partition carries directed-read options of its own")
                    .isFalse();
        }
        for (Partition partition : read.getPartitions()) {
            assertThat(TestPartitions.carriesDirectedReadOptions(partition))
                    .as("a planned read partition carries directed-read options of its own")
                    .isFalse();
        }

        // Checkpointed and restored the way the split serializer stores it, then read by a reader
        // configured with different options.
        Partition restored =
                InstantiationUtil.clone(query.getPartitions().get(0), getClass().getClassLoader());
        StallingSpannerServer server = StallingSpannerServer.startAnsweringSessions();
        BatchClientStructStreamOpener opener =
                new BatchClientStructStreamOpener(
                        database,
                        ClientEndpoint.emulator(server.endpoint()),
                        true,
                        TestDirectedReads.US_EAST1_READ_ONLY);
        StructStream stream = null;
        try {
            stream = opener.open(query.getBatchTransactionId(), restored);
            CompletableFuture.runAsync(stream::next);

            assertThat(server.awaitStalledCall(30)).as("a read reached the server").isTrue();
            assertThat(server.queries())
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
}
