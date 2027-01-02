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

package io.github.flink.gcp.connector.bigtable.sink.singlerow;

import com.google.api.gax.tracing.BaseApiTracerFactory;
import com.google.cloud.bigtable.data.v2.models.RowMutationEntry;
import io.github.flink.gcp.connector.bigtable.SpanRecorder;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.sink.BigtableDeliveryGuarantee;
import io.github.flink.gcp.connector.bigtable.sink.BigtableSink;
import io.github.flink.gcp.connector.bigtable.sink.BigtableStagedOptions;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.writer.DefaultSingleRowClientFactory;
import io.github.flink.gcp.connector.bigtable.sink.tables.BigtableStagedTableAdmin;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that the staged exactly-once sink hands its committer's data clients the Data API endpoint
 * and its metadata clients the Admin API endpoint (ADR-0213). The two endpoints are distinct, so a
 * swap between the two families, which the compiler cannot see, fails here.
 */
class BigtableStagedSinkEndpointTest {

    private static final String DATA = "bigtable.us-central1.rep.googleapis.com";
    private static final String ADMIN = "bigtableadmin.googleapis.com";
    private static final TableDestination TABLE = TableDestination.of("p", "i", "t");

    @Test
    void theCommittersDataClientsAndTheMetadataClientsTakeTheirOwnEndpoints() throws Exception {
        @SuppressWarnings("unchecked")
        BigtableStagedSink<String> sink =
                (BigtableStagedSink<String>)
                        BigtableSink.<String>builder()
                                .table(TABLE)
                                .serializer(
                                        (value, context) ->
                                                RowMutationEntry.create(value)
                                                        .setCell("data", "q", 1000, value))
                                .appProfileId("profile")
                                .endpoint(DATA)
                                .adminEndpoint(ADMIN)
                                .deliveryGuarantee(BigtableDeliveryGuarantee.EXACTLY_ONCE)
                                .stagedOptions(
                                        BigtableStagedOptions.builder()
                                                .markerFamily("markers")
                                                .build())
                                .build();

        try (DefaultSingleRowClientFactory committerClients =
                (DefaultSingleRowClientFactory)
                        sink.clientFactories(null, null, null).create("profile")) {
            assertThat(committerClients.settings(TABLE).getStubSettings().getEndpoint())
                    .isEqualTo(DATA + ":443");
        }
        // The instance the committer resolves reaches the clients of every profile.
        try (SpanRecorder spans = new SpanRecorder();
                DefaultSingleRowClientFactory traced =
                        (DefaultSingleRowClientFactory)
                                sink.clientFactories(null, null, spans.openTelemetry())
                                        .create("profile")) {
            assertThat(traced.settings(TABLE).getStubSettings().getTracerFactory())
                    .isNotSameAs(BaseApiTracerFactory.getInstance());
        }
        BigtableStagedTableAdmin metadata = sink.tableAdmin(null);
        assertThat(metadata.tableSettings().getEndpoint()).isEqualTo(ADMIN + ":443");
        assertThat(metadata.instanceSettings().getEndpoint()).isEqualTo(ADMIN + ":443");
    }
}
