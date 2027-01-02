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

import com.google.bigtable.v2.MutateRowsRequest;
import com.google.cloud.bigtable.data.v2.models.RowMutationEntry;
import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.bigtable.RecordingBigtableService;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.sink.mutaterows.writer.BigtableWriter;
import io.github.flink.gcp.connector.bigtable.sink.mutaterows.writer.MutationBatcher;
import io.github.flink.gcp.connector.bigtable.sink.mutaterows.writer.MutationBatcherFactory;
import io.github.flink.gcp.connector.bigtable.sink.serializer.BigtableSerializationSchema;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.BigtableStagedSink;
import io.github.flink.gcp.connector.testutils.FakeMailboxExecutor;
import io.github.flink.gcp.connector.testutils.TestSinkWriterMetricGroup;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The MutateRows sink carries its authorized view from the builder to the batches it sends, and
 * every runtime that could reach the table behind the view refuses a configuration that skipped the
 * builder's checks ({@code docs/adr/0217}).
 */
class AuthorizedViewSinkTest {

    private static final TableDestination TABLE = TableDestination.of("p", "i", "t");

    private static final BigtableSerializationSchema<String> SERIALIZER =
            (element, context) -> RowMutationEntry.create(element).setCell("cf", "q", element);

    @Test
    void theBuiltSinkBatchesThroughTheViewUnderItsProfile() throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            BigtableMutateRowsSink<String> sink =
                    (BigtableMutateRowsSink<String>)
                            BigtableSink.<String>builder()
                                    .table(TABLE)
                                    .serializer(SERIALIZER)
                                    .appProfileId("profile")
                                    .authorizedViewId("v")
                                    .emulatorEndpoint(service.endpointText())
                                    .build();
            MutationBatcherFactory factory =
                    BigtableMutateRowsSink.batcherFactory(sink.getConfig(), null, null, null);
            try {
                MutationBatcher batcher = factory.create(TABLE);
                try {
                    batcher.add(RowMutationEntry.create("k").setCell("cf", "q", "x"))
                            .get(30, TimeUnit.SECONDS);
                } finally {
                    batcher.close();
                }
            } finally {
                factory.close();
            }

            MutateRowsRequest request = service.requests(MutateRowsRequest.class).get(0);
            assertThat(
                            List.of(
                                    request.getTableName(),
                                    request.getAuthorizedViewName(),
                                    request.getAppProfileId()))
                    .isEqualTo(
                            List.of(
                                    "",
                                    "projects/p/instances/i/tables/t/authorizedViews/v",
                                    "profile"));
        }
    }

    @Test
    void theWriterRefusesTableCreationThroughAView() {
        BigtableSinkConfig<String> config =
                config(
                        CreateDisposition.CREATE_IF_NEEDED,
                        TableCreateOptions.builder().columnFamily("cf").build());

        assertThatThrownBy(
                        () ->
                                new BigtableWriter<String>(
                                        config,
                                        null,
                                        null,
                                        new FakeMailboxExecutor(),
                                        TestSinkWriterMetricGroup.create()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "createDisposition is CREATE_IF_NEEDED but writes go through an authorized"
                                + " view");
    }

    @Test
    void theStagedSinkRefusesAView() {
        assertThatThrownBy(
                        () ->
                                new BigtableStagedSink<>(
                                        config(CreateDisposition.CREATE_NEVER, null),
                                        BigtableStagedOptions.builder()
                                                .markerFamily("markers")
                                                .build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Bigtable EXACTLY_ONCE cannot write through an authorized view");
    }

    @Test
    void theValidatedTableSinkRefusesAView() {
        assertThatThrownBy(
                        () ->
                                new BigtableMutateRowsSink<>(
                                        config(CreateDisposition.CREATE_NEVER, null),
                                        TABLE,
                                        TableCreateOptions.builder().columnFamily("cf").build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "a validated initialDestination cannot be combined with an authorized"
                                + " view");
    }

    /** A configuration carrying a view that, unlike the builder's, nothing has checked. */
    private static BigtableSinkConfig<String> config(
            CreateDisposition disposition, TableCreateOptions createOptions) {
        return new BigtableSinkConfig<>(
                new FixedDestinationResolver(TABLE),
                SERIALIZER,
                "profile",
                "v",
                BigtableWriterOptions.defaults(),
                FailureHandler.failJob(),
                null,
                ClientEndpoint.serviceDefault(),
                ClientEndpoint.serviceDefault(),
                disposition,
                createOptions,
                false,
                false,
                null);
    }
}
