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

import com.google.bigtable.v2.CheckAndMutateRowRequest;
import com.google.bigtable.v2.MutateRowsRequest;
import com.google.bigtable.v2.ReadModifyWriteRowRequest;
import com.google.bigtable.v2.ReadRowsRequest;
import com.google.bigtable.v2.SampleRowKeysRequest;
import com.google.cloud.bigtable.data.v2.models.Mutation;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.cloud.bigtable.data.v2.models.RowMutationEntry;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.bigtable.sink.BigtableWriterOptions;
import io.github.flink.gcp.connector.bigtable.sink.mutaterows.writer.DefaultMutationBatcherFactory;
import io.github.flink.gcp.connector.bigtable.sink.mutaterows.writer.MutationBatcher;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.BigtableRequestOptions;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.writer.DefaultSingleRowClientFactory;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.writer.ReadModifyWriteRowRequest.Rule;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.writer.SingleRowClient;
import io.github.flink.gcp.connector.bigtable.source.BigtableSource;
import io.github.flink.gcp.connector.bigtable.source.BigtableSourceConfig;
import io.github.flink.gcp.connector.bigtable.source.TestSources;
import io.github.flink.gcp.connector.bigtable.source.readrows.BigtableScanSource;
import io.github.flink.gcp.connector.bigtable.source.readrows.enumerator.DataClientRowKeySampler;
import io.github.flink.gcp.connector.bigtable.source.readrows.enumerator.RowKeySampler;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.DataClientRowStreamOpener;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.RowStream;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.RowStreamOpener;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every client-building component of the module addresses an authorized view on the wire when one
 * is configured, and the table when none is.
 *
 * <p>Run against {@link RecordingBigtableService} rather than the emulator, which answers every
 * view-scoped request {@code NOT_FOUND: table ""}: the resource name a request carries is the one
 * thing a passing call cannot show. Each case asserts both fields, because the client sets exactly
 * one of them, and runs a table-only control so a fixture that ignored the view would fail.
 */
class AuthorizedViewWireTest {

    private static final TableDestination TABLE = TableDestination.of("p", "i", "t");
    private static final String VIEW = "v";
    private static final String TABLE_NAME = "projects/p/instances/i/tables/t";
    private static final String VIEW_NAME = TABLE_NAME + "/authorizedViews/v";

    @Test
    void theSamplerSamplesThroughTheView() throws Exception {
        assertThat(sampled(VIEW)).isEqualTo(List.of("", VIEW_NAME));
        assertThat(sampled(null)).isEqualTo(List.of(TABLE_NAME, ""));
    }

    @Test
    void theRowStreamOpenerReadsThroughTheView() throws Exception {
        assertThat(streamed(VIEW)).isEqualTo(List.of("", VIEW_NAME));
        assertThat(streamed(null)).isEqualTo(List.of(TABLE_NAME, ""));
    }

    @Test
    void theBatcherWritesThroughTheView() throws Exception {
        assertThat(batched(VIEW)).isEqualTo(List.of("", VIEW_NAME));
        assertThat(batched(null)).isEqualTo(List.of(TABLE_NAME, ""));
    }

    @Test
    void theSingleRowRequestsAddressTheViewTheyAreStartedOn() throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            DefaultSingleRowClientFactory factory =
                    new DefaultSingleRowClientFactory(
                            null,
                            BigtableRequestOptions.builder().build(),
                            ClientEndpoint.emulator(service.endpoint()),
                            null,
                            false,
                            null,
                            null);
            try {
                SingleRowClient client = factory.create(TABLE);
                ByteString key = ByteString.copyFromUtf8("k");
                new io.github.flink.gcp.connector.bigtable.sink.singlerow.writer
                                .CheckAndMutateRowRequest(
                                key, null, Mutation.create().setCell("cf", "q", "x"), null)
                        .start(client, BigtableTargets.of(TABLE, VIEW))
                        .get(30, TimeUnit.SECONDS);
                new io.github.flink.gcp.connector.bigtable.sink.singlerow.writer
                                .ReadModifyWriteRowRequest(
                                key, List.of(Rule.increment("cf", ByteString.copyFromUtf8("n"), 1)))
                        .start(client, BigtableTargets.of(TABLE, VIEW))
                        .get(30, TimeUnit.SECONDS);
                new io.github.flink.gcp.connector.bigtable.sink.singlerow.writer
                                .CheckAndMutateRowRequest(
                                key, null, Mutation.create().setCell("cf", "q", "x"), null)
                        .start(client, BigtableTargets.of(TABLE, null))
                        .get(30, TimeUnit.SECONDS);
                factory.release(TABLE);
            } finally {
                factory.close();
            }
            CheckAndMutateRowRequest control =
                    service.requests(CheckAndMutateRowRequest.class).get(1);
            assertThat(List.of(control.getTableName(), control.getAuthorizedViewName()))
                    .isEqualTo(List.of(TABLE_NAME, ""));

            CheckAndMutateRowRequest conditional =
                    service.requests(CheckAndMutateRowRequest.class).get(0);
            assertThat(List.of(conditional.getTableName(), conditional.getAuthorizedViewName()))
                    .isEqualTo(List.of("", VIEW_NAME));
            ReadModifyWriteRowRequest readModifyWrite =
                    service.requests(ReadModifyWriteRowRequest.class).get(0);
            assertThat(
                            List.of(
                                    readModifyWrite.getTableName(),
                                    readModifyWrite.getAuthorizedViewName()))
                    .isEqualTo(List.of("", VIEW_NAME));
        }
    }

    @Test
    void theBuiltSourceSamplesAndReadsThroughTheViewUnderItsProfile() throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            BigtableSourceConfig<String> config =
                    ((BigtableScanSource<String>)
                                    BigtableSource.<String>builder()
                                            .table(TABLE)
                                            .deserializer(new TestSources.RowKeyDeserializer())
                                            .emulatorEndpoint(service.endpointText())
                                            .appProfileId("profile")
                                            .authorizedViewId(VIEW)
                                            .build())
                            .getConfig();
            RowKeySampler sampler = config.getSamplerFactory().create();
            try {
                sampler.useCredentials(null);
                sampler.sample(config.getTarget());
            } finally {
                sampler.close();
            }
            RowStreamOpener opener = config.getOpener();
            try {
                opener.useCredentials(null);
                RowStream stream =
                        opener.open(config.getTarget(), ByteStringRange.unbounded(), null);
                try {
                    assertThat(stream.next()).isNull();
                } finally {
                    stream.close();
                }
            } finally {
                opener.close();
            }

            SampleRowKeysRequest sample = service.requests(SampleRowKeysRequest.class).get(0);
            assertThat(List.of(sample.getAuthorizedViewName(), sample.getAppProfileId()))
                    .isEqualTo(List.of(VIEW_NAME, "profile"));
            ReadRowsRequest read = service.requests(ReadRowsRequest.class).get(0);
            assertThat(List.of(read.getAuthorizedViewName(), read.getAppProfileId()))
                    .isEqualTo(List.of(VIEW_NAME, "profile"));
        }
    }

    /** Returns the sample request's table name and authorized view name, in that order. */
    private static List<String> sampled(@Nullable String view) throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            DataClientRowKeySampler sampler =
                    new DataClientRowKeySampler(null, ClientEndpoint.emulator(service.endpoint()));
            try {
                sampler.sample(BigtableReadTarget.table(TABLE, view));
            } finally {
                sampler.close();
            }
            SampleRowKeysRequest request = service.requests(SampleRowKeysRequest.class).get(0);
            return List.of(request.getTableName(), request.getAuthorizedViewName());
        }
    }

    /** Returns the read request's table name and authorized view name, in that order. */
    private static List<String> streamed(@Nullable String view) throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            DataClientRowStreamOpener opener =
                    new DataClientRowStreamOpener(
                            null, ClientEndpoint.emulator(service.endpoint()), false);
            try {
                opener.useCredentials(null);
                RowStream stream =
                        opener.open(
                                BigtableReadTarget.table(TABLE, view),
                                ByteStringRange.unbounded(),
                                null);
                try {
                    assertThat(stream.next()).isNull();
                } finally {
                    stream.close();
                }
            } finally {
                opener.close();
            }
            ReadRowsRequest request = service.requests(ReadRowsRequest.class).get(0);
            return List.of(request.getTableName(), request.getAuthorizedViewName());
        }
    }

    /** Returns the batch request's table name and authorized view name, in that order. */
    private static List<String> batched(@Nullable String view) throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            DefaultMutationBatcherFactory factory =
                    new DefaultMutationBatcherFactory(
                            null,
                            view,
                            BigtableWriterOptions.defaults(),
                            ClientEndpoint.emulator(service.endpoint()),
                            null,
                            false,
                            null,
                            null);
            try {
                MutationBatcher batcher = factory.create(TABLE);
                try {
                    batcher.add(RowMutationEntry.create("k").setCell("cf", "q", "x"));
                } finally {
                    batcher.close();
                }
            } finally {
                factory.close();
            }
            MutateRowsRequest request = service.requests(MutateRowsRequest.class).get(0);
            return List.of(request.getTableName(), request.getAuthorizedViewName());
        }
    }
}
