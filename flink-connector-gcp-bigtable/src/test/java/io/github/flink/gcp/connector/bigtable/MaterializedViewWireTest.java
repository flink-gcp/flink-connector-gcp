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

import com.google.bigtable.v2.ReadRowsRequest;
import com.google.bigtable.v2.SampleRowKeysRequest;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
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

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The scan source's sample and split reads address a materialized view on the wire when one is
 * configured. Run against {@link RecordingBigtableService} rather than the emulator, whose
 * materialized view admin calls end its process and whose data calls read only {@code table_name}
 * (#2551). Each case asserts the three resource names, because the client sets exactly one of them,
 * beside a table control so a fixture that ignored the target would fail.
 */
class MaterializedViewWireTest {

    private static final BigtableReadTarget VIEW =
            BigtableReadTarget.materializedView("p", "i", "mv");
    private static final BigtableReadTarget TABLE =
            BigtableReadTarget.table(TableDestination.of("p", "i", "t"), null);
    private static final List<String> VIEW_NAMES =
            List.of("", "", "projects/p/instances/i/materializedViews/mv");
    private static final List<String> TABLE_NAMES =
            List.of("projects/p/instances/i/tables/t", "", "");

    @Test
    void theSamplerSamplesTheView() throws Exception {
        assertThat(sampled(VIEW)).isEqualTo(VIEW_NAMES);
        assertThat(sampled(TABLE)).isEqualTo(TABLE_NAMES);
    }

    @Test
    void theRowStreamOpenerReadsTheView() throws Exception {
        assertThat(streamed(VIEW)).isEqualTo(VIEW_NAMES);
        assertThat(streamed(TABLE)).isEqualTo(TABLE_NAMES);
    }

    @Test
    void theBuiltSourceSamplesAndReadsTheViewUnderItsProfile() throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            BigtableSourceConfig<String> config =
                    ((BigtableScanSource<String>)
                                    BigtableSource.<String>builder()
                                            .materializedView("p", "i", "mv")
                                            .deserializer(new TestSources.RowKeyDeserializer())
                                            .emulatorEndpoint(service.endpointText())
                                            .appProfileId("profile")
                                            .build())
                            .getConfig();
            assertThat(config.getTarget()).isEqualTo(VIEW);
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
                read(opener, config.getTarget());
            } finally {
                opener.close();
            }

            SampleRowKeysRequest sample = service.requests(SampleRowKeysRequest.class).get(0);
            assertThat(names(sample)).isEqualTo(VIEW_NAMES);
            assertThat(sample.getAppProfileId()).isEqualTo("profile");
            ReadRowsRequest read = service.requests(ReadRowsRequest.class).get(0);
            assertThat(names(read)).isEqualTo(VIEW_NAMES);
            assertThat(read.getAppProfileId()).isEqualTo("profile");
        }
    }

    private static List<String> sampled(BigtableReadTarget target) throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            DataClientRowKeySampler sampler =
                    new DataClientRowKeySampler(null, ClientEndpoint.emulator(service.endpoint()));
            try {
                sampler.sample(target);
            } finally {
                sampler.close();
            }
            return names(service.requests(SampleRowKeysRequest.class).get(0));
        }
    }

    private static List<String> streamed(BigtableReadTarget target) throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            DataClientRowStreamOpener opener =
                    new DataClientRowStreamOpener(
                            null, ClientEndpoint.emulator(service.endpoint()), false);
            try {
                opener.useCredentials(null);
                read(opener, target);
            } finally {
                opener.close();
            }
            return names(service.requests(ReadRowsRequest.class).get(0));
        }
    }

    private static void read(RowStreamOpener opener, BigtableReadTarget target) throws Exception {
        RowStream stream = opener.open(target, ByteStringRange.unbounded(), null);
        try {
            assertThat(stream.next()).isNull();
        } finally {
            stream.close();
        }
    }

    private static List<String> names(SampleRowKeysRequest request) {
        return List.of(
                request.getTableName(),
                request.getAuthorizedViewName(),
                request.getMaterializedViewName());
    }

    private static List<String> names(ReadRowsRequest request) {
        return List.of(
                request.getTableName(),
                request.getAuthorizedViewName(),
                request.getMaterializedViewName());
    }
}
