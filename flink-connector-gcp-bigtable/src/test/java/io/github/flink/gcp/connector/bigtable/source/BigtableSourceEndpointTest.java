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

package io.github.flink.gcp.connector.bigtable.source;

import org.apache.flink.util.InstantiationUtil;

import com.google.api.gax.core.NoCredentialsProvider;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.source.changestream.enumerator.DefaultChangeStreamCoordinatorClient;
import io.github.flink.gcp.connector.bigtable.source.changestream.reader.DataClientChangeStreamOpener;
import io.github.flink.gcp.connector.bigtable.source.changestream.reader.DefaultChangeStreamRestoreResolver;
import io.github.flink.gcp.connector.bigtable.source.readrows.BigtableScanSource;
import io.github.flink.gcp.connector.bigtable.source.readrows.enumerator.DataClientRowKeySampler;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.DataClientRowStreamOpener;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamMutationDeserializationSchema;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that the scan and Change Streams source builders carry their endpoints to every client
 * their sources open, and refuse what ADR-0213 refuses.
 */
class BigtableSourceEndpointTest {

    private static final TableDestination TABLE = TableDestination.of("p", "i", "t");
    private static final String DATA = "bigtable.us-central1.rep.googleapis.com";
    private static final String DATA_TARGET = DATA + ":443";
    private static final String ADMIN = "https://bigtableadmin-psc.p.googleapis.com:8443";
    private static final String ADMIN_TARGET = "bigtableadmin-psc.p.googleapis.com:8443";

    @Test
    void theScanSourcesSamplerAndReadersFollowTheEndpoint() throws Exception {
        BigtableSourceConfig<String> config =
                ((BigtableScanSource<String>) scan().endpoint(DATA).build()).getConfig();

        assertThat(
                        ((DataClientRowKeySampler) config.getSamplerFactory().create())
                                .settings(BigtableReadTarget.table(TABLE, null))
                                .getStubSettings()
                                .getEndpoint())
                .isEqualTo(DATA_TARGET);
        assertThat(
                        ((DataClientRowStreamOpener) config.getOpener())
                                .settings(BigtableReadTarget.table(TABLE, null))
                                .getStubSettings()
                                .getEndpoint())
                .isEqualTo(DATA_TARGET);
    }

    @Test
    void theScanSourceRefusesTheEndpointBesideAnEmulator() {
        assertThatThrownBy(() -> scan().endpoint(DATA).emulatorEndpoint("localhost:1").build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith(
                        "endpoint(...) cannot be combined with emulatorEndpoint(...)");
    }

    @Test
    void everyChangeStreamsClientFollowsItsEndpoint() throws Exception {
        BigtableChangeStreamSourceConfig<BigtableChangeStreamMutation> config =
                InstantiationUtil.clone(
                                changeStreams().endpoint(DATA).adminEndpoint(ADMIN).build(),
                                getClass().getClassLoader())
                        .getConfig();

        assertThat(
                        ((DataClientChangeStreamOpener) config.getOpener())
                                .settings(TABLE)
                                .getStubSettings()
                                .getEndpoint())
                .isEqualTo(DATA_TARGET);
        try (DefaultChangeStreamCoordinatorClient coordinator =
                (DefaultChangeStreamCoordinatorClient)
                        config.getCoordinatorClientFactory().create()) {
            assertEndpoints(coordinator);
        }
        DefaultChangeStreamRestoreResolver resolver =
                (DefaultChangeStreamRestoreResolver) config.getRestoreResolver();
        resolver.useCredentials(NoCredentialsProvider.create());
        try (DefaultChangeStreamCoordinatorClient restore = resolver.newClient()) {
            assertEndpoints(restore);
        }
    }

    @Test
    void theChangeStreamsSourceRefusesEitherEndpointWithoutTheOther() {
        assertThatThrownBy(() -> changeStreams().endpoint(DATA).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith(
                        "The Change Streams source requires both endpoint(...) and"
                                + " adminEndpoint(...)");
        assertThatThrownBy(() -> changeStreams().adminEndpoint(ADMIN).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith("The Change Streams source requires both");
    }

    private static void assertEndpoints(DefaultChangeStreamCoordinatorClient client)
            throws Exception {
        assertThat(client.dataSettings().getStubSettings().getEndpoint()).isEqualTo(DATA_TARGET);
        assertThat(client.tableAdminSettings().getEndpoint()).isEqualTo(ADMIN_TARGET);
        assertThat(client.instanceAdminSettings().getEndpoint()).isEqualTo(ADMIN_TARGET);
    }

    private static BigtableSourceBuilder<String> scan() {
        return BigtableSource.<String>builder()
                .table(TABLE)
                .deserializer(new TestSources.RowKeyDeserializer());
    }

    private static BigtableChangeStreamSourceBuilder<BigtableChangeStreamMutation> changeStreams() {
        return BigtableChangeStreamSource.<BigtableChangeStreamMutation>builder()
                .table(TABLE)
                .appProfileId("single-cluster")
                .deserializer(new BigtableChangeStreamMutationDeserializationSchema());
    }
}
