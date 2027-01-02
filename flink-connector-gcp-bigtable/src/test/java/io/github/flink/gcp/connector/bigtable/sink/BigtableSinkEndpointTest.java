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

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.util.InstantiationUtil;

import com.google.cloud.bigtable.data.v2.models.RowMutationEntry;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.BigtableStagedSink;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that {@link BigtableSinkBuilder} carries its Data API and Admin API endpoints to the sink
 * it builds under either delivery guarantee, and refuses a configuration that would move only one
 * of the two APIs, or either beside an emulator (ADR-0213).
 */
class BigtableSinkEndpointTest {

    private static final String DATA = "bigtable.us-central1.rep.googleapis.com";
    private static final String ADMIN = "bigtableadmin.googleapis.com";

    @Test
    void theAtLeastOnceSinkCarriesBothEndpoints() throws Exception {
        Sink<String> sink = builder().endpoint(DATA).adminEndpoint(ADMIN).build();
        BigtableSinkConfig<String> config =
                ((BigtableMutateRowsSink<String>)
                                InstantiationUtil.clone(sink, getClass().getClassLoader()))
                        .getConfig();

        assertThat(config.getDataEndpoint()).isEqualTo(service(DATA));
        assertThat(config.getAdminEndpoint()).isEqualTo(service(ADMIN));
    }

    @Test
    void theExactlyOnceSinkCarriesBothEndpoints() {
        BigtableSinkConfig<String> config =
                ((BigtableStagedSink<String>)
                                builder()
                                        .endpoint(DATA)
                                        .adminEndpoint(ADMIN)
                                        .appProfileId("profile")
                                        .deliveryGuarantee(BigtableDeliveryGuarantee.EXACTLY_ONCE)
                                        .stagedOptions(
                                                BigtableStagedOptions.builder()
                                                        .markerFamily("markers")
                                                        .build())
                                        .build())
                        .getConfig();

        assertThat(config.getDataEndpoint()).isEqualTo(service(DATA));
        assertThat(config.getAdminEndpoint()).isEqualTo(service(ADMIN));
    }

    /**
     * The two endpoints are distinct here, so handing either client family the other's endpoint
     * fails: both are {@code ClientEndpoint}s, and the compiler would not notice the swap.
     */
    @Test
    void theAtLeastOnceSinksClientsEachTakeTheirOwnEndpoint() throws Exception {
        BigtableSinkConfig<String> config =
                ((BigtableMutateRowsSink<String>)
                                builder().endpoint(DATA).adminEndpoint(ADMIN).build())
                        .getConfig();
        TableDestination table = TableDestination.of("p", "i", "t");

        try (var batchers = BigtableMutateRowsSink.batcherFactory(config, null, null, null)) {
            assertThat(batchers.settings(table).getStubSettings().getEndpoint())
                    .isEqualTo(DATA + ":443");
        }
        assertThat(BigtableMutateRowsSink.tableAdmin(config, null).settings().getEndpoint())
                .isEqualTo(ADMIN + ":443");
    }

    @Test
    void refusesEitherEndpointWithoutTheOther() {
        assertThatThrownBy(() -> builder().endpoint(DATA).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith(
                        "The sink requires both endpoint(...) and adminEndpoint(...) when either"
                                + " is set")
                .hasMessageContaining("adminEndpoint(\"bigtableadmin.googleapis.com\")");
        assertThatThrownBy(() -> builder().adminEndpoint(ADMIN).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith("The sink requires both");
    }

    @Test
    void refusesEitherEndpointBesideAnEmulatorInEitherOrder() {
        assertThatThrownBy(
                        () ->
                                builder()
                                        .emulatorEndpoint("localhost:8086")
                                        .endpoint(DATA)
                                        .adminEndpoint(ADMIN)
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith(
                        "endpoint(...) and adminEndpoint(...) cannot be combined with"
                                + " emulatorEndpoint(...)");
        assertThatThrownBy(
                        () ->
                                builder()
                                        .adminEndpoint(ADMIN)
                                        .emulatorEndpoint("localhost:8086")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith("endpoint(...) and adminEndpoint(...) cannot be combined");
    }

    @Test
    void aKeyFileCombinesWithTheEndpoints() {
        BigtableSinkConfig<String> config =
                ((BigtableMutateRowsSink<String>)
                                builder()
                                        .serviceAccountKeyFile("/key.json")
                                        .endpoint(DATA)
                                        .adminEndpoint(ADMIN)
                                        .build())
                        .getConfig();

        assertThat(config.getServiceAccountKeyFile()).isEqualTo("/key.json");
        assertThat(config.getDataEndpoint()).isEqualTo(service(DATA));
    }

    @Test
    void aMalformedEndpointIsRefusedWhereItIsSet() {
        assertThatThrownBy(() -> builder().endpoint("http://" + DATA))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("endpoint must not be an http:// endpoint");
        assertThatThrownBy(() -> builder().adminEndpoint(ADMIN + ":0"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("adminEndpoint must be host");
    }

    private static BigtableSinkBuilder<String> builder() {
        return BigtableSink.<String>builder()
                .table(TableDestination.of("p", "i", "t"))
                .serializer(
                        (value, context) ->
                                RowMutationEntry.create(value).setCell("data", "q", 1000, value));
    }

    private static ClientEndpoint service(String value) {
        return ClientEndpoint.service(ServiceEndpoint.parse(value, "endpoint"));
    }
}
