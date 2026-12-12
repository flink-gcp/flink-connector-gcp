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

package io.github.flink.gcp.connector.bigtable.sink.readmodifywrite;

import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that the ReadModifyWrite sink and Async I/O builders carry a configured Data API endpoint
 * to their clients, and refuse it beside an emulator (ADR-0213). Neither opens an Admin API client,
 * so neither takes an admin endpoint.
 */
class ReadModifyWriteEndpointTest {

    private static final TableDestination TABLE = TableDestination.of("p", "i", "t");
    private static final String REGIONAL = "bigtable.us-central1.rep.googleapis.com";
    private static final ClientEndpoint EXPECTED =
            ClientEndpoint.service(ServiceEndpoint.parse(REGIONAL, "endpoint"));
    private static final EmulatorEndpoint EMULATOR =
            EmulatorEndpoint.parse("localhost:8086", "emulatorEndpoint");

    @Test
    void theSinkCarriesTheEndpointInItsConfiguration() {
        BigtableReadModifyWriteSink<String> sink =
                BigtableReadModifyWriteSink.<String>builder()
                        .table(TABLE)
                        .serializer((input, context) -> null)
                        .endpoint(REGIONAL)
                        .build();

        assertThat(sink.getConfig().getEndpoint()).isEqualTo(EXPECTED);
    }

    @Test
    void theAsyncFunctionCarriesTheEndpointInItsConfiguration() {
        BigtableReadModifyWriteAsync<String> async =
                BigtableReadModifyWriteAsync.<String>builder()
                        .table(TABLE)
                        .serializer((input, context) -> null)
                        .endpoint(REGIONAL)
                        .build();

        assertThat(async.config().endpoint).isEqualTo(EXPECTED);
    }

    @Test
    void bothBuildersRefuseTheEndpointBesideAnEmulatorInEitherOrder() {
        assertThatThrownBy(
                        () ->
                                BigtableReadModifyWriteSink.<String>builder()
                                        .table(TABLE)
                                        .serializer((input, context) -> null)
                                        .endpoint(REGIONAL)
                                        .emulatorEndpoint(EMULATOR)
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith(
                        "endpoint(...) cannot be combined with emulatorEndpoint(...)");
        assertThatThrownBy(
                        () ->
                                BigtableReadModifyWriteAsync.<String>builder()
                                        .table(TABLE)
                                        .serializer((input, context) -> null)
                                        .emulatorEndpoint(EMULATOR)
                                        .endpoint(REGIONAL)
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith(
                        "endpoint(...) cannot be combined with emulatorEndpoint(...)");
    }

    @Test
    void aMalformedEndpointIsRefusedWhereItIsSet() {
        assertThatThrownBy(
                        () ->
                                BigtableReadModifyWriteSink.<String>builder()
                                        .endpoint("http://" + REGIONAL))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("endpoint must not be an http:// endpoint");
        assertThatThrownBy(
                        () ->
                                BigtableReadModifyWriteAsync.<String>builder()
                                        .endpoint(REGIONAL + "/v2"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("endpoint must be host");
    }
}
