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

package io.github.flink.gcp.connector.base.rpc;

import org.apache.flink.util.InstantiationUtil;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link ClientEndpoint}. */
class ClientEndpointTest {

    private static final ServiceEndpoint SERVICE =
            ServiceEndpoint.parse("firestore.us-east1.rep.googleapis.com", "endpoint");
    private static final EmulatorEndpoint EMULATOR =
            EmulatorEndpoint.parse("localhost:8080", "emulatorEndpoint");

    @Test
    void neitherSettingIsTheDefaultEndpoint() {
        ClientEndpoint endpoint = ClientEndpoint.of(null, null);

        assertThat(endpoint).isEqualTo(ClientEndpoint.serviceDefault());
        assertThat(endpoint.getServiceEndpoint()).isNull();
        assertThat(endpoint.getEmulatorEndpoint()).isNull();
        assertThat(endpoint.isEmulator()).isFalse();
    }

    @Test
    void aServiceEndpointIsNotAnEmulator() {
        ClientEndpoint endpoint = ClientEndpoint.of(SERVICE, null);

        assertThat(endpoint).isEqualTo(ClientEndpoint.service(SERVICE));
        assertThat(endpoint.getServiceEndpoint()).isSameAs(SERVICE);
        assertThat(endpoint.getEmulatorEndpoint()).isNull();
        assertThat(endpoint.isEmulator()).isFalse();
    }

    @Test
    void anEmulatorIsOne() {
        ClientEndpoint endpoint = ClientEndpoint.of(null, EMULATOR);

        assertThat(endpoint).isEqualTo(ClientEndpoint.emulator(EMULATOR));
        assertThat(endpoint.getServiceEndpoint()).isNull();
        assertThat(endpoint.getEmulatorEndpoint()).isSameAs(EMULATOR);
        assertThat(endpoint.isEmulator()).isTrue();
    }

    @Test
    void refusesBoth() {
        assertThatThrownBy(() -> ClientEndpoint.of(SERVICE, EMULATOR))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("A service endpoint and an emulator endpoint cannot both be set.");
    }

    @Test
    void refusesANullChoice() {
        assertThatThrownBy(() -> ClientEndpoint.service(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> ClientEndpoint.emulator(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void survivesJavaSerialization() throws Exception {
        for (ClientEndpoint endpoint :
                new ClientEndpoint[] {
                    ClientEndpoint.serviceDefault(),
                    ClientEndpoint.service(SERVICE),
                    ClientEndpoint.emulator(EMULATOR)
                }) {
            ClientEndpoint copy =
                    InstantiationUtil.deserializeObject(
                            InstantiationUtil.serializeObject(endpoint),
                            ClientEndpoint.class.getClassLoader());

            assertThat(copy).isEqualTo(endpoint).hasSameHashCodeAs(endpoint);
        }
    }
}
