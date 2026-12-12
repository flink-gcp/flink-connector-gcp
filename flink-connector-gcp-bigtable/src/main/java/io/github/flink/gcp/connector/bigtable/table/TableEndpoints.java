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

package io.github.flink.gcp.connector.bigtable.table;

import org.apache.flink.annotation.Internal;

import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;

import javax.annotation.Nullable;

/**
 * Makes the endpoint choice from the option strings the table layer carries (ADR-0213): for a
 * lookup or the full cache when it opens, and for the catalog's own Admin API client. The factory
 * has already refused the combinations the runtime cannot follow and parsed each value, so the
 * parse here names the option key only for a value that reached the runtime by another way.
 */
@Internal
public final class TableEndpoints {

    private TableEndpoints() {}

    /**
     * Returns the Data API endpoint the options name.
     *
     * @param endpoint the {@code endpoint} option's value, or {@code null}
     * @param emulatorEndpoint the {@code emulator-endpoint} option's value, or {@code null}
     * @return the choice
     * @throws IllegalArgumentException if a value has none of the accepted forms, or both are set
     */
    public static ClientEndpoint data(
            @Nullable String endpoint, @Nullable String emulatorEndpoint) {
        return choose(endpoint, BigtableConnectorOptions.ENDPOINT.key(), emulatorEndpoint);
    }

    /**
     * Returns the Admin API endpoint the options name.
     *
     * @param adminEndpoint the {@code admin-endpoint} option's value, or {@code null}
     * @param emulatorEndpoint the {@code emulator-endpoint} option's value, or {@code null}
     * @return the choice
     * @throws IllegalArgumentException if a value has none of the accepted forms, or both are set
     */
    public static ClientEndpoint admin(
            @Nullable String adminEndpoint, @Nullable String emulatorEndpoint) {
        return choose(
                adminEndpoint, BigtableConnectorOptions.ADMIN_ENDPOINT.key(), emulatorEndpoint);
    }

    private static ClientEndpoint choose(
            @Nullable String service, String serviceKey, @Nullable String emulator) {
        return ClientEndpoint.of(
                service == null ? null : ServiceEndpoint.parse(service, serviceKey),
                emulator == null
                        ? null
                        : EmulatorEndpoint.parse(
                                emulator, BigtableConnectorOptions.EMULATOR_ENDPOINT.key()));
    }
}
