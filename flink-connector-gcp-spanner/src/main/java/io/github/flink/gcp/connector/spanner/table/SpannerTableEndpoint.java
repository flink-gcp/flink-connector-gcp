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

package io.github.flink.gcp.connector.spanner.table;

import org.apache.flink.annotation.Internal;

import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;

import javax.annotation.Nullable;

/**
 * Makes the endpoint choice from the option strings the table layer carries, for the clients that
 * layer opens itself.
 */
@Internal
public final class SpannerTableEndpoint {

    private SpannerTableEndpoint() {}

    /**
     * Returns the endpoint the options name. The table factory has already refused the pair and a
     * malformed value when a source or a sink calls this; the catalog factory relies on this call
     * to refuse a malformed value.
     *
     * @param endpoint the {@code endpoint} option's value, or {@code null}
     * @param emulatorEndpoint the {@code emulator-endpoint} option's value, or {@code null}
     * @return the choice
     * @throws IllegalArgumentException if a value has none of the accepted forms, or both are set
     */
    public static ClientEndpoint of(@Nullable String endpoint, @Nullable String emulatorEndpoint) {
        return ClientEndpoint.of(
                endpoint == null
                        ? null
                        : ServiceEndpoint.parse(endpoint, SpannerConnectorOptions.ENDPOINT.key()),
                emulatorEndpoint == null
                        ? null
                        : EmulatorEndpoint.parse(
                                emulatorEndpoint, SpannerConnectorOptions.EMULATOR_ENDPOINT.key()));
    }
}
