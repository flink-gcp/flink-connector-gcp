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

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;

import javax.annotation.Nullable;

/**
 * The checks a builder makes before it hands its endpoints to the clients it assembles (ADR-0213).
 *
 * <p>Bigtable's Data API and Admin API have separate hosts, so a builder whose component opens
 * clients of both takes {@code endpoint(String)} for the first and {@code adminEndpoint(String)}
 * for the second, and refuses one without the other: an unset one would send that API's traffic to
 * its default endpoint, so a residency or private-connectivity requirement would be met by half of
 * the job. Google offers no regional Admin API endpoint, so a regional data endpoint is paired with
 * the global admin host, written out. A builder whose component opens data clients only takes
 * {@code endpoint(String)} alone. Either kind refuses a production endpoint beside {@code
 * emulatorEndpoint(String)}, which moves the clients of both APIs.
 */
@Internal
public final class BigtableEndpoints {

    /** The Admin API's global host, which the refusals name for a regional data endpoint. */
    public static final String GLOBAL_ADMIN_HOST = "bigtableadmin.googleapis.com";

    private BigtableEndpoints() {}

    /**
     * Returns the Data API endpoint of a component that opens data clients only.
     *
     * @param endpoint the configured production endpoint, or {@code null}
     * @param emulator the configured emulator, or {@code null}
     * @return the choice
     * @throws IllegalStateException if both are set
     */
    public static ClientEndpoint dataOnly(
            @Nullable ServiceEndpoint endpoint, @Nullable EmulatorEndpoint emulator) {
        Preconditions.checkState(
                endpoint == null || emulator == null,
                "endpoint(...) cannot be combined with emulatorEndpoint(...): the first reaches the"
                        + " service over TLS with credentials, the second an emulator over plaintext"
                        + " without them. Remove one of the two settings.");
        return ClientEndpoint.of(endpoint, emulator);
    }

    /**
     * Checks the endpoints of a component that opens clients of both APIs.
     *
     * @param component what the builder builds, for the message, such as {@code "The sink"}
     * @param adminCalls what the component sends to the Admin API, for the message
     * @param endpoint the configured Data API endpoint, or {@code null}
     * @param adminEndpoint the configured Admin API endpoint, or {@code null}
     * @param emulator the configured emulator, or {@code null}
     * @throws IllegalStateException if a production endpoint is set beside the emulator, or only
     *     one of the two production endpoints is set
     */
    public static void checkPaired(
            String component,
            String adminCalls,
            @Nullable ServiceEndpoint endpoint,
            @Nullable ServiceEndpoint adminEndpoint,
            @Nullable EmulatorEndpoint emulator) {
        Preconditions.checkState(
                (endpoint == null && adminEndpoint == null) || emulator == null,
                "endpoint(...) and adminEndpoint(...) cannot be combined with emulatorEndpoint(...):"
                        + " a production endpoint is reached over TLS with credentials, an emulator"
                        + " over plaintext without them. Remove one of the settings.");
        Preconditions.checkState(
                (endpoint == null) == (adminEndpoint == null),
                "%s requires both endpoint(...) and adminEndpoint(...) when either is set: its"
                        + " data calls go to the Data API and %s to the Admin API, which are"
                        + " separate hosts, and an unset one would send that traffic to its"
                        + " default endpoint. Bigtable has no regional Admin API endpoint, so beside"
                        + " a regional endpoint set adminEndpoint(\"%s\").",
                component,
                adminCalls,
                GLOBAL_ADMIN_HOST);
    }
}
