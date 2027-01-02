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

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.Preconditions;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Objects;

/**
 * Where a connector's clients for one API send their calls: the API's default endpoint, a
 * configured production endpoint ({@link ServiceEndpoint}), or an emulator ({@link
 * EmulatorEndpoint}), never both of the last two (ADR-0213). A builder makes the choice once per
 * API and hands that one value to every client of the API it assembles, so no class between them
 * carries the two settings apart. A connector whose clients reach more than one API, such as
 * BigQuery's Storage API, REST API and Cloud Storage clients, makes one such choice per API. The
 * table layer carries the two option strings, as it carried the emulator endpoint alone, into the
 * builder it assembles, or into a lookup or a statement the table layer runs itself, which makes
 * the choice when it opens its client.
 */
@Internal
public final class ClientEndpoint implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final ClientEndpoint SERVICE_DEFAULT = new ClientEndpoint(null, null);

    @Nullable private final ServiceEndpoint service;
    @Nullable private final EmulatorEndpoint emulator;

    private ClientEndpoint(@Nullable ServiceEndpoint service, @Nullable EmulatorEndpoint emulator) {
        this.service = service;
        this.emulator = emulator;
    }

    /** Returns the API's default endpoint. */
    public static ClientEndpoint serviceDefault() {
        return SERVICE_DEFAULT;
    }

    /**
     * Returns a configured production endpoint.
     *
     * @param service the endpoint
     * @return the choice
     */
    public static ClientEndpoint service(ServiceEndpoint service) {
        return new ClientEndpoint(
                Preconditions.checkNotNull(service, "service must not be null"), null);
    }

    /**
     * Returns an emulator.
     *
     * @param emulator the emulator
     * @return the choice
     */
    public static ClientEndpoint emulator(EmulatorEndpoint emulator) {
        return new ClientEndpoint(
                null, Preconditions.checkNotNull(emulator, "emulator must not be null"));
    }

    /**
     * Returns the choice the two settings make: the production endpoint, the emulator, or the
     * default when neither is set. The caller refuses both under the names its own caller wrote;
     * this checks it did.
     *
     * @param service the configured production endpoint, or {@code null}
     * @param emulator the configured emulator, or {@code null}
     * @return the choice
     * @throws IllegalArgumentException if both are set
     */
    public static ClientEndpoint of(
            @Nullable ServiceEndpoint service, @Nullable EmulatorEndpoint emulator) {
        Preconditions.checkArgument(
                service == null || emulator == null,
                "A service endpoint and an emulator endpoint cannot both be set.");
        if (service != null) {
            return service(service);
        }
        return emulator == null ? SERVICE_DEFAULT : emulator(emulator);
    }

    /** Returns the configured production endpoint, or {@code null}. */
    @Nullable
    public ServiceEndpoint getServiceEndpoint() {
        return service;
    }

    /** Returns the emulator, or {@code null}. */
    @Nullable
    public EmulatorEndpoint getEmulatorEndpoint() {
        return emulator;
    }

    /** Whether the clients reach an emulator, over plaintext without credentials. */
    public boolean isEmulator() {
        return emulator != null;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ClientEndpoint that = (ClientEndpoint) o;
        return Objects.equals(service, that.service) && Objects.equals(emulator, that.emulator);
    }

    @Override
    public int hashCode() {
        return Objects.hash(service, emulator);
    }

    @Override
    public String toString() {
        if (emulator != null) {
            return "emulator " + emulator;
        }
        return service == null ? "the default endpoint" : String.valueOf(service);
    }
}
