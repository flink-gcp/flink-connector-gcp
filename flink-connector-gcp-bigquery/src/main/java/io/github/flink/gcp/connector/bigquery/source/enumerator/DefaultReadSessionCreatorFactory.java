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

package io.github.flink.gcp.connector.bigquery.source.enumerator;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;

import javax.annotation.Nullable;

/**
 * Mints {@link ReadClientSessionCreator}s.
 *
 * <p>A named class rather than a lambda, because it travels in the job graph and {@code
 * docs/adr/0125} keeps connector-minted serializable lambdas out of it.
 *
 * <p>It holds exactly what the creator's own constructor takes, so what a job graph carries is
 * unchanged by the indirection — including the key-file path, which this seam reads for itself
 * rather than being handed a loaded credential.
 */
@Internal
public final class DefaultReadSessionCreatorFactory implements ReadSessionCreatorFactory {

    private static final long serialVersionUID = 1L;

    @Nullable private final String serviceAccountKeyFile;
    private final ClientEndpoint endpoint;

    /**
     * Creates the factory.
     *
     * @param serviceAccountKeyFile the service-account key-file path, or {@code null} for ADC
     * @param endpoint where the Storage Read API calls go: the default endpoint, a production
     *     endpoint or an emulator
     */
    public DefaultReadSessionCreatorFactory(
            @Nullable String serviceAccountKeyFile, ClientEndpoint endpoint) {
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.endpoint = Preconditions.checkNotNull(endpoint, "endpoint must not be null");
    }

    @Override
    public ReadSessionCreator create() {
        return new ReadClientSessionCreator(serviceAccountKeyFile, endpoint);
    }

    /**
     * Returns where the minted creators send their calls; {@code public} for the builder's tests a
     * package away, as {@code ReadClientRowStreamOpener#retryMaxAttempts()} is.
     *
     * @return the endpoint
     */
    @VisibleForTesting
    public ClientEndpoint endpoint() {
        return endpoint;
    }
}
