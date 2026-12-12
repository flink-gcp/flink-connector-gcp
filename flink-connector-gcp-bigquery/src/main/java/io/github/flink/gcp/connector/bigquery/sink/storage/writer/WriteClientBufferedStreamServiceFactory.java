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

package io.github.flink.gcp.connector.bigquery.sink.storage.writer;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.bigquery.sink.storage.BufferedStreamOptions;

import javax.annotation.Nullable;

import java.io.IOException;

/**
 * Default {@link BufferedStreamServiceFactory} creating {@link WriteClientBufferedStreamService}s.
 *
 * <p>The endpoint is held here rather than added to {@link BufferedStreamServiceFactory#create}: it
 * says where this sink writes, which is a property of the factory, not of the stream being opened —
 * and the SPI's other implementations are fakes that open no client at all.
 */
@Internal
public final class WriteClientBufferedStreamServiceFactory implements BufferedStreamServiceFactory {

    private static final long serialVersionUID = 1L;

    private final ClientEndpoint endpoint;
    @Nullable private final String serviceAccountKeyFile;

    /** Creates a factory writing to the production service's default endpoint. */
    public WriteClientBufferedStreamServiceFactory() {
        this(null, ClientEndpoint.serviceDefault());
    }

    /**
     * Creates a factory with optional runtime-loaded production credentials.
     *
     * @param serviceAccountKeyFile the service-account key-file path, or {@code null} for ADC
     * @param endpoint where the Storage Write API calls go: the default endpoint, a production
     *     endpoint or an emulator
     */
    public WriteClientBufferedStreamServiceFactory(
            @Nullable String serviceAccountKeyFile, ClientEndpoint endpoint) {
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.endpoint = Preconditions.checkNotNull(endpoint, "endpoint must not be null");
    }

    /** Returns where the services this factory creates send their calls. */
    @VisibleForTesting
    public ClientEndpoint getEndpoint() {
        return endpoint;
    }

    @Override
    public BufferedStreamService create(String location, BufferedStreamOptions options)
            throws IOException {
        return new WriteClientBufferedStreamService(
                location, options, serviceAccountKeyFile, endpoint);
    }
}
