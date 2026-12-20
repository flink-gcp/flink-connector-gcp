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

package io.github.flink.gcp.connector.datastore.sink.writer;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;

import com.google.auth.Credentials;
import com.google.cloud.datastore.v1.DatastoreSettings;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.datastore.DatabaseDestination;
import io.github.flink.gcp.connector.datastore.DatastoreClients;
import io.opentelemetry.api.OpenTelemetry;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;

/** Opens the production {@link DatastoreDatabaseAccess}: a client for the configured database. */
@Internal
public final class DefaultDatastoreDatabaseAccessFactory implements DatastoreDatabaseAccessFactory {

    private final DatabaseDestination database;
    private final Duration requestTimeout;
    private final ClientEndpoint endpoint;
    @Nullable private final Credentials credentials;
    @Nullable private final OpenTelemetry openTelemetry;

    /**
     * Creates the factory.
     *
     * @param database the database to write to
     * @param requestTimeout the bound on each call: a commit, a lookup or an id allocation
     * @param endpoint where the clients send their calls
     * @param credentials credentials loaded from a configured key file, or {@code null} for ADC
     * @param openTelemetry the instance the writer resolved, which the client records its spans
     *     into, or {@code null} when tracing is off
     */
    public DefaultDatastoreDatabaseAccessFactory(
            DatabaseDestination database,
            Duration requestTimeout,
            ClientEndpoint endpoint,
            @Nullable Credentials credentials,
            @Nullable OpenTelemetry openTelemetry) {
        this.database = database;
        this.requestTimeout = requestTimeout;
        this.endpoint = endpoint;
        this.credentials = credentials;
        this.openTelemetry = openTelemetry;
    }

    @Override
    public DatastoreDatabaseAccess create() throws IOException {
        return new DatastoreServiceAdapter(
                database, DatastoreClients.open(database, endpoint, settings()));
    }

    /**
     * The client's settings: one attempt per call, bounded by the request timeout, and the writer's
     * tracer, if any.
     */
    @VisibleForTesting
    DatastoreSettings.Builder settings() {
        return DatastoreClients.settings(
                endpoint,
                credentials,
                DatastoreClients.singleAttempt(requestTimeout),
                openTelemetry);
    }
}
