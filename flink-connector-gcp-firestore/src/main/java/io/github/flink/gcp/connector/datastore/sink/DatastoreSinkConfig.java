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

package io.github.flink.gcp.connector.datastore.sink;

import org.apache.flink.annotation.Internal;

import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.datastore.DatabaseDestination;
import io.github.flink.gcp.connector.datastore.sink.serializer.DatastoreMutationSerializationSchema;

import javax.annotation.Nullable;

import java.io.Serializable;

/**
 * The immutable configuration {@link DatastoreSinkBuilder} builds and the sink carries to the task
 * managers.
 *
 * @param <T> type of the records written by the sink
 */
@Internal
public final class DatastoreSinkConfig<T> implements Serializable {

    private static final long serialVersionUID = 1L;

    private final DatabaseDestination database;
    private final DatastoreMutationSerializationSchema<? super T> serializer;
    private final DatastoreWriterOptions writerOptions;
    private final FailureHandler<? super FailedMutation> failedMutationHandler;
    @Nullable private final String serviceAccountKeyFile;
    private final ClientEndpoint endpoint;
    @Nullable private final OpenTelemetrySupplier openTelemetrySupplier;

    /**
     * Creates the configuration. The only caller is {@link DatastoreSinkBuilder#build()}, which has
     * already rejected a null for every one of these.
     */
    DatastoreSinkConfig(
            DatabaseDestination database,
            DatastoreMutationSerializationSchema<? super T> serializer,
            DatastoreWriterOptions writerOptions,
            FailureHandler<? super FailedMutation> failedMutationHandler,
            @Nullable String serviceAccountKeyFile,
            ClientEndpoint endpoint,
            @Nullable OpenTelemetrySupplier openTelemetrySupplier) {
        this.database = database;
        this.serializer = serializer;
        this.writerOptions = writerOptions;
        this.failedMutationHandler = failedMutationHandler;
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.endpoint = endpoint;
        this.openTelemetrySupplier = openTelemetrySupplier;
    }

    /** Returns the database to write to. */
    public DatabaseDestination getDatabase() {
        return database;
    }

    /** Returns the serialization schema. */
    public DatastoreMutationSerializationSchema<? super T> getSerializer() {
        return serializer;
    }

    /** Returns the writer tuning options. */
    public DatastoreWriterOptions getWriterOptions() {
        return writerOptions;
    }

    /** Returns the policy applied to terminally failed mutations. */
    public FailureHandler<? super FailedMutation> getFailedMutationHandler() {
        return failedMutationHandler;
    }

    /**
     * Returns the service-account key-file path, or {@code null} when no override is configured.
     */
    @Nullable
    public String getServiceAccountKeyFile() {
        return serviceAccountKeyFile;
    }

    /** Returns where the sink's clients send their calls. */
    public ClientEndpoint getEndpoint() {
        return endpoint;
    }

    /**
     * Returns the supplier of the OpenTelemetry instance the client records its spans into, or
     * {@code null} when tracing is off.
     */
    @Nullable
    public OpenTelemetrySupplier getOpenTelemetrySupplier() {
        return openTelemetrySupplier;
    }
}
