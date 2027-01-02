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

package io.github.flink.gcp.connector.bigtable.sink;

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigtable.sink.serializer.BigtableSerializationSchema;

import javax.annotation.Nullable;

import java.io.Serializable;

/**
 * Immutable sink configuration assembled by {@link BigtableSinkBuilder}.
 *
 * @param <T> type of the records written by the sink
 */
@Internal
public final class BigtableSinkConfig<T> implements Serializable {

    private static final long serialVersionUID = 1L;

    private final DestinationResolver<? super T> destinationResolver;
    private final BigtableSerializationSchema<? super T> serializer;
    @Nullable private final String appProfileId;
    @Nullable private final String authorizedViewId;
    private final BigtableWriterOptions writerOptions;
    private final FailureHandler<? super FailedMutation> failedMutationHandler;
    @Nullable private final String serviceAccountKeyFile;
    private final ClientEndpoint dataEndpoint;
    private final ClientEndpoint adminEndpoint;
    private final CreateDisposition createDisposition;
    @Nullable private final TableCreateOptions tableCreateOptions;
    private final boolean exportClientMetricsToFlink;
    private final boolean exportClientMetricsToCloudMonitoring;
    @Nullable private final OpenTelemetrySupplier openTelemetrySupplier;

    BigtableSinkConfig(
            DestinationResolver<? super T> destinationResolver,
            BigtableSerializationSchema<? super T> serializer,
            @Nullable String appProfileId,
            @Nullable String authorizedViewId,
            BigtableWriterOptions writerOptions,
            FailureHandler<? super FailedMutation> failedMutationHandler,
            @Nullable String serviceAccountKeyFile,
            ClientEndpoint dataEndpoint,
            ClientEndpoint adminEndpoint,
            CreateDisposition createDisposition,
            @Nullable TableCreateOptions tableCreateOptions,
            boolean exportClientMetricsToFlink,
            boolean exportClientMetricsToCloudMonitoring,
            @Nullable OpenTelemetrySupplier openTelemetrySupplier) {
        this.destinationResolver = destinationResolver;
        this.serializer = serializer;
        this.appProfileId = appProfileId;
        this.authorizedViewId = authorizedViewId;
        this.writerOptions = writerOptions;
        this.failedMutationHandler = failedMutationHandler;
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.dataEndpoint =
                Preconditions.checkNotNull(dataEndpoint, "dataEndpoint must not be null");
        this.adminEndpoint =
                Preconditions.checkNotNull(adminEndpoint, "adminEndpoint must not be null");
        this.createDisposition = createDisposition;
        this.tableCreateOptions = tableCreateOptions;
        this.exportClientMetricsToFlink = exportClientMetricsToFlink;
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
        this.openTelemetrySupplier = openTelemetrySupplier;
    }

    /** Returns the resolver naming the table each record is written to. */
    public DestinationResolver<? super T> getDestinationResolver() {
        return destinationResolver;
    }

    /** Returns the record serialization schema. */
    public BigtableSerializationSchema<? super T> getSerializer() {
        return serializer;
    }

    /**
     * Returns the application profile the client routes through, or {@code null} for the instance's
     * default profile.
     */
    @Nullable
    public String getAppProfileId() {
        return appProfileId;
    }

    /**
     * Returns the authorized view of each destination table every write goes through, or {@code
     * null} when the tables are written directly.
     */
    @Nullable
    public String getAuthorizedViewId() {
        return authorizedViewId;
    }

    /** Returns the writer tuning options. */
    public BigtableWriterOptions getWriterOptions() {
        return writerOptions;
    }

    /** Returns the policy for mutations that terminally fail. */
    public FailureHandler<? super FailedMutation> getFailedMutationHandler() {
        return failedMutationHandler;
    }

    /** Returns the service-account key-file path, or {@code null} to use ADC. */
    @Nullable
    public String getServiceAccountKeyFile() {
        return serviceAccountKeyFile;
    }

    /** Returns the Data API endpoint, which the writers' clients reach. */
    public ClientEndpoint getDataEndpoint() {
        return dataEndpoint;
    }

    /** Returns the Admin API endpoint, which table creation and family validation reach. */
    public ClientEndpoint getAdminEndpoint() {
        return adminEndpoint;
    }

    /** Returns whether the sink may create a missing table. */
    public CreateDisposition getCreateDisposition() {
        return createDisposition;
    }

    /**
     * Returns the settings for the table the sink creates, or {@code null} under {@link
     * CreateDisposition#CREATE_NEVER} — the builder rejects every other combination.
     */
    @Nullable
    public TableCreateOptions getTableCreateOptions() {
        return tableCreateOptions;
    }

    /** Returns whether the client's own metrics are exported through Flink's metric system. */
    public boolean isExportClientMetricsToFlink() {
        return exportClientMetricsToFlink;
    }

    /** Returns whether the client keeps its built-in Cloud Monitoring export. */
    public boolean isExportClientMetricsToCloudMonitoring() {
        return exportClientMetricsToCloudMonitoring;
    }

    /**
     * Returns the supplier of the OpenTelemetry instance the writers' or the committers' clients
     * record their spans into, or {@code null} when tracing is off.
     */
    @Nullable
    public OpenTelemetrySupplier getOpenTelemetrySupplier() {
        return openTelemetrySupplier;
    }
}
