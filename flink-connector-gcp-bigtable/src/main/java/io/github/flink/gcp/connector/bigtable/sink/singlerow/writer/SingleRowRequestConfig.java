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

package io.github.flink.gcp.connector.bigtable.sink.singlerow.writer;

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigtable.sink.DestinationResolver;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.BigtableRequestOptions;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.FailedRequest;

import javax.annotation.Nullable;

import java.io.Serializable;

/**
 * Immutable configuration of a single-row request sink: what the per-operation sink builders
 * assemble and the runtime reads.
 *
 * @param <T> type of the records written by the sink
 */
@Internal
public final class SingleRowRequestConfig<T> implements Serializable {

    private static final long serialVersionUID = 1L;

    private final DestinationResolver<? super T> destinationResolver;
    private final RowRequestSerializer<? super T> serializer;
    @Nullable private final String appProfileId;
    @Nullable private final String authorizedViewId;
    private final BigtableRequestOptions requestOptions;
    private final FailureHandler<? super FailedRequest> failedRequestHandler;
    @Nullable private final String serviceAccountKeyFile;
    private final ClientEndpoint endpoint;
    private final boolean exportClientMetricsToFlink;
    private final boolean exportClientMetricsToCloudMonitoring;
    @Nullable private final OpenTelemetrySupplier openTelemetrySupplier;

    /**
     * Creates the configuration.
     *
     * @param destinationResolver names the table each record is sent to
     * @param serializer builds each record's request
     * @param appProfileId the app profile, or {@code null} for the instance's default
     * @param authorizedViewId the authorized view of each destination table every request goes
     *     through, or {@code null} to address the tables directly
     * @param requestOptions the runtime options
     * @param failedRequestHandler receives the requests that fail at the row level
     * @param serviceAccountKeyFile the service-account key file, or {@code null} for
     *     application-default credentials
     * @param endpoint the Data API endpoint
     * @param exportClientMetricsToFlink whether the writer exports its client's own metrics through
     *     Flink's metric system
     * @param exportClientMetricsToCloudMonitoring whether the client keeps its built-in Cloud
     *     Monitoring export
     * @param openTelemetrySupplier supplies the instance the client records its OpenTelemetry spans
     *     into, or {@code null} when tracing is off
     */
    public SingleRowRequestConfig(
            DestinationResolver<? super T> destinationResolver,
            RowRequestSerializer<? super T> serializer,
            @Nullable String appProfileId,
            @Nullable String authorizedViewId,
            BigtableRequestOptions requestOptions,
            FailureHandler<? super FailedRequest> failedRequestHandler,
            @Nullable String serviceAccountKeyFile,
            ClientEndpoint endpoint,
            boolean exportClientMetricsToFlink,
            boolean exportClientMetricsToCloudMonitoring,
            @Nullable OpenTelemetrySupplier openTelemetrySupplier) {
        this.destinationResolver =
                Preconditions.checkNotNull(
                        destinationResolver, "destinationResolver must not be null");
        this.serializer = Preconditions.checkNotNull(serializer, "serializer must not be null");
        this.appProfileId = appProfileId;
        this.authorizedViewId = authorizedViewId;
        this.requestOptions =
                Preconditions.checkNotNull(requestOptions, "requestOptions must not be null");
        this.failedRequestHandler =
                Preconditions.checkNotNull(
                        failedRequestHandler, "failedRequestHandler must not be null");
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.endpoint = Preconditions.checkNotNull(endpoint, "endpoint must not be null");
        this.exportClientMetricsToFlink = exportClientMetricsToFlink;
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
        this.openTelemetrySupplier = openTelemetrySupplier;
    }

    /** Returns the resolver naming the table each record is sent to. */
    public DestinationResolver<? super T> getDestinationResolver() {
        return destinationResolver;
    }

    /** Returns the serializer building each record's request. */
    public RowRequestSerializer<? super T> getSerializer() {
        return serializer;
    }

    /** Returns the app profile, or {@code null} for the instance's default. */
    @Nullable
    public String getAppProfileId() {
        return appProfileId;
    }

    /**
     * Returns the authorized view of each destination table every request goes through, or {@code
     * null} when the tables are addressed directly.
     */
    @Nullable
    public String getAuthorizedViewId() {
        return authorizedViewId;
    }

    /** Returns the runtime options. */
    public BigtableRequestOptions getRequestOptions() {
        return requestOptions;
    }

    /** Returns the handler receiving the requests that fail at the row level. */
    public FailureHandler<? super FailedRequest> getFailedRequestHandler() {
        return failedRequestHandler;
    }

    /**
     * Returns the service-account key file, or {@code null} for application-default credentials.
     */
    @Nullable
    public String getServiceAccountKeyFile() {
        return serviceAccountKeyFile;
    }

    /** Returns the Data API endpoint. */
    public ClientEndpoint getEndpoint() {
        return endpoint;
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
     * Returns the supplier of the OpenTelemetry instance the writer's clients record their spans
     * into, or {@code null} when tracing is off.
     */
    @Nullable
    public OpenTelemetrySupplier getOpenTelemetrySupplier() {
        return openTelemetrySupplier;
    }
}
