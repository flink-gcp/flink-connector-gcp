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

package io.github.flink.gcp.connector.bigtable.sink.conditional;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigtable.BigtableDataClients;
import io.github.flink.gcp.connector.bigtable.BigtableEndpoints;
import io.github.flink.gcp.connector.bigtable.BigtableTargets;
import io.github.flink.gcp.connector.bigtable.BigtableTracing;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.sink.DestinationResolver;
import io.github.flink.gcp.connector.bigtable.sink.FixedDestinationResolver;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.BigtableRequestOptions;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.FailedRequest;

import javax.annotation.Nullable;

/**
 * Builder for {@link BigtableConditionalSink}.
 *
 * @param <T> the input type
 */
@PublicEvolving
public final class BigtableConditionalSinkBuilder<T> {
    private DestinationResolver<? super T> destinationResolver;
    private ConditionalSerializationSchema<? super T> serializer;
    private String appProfileId;
    private String authorizedViewId;
    private BigtableRequestOptions requestOptions = BigtableRequestOptions.builder().build();
    private EmptyBranchPolicy emptyBranchPolicy = EmptyBranchPolicy.IGNORE;
    private String serviceAccountKeyFile;
    private ServiceEndpoint endpoint;
    private EmulatorEndpoint emulatorEndpoint;
    @Nullable private OpenTelemetrySupplier openTelemetrySupplier;
    private boolean exportClientMetricsToFlink =
            BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK;
    private boolean exportClientMetricsToCloudMonitoring =
            BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_CLOUD_MONITORING;
    private FailureHandler<? super FailedRequest> failedRequestHandler = FailureHandler.failJob();

    BigtableConditionalSinkBuilder() {}

    /**
     * Writes to one table; this and destinationResolver are last-writer-wins.
     *
     * @param table the table
     * @return this builder
     */
    public BigtableConditionalSinkBuilder<T> table(TableDestination table) {
        this.destinationResolver =
                new FixedDestinationResolver(
                        Preconditions.checkNotNull(table, "table must not be null"));
        return this;
    }

    /**
     * Resolves each destination before serialization.
     *
     * @param destinationResolver the resolver
     * @return this builder
     */
    public BigtableConditionalSinkBuilder<T> destinationResolver(
            DestinationResolver<? super T> destinationResolver) {
        this.destinationResolver =
                Preconditions.checkNotNull(
                        destinationResolver, "destinationResolver must not be null");
        return this;
    }

    /**
     * Sets the required schema; a null serialization result skips an input.
     *
     * @param serializer the schema
     * @return this builder
     */
    public BigtableConditionalSinkBuilder<T> serializer(
            ConditionalSerializationSchema<? super T> serializer) {
        this.serializer = Preconditions.checkNotNull(serializer, "serializer must not be null");
        return this;
    }

    /**
     * Selects an application profile; conditional writes require single-cluster routing and
     * single-row transactions.
     *
     * @param appProfileId the profile ID
     * @return this builder
     */
    public BigtableConditionalSinkBuilder<T> appProfileId(String appProfileId) {
        Preconditions.checkNotNull(appProfileId, "appProfileId must not be null");
        Preconditions.checkArgument(!appProfileId.isBlank(), "appProfileId must not be blank");
        this.appProfileId = appProfileId;
        return this;
    }

    /**
     * Writes through an authorized view of each destination table instead of the table itself.
     * Optional; the tables are addressed directly when this is not set.
     *
     * <p>An authorized view exposes a subset of a table's rows, column families and qualifiers to
     * principals who need not be able to reach the table. Every request then addresses the view of
     * the table its record is routed to, so the credentials need permissions on the view and
     * nothing on the table, and a view of that name must exist on every table the destination
     * resolver names. Bigtable refuses a request whose condition names a column family the view
     * excludes, or whose mutations reach a row or column outside it, with {@code
     * PERMISSION_DENIED}, which fails the job. A {@link ConditionalMutation#deleteRow()} branch is
     * always refused, because a view cannot delete a whole row.
     *
     * @param authorizedViewId the authorized view id, a bare id rather than a resource path
     * @return this builder
     * @throws IllegalArgumentException if the id is null or blank, has leading or trailing
     *     whitespace, contains {@code '/'}, or is exactly {@code .} or {@code ..}
     */
    public BigtableConditionalSinkBuilder<T> authorizedViewId(String authorizedViewId) {
        this.authorizedViewId = BigtableTargets.checkAuthorizedViewId(authorizedViewId);
        return this;
    }

    /**
     * Sets deadlines and bounded request/client capacity.
     *
     * @param requestOptions the options
     * @return this builder
     */
    public BigtableConditionalSinkBuilder<T> requestOptions(BigtableRequestOptions requestOptions) {
        this.requestOptions =
                Preconditions.checkNotNull(requestOptions, "requestOptions must not be null");
        return this;
    }

    /**
     * Sets the successful empty-branch policy; FAIL can keep failing on replay after an applied
     * insertion.
     *
     * @param emptyBranchPolicy the policy
     * @return this builder
     */
    public BigtableConditionalSinkBuilder<T> emptyBranchPolicy(
            EmptyBranchPolicy emptyBranchPolicy) {
        this.emptyBranchPolicy =
                Preconditions.checkNotNull(emptyBranchPolicy, "emptyBranchPolicy must not be null");
        return this;
    }

    /**
     * Selects a service-account key file.
     *
     * @param serviceAccountKeyFile the key-file path
     * @return this builder
     */
    public BigtableConditionalSinkBuilder<T> serviceAccountKeyFile(String serviceAccountKeyFile) {
        Preconditions.checkNotNull(serviceAccountKeyFile, "serviceAccountKeyFile must not be null");
        Preconditions.checkArgument(
                !serviceAccountKeyFile.isBlank(), "serviceAccountKeyFile must not be blank");
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        return this;
    }

    /**
     * Sends the sink's requests to the given Bigtable Data API endpoint instead of the default
     * {@code bigtable.googleapis.com}, over TLS with the sink's credentials: a regional endpoint
     * such as {@code bigtable.us-central1.rep.googleapis.com}, or a Private Service Connect
     * endpoint. Optional. The sink opens no Admin API client, so it takes no admin endpoint.
     *
     * <p>The endpoint is written as {@code host}, {@code host:port}, {@code https://host} or {@code
     * https://host:port}, with an IPv6 address in brackets; a value without a port takes 443. This
     * setting cannot be combined with {@link #emulatorEndpoint(EmulatorEndpoint)}.
     *
     * @param endpoint the endpoint
     * @return this builder
     * @throws IllegalArgumentException if the endpoint has none of those forms, uses another
     *     scheme, or its port is not in 1..65535
     */
    public BigtableConditionalSinkBuilder<T> endpoint(String endpoint) {
        this.endpoint = ServiceEndpoint.parse(endpoint, "endpoint");
        return this;
    }

    /**
     * Routes requests to an emulator. This setting cannot be combined with {@link
     * #endpoint(String)}.
     *
     * @param emulatorEndpoint the endpoint
     * @return this builder
     */
    public BigtableConditionalSinkBuilder<T> emulatorEndpoint(EmulatorEndpoint emulatorEndpoint) {
        this.emulatorEndpoint =
                Preconditions.checkNotNull(emulatorEndpoint, "emulatorEndpoint must not be null");
        return this;
    }

    /**
     * Handles row-level failures; ambiguous failures and successful empty-branch policy failures
     * always fail the job.
     *
     * @param failedRequestHandler the handler
     * @return this builder
     */
    public BigtableConditionalSinkBuilder<T> failedRequestHandler(
            FailureHandler<? super FailedRequest> failedRequestHandler) {
        this.failedRequestHandler =
                Preconditions.checkNotNull(
                        failedRequestHandler, "failedRequestHandler must not be null");
        return this;
    }

    /**
     * Exports the Bigtable client's own metrics through Flink's metric system, so that every
     * configured Flink metric reporter sees them. Optional; off by default.
     *
     * <p>The writer, on its metric group, registers them as {@code rpcMethod.CheckAndMutateRow.*}:
     * the client's operation and attempt counts and latencies, its retries, its connectivity
     * errors, and its server and application time. Latencies are reported as a count and a
     * millisecond sum; no percentile is reported.
     *
     * <p>This does not stop the client's built-in export of the same metrics to Cloud Monitoring;
     * {@link #exportClientMetricsToCloudMonitoring(boolean)} does.
     *
     * @param exportClientMetricsToFlink whether to export the client's metrics to Flink
     * @return this builder
     */
    public BigtableConditionalSinkBuilder<T> exportClientMetricsToFlink(
            boolean exportClientMetricsToFlink) {
        this.exportClientMetricsToFlink = exportClientMetricsToFlink;
        return this;
    }

    /**
     * Sets whether the Bigtable client keeps exporting its built-in client-side metrics to Cloud
     * Monitoring. Optional; on by default.
     *
     * <p>Off, the client creates no Cloud Monitoring exporter at all. Besides the export, that
     * removes the exporter's platform detection when a client closes: off Google Cloud, where
     * nothing answers on the metadata server's address, each close otherwise waits for that
     * connection attempt to time out. It is independent of {@link
     * #exportClientMetricsToFlink(boolean)}, which neither needs nor stops this export.
     *
     * @param exportClientMetricsToCloudMonitoring whether the client exports to Cloud Monitoring
     * @return this builder
     */
    public BigtableConditionalSinkBuilder<T> exportClientMetricsToCloudMonitoring(
            boolean exportClientMetricsToCloudMonitoring) {
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
        return this;
    }

    /**
     * Enables OpenTelemetry tracing of the Bigtable data client calls, recording into the global
     * OpenTelemetry instance of each TaskManager; see {@link
     * #enableOpenTelemetryTracing(OpenTelemetrySupplier)}.
     *
     * @return this builder
     */
    public BigtableConditionalSinkBuilder<T> enableOpenTelemetryTracing() {
        return enableOpenTelemetryTracing(OpenTelemetrySupplier.global());
    }

    /**
     * Enables OpenTelemetry tracing of the Bigtable data client calls, recording into the instance
     * the supplier returns. Optional; when unset the client records no spans.
     *
     * <p>The client records a span for each {@code CheckAndMutateRow} operation and one for its
     * single attempt.
     *
     * <p>The names and attributes of the spans are the client library's, which can change them in
     * any release. A failure of the instance, such as an exception a {@code SpanProcessor} throws,
     * is logged and does not fail the client's calls.
     *
     * <p>Each writer calls the supplier once, on the TaskManager, and fails to start if the
     * instance it returns has a no-op tracer provider. A Pub/Sub dead-letter queue set as the
     * {@link #failedRequestHandler(FailureHandler)} does not follow this setting; it has a switch
     * of its own.
     *
     * @param openTelemetrySupplier supplies the instance the client records into
     * @return this builder
     */
    public BigtableConditionalSinkBuilder<T> enableOpenTelemetryTracing(
            OpenTelemetrySupplier openTelemetrySupplier) {
        this.openTelemetrySupplier =
                Preconditions.checkNotNull(
                        openTelemetrySupplier, "openTelemetrySupplier must not be null");
        return this;
    }

    /**
     * Builds the configured sink.
     *
     * @return the sink
     * @throws IllegalStateException if OpenTelemetry tracing is enabled in the SQL connector jar,
     *     whose relocated OpenTelemetry API nothing outside the jar can supply
     */
    public BigtableConditionalSink<T> build() {
        BigtableTracing.TRACING.checkAvailable(openTelemetrySupplier);
        return new BigtableConditionalSink<>(
                new ConditionalConfig<>(
                        destinationResolver,
                        serializer,
                        appProfileId,
                        authorizedViewId,
                        requestOptions,
                        emptyBranchPolicy,
                        serviceAccountKeyFile,
                        BigtableEndpoints.dataOnly(endpoint, emulatorEndpoint),
                        exportClientMetricsToFlink,
                        exportClientMetricsToCloudMonitoring,
                        openTelemetrySupplier),
                failedRequestHandler);
    }
}
