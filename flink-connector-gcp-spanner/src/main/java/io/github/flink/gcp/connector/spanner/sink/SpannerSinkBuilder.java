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

package io.github.flink.gcp.connector.spanner.sink;

import org.apache.flink.annotation.Public;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerClients;
import io.github.flink.gcp.connector.spanner.SpannerTracing;
import io.github.flink.gcp.connector.spanner.sink.serializer.SpannerMutationSerializationSchema;

import javax.annotation.Nullable;

/**
 * Builder for the Spanner sink; created through {@link SpannerSink#builder()}.
 *
 * <p>{@link #database(DatabaseDestination)} and {@link
 * #serializer(SpannerMutationSerializationSchema)} are required; everything else is defaulted.
 *
 * @param <T> type of the records written by the sink
 */
@Public
public class SpannerSinkBuilder<T> {

    @Nullable private DatabaseDestination database;
    @Nullable private SpannerMutationSerializationSchema<? super T> serializer;
    private SpannerWriterOptions writerOptions = SpannerWriterOptions.defaults();
    private FailureHandler<? super FailedMutation> failedMutationHandler = FailureHandler.failJob();
    private ConstraintViolationPolicy constraintViolationPolicy =
            ConstraintViolationPolicy.FAIL_JOB;
    @Nullable private String serviceAccountKeyFile;
    @Nullable private ServiceEndpoint endpoint;
    @Nullable private EmulatorEndpoint emulatorEndpoint;
    private boolean exportClientMetricsToFlink =
            SpannerClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK;
    private boolean exportClientMetricsToCloudMonitoring =
            SpannerClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_CLOUD_MONITORING;
    @Nullable private OpenTelemetrySupplier openTelemetrySupplier;

    SpannerSinkBuilder() {}

    /**
     * Sets the database to write to. Required.
     *
     * @param database the database
     * @return this builder
     */
    public SpannerSinkBuilder<T> database(DatabaseDestination database) {
        this.database = Preconditions.checkNotNull(database, "database must not be null");
        return this;
    }

    /**
     * Sets the schema turning records into mutations. Required.
     *
     * @param serializer the serialization schema
     * @return this builder
     */
    public SpannerSinkBuilder<T> serializer(
            SpannerMutationSerializationSchema<? super T> serializer) {
        this.serializer = Preconditions.checkNotNull(serializer, "serializer must not be null");
        return this;
    }

    /**
     * Sets the writer's tuning options. Optional; defaults to {@link
     * SpannerWriterOptions#defaults()}.
     *
     * @param writerOptions the writer options
     * @return this builder
     */
    public SpannerSinkBuilder<T> writerOptions(SpannerWriterOptions writerOptions) {
        this.writerOptions =
                Preconditions.checkNotNull(writerOptions, "writerOptions must not be null");
        return this;
    }

    /**
     * Sets what happens to a mutation the service terminally refused. Optional; defaults to {@code
     * FailureHandler.failJob()}.
     *
     * @param failedMutationHandler the failure handler
     * @return this builder
     */
    public SpannerSinkBuilder<T> failedMutationHandler(
            FailureHandler<? super FailedMutation> failedMutationHandler) {
        this.failedMutationHandler =
                Preconditions.checkNotNull(
                        failedMutationHandler, "failedMutationHandler must not be null");
        return this;
    }

    /**
     * Sets what happens to a mutation Spanner refuses for violating a constraint — a {@code NULL}
     * in a {@code NOT NULL} column, an over-long value, a {@code CHECK} or foreign-key constraint.
     * Optional; defaults to {@link ConstraintViolationPolicy#FAIL_JOB}.
     *
     * <p>Under {@link ConstraintViolationPolicy#ROUTE_TO_FAILURE_HANDLER} such a mutation reaches
     * {@link #failedMutationHandler(FailureHandler)}, so that handler decides whether it fails the
     * job, is dropped or is dead-lettered.
     *
     * @param constraintViolationPolicy the policy
     * @return this builder
     */
    public SpannerSinkBuilder<T> constraintViolationPolicy(
            ConstraintViolationPolicy constraintViolationPolicy) {
        this.constraintViolationPolicy =
                Preconditions.checkNotNull(
                        constraintViolationPolicy, "constraintViolationPolicy must not be null");
        return this;
    }

    /**
     * Authenticates the sink with the service-account JSON key at the given path instead of
     * application-default credentials. The file is read on each TaskManager when its writer is
     * created, so every TaskManager that can run the sink must see the same path. Optional; when
     * unset the real-service path uses application-default credentials.
     *
     * <p>Service-account keys are long-lived secrets. Prefer an attached service account or
     * Workload Identity where the deployment supports one. This setting cannot be combined with
     * {@link #emulatorEndpoint(String)}, whose plaintext channel carries no credentials.
     *
     * @param serviceAccountKeyFile the service-account JSON key-file path
     * @return this builder
     */
    public SpannerSinkBuilder<T> serviceAccountKeyFile(String serviceAccountKeyFile) {
        String checked =
                Preconditions.checkNotNull(
                        serviceAccountKeyFile, "serviceAccountKeyFile must not be null");
        Preconditions.checkArgument(!checked.isBlank(), "serviceAccountKeyFile must not be blank");
        this.serviceAccountKeyFile = checked;
        return this;
    }

    /**
     * Sends the sink's calls to the given Spanner endpoint instead of the default {@code
     * spanner.googleapis.com}, over TLS with the sink's credentials: a regional endpoint such as
     * {@code spanner.us-central1.rep.googleapis.com}, or a Private Service Connect endpoint.
     * Optional. Every client the sink opens follows it: the writers on the TaskManagers.
     *
     * <p>The endpoint is written as {@code host}, {@code host:port}, {@code https://host} or {@code
     * https://host:port}, with an IPv6 address in brackets; a value without a port takes 443. This
     * setting cannot be combined with {@link #emulatorEndpoint(String)}.
     *
     * @param endpoint the endpoint
     * @return this builder
     * @throws IllegalArgumentException if the endpoint has none of those forms, uses another
     *     scheme, or its port is not in 1..65535
     */
    public SpannerSinkBuilder<T> endpoint(String endpoint) {
        this.endpoint = ServiceEndpoint.parse(endpoint, "endpoint");
        return this;
    }

    /**
     * Points the sink at a Spanner emulator instead of the real service. Optional; for tests.
     *
     * <p>The emulator needs no credentials, so setting this also stops the client from looking for
     * any.
     *
     * <p>This setting cannot be combined with {@link #endpoint(String)}.
     *
     * @param emulatorEndpoint the emulator's gRPC endpoint as {@code host:port}
     * @return this builder
     * @throws IllegalArgumentException if the endpoint is not {@code host:port} with a port in
     *     1..65535
     */
    public SpannerSinkBuilder<T> emulatorEndpoint(String emulatorEndpoint) {
        this.emulatorEndpoint = EmulatorEndpoint.parse(emulatorEndpoint, "emulatorEndpoint");
        return this;
    }

    /**
     * Exports the Spanner client's own metrics through Flink's metric system, so that every
     * configured Flink metric reporter sees them. Optional; off by default.
     *
     * <p>The writer registers them under its metric group as {@code rpcMethod.METHOD.leaf}, for the
     * RPC methods its client calls: per method, the client's operation and attempt counts and
     * latencies, and per attempt the Google front end's and the Spanner API front end's timing and
     * the attempts that arrived without it. Latencies are reported as a count and a millisecond
     * sum, so a backend divides their rates for the mean over any window; no percentile is
     * reported. Against an emulator the client records nothing, so the series stay at zero.
     *
     * <p>This does not stop the client's built-in export of the same metrics to Cloud Monitoring;
     * {@link #exportClientMetricsToCloudMonitoring(boolean)} does.
     *
     * @param exportClientMetricsToFlink whether to export the client's metrics to Flink
     * @return this builder
     */
    public SpannerSinkBuilder<T> exportClientMetricsToFlink(boolean exportClientMetricsToFlink) {
        this.exportClientMetricsToFlink = exportClientMetricsToFlink;
        return this;
    }

    /**
     * Sets whether the Spanner client takes part in its built-in export of client-side metrics to
     * Cloud Monitoring. Optional; on by default, unless the {@code SPANNER_DISABLE_BUILTIN_METRICS}
     * environment variable turns the export off.
     *
     * <p>Each client that takes part exports through an exporter of its own, which closing the
     * client stops after a final export, waiting at most ten seconds for it. Off, this sink's
     * client takes no part in the export. It is independent of {@link
     * #exportClientMetricsToFlink(boolean)}, which neither needs nor stops this export.
     *
     * @param exportClientMetricsToCloudMonitoring whether the client exports to Cloud Monitoring
     * @return this builder
     */
    public SpannerSinkBuilder<T> exportClientMetricsToCloudMonitoring(
            boolean exportClientMetricsToCloudMonitoring) {
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
        return this;
    }

    /**
     * Enables OpenTelemetry tracing of the Spanner client's calls, recording into the global
     * OpenTelemetry instance of each TaskManager; see {@link
     * #enableOpenTelemetryTracing(OpenTelemetrySupplier)}.
     *
     * @return this builder
     */
    public SpannerSinkBuilder<T> enableOpenTelemetryTracing() {
        return enableOpenTelemetryTracing(OpenTelemetrySupplier.global());
    }

    /**
     * Enables OpenTelemetry tracing of the Spanner client's calls, recording into the instance the
     * supplier returns. Optional; when unset the connector hands its client the no-op instance, so
     * the client records into no OpenTelemetry instance of the application and does not read the
     * global one.
     *
     * <p>Each writer calls the supplier once, on the TaskManager, and fails to start if the
     * instance it returns has a no-op tracer provider. A Pub/Sub dead-letter queue set as the
     * {@link #failedMutationHandler(FailureHandler)} does not follow this setting; it has a switch
     * of its own.
     *
     * <p>The client library sends its spans to OpenCensus or to OpenTelemetry, a choice it makes
     * once per class loader. The connector chooses OpenTelemetry before it builds a client, but
     * cannot undo a choice of OpenCensus, which other code makes by building {@code SpannerOptions}
     * first. Each writer then fails to start without calling the supplier; have that code call
     * {@code SpannerOptions.enableOpenTelemetryTraces()} first.
     *
     * @param openTelemetrySupplier supplies the instance the client records into
     * @return this builder
     */
    public SpannerSinkBuilder<T> enableOpenTelemetryTracing(
            OpenTelemetrySupplier openTelemetrySupplier) {
        this.openTelemetrySupplier =
                Preconditions.checkNotNull(
                        openTelemetrySupplier, "openTelemetrySupplier must not be null");
        return this;
    }

    /**
     * Builds the sink.
     *
     * @return the sink
     * @throws IllegalStateException if a required option is missing, or if a service-account key
     *     file or an endpoint was combined with an emulator endpoint, or if tracing is enabled in
     *     the {@code flink-sql-connector-gcp-spanner} jar
     */
    public Sink<T> build() {
        Preconditions.checkState(
                database != null, "A database is required. Set it with database(...).");
        Preconditions.checkState(
                serializer != null, "A serializer is required. Set it with serializer(...).");
        Preconditions.checkState(
                endpoint == null || emulatorEndpoint == null,
                "endpoint(...) cannot be combined with emulatorEndpoint(...): the first reaches the"
                        + " service over TLS with credentials, the second an emulator over plaintext"
                        + " without them. Remove one of the two settings.");
        Preconditions.checkState(
                serviceAccountKeyFile == null || emulatorEndpoint == null,
                "serviceAccountKeyFile(...) cannot be combined with emulatorEndpoint(...): an"
                        + " emulator uses a plaintext channel with no credentials. Remove one of"
                        + " the two settings.");
        SpannerTracing.checkAvailable(openTelemetrySupplier);
        return new SpannerMutationsSink<>(
                new SpannerSinkConfig<>(
                        database,
                        serializer,
                        writerOptions,
                        failedMutationHandler,
                        constraintViolationPolicy,
                        serviceAccountKeyFile,
                        ClientEndpoint.of(endpoint, emulatorEndpoint),
                        exportClientMetricsToFlink,
                        exportClientMetricsToCloudMonitoring,
                        openTelemetrySupplier));
    }
}
