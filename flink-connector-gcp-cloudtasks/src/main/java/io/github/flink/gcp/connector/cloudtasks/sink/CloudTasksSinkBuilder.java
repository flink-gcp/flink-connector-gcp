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

package io.github.flink.gcp.connector.cloudtasks.sink;

import org.apache.flink.annotation.Public;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.cloudtasks.CloudTasksTracing;
import io.github.flink.gcp.connector.cloudtasks.sink.serializer.CloudTasksSerializationSchema;

import javax.annotation.Nullable;

/**
 * Builder for Cloud Tasks sinks, obtained from {@link CloudTasksSink#builder()}.
 *
 * <p>Required settings: a serialization schema and a destination. The destination is set through
 * either {@link #queue(QueueDestination)} (fixed queue) or {@link
 * #destinationResolver(DestinationResolver)} (per-record dynamic destinations); the two override
 * each other and the last call wins.
 *
 * <p>The queue itself is never created by the sink and must exist: an auto-created queue would
 * carry Cloud Tasks' default rate limits, silently discarding the pacing that is the reason to use
 * the service. A deleted queue name can also remain temporarily unavailable for reuse.
 *
 * @param <T> type of the records written by the sink
 */
@Public
public class CloudTasksSinkBuilder<T> {

    private CloudTasksDeliveryGuarantee deliveryGuarantee =
            CloudTasksDeliveryGuarantee.AT_LEAST_ONCE;
    @Nullable private CloudTasksStagedOptions stagedOptions;

    private DestinationResolver<? super T> destinationResolver;
    private CloudTasksSerializationSchema<? super T> serializer;
    @Nullable private TaskIdExtractor<? super T> taskIdExtractor;
    private CloudTasksWriterOptions writerOptions = CloudTasksWriterOptions.builder().build();
    private FailureHandler<? super FailedTask> failedTaskHandler = FailureHandler.failJob();
    @Nullable private String serviceAccountKeyFile;
    @Nullable private ServiceEndpoint endpoint;
    @Nullable private EmulatorEndpoint emulatorEndpoint;
    private boolean exportClientMetricsToFlink;
    @Nullable private OpenTelemetrySupplier openTelemetrySupplier;

    CloudTasksSinkBuilder() {}

    /**
     * Creates every task in the given fixed queue. Overrides any previously set queue or resolver.
     *
     * @param queue the destination queue
     * @return this builder
     */
    public CloudTasksSinkBuilder<T> queue(QueueDestination queue) {
        this.destinationResolver =
                new FixedDestinationResolver(
                        Preconditions.checkNotNull(queue, "queue must not be null"));
        return this;
    }

    /**
     * Resolves the destination queue per record (dynamic destinations). Overrides any previously
     * set queue or resolver.
     *
     * @param destinationResolver the resolver
     * @return this builder
     */
    public CloudTasksSinkBuilder<T> destinationResolver(
            DestinationResolver<? super T> destinationResolver) {
        this.destinationResolver =
                Preconditions.checkNotNull(
                        destinationResolver, "destinationResolver must not be null");
        return this;
    }

    /**
     * Sets the record serialization schema. Required; a schema returning {@code null} skips the
     * record rather than failing it.
     *
     * @param serializer the serialization schema
     * @return this builder
     */
    public CloudTasksSinkBuilder<T> serializer(
            CloudTasksSerializationSchema<? super T> serializer) {
        this.serializer = Preconditions.checkNotNull(serializer, "serializer must not be null");
        return this;
    }

    /**
     * Deduplicates records by the extracted key. Optional; without it the default at-least-once
     * mode creates unnamed tasks, while exactly-once mode persists a fresh random identity for
     * every accepted record. Recovery in exactly-once mode reuses the saved identity.
     *
     * <p>The sink hashes the key with SHA-256 before using it as the task id, and a repeated create
     * for a key Cloud Tasks still remembers counts as success. Naming is off by default because
     * Google documents the duplicate-name lookup as significantly increasing create latency, and
     * because the window in which a key is remembered is bounded — its own documentation gives both
     * "up to 24 hours" and "~1 hour" for it. Neither estimate establishes a precise minimum
     * retention period for a correctness deadline. The sink does not verify queue retention or
     * enforce a bounded recovery protocol.
     *
     * @param taskIdExtractor the deduplication-key extractor
     * @return this builder
     */
    public CloudTasksSinkBuilder<T> taskIdExtractor(TaskIdExtractor<? super T> taskIdExtractor) {
        this.taskIdExtractor =
                Preconditions.checkNotNull(taskIdExtractor, "taskIdExtractor must not be null");
        return this;
    }

    /**
     * Sets the in-flight cap and the two retry budgets for the writer or staged committer.
     * Optional; defaults to {@link CloudTasksWriterOptions#defaults()}.
     *
     * @param writerOptions the options
     * @return this builder
     */
    public CloudTasksSinkBuilder<T> writerOptions(CloudTasksWriterOptions writerOptions) {
        this.writerOptions =
                Preconditions.checkNotNull(writerOptions, "writerOptions must not be null");
        return this;
    }

    /**
     * Sets the policy for a task that terminally fails — fail the job (the default), drop it, or
     * send it to a dead-letter queue. Only data-shaped failures reach it: a record the serializer
     * rejects, a task id extractor that throws, and a creation the service rejects with {@code
     * INVALID_ARGUMENT}. Everything else keeps failing the job, including an exhausted retry budget
     * and {@code PERMISSION_DENIED} — see the connector documentation for the full routing table.
     *
     * <p>The parameter is contravariant, so a handler written against the shared {@code
     * FailedElement} contract serves every connector in this repository without a cast.
     *
     * @param failedTaskHandler the handler
     * @return this builder
     */
    public CloudTasksSinkBuilder<T> failedTaskHandler(
            FailureHandler<? super FailedTask> failedTaskHandler) {
        this.failedTaskHandler =
                Preconditions.checkNotNull(failedTaskHandler, "failedTaskHandler must not be null");
        return this;
    }

    /**
     * Authenticates the sink with the service-account JSON key at the given path instead of
     * application-default credentials. The file is read on each TaskManager when its writer or
     * committer is created, so the same path must be readable by every TaskManager that can run
     * this sink. Optional; when unset the sink uses application-default credentials.
     *
     * <p>Service-account keys are long-lived secrets. Prefer an attached service account or
     * Workload Identity where the deployment supports one. This setting cannot be combined with
     * {@link #emulatorEndpoint(String)}, whose plaintext channel deliberately carries no
     * credentials.
     *
     * @param serviceAccountKeyFile the service-account JSON key-file path
     * @return this builder
     */
    public CloudTasksSinkBuilder<T> serviceAccountKeyFile(String serviceAccountKeyFile) {
        String checked =
                Preconditions.checkNotNull(
                        serviceAccountKeyFile, "serviceAccountKeyFile must not be null");
        Preconditions.checkArgument(!checked.isBlank(), "serviceAccountKeyFile must not be blank");
        this.serviceAccountKeyFile = checked;
        return this;
    }

    /**
     * Sends the sink's calls to the given Cloud Tasks endpoint instead of the default {@code
     * cloudtasks.googleapis.com}, over TLS with the sink's credentials: a Private Service Connect
     * endpoint or a TLS proxy. Optional. Both Cloud Tasks clients the sink opens follow it: the one
     * that creates tasks and, under {@link CloudTasksDeliveryGuarantee#EXACTLY_ONCE}, the one that
     * reads the queue's retention when the committer starts; a {@code PubSubDeadLetterQueue} used
     * as the failure handler takes its own {@code endpoint}. It does not change where Cloud Tasks
     * later dispatches a task.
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
    public CloudTasksSinkBuilder<T> endpoint(String endpoint) {
        this.endpoint = ServiceEndpoint.parse(endpoint, "endpoint");
        return this;
    }

    /**
     * Points the sink at a Cloud Tasks emulator instead of the production service. The connection
     * to the given {@code host:port} uses a plaintext channel with no credentials, so this must
     * only ever be used against an emulator. Optional; when unset the sink connects to Cloud Tasks'
     * default endpoint, or to the one {@link #endpoint(String)} names, with its credentials. This
     * setting cannot be combined with {@link #endpoint(String)}.
     *
     * <p>The value is parsed here, so a malformed {@code host:port} is rejected on the client
     * instead of surfacing as a connection failure once the job has been deployed.
     *
     * @param emulatorEndpoint the emulator endpoint as {@code host:port}
     * @return this builder
     * @throws IllegalArgumentException if the endpoint is not {@code host:port} with a port in
     *     1..65535
     */
    public CloudTasksSinkBuilder<T> emulatorEndpoint(String emulatorEndpoint) {
        this.emulatorEndpoint = EmulatorEndpoint.parse(emulatorEndpoint, "emulatorEndpoint");
        return this;
    }

    /**
     * Exports the Cloud Tasks client's RPC metrics through Flink's metric system, so that every
     * configured Flink metric reporter sees them. Optional; off by default.
     *
     * <p>The component that owns the client registers them under its metric group as {@code
     * rpcMethod.CreateTask.leaf}: the at-least-once writer, or the committer under {@link
     * CloudTasksDeliveryGuarantee#EXACTLY_ONCE}. They are the number of {@code CreateTask} calls
     * the client completed, successful or not, and their total duration in milliseconds, as the
     * client measured it, so a backend divides their rates for the mean over any window; no
     * percentile is reported. Both move as each call completes.
     *
     * <p>The Cloud Tasks client has no built-in export of its own, so there is no Cloud Monitoring
     * counterpart to switch off.
     *
     * @param exportClientMetricsToFlink whether to export the client's metrics to Flink
     * @return this builder
     */
    public CloudTasksSinkBuilder<T> exportClientMetricsToFlink(boolean exportClientMetricsToFlink) {
        this.exportClientMetricsToFlink = exportClientMetricsToFlink;
        return this;
    }

    /**
     * Enables the Cloud Tasks client library's OpenTelemetry tracing, recording into the global
     * OpenTelemetry instance of each TaskManager; see {@link
     * #enableOpenTelemetryTracing(OpenTelemetrySupplier)}.
     *
     * @return this builder
     */
    public CloudTasksSinkBuilder<T> enableOpenTelemetryTracing() {
        return enableOpenTelemetryTracing(OpenTelemetrySupplier.global());
    }

    /**
     * Enables the Cloud Tasks client library's OpenTelemetry tracing, recording into the instance
     * the supplier returns. Optional; when unset the client records no spans.
     *
     * <p>The client records spans for each {@code CreateTask} call. A call the sink retries is
     * recorded again as a new call. Under {@link CloudTasksDeliveryGuarantee#EXACTLY_ONCE} the
     * committer also records the queue-retention check it makes when it starts.
     *
     * <p>The component that owns the client calls the supplier once, on the TaskManager, and fails
     * to start if the instance it returns has a no-op tracer provider: the at-least-once writer, or
     * the committer under {@link CloudTasksDeliveryGuarantee#EXACTLY_ONCE}. A Pub/Sub dead-letter
     * queue set as the {@link #failedTaskHandler(FailureHandler)} does not follow this setting; it
     * has a switch of its own.
     *
     * @param openTelemetrySupplier supplies the instance the client records into
     * @return this builder
     */
    public CloudTasksSinkBuilder<T> enableOpenTelemetryTracing(
            OpenTelemetrySupplier openTelemetrySupplier) {
        this.openTelemetrySupplier =
                Preconditions.checkNotNull(
                        openTelemetrySupplier, "openTelemetrySupplier must not be null");
        return this;
    }

    /**
     * Selects eager creation or checkpointed named creation within the documented recovery window.
     *
     * @param deliveryGuarantee the task-creation mode
     * @return this builder
     */
    public CloudTasksSinkBuilder<T> deliveryGuarantee(
            CloudTasksDeliveryGuarantee deliveryGuarantee) {
        this.deliveryGuarantee =
                Preconditions.checkNotNull(deliveryGuarantee, "deliveryGuarantee must not be null");
        return this;
    }

    /**
     * Sets staging and recovery options; requires {@link CloudTasksDeliveryGuarantee#EXACTLY_ONCE}.
     *
     * @param stagedOptions the staging and recovery options
     * @return this builder
     */
    public CloudTasksSinkBuilder<T> stagedOptions(CloudTasksStagedOptions stagedOptions) {
        this.stagedOptions =
                Preconditions.checkNotNull(stagedOptions, "stagedOptions must not be null");
        return this;
    }

    /**
     * Builds the sink.
     *
     * @return the sink
     * @throws IllegalStateException if a required setting is missing, the delivery, credential or
     *     endpoint settings conflict, or OpenTelemetry tracing is enabled in the SQL connector jar,
     *     whose relocated OpenTelemetry API nothing outside the jar can supply
     */
    public Sink<T> build() {
        Preconditions.checkState(serializer != null, "A serializer is required.");
        Preconditions.checkState(
                destinationResolver != null,
                "A destination is required: set queue(...) or destinationResolver(...).");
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
        Preconditions.checkState(
                writerOptions.getChannelPoolSize() == null || emulatorEndpoint == null,
                "channelPoolSize(...) cannot be combined with emulatorEndpoint(...): an emulator"
                        + " always uses one plaintext channel, so the pool would be silently"
                        + " ignored. Remove one of the two settings.");
        CloudTasksTracing.TRACING.checkAvailable(openTelemetrySupplier);
        CloudTasksSinkConfig<T> config =
                new CloudTasksSinkConfig<>(
                        destinationResolver,
                        serializer,
                        taskIdExtractor,
                        writerOptions,
                        failedTaskHandler,
                        serviceAccountKeyFile,
                        ClientEndpoint.of(endpoint, emulatorEndpoint),
                        exportClientMetricsToFlink,
                        openTelemetrySupplier);
        if (deliveryGuarantee == CloudTasksDeliveryGuarantee.EXACTLY_ONCE) {
            Preconditions.checkState(
                    destinationResolver instanceof FixedDestinationResolver,
                    "EXACTLY_ONCE requires a fixed queue(...), not a dynamic destinationResolver(...).");
            Preconditions.checkState(
                    failedTaskHandler == FailureHandler.failJob(),
                    "EXACTLY_ONCE requires failedTaskHandler(FailureHandler.failJob()).");
            return new CloudTasksStagedCreateTaskSink<>(
                    config,
                    stagedOptions == null
                            ? CloudTasksStagedOptions.builder().build()
                            : stagedOptions);
        }
        Preconditions.checkState(
                stagedOptions == null,
                "stagedOptions(...) requires deliveryGuarantee(EXACTLY_ONCE).");
        return new CloudTasksCreateTaskSink<>(config);
    }
}
