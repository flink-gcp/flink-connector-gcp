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

package io.github.flink.gcp.connector.cloudtasks.sink.writer;

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.Preconditions;

import com.google.api.core.ApiFuture;
import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.ChannelPoolSettings;
import com.google.api.gax.grpc.GrpcCallContext;
import com.google.api.gax.rpc.StubSettings;
import com.google.api.gax.rpc.UnaryCallable;
import com.google.api.gax.tracing.ApiTracerFactory;
import com.google.api.gax.tracing.CompositeTracerFactory;
import com.google.api.gax.tracing.OpenTelemetryMetricsFactory;
import com.google.api.gax.tracing.OpenTelemetryTracingFactory;
import com.google.cloud.tasks.v2.CloudTasksClient;
import com.google.cloud.tasks.v2.CloudTasksSettings;
import com.google.cloud.tasks.v2.CreateTaskRequest;
import com.google.cloud.tasks.v2.Task;
import io.github.flink.gcp.connector.base.lifecycle.Closers;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorChannels;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.grpc.CallOptions;
import io.grpc.Deadline;
import io.opentelemetry.api.OpenTelemetry;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.List;

/**
 * Creates a {@link TaskCreator} backed by a {@code google-cloud-tasks} {@link CloudTasksClient},
 * connecting either to production Cloud Tasks with application-default or configured
 * service-account credentials, at the default endpoint or a configured one (ADR-0213), or to an
 * emulator over a plaintext channel with no credentials.
 *
 * <p>The client's own retry configuration is left alone: it names no status to retry {@code
 * CreateTask} on, which is the reason the writer owns retrying (see {@code
 * CloudTasksWriterOptions}). Transport sizing is one of the two gax settings this factory does
 * touch: a configured {@code channelPoolSize} replaces the production transport provider with one
 * carrying that many channels, because the default single channel delivers far less concurrency
 * than the writer's in-flight cap (ADR-0134). The emulator arm keeps its single caller-owned
 * channel (ADR-0081), so the constructor rejects a pool beside an emulator endpoint — the sink
 * builder and the table factory already refuse the combination, and this keeps the impossible state
 * unrepresentable here too.
 *
 * <p>The other is the tracer factory, set only when the caller passes client metrics, an
 * OpenTelemetry instance to record spans into, or both, on the emulator arm as on the production
 * one, since gax records each call whatever the endpoint. Client metrics take gax's {@code
 * OpenTelemetryMetricsFactory} over their own {@code OpenTelemetry} (ADR-0186); the Cloud Tasks
 * client has no metrics of its own, so this is the only source of its RPC timings. Spans take gax's
 * {@code OpenTelemetryTracingFactory} over the caller's instance, and both together a {@code
 * CompositeTracerFactory} of the two (ADR-0220). {@code setTracerFactory} is {@code @BetaApi} and
 * the {@code ApiTracerFactory} it takes {@code @InternalApi} in the pinned gax, and both factories
 * record nothing unless the client declares its library metadata, which {@code google-cloud-tasks}
 * 2.105.0 does on its v2 and v2beta3 stubs; reread all three on a BOM bump.
 *
 * <p>Checkpointed creation also uses this factory for a production-only v2beta3 queue-retention
 * readback with the same credential selection and endpoint, recording its spans into the
 * committer's OpenTelemetry instance when tracing is on but into no client metrics. That client
 * surface is beta in the pinned SDK; retain its published retention semantics when updating the
 * dependency (ADR-0158).
 *
 * <p>A configured endpoint is set on each client's settings, not on its transport provider: a
 * provider without an endpoint of its own, the resized one included, takes the settings' endpoint
 * when the client opens, and an endpoint set on the settings also turns off gax's automatic switch
 * to the API's mTLS host. gax's experimental S2A path decides separately and still applies to an
 * endpoint whose target the default {@code cloudtasks.googleapis.com:443} contains (ADR-0213).
 *
 * <p>Every channel runs on the connector's gRPC event-loop group ({@link GrpcEventLoops},
 * ADR-0208), not on gRPC's own, whose delayed destroy can run after Flink closes the job's class
 * loader. A production client holds a lease applied to its settings. The emulator arm builds its
 * channel itself from the endpoint's gRPC target, so a resolver scheme such as {@code dns:///}
 * survives and no client-certificate setting turns it into TLS; that channel holds a lease of its
 * own and closes after the client. Each close releases its lease within {@link
 * GrpcEventLoops.LeasedClient}'s bounds.
 */
@Internal
public class DefaultTaskCreatorFactory implements TaskCreatorFactory {

    private static final long serialVersionUID = 1L;

    @Nullable private final String serviceAccountKeyFile;
    private final ClientEndpoint endpoint;
    @Nullable private final Integer channelPoolSize;

    /**
     * Creates the factory.
     *
     * @param serviceAccountKeyFile the service-account key-file path, or {@code null} for ADC
     * @param endpoint where the clients send their calls: Cloud Tasks' default endpoint, a
     *     configured production endpoint, or an emulator (plaintext, no credentials)
     * @param channelPoolSize the production transport's gRPC channel count, or {@code null} to
     *     leave the client's default transport alone; rejected beside an emulator endpoint
     */
    public DefaultTaskCreatorFactory(
            @Nullable String serviceAccountKeyFile,
            ClientEndpoint endpoint,
            @Nullable Integer channelPoolSize) {
        Preconditions.checkNotNull(endpoint, "endpoint must not be null");
        Preconditions.checkArgument(
                !endpoint.isEmulator() || channelPoolSize == null,
                "channelPoolSize cannot be combined with an emulator endpoint: the emulator uses"
                        + " one plaintext channel.");
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.endpoint = endpoint;
        this.channelPoolSize = channelPoolSize;
    }

    /** The configured key-file path; the test seam pinning the sink's wiring. */
    @Nullable
    String serviceAccountKeyFile() {
        return serviceAccountKeyFile;
    }

    /** The configured endpoint; the test seam pinning the sink's wiring. */
    ClientEndpoint endpoint() {
        return endpoint;
    }

    /** The configured channel-pool size; the test seam pinning the sink's wiring. */
    @Nullable
    Integer channelPoolSize() {
        return channelPoolSize;
    }

    @Override
    public TaskCreator create(
            @Nullable ClientMetrics clientMetrics, @Nullable OpenTelemetry openTelemetry)
            throws IOException {
        GrpcEventLoops.LeasedClient<CloudTasksClient> client = null;
        try {
            if (!endpoint.isEmulator()) {
                CloudTasksSettings.Builder settings =
                        productionSettings(
                                CloudTasksCredentials.load(serviceAccountKeyFile),
                                endpoint.getServiceEndpoint(),
                                channelPoolSize);
                applyTracerFactory(settings.getStubSettingsBuilder(), clientMetrics, openTelemetry);
                client =
                        GrpcEventLoops.open(
                                lease -> CloudTasksClient.create(lease.applyTo(settings).build()));
            } else {
                client =
                        EmulatorChannels.openLeasedClient(
                                CloudTasksSettings.defaultGrpcTransportProviderBuilder(),
                                endpoint.getEmulatorEndpoint(),
                                channel -> {
                                    CloudTasksSettings.Builder settings =
                                            CloudTasksSettings.newBuilder()
                                                    .setTransportChannelProvider(channel)
                                                    .setCredentialsProvider(
                                                            NoCredentialsProvider.create());
                                    applyTracerFactory(
                                            settings.getStubSettingsBuilder(),
                                            clientMetrics,
                                            openTelemetry);
                                    return CloudTasksClient.create(settings.build());
                                });
            }
            return new CloudTasksClientAdapter(client, clientMetrics);
        } catch (IOException | RuntimeException | Error e) {
            // Owned here until the adapter takes it over on success; which failure is reported is
            // closeAllSuppressing's contract.
            Closers.closeAllSuppressing(e, client);
            throw e;
        }
    }

    /**
     * The production client's settings.
     *
     * @param credentials the credentials, or {@code null} to leave the client's application-default
     *     credentials alone
     * @param endpoint the configured endpoint, or {@code null} for the client's default
     * @param channelPoolSize the transport's gRPC channel count, or {@code null} for the client's
     *     default transport
     * @return the settings
     * @throws IOException if the settings cannot be created
     */
    static CloudTasksSettings.Builder productionSettings(
            @Nullable CredentialsProvider credentials,
            @Nullable ServiceEndpoint endpoint,
            @Nullable Integer channelPoolSize)
            throws IOException {
        CloudTasksSettings.Builder settings = CloudTasksSettings.newBuilder();
        if (credentials != null) {
            settings.setCredentialsProvider(credentials);
        }
        if (endpoint != null) {
            settings.setEndpoint(endpoint.getTarget());
        }
        if (channelPoolSize != null) {
            // The service's default transport provider builder, resized. Starting from it keeps
            // the provider-level default a bare builder would lose — the unbounded inbound message
            // size — while the client context gives the provider, which carries no endpoint of its
            // own, the settings' endpoint and credentials.
            settings.setTransportChannelProvider(
                    CloudTasksSettings.defaultGrpcTransportProviderBuilder()
                            .setChannelPoolSettings(
                                    ChannelPoolSettings.staticallySized(channelPoolSize))
                            .build());
        }
        return settings;
    }

    /**
     * Makes a client record into the given client metrics, the given OpenTelemetry instance, or
     * both, through gax's public OpenTelemetry factories; nothing is changed when both are {@code
     * null}. Separate so that a test can see the factory reach the settings on the production arm
     * and on the retention readback, which no emulator job exercises.
     *
     * @param stubSettings the client's stub settings to apply it to
     * @param clientMetrics the client metrics to record into, or {@code null}
     * @param openTelemetry the instance to record spans into, or {@code null}
     */
    static void applyTracerFactory(
            StubSettings.Builder<?, ?> stubSettings,
            @Nullable ClientMetrics clientMetrics,
            @Nullable OpenTelemetry openTelemetry) {
        ApiTracerFactory factory = tracerFactory(clientMetrics, openTelemetry);
        if (factory != null) {
            stubSettings.setTracerFactory(factory);
        }
    }

    /**
     * The tracer factory for the given client metrics and OpenTelemetry instance.
     *
     * <p>With both, the tracing factory comes first. gax's composite tracer reports a completed
     * call to its tracers in reverse order and does not catch a tracer that throws there, so the
     * metrics tracer records the call before the tracing tracer ends its operation span. The
     * attempt span ends earlier, as the attempt completes.
     *
     * @param clientMetrics the client metrics to record into, or {@code null}
     * @param openTelemetry the instance to record spans into, or {@code null}
     * @return the factory, or {@code null} when both are {@code null}
     */
    @Nullable
    static ApiTracerFactory tracerFactory(
            @Nullable ClientMetrics clientMetrics, @Nullable OpenTelemetry openTelemetry) {
        ApiTracerFactory metrics =
                clientMetrics == null
                        ? null
                        : new OpenTelemetryMetricsFactory(clientMetrics.openTelemetry());
        ApiTracerFactory tracing =
                openTelemetry == null ? null : new OpenTelemetryTracingFactory(openTelemetry);
        if (metrics == null) {
            return tracing;
        }
        if (tracing == null) {
            return metrics;
        }
        return new CompositeTracerFactory(List.of(tracing, metrics));
    }

    /**
     * Reads queue retention using v2beta3 and the creation client's credentials and endpoint.
     *
     * @param queuePath the pre-provisioned queue
     * @param openTelemetry the instance the readback's client records its spans into, or {@code
     *     null} to record none
     * @return its published retention, using the one-hour default for an absent field
     * @throws IOException if queue readback fails
     */
    public java.time.Duration readQueueRetention(
            String queuePath, @Nullable OpenTelemetry openTelemetry) throws IOException {
        Preconditions.checkState(
                !endpoint.isEmulator(),
                "Queue retention readback is unavailable for an emulator endpoint.");
        try (var client = openRetentionClient(openTelemetry)) {
            return queueRetention(client.client().getQueue(queuePath));
        } catch (RuntimeException e) {
            throw retentionReadFailure(e, endpoint);
        }
    }

    /**
     * Opens the v2beta3 client the retention readback uses, with this factory's credentials and
     * endpoint, on the event-loop group. Separate so that a test can open the readback's own client
     * and dial it.
     *
     * @param openTelemetry the instance the client records its spans into, or {@code null} to
     *     record none
     * @return the client and its lease
     * @throws IOException if the configured key file cannot be read or the client cannot be created
     */
    GrpcEventLoops.LeasedClient<com.google.cloud.tasks.v2beta3.CloudTasksClient>
            openRetentionClient(@Nullable OpenTelemetry openTelemetry) throws IOException {
        var settings =
                retentionSettings(
                        CloudTasksCredentials.load(serviceAccountKeyFile),
                        endpoint.getServiceEndpoint());
        // No client metrics: ADR-0186 exports only the creation client's CreateTask series.
        applyTracerFactory(settings.getStubSettingsBuilder(), null, openTelemetry);
        return openRetentionClientWith(settings);
    }

    /**
     * Opens the v2beta3 client the retention readback uses, on the event-loop group.
     *
     * @param settings the settings {@link #retentionSettings(CredentialsProvider, ServiceEndpoint)}
     *     built
     * @return the client and its lease
     * @throws IOException if the client cannot be created
     */
    static GrpcEventLoops.LeasedClient<com.google.cloud.tasks.v2beta3.CloudTasksClient>
            openRetentionClientWith(
                    com.google.cloud.tasks.v2beta3.CloudTasksSettings.Builder settings)
                    throws IOException {
        return GrpcEventLoops.open(
                lease ->
                        com.google.cloud.tasks.v2beta3.CloudTasksClient.create(
                                lease.applyTo(settings).build()));
    }

    static IOException retentionReadFailure(RuntimeException failure, ClientEndpoint endpoint) {
        var code = CloudTasksErrorClassifier.statusCode(failure);
        return new IOException(
                "Cloud Tasks queue retention readback failed: status="
                        + (code == null ? "UNCLASSIFIED" : code)
                        + CloudTasksErrorClassifier.endpointClause(endpoint)
                        + "; verify cloudtasks.queues.get, queue configuration"
                        + (endpoint.equals(ClientEndpoint.serviceDefault()) ? "" : ", the endpoint")
                        + " and service availability.");
    }

    /**
     * The retention readback client's settings.
     *
     * @param credentials the credentials, or {@code null} to leave the client's application-default
     *     credentials alone
     * @param endpoint the configured endpoint, or {@code null} for the client's default
     * @return the settings
     * @throws IOException if the settings cannot be created
     */
    static com.google.cloud.tasks.v2beta3.CloudTasksSettings.Builder retentionSettings(
            @Nullable CredentialsProvider credentials, @Nullable ServiceEndpoint endpoint)
            throws IOException {
        var settings = com.google.cloud.tasks.v2beta3.CloudTasksSettings.newBuilder();
        if (credentials != null) {
            settings.setCredentialsProvider(credentials);
        }
        if (endpoint != null) {
            settings.setEndpoint(endpoint.getTarget());
        }
        return settings;
    }

    static java.time.Duration queueRetention(com.google.cloud.tasks.v2beta3.Queue queue)
            throws IOException {
        if (!queue.hasTombstoneTtl()) {
            return java.time.Duration.ofHours(1);
        }
        var ttl = queue.getTombstoneTtl();
        if (ttl.getSeconds() < 0 || ttl.getNanos() < 0 || ttl.getNanos() >= 1_000_000_000) {
            throw new IOException("Cloud Tasks queue returned an invalid tombstoneTtl.");
        }
        return java.time.Duration.ofSeconds(ttl.getSeconds(), ttl.getNanos());
    }

    /**
     * Adapts the SDK {@link CloudTasksClient} to the writer-facing {@link TaskCreator}. It closes
     * the client, which releases its event-loop lease and, on the emulator arm, closes the
     * caller-owned channel after it, and the client metrics it was given last: closed client
     * metrics drop what they are given, so a call still completing would lose its recording.
     */
    static final class CloudTasksClientAdapter implements TaskCreator {

        private final GrpcEventLoops.LeasedClient<CloudTasksClient> client;
        private final UnaryCallable<CreateTaskRequest, Task> createTaskCallable;
        @Nullable private final ClientMetrics clientMetrics;

        CloudTasksClientAdapter(
                GrpcEventLoops.LeasedClient<CloudTasksClient> client,
                @Nullable ClientMetrics clientMetrics) {
            this.client = client;
            this.createTaskCallable = client.client().createTaskCallable();
            this.clientMetrics = clientMetrics;
        }

        /** The adapted client; the test seam reading the settings the factory built. */
        CloudTasksClient client() {
            return client.client();
        }

        @Override
        public ApiFuture<Task> createTask(CreateTaskRequest request) {
            return createTaskCallable.futureCall(request);
        }

        @Override
        public ApiFuture<Task> createTask(CreateTaskRequest request, Deadline deadline) {
            return createTaskCallable.futureCall(
                    request,
                    GrpcCallContext.createDefault()
                            .withCallOptions(CallOptions.DEFAULT.withDeadline(deadline)));
        }

        @Override
        public void close() throws Exception {
            Closers.closeAll(client, clientMetrics);
        }
    }
}
