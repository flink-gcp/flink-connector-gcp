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

package io.github.flink.gcp.connector.pubsub.sink.topics;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.Preconditions;

import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.rpc.AlreadyExistsException;
import com.google.api.gax.tracing.OpenTelemetryTracingFactory;
import com.google.cloud.pubsub.v1.TopicAdminClient;
import com.google.cloud.pubsub.v1.TopicAdminSettings;
import com.google.pubsub.v1.MessageStoragePolicy;
import com.google.pubsub.v1.Topic;
import com.google.pubsub.v1.TopicName;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorChannels;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.pubsub.sink.TopicCreateOptions;
import io.github.flink.gcp.connector.pubsub.sink.TopicDestination;
import io.opentelemetry.api.OpenTelemetry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;

/**
 * Default {@link TopicAdmin} backed by the Pub/Sub {@link TopicAdminClient}.
 *
 * <p>Jobs whose destination topics all exist never construct a client (and never open its gRPC
 * channel). When auto-creation does trigger, the client is short-lived: opened for the creation
 * call and closed with it — together with its channel — so its resources are not held for the
 * writer's remaining lifetime for what is typically a one-shot event ({@link #close()} therefore
 * has nothing to release). The client's channels run on the connector's gRPC event-loop group
 * ({@link GrpcEventLoops}, ADR-0208), and closing it waits for them before it releases its lease. A
 * configured production endpoint is set on the client's settings, and the client reaches it over
 * TLS with its usual credentials (ADR-0213). With an emulator endpoint the client is handed a
 * plaintext channel opened for it, with no credentials, and closed after it. Creation conflicts
 * ({@code ALREADY_EXISTS}, the topic was created concurrently — for example by a parallel subtask)
 * are treated as success.
 *
 * <p>Given an {@link OpenTelemetry} instance, the client records gax's spans for its calls into it,
 * on the emulator arm as on the production one (ADR-0214). The admin client has no {@code
 * setOpenTelemetry} switch of its own, so the instance reaches it as gax's {@link
 * OpenTelemetryTracingFactory} on the stub settings. {@code setTracerFactory} is {@code @BetaApi}
 * in the pinned gax, and the factory records nothing unless the stub settings declare their library
 * metadata, which {@code google-cloud-pubsub} 1.162.0 does; reread both on a BOM bump.
 */
@Internal
public class PubSubTopicAdmin implements TopicAdmin {

    private static final Logger LOG = LoggerFactory.getLogger(PubSubTopicAdmin.class);

    private final ClientEndpoint endpoint;
    @Nullable private final CredentialsProvider credentialsOverride;
    @Nullable private final OpenTelemetry openTelemetry;

    /**
     * Creates the admin.
     *
     * @param endpoint where the client sends its calls; an emulator is reached over plaintext with
     *     no credentials, and anything else with application-default credentials
     */
    public PubSubTopicAdmin(ClientEndpoint endpoint) {
        this(endpoint, null, null);
    }

    /**
     * Creates an admin with an optional production credentials override and OpenTelemetry tracing.
     *
     * @param endpoint where the client sends its calls
     * @param credentialsOverride credentials to use in production, or {@code null} for ADC
     * @param openTelemetry the instance the client records its spans into, or {@code null} to
     *     record none
     */
    public PubSubTopicAdmin(
            ClientEndpoint endpoint,
            @Nullable CredentialsProvider credentialsOverride,
            @Nullable OpenTelemetry openTelemetry) {
        this.endpoint = Preconditions.checkNotNull(endpoint, "endpoint must not be null");
        this.credentialsOverride = credentialsOverride;
        this.openTelemetry = openTelemetry;
    }

    @Override
    public void createTopic(TopicDestination destination, @Nullable TopicCreateOptions options)
            throws IOException {
        try (GrpcEventLoops.LeasedClient<TopicAdminClient> admin = newClient()) {
            admin.client().createTopic(toTopic(destination, options));
            LOG.info("Created Pub/Sub topic {}", destination);
        } catch (AlreadyExistsException e) {
            LOG.info("Pub/Sub topic {} already exists, not creating it", destination);
        } catch (RuntimeException e) {
            throw new IOException("Failed to create Pub/Sub topic " + destination, e);
        }
    }

    /**
     * Translates the create options into the topic to create. Unset knobs leave their protobuf
     * fields untouched, so Pub/Sub applies its own defaults.
     */
    @VisibleForTesting
    static Topic toTopic(TopicDestination destination, @Nullable TopicCreateOptions options) {
        Topic.Builder topic =
                Topic.newBuilder()
                        .setName(
                                TopicName.of(destination.getProject(), destination.getTopic())
                                        .toString());
        if (options == null) {
            return topic.build();
        }
        Duration messageRetention = options.getMessageRetention();
        if (messageRetention != null) {
            topic.setMessageRetentionDuration(toProtoDuration(messageRetention));
        }
        if (options.getKmsKeyName() != null) {
            topic.setKmsKeyName(options.getKmsKeyName());
        }
        if (options.getAllowedPersistenceRegions() != null) {
            topic.setMessageStoragePolicy(
                    MessageStoragePolicy.newBuilder()
                            .addAllAllowedPersistenceRegions(options.getAllowedPersistenceRegions())
                            .setEnforceInTransit(options.isEnforceInTransit())
                            .build());
        }
        return topic.build();
    }

    private static com.google.protobuf.Duration toProtoDuration(Duration duration) {
        return com.google.protobuf.Duration.newBuilder()
                .setSeconds(duration.getSeconds())
                .setNanos(duration.getNano())
                .build();
    }

    @Override
    public void close() {
        // Clients are short-lived within createTopic; there is nothing to release here.
    }

    /** Opens a client for one call, on the connector's event-loop group; for tests too. */
    @VisibleForTesting
    GrpcEventLoops.LeasedClient<TopicAdminClient> newClient() throws IOException {
        try {
            EmulatorEndpoint emulatorEndpoint = endpoint.getEmulatorEndpoint();
            if (emulatorEndpoint == null) {
                TopicAdminSettings.Builder settings = productionSettings();
                return GrpcEventLoops.open(
                        lease -> TopicAdminClient.create(lease.applyTo(settings).build()));
            }
            return EmulatorChannels.openLeasedClient(
                    TopicAdminSettings.defaultGrpcTransportProviderBuilder(),
                    emulatorEndpoint,
                    channel ->
                            TopicAdminClient.create(
                                    withTracing(
                                                    TopicAdminSettings.newBuilder()
                                                            .setCredentialsProvider(
                                                                    NoCredentialsProvider.create())
                                                            .setTransportChannelProvider(channel))
                                            .build()));
        } catch (IOException | RuntimeException e) {
            throw new IOException("Failed to create the Pub/Sub admin client", e);
        }
    }

    /** Returns the production client's settings, before the lease is applied; for tests too. */
    @VisibleForTesting
    TopicAdminSettings.Builder productionSettings() {
        TopicAdminSettings.Builder settings = TopicAdminSettings.newBuilder();
        ServiceEndpoint service = endpoint.getServiceEndpoint();
        if (service != null) {
            settings.setEndpoint(service.getTarget());
        }
        if (credentialsOverride != null) {
            settings.setCredentialsProvider(credentialsOverride);
        }
        return withTracing(settings);
    }

    /** Installs the tracer factory when tracing is on; leaves gax's default otherwise. */
    private TopicAdminSettings.Builder withTracing(TopicAdminSettings.Builder settings) {
        if (openTelemetry != null) {
            settings.getStubSettingsBuilder()
                    .setTracerFactory(new OpenTelemetryTracingFactory(openTelemetry));
        }
        return settings;
    }
}
