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

import com.google.api.core.ApiFuture;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.rpc.TransportChannelProvider;
import com.google.api.gax.tracing.OpenTelemetryTracingFactory;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.pubsub.v1.TopicAdminClient;
import com.google.cloud.pubsub.v1.TopicAdminSettings;
import com.google.pubsub.v1.GetTopicRequest;
import com.google.pubsub.v1.Topic;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.pubsub.EventLoopChannelChecks;
import io.github.flink.gcp.connector.pubsub.sink.TopicCreateOptions;
import io.github.flink.gcp.connector.pubsub.sink.TopicDestination;
import io.github.flink.gcp.connector.testutils.EventLoopObserver;
import io.github.flink.gcp.connector.testutils.FirstByteServer;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link PubSubTopicAdmin}'s option-to-protobuf translation, driven directly so the
 * mapping is verified without a client or an emulator, mirroring {@code
 * PubSubSubscriptionAdminTest} — the emulator round trip is {@code
 * PubSubTopicAutoCreationITCase}'s.
 */
class PubSubTopicAdminTest {

    private static final TopicDestination DESTINATION = TopicDestination.of("project", "topic");

    @Test
    void configuredCredentialsReachTheAdminSettings() throws Exception {
        NoCredentialsProvider credentials = NoCredentialsProvider.create();

        assertThat(
                        new PubSubTopicAdmin(ClientEndpoint.serviceDefault(), credentials, null)
                                .productionSettings()
                                .getCredentialsProvider())
                .isSameAs(credentials);
    }

    @Test
    void aServiceEndpointReachesTheAdminSettingsBesideTheCredentials() throws Exception {
        NoCredentialsProvider credentials = NoCredentialsProvider.create();
        TopicAdminSettings.Builder settings =
                new PubSubTopicAdmin(
                                ClientEndpoint.service(
                                        ServiceEndpoint.parse(
                                                "pubsub.us-central1.rep.googleapis.com",
                                                "endpoint")),
                                credentials,
                                null)
                        .productionSettings();

        assertThat(settings.getEndpoint()).isEqualTo("pubsub.us-central1.rep.googleapis.com:443");
        assertThat(settings.getCredentialsProvider()).isSameAs(credentials);
        assertThat(
                        new PubSubTopicAdmin(ClientEndpoint.serviceDefault(), credentials, null)
                                .productionSettings()
                                .getEndpoint())
                .as("left for gax to resolve")
                .isNull();
    }

    /**
     * A configured production endpoint is dialled over TLS: the first byte the server sees opens a
     * TLS handshake record, where a plaintext channel would open with HTTP/2's {@code PRI} preface.
     */
    @Test
    void aServiceEndpointIsDialledOverTls() throws Exception {
        try (FirstByteServer server = new FirstByteServer();
                GrpcEventLoops.LeasedClient<TopicAdminClient> client =
                        new PubSubTopicAdmin(
                                        ClientEndpoint.service(
                                                ServiceEndpoint.parse(
                                                        "127.0.0.1:" + server.port(), "endpoint")),
                                        FixedCredentialsProvider.create(
                                                GoogleCredentials.create(
                                                        new AccessToken("t", null))),
                                        null)
                                .newClient()) {
            ApiFuture<?> call =
                    client.client()
                            .getTopicCallable()
                            .futureCall(GetTopicRequest.newBuilder().setTopic("x").build());
            try {
                assertThat(server.firstByte(call)).isEqualTo(FirstByteServer.TLS_HANDSHAKE);
            } finally {
                call.cancel(true);
            }
        }
    }

    @Test
    void aClientForEachCallRunsOnTheEventLoopGroup() throws Exception {
        // Every arm. No credentials for production: its channels connect lazily, so nothing here
        // talks to the service; the emulator arm's endpoint is never dialled either.
        for (ClientEndpoint endpoint :
                new ClientEndpoint[] {
                    ClientEndpoint.serviceDefault(),
                    ClientEndpoint.service(ServiceEndpoint.parse("localhost:1", "endpoint")),
                    ClientEndpoint.emulator(
                            EmulatorEndpoint.parse("localhost:1", "emulatorEndpoint"))
                }) {
            // Read before the client opens its lease, on every arm; only the production arms'
            // channel check uses it.
            EventLoopObserver.LoopStarts starts = EventLoopChannelChecks.loopStartsFromNow();
            GrpcEventLoops.LeasedClient<TopicAdminClient> client =
                    new PubSubTopicAdmin(endpoint, NoCredentialsProvider.create(), null)
                            .newClient();
            try {
                assertThat(GrpcEventLoops.isRunning())
                        .as("the client holds a lease, %s", endpoint)
                        .isTrue();
                TransportChannelProvider provider =
                        client.client().getSettings().getTransportChannelProvider();
                if (!endpoint.isEmulator()) {
                    EventLoopChannelChecks.assertBuildsChannelsOnTheGroup(provider, starts);
                } else {
                    assertThat(provider.shouldAutoClose())
                            .as("the emulator channel is the holder's, not the client's")
                            .isFalse();
                }
            } finally {
                client.close();
            }
            assertThat(GrpcEventLoops.isRunning())
                    .as("closing released the lease, %s", endpoint)
                    .isFalse();
        }
    }

    /**
     * The instance reaches the client as gax's tracer factory on every arm, and gax's default stays
     * when there is none. {@code PubSubTracingSupplierITCase} shows the factory records a span.
     */
    @Test
    void anInstanceInstallsTheTracerFactoryOnBothArms() throws Exception {
        try (OpenTelemetrySdk sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(SdkTracerProvider.builder().build())
                        .build()) {
            for (ClientEndpoint endpoint :
                    new ClientEndpoint[] {
                        ClientEndpoint.serviceDefault(),
                        ClientEndpoint.service(ServiceEndpoint.parse("localhost:1", "endpoint")),
                        ClientEndpoint.emulator(
                                EmulatorEndpoint.parse("localhost:1", "emulatorEndpoint"))
                    }) {
                try (GrpcEventLoops.LeasedClient<TopicAdminClient> traced =
                                new PubSubTopicAdmin(endpoint, NoCredentialsProvider.create(), sdk)
                                        .newClient();
                        GrpcEventLoops.LeasedClient<TopicAdminClient> untraced =
                                new PubSubTopicAdmin(endpoint, NoCredentialsProvider.create(), null)
                                        .newClient()) {
                    assertThat(traced.client().getSettings().getStubSettings().getTracerFactory())
                            .as("traced, %s", endpoint)
                            .isInstanceOf(OpenTelemetryTracingFactory.class);
                    assertThat(untraced.client().getSettings().getStubSettings().getTracerFactory())
                            .as("untraced, %s", endpoint)
                            .isNotInstanceOf(OpenTelemetryTracingFactory.class);
                }
            }
        }
    }

    @Test
    void unsetKnobsLeaveTheirProtoFieldsAlone() {
        Topic topic = PubSubTopicAdmin.toTopic(DESTINATION, TopicCreateOptions.builder().build());

        assertThat(topic.getName()).isEqualTo("projects/project/topics/topic");
        assertThat(topic.hasMessageRetentionDuration()).isFalse();
        assertThat(topic.getKmsKeyName()).isEmpty();
        assertThat(topic.hasMessageStoragePolicy()).isFalse();
    }

    @Test
    void nullOptionsTranslateToABareTopic() {
        Topic topic = PubSubTopicAdmin.toTopic(DESTINATION, null);

        assertThat(topic)
                .isEqualTo(Topic.newBuilder().setName("projects/project/topics/topic").build());
    }

    @Test
    void translatesEveryConfiguredKnob() {
        Topic topic =
                PubSubTopicAdmin.toTopic(
                        DESTINATION,
                        TopicCreateOptions.builder()
                                .messageRetention(Duration.ofDays(7).plusNanos(500))
                                .kmsKeyName("projects/p/locations/l/keyRings/r/cryptoKeys/k")
                                .allowedPersistenceRegions(
                                        Arrays.asList("europe-west1", "europe-west4"))
                                .enforceInTransit(true)
                                .build());

        assertThat(topic.getName()).isEqualTo("projects/project/topics/topic");
        assertThat(topic.getMessageRetentionDuration().getSeconds())
                .isEqualTo(Duration.ofDays(7).getSeconds());
        assertThat(topic.getMessageRetentionDuration().getNanos()).isEqualTo(500);
        assertThat(topic.getKmsKeyName())
                .isEqualTo("projects/p/locations/l/keyRings/r/cryptoKeys/k");
        assertThat(topic.getMessageStoragePolicy().getAllowedPersistenceRegionsList())
                .containsExactly("europe-west1", "europe-west4");
        assertThat(topic.getMessageStoragePolicy().getEnforceInTransit()).isTrue();
    }

    @Test
    void regionsWithoutEnforcementTranslateToAStoragePolicyThatOnlyRestrictsStorage() {
        Topic topic =
                PubSubTopicAdmin.toTopic(
                        DESTINATION,
                        TopicCreateOptions.builder()
                                .allowedPersistenceRegions(Arrays.asList("us-central1"))
                                .build());

        assertThat(topic.getMessageStoragePolicy().getAllowedPersistenceRegionsList())
                .containsExactly("us-central1");
        assertThat(topic.getMessageStoragePolicy().getEnforceInTransit()).isFalse();
    }
}
