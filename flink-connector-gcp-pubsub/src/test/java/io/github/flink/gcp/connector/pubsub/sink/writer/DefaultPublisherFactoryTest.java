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

package io.github.flink.gcp.connector.pubsub.sink.writer;

import com.google.api.core.ApiFuture;
import com.google.api.gax.batching.BatchingSettings;
import com.google.api.gax.batching.FlowController;
import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcTransportChannel;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.FixedTransportChannelProvider;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.pubsub.v1.Publisher;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.PubsubMessage;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.pubsub.PubSubShutdownResidue;
import io.github.flink.gcp.connector.pubsub.sink.PubSubPublisherOptions;
import io.github.flink.gcp.connector.pubsub.sink.TopicDestination;
import io.github.flink.gcp.connector.testutils.FirstByteServer;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the settings mapping of {@link DefaultPublisherFactory} and for what its adapter hands
 * to the teardown. The teardown itself is {@code BoundedShutdown}, in the base module, and its
 * behaviour is pinned by {@code BoundedShutdownTest} beside it.
 *
 * <p>{@code @Timeout} because these build and close real SDK publishers: a teardown that stopped
 * bounding itself would hang the build rather than fail it.
 */
@Timeout(30)
class DefaultPublisherFactoryTest {

    private static final TopicDestination TOPIC = TopicDestination.of("test-project", "t");

    private static final BatchingSettings SDK_BATCHING_DEFAULTS =
            Publisher.Builder.getDefaultBatchingSettings();

    @Test
    void batchingSettingsOverlayOnlySetThresholdsOverSdkDefaults() {
        PubSubPublisherOptions options =
                PubSubPublisherOptions.builder().batchElementCountThreshold(5).build();

        BatchingSettings batching = DefaultPublisherFactory.batchingSettings(options);

        assertThat(batching.getElementCountThreshold()).isEqualTo(5);
        assertThat(batching.getRequestByteThreshold())
                .isEqualTo(SDK_BATCHING_DEFAULTS.getRequestByteThreshold());
        assertThat(batching.getDelayThresholdDuration())
                .isEqualTo(SDK_BATCHING_DEFAULTS.getDelayThresholdDuration());
        assertThat(batching.getFlowControlSettings())
                .isEqualTo(SDK_BATCHING_DEFAULTS.getFlowControlSettings());
    }

    @Test
    void batchingSettingsApplyByteAndDelayThresholds() {
        PubSubPublisherOptions options =
                PubSubPublisherOptions.builder()
                        .batchRequestByteThreshold(2_048)
                        .batchDelayThreshold(Duration.ofMillis(20))
                        .build();

        BatchingSettings batching = DefaultPublisherFactory.batchingSettings(options);

        assertThat(batching.getRequestByteThreshold()).isEqualTo(2_048);
        assertThat(batching.getDelayThresholdDuration()).isEqualTo(Duration.ofMillis(20));
        assertThat(batching.getElementCountThreshold())
                .isEqualTo(SDK_BATCHING_DEFAULTS.getElementCountThreshold());
    }

    @Test
    void batchingSettingsNeverEnableTheSdkFlowController() {
        // In-flight publishes are bounded by the writer, not by the SDK: it blocks the task thread
        // instead of yielding to the mailbox, and it leaks a permit per publish cancelled on a
        // paused ordering key. Leaving the settings at the SDK default of Ignore is what keeps
        // Publisher from constructing a controller at all.
        PubSubPublisherOptions options =
                PubSubPublisherOptions.builder()
                        .batchRequestByteThreshold(4_096)
                        .maxInFlightBytes(1_024)
                        .build();

        BatchingSettings batching = DefaultPublisherFactory.batchingSettings(options);

        assertThat(batching.getFlowControlSettings().getLimitExceededBehavior())
                .isEqualTo(FlowController.LimitExceededBehavior.Ignore);
        // The writer cap is not an SDK knob, so it does not shrink the batch thresholds.
        assertThat(batching.getRequestByteThreshold()).isEqualTo(4_096);
    }

    @Test
    void retrySettingsOverlayOnlySetKnobsOverMirroredSdkDefaults() {
        PubSubPublisherOptions options =
                PubSubPublisherOptions.builder()
                        .retryInitialDelay(Duration.ofSeconds(1))
                        .retryMaxAttempts(7)
                        .build();

        RetrySettings retry = DefaultPublisherFactory.retrySettings(options);

        assertThat(retry.getInitialRetryDelayDuration()).isEqualTo(Duration.ofSeconds(1));
        assertThat(retry.getMaxAttempts()).isEqualTo(7);
        assertThat(retry.getTotalTimeoutDuration())
                .isEqualTo(
                        DefaultPublisherFactory.DEFAULT_RETRY_SETTINGS.getTotalTimeoutDuration());
        assertThat(retry.getRetryDelayMultiplier())
                .isEqualTo(
                        DefaultPublisherFactory.DEFAULT_RETRY_SETTINGS.getRetryDelayMultiplier());
        assertThat(retry.getMaxRetryDelayDuration())
                .isEqualTo(
                        DefaultPublisherFactory.DEFAULT_RETRY_SETTINGS.getMaxRetryDelayDuration());
        assertThat(retry.getInitialRpcTimeoutDuration())
                .isEqualTo(
                        DefaultPublisherFactory.DEFAULT_RETRY_SETTINGS
                                .getInitialRpcTimeoutDuration());
        assertThat(retry.getRpcTimeoutMultiplier())
                .isEqualTo(
                        DefaultPublisherFactory.DEFAULT_RETRY_SETTINGS.getRpcTimeoutMultiplier());
        assertThat(retry.getMaxRpcTimeoutDuration())
                .isEqualTo(
                        DefaultPublisherFactory.DEFAULT_RETRY_SETTINGS.getMaxRpcTimeoutDuration());
    }

    /**
     * Every retry knob is forwarded, not just the two the overlay test happens to set. Until #786
     * only {@code retryInitialDelay} and {@code retryMaxAttempts} were ever set on the way in, so
     * deleting any of the other six forwarding lines left the whole module suite passing — a knob
     * on the public builder that silently did nothing.
     */
    @Test
    void everyRetryKnobReachesTheGaxSettings() {
        PubSubPublisherOptions options =
                PubSubPublisherOptions.builder()
                        .retryTotalTimeout(Duration.ofSeconds(120))
                        .retryInitialDelay(Duration.ofMillis(50))
                        .retryDelayMultiplier(2.0)
                        .retryMaxDelay(Duration.ofSeconds(5))
                        .retryInitialRpcTimeout(Duration.ofSeconds(3))
                        .retryRpcTimeoutMultiplier(1.5)
                        .retryMaxRpcTimeout(Duration.ofSeconds(30))
                        .retryMaxAttempts(7)
                        .build();

        RetrySettings retry = DefaultPublisherFactory.retrySettings(options);

        assertThat(retry.getTotalTimeoutDuration()).isEqualTo(Duration.ofSeconds(120));
        assertThat(retry.getInitialRetryDelayDuration()).isEqualTo(Duration.ofMillis(50));
        assertThat(retry.getRetryDelayMultiplier()).isEqualTo(2.0);
        assertThat(retry.getMaxRetryDelayDuration()).isEqualTo(Duration.ofSeconds(5));
        assertThat(retry.getInitialRpcTimeoutDuration()).isEqualTo(Duration.ofSeconds(3));
        assertThat(retry.getRpcTimeoutMultiplier()).isEqualTo(1.5);
        assertThat(retry.getMaxRpcTimeoutDuration()).isEqualTo(Duration.ofSeconds(30));
        assertThat(retry.getMaxAttempts()).isEqualTo(7);
    }

    /**
     * A single maximum below the SDK's initial value is refused with both knobs named and the SDK
     * default marked as such (#1570). Without the check, gax's {@code RetrySettings.Builder} threw
     * {@code IllegalStateException: max retry delay must not be shorter than initial delay}, naming
     * no option, and only when a writer opened a publisher.
     */
    @Test
    void aZeroMaxDelayAloneIsRefusedAgainstTheSdkInitialDelay() {
        PubSubPublisherOptions options =
                PubSubPublisherOptions.builder().retryMaxDelay(Duration.ZERO).build();

        assertThatThrownBy(() -> DefaultPublisherFactory.retrySettings(options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "retryMaxDelay (PT0S) must not be shorter than retryInitialDelay (PT0.1S,"
                                + " the SDK default because it is unset). Raise the first or"
                                + " lower the second.");
    }

    /**
     * A zero RPC cap is refused by its setter, since no initial timeout the SDK publisher accepts
     * could sit beneath it; a positive cap below the SDK's initial timeout reaches the pair check.
     */
    @Test
    void anRpcCapAloneBelowTheSdkInitialRpcTimeoutIsRefused() {
        PubSubPublisherOptions options =
                PubSubPublisherOptions.builder().retryMaxRpcTimeout(Duration.ofSeconds(1)).build();

        assertThatThrownBy(() -> DefaultPublisherFactory.retrySettings(options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "retryMaxRpcTimeout (PT1S) must not be shorter than retryInitialRpcTimeout"
                                + " (PT5S, the SDK default because it is unset). Raise the first"
                                + " or lower the second.");
    }

    /** The mirror case: a set initial value above the SDK's maximum. */
    @Test
    void anInitialRpcTimeoutAloneAboveTheSdkMaximumIsRefused() {
        PubSubPublisherOptions options =
                PubSubPublisherOptions.builder()
                        .retryInitialRpcTimeout(Duration.ofSeconds(90))
                        .build();

        assertThatThrownBy(() -> DefaultPublisherFactory.retrySettings(options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "retryMaxRpcTimeout (PT1M, the SDK default because it is unset) must not"
                                + " be shorter than retryInitialRpcTimeout (PT1M30S). Raise the"
                                + " first or lower the second.");
    }

    @Test
    void anInitialDelayAloneAboveTheSdkMaximumIsRefused() {
        PubSubPublisherOptions options =
                PubSubPublisherOptions.builder().retryInitialDelay(Duration.ofSeconds(90)).build();

        assertThatThrownBy(() -> DefaultPublisherFactory.retrySettings(options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "retryMaxDelay (PT1M, the SDK default because it is unset) must not be"
                                + " shorter than retryInitialDelay (PT1M30S). Raise the first or"
                                + " lower the second.");
    }

    /** Both halves set: neither value is marked as the SDK's. */
    @Test
    void anInvertedPairOfSetValuesNamesNoSdkDefault() {
        PubSubPublisherOptions options =
                PubSubPublisherOptions.builder()
                        .retryInitialDelay(Duration.ofSeconds(2))
                        .retryMaxDelay(Duration.ofSeconds(1))
                        .build();

        assertThatThrownBy(() -> DefaultPublisherFactory.retrySettings(options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "retryMaxDelay (PT1S) must not be shorter than retryInitialDelay (PT2S)."
                                + " Raise the first or lower the second.");
    }

    /**
     * The control for the refusals above, taken through {@code configure} so the SDK publisher's
     * own checks run too, not only gax's: the lowest values the docs allow — a zero delay pair, the
     * publisher's 10 ms RPC minimum on both sides of the RPC pair, and its 10 s total-timeout
     * minimum — are accepted by all three. Equal values are the boundary gax accepts. Handing
     * {@code RetrySettings} to gax alone would not see the publisher's minimums, which is how a
     * zero RPC pair once passed here and still failed on a TaskManager.
     */
    @Test
    void theLowestDocumentedRetryValuesReachThePublisherBuilder() throws Exception {
        PubSubPublisherOptions options =
                PubSubPublisherOptions.builder()
                        .retryTotalTimeout(Duration.ofSeconds(10))
                        .retryInitialDelay(Duration.ZERO)
                        .retryMaxDelay(Duration.ZERO)
                        .retryInitialRpcTimeout(Duration.ofMillis(10))
                        .retryMaxRpcTimeout(Duration.ofMillis(10))
                        .build();
        Publisher.Builder builder = Publisher.newBuilder(TOPIC.toTopicPath());

        DefaultPublisherFactory.configure(builder, options);

        RetrySettings retry = (RetrySettings) field(builder, "retrySettings");
        assertThat(retry.getMaxRetryDelayDuration()).isZero();
        assertThat(retry.getInitialRpcTimeoutDuration()).isEqualTo(Duration.ofMillis(10));
        assertThat(retry.getMaxRpcTimeoutDuration()).isEqualTo(Duration.ofMillis(10));
        assertThat(retry.getTotalTimeoutDuration()).isEqualTo(Duration.ofSeconds(10));
    }

    /**
     * The other half of the same gap: {@code configure} only ever ran with batching overrides, so
     * its retry arm — the line that puts {@link DefaultPublisherFactory#retrySettings} on the
     * builder at all — was never taken. {@code Publisher} exposes no retry getter, so this reads
     * the builder field the SDK will pass on, the way the credentials assertion above does.
     */
    @Test
    void configurePutsTheRetrySettingsOnThePublisherBuilder() throws Exception {
        PubSubPublisherOptions options =
                PubSubPublisherOptions.builder().retryMaxDelay(Duration.ofSeconds(11)).build();
        Publisher.Builder builder = Publisher.newBuilder(TOPIC.toTopicPath());

        DefaultPublisherFactory.configure(builder, options);

        assertThat(((RetrySettings) field(builder, "retrySettings")).getMaxRetryDelayDuration())
                .isEqualTo(Duration.ofSeconds(11));
    }

    /**
     * Pins the mirrored retry defaults to the SDK's own (package-private) {@code
     * Publisher.Builder.DEFAULT_RETRY_SETTINGS}, so an SDK upgrade changing publisher retry
     * defaults fails loudly here instead of silently diverging.
     */
    @Test
    void mirroredRetryDefaultsMatchTheSdk() throws Exception {
        Field defaults = Publisher.Builder.class.getDeclaredField("DEFAULT_RETRY_SETTINGS");
        defaults.setAccessible(true);
        RetrySettings sdkDefaults = (RetrySettings) defaults.get(null);

        assertThat(DefaultPublisherFactory.DEFAULT_RETRY_SETTINGS).isEqualTo(sdkDefaults);
    }

    /**
     * Wires the mapping into a real SDK publisher (a lazy plaintext channel to an unused port —
     * gRPC connects on first use, so build() succeeds offline) and asserts the settings took effect
     * on the built instance. (Ordering wiring is covered behaviorally by the emulator ITs, which
     * reuse {@code configure}; the SDK rejects ordered publishes unless the flag took effect.)
     */
    @Test
    void configureAppliesSettingsToABuiltPublisher() throws Exception {
        PubSubPublisherOptions options =
                PubSubPublisherOptions.builder()
                        .batchElementCountThreshold(5)
                        .batchDelayThreshold(Duration.ofMillis(20))
                        .build();
        ManagedChannel channel =
                ManagedChannelBuilder.forTarget("localhost:1").usePlaintext().build();
        Publisher publisher = null;
        try {
            Publisher.Builder builder =
                    Publisher.newBuilder("projects/test-project/topics/test-topic")
                            .setChannelProvider(
                                    FixedTransportChannelProvider.create(
                                            GrpcTransportChannel.create(channel)))
                            .setCredentialsProvider(NoCredentialsProvider.create());
            DefaultPublisherFactory.configure(builder, options);
            publisher = builder.build();

            assertThat(publisher.getBatchingSettings().getElementCountThreshold()).isEqualTo(5);
            assertThat(publisher.getBatchingSettings().getDelayThresholdDuration())
                    .isEqualTo(Duration.ofMillis(20));
        } finally {
            if (publisher != null) {
                publisher.shutdown();
            }
            channel.shutdownNow();
        }
    }

    @Test
    void emulatorEndpointBuildsAndClosesPublisherOffline() throws Exception {
        // gRPC channels connect lazily, so building against an unreachable endpoint is safe
        // offline; the behavioral emulator coverage lives in the *ITCase classes, which all
        // publish through this factory's emulator mode.
        DefaultPublisherFactory factory =
                new DefaultPublisherFactory(
                        PubSubPublisherOptions.defaults(),
                        ClientEndpoint.emulator(
                                EmulatorEndpoint.parse("localhost:1", "emulatorEndpoint")));
        TopicPublisher publisher = factory.create(TopicDestination.of("test-project", "t"));
        publisher.close();
    }

    @Test
    void configuredCredentialsReachThePublisherBuilder() throws Exception {
        NoCredentialsProvider credentials = NoCredentialsProvider.create();
        DefaultPublisherFactory factory =
                new DefaultPublisherFactory(
                        PubSubPublisherOptions.defaults(),
                        ClientEndpoint.serviceDefault(),
                        credentials);

        Publisher.Builder builder =
                factory.newBuilder(TOPIC, InstantiatingGrpcChannelProvider.newBuilder().build());

        assertThat(field(builder, "credentialsProvider")).isSameAs(credentials);
    }

    /**
     * A configured production endpoint is dialled over TLS with the configured credentials: the
     * first byte the server sees opens a TLS handshake record, where a plaintext channel would open
     * with HTTP/2's {@code PRI} preface. One attempt, so the failed publish ends at once and the
     * publisher shuts down within its budget.
     */
    @Test
    void aServiceEndpointIsDialledOverTlsWithTheConfiguredCredentials() throws Exception {
        try (FirstByteServer server = new FirstByteServer()) {
            CredentialsProvider credentials =
                    FixedCredentialsProvider.create(
                            GoogleCredentials.create(new AccessToken("t", null)));
            DefaultPublisherFactory factory =
                    new DefaultPublisherFactory(
                            PubSubPublisherOptions.builder().retryMaxAttempts(1).build(),
                            ClientEndpoint.service(
                                    ServiceEndpoint.parse(
                                            "127.0.0.1:" + server.port(), "endpoint")),
                            credentials);
            assertThat(
                            field(
                                    factory.newBuilder(
                                            TOPIC,
                                            InstantiatingGrpcChannelProvider.newBuilder().build()),
                                    "credentialsProvider"))
                    .isSameAs(credentials);

            TopicPublisher publisher = factory.create(TOPIC);
            try {
                ApiFuture<String> publish =
                        publisher.publish(
                                PubsubMessage.newBuilder()
                                        .setData(ByteString.copyFromUtf8("m"))
                                        .build());
                publisher.flushOutstanding();
                assertThat(server.firstByte(publish)).isEqualTo(FirstByteServer.TLS_HANDSHAKE);
            } finally {
                publisher.close();
            }
        }
    }

    @Test
    void theConfiguredShutdownTimeoutReachesTheTeardown() throws Exception {
        DefaultPublisherFactory factory =
                new DefaultPublisherFactory(
                        PubSubPublisherOptions.builder()
                                .shutdownTimeout(Duration.ofSeconds(7))
                                .build(),
                        ClientEndpoint.emulator(
                                EmulatorEndpoint.parse("localhost:1", "emulatorEndpoint")));

        TopicPublisher publisher = factory.create(TOPIC);
        try {
            assertThat(((DefaultPublisherFactory.PublisherAdapter) publisher).teardown.timeout())
                    .isEqualTo(Duration.ofSeconds(7));
        } finally {
            publisher.close();
        }
    }

    /**
     * The release the adapter is handed reaches the teardown's release slot, which is what makes
     * the transport released on the give-up path too. {@link BoundedShutdown} owns the "released
     * whatever happened" contract and its own tests pin it; this is the wiring on this side of it,
     * and the only thing that fails if the adapter stops passing the release.
     */
    @Test
    void theAdapterHandsItsReleaseToTheTeardown() throws Exception {
        ManagedChannel channel = lazyChannel();
        AtomicBoolean released = new AtomicBoolean();
        try {
            Publisher publisher =
                    Publisher.newBuilder(TOPIC.toTopicPath())
                            .setChannelProvider(
                                    FixedTransportChannelProvider.create(
                                            GrpcTransportChannel.create(channel)))
                            .setCredentialsProvider(NoCredentialsProvider.create())
                            .build();

            new DefaultPublisherFactory.PublisherAdapter(
                            publisher, TOPIC, () -> released.set(true), Duration.ofSeconds(30))
                    .close();

            assertThat(released).isTrue();
        } finally {
            channel.shutdownNow();
        }
    }

    /**
     * The teardown the factory builds is handed <b>the connector's own</b> counter — the one {@code
     * publisherShutdownsAbandoned} reports — and not some other adder. Nothing else pins that: a
     * mutant passing a throwaway counter here passed every other test in the module.
     *
     * <p>Asserted by identity rather than by driving a give-up and watching the number move. The
     * behavioural version needed a one-nanosecond budget so the close would skip its join, and then
     * relied on the just-started thread still being alive when {@code close()} looked — a footrace
     * the calling thread wins by a wide margin but not by construction, since a real publisher's
     * shutdown takes ~100 µs against a ~100 ns window. That is a test that fails once in a very
     * long while for reasons having nothing to do with the code, which is worse than no test.
     */
    @Test
    void theTeardownIsHandedTheConnectorsResidueCounter() throws Exception {
        DefaultPublisherFactory factory =
                new DefaultPublisherFactory(
                        PubSubPublisherOptions.defaults(),
                        ClientEndpoint.emulator(
                                EmulatorEndpoint.parse("localhost:1", "emulatorEndpoint")));

        TopicPublisher publisher = factory.create(TOPIC);
        try {
            assertThat(
                            ((DefaultPublisherFactory.PublisherAdapter) publisher)
                                    .teardown.abandonedCounter())
                    .isSameAs(PubSubShutdownResidue.PUBLISHER_SHUTDOWNS_ABANDONED);
        } finally {
            publisher.close();
        }
    }

    /**
     * A publisher holds a hold on the connector's gRPC event-loop group from creation to close, on
     * both transports (ADR-0208, #2263); {@code PubSubTransportsTest} covers what the hold puts on
     * the group. No credentials for production: the publisher resolves them as it is built, and its
     * channels connect lazily, so nothing here talks to the service.
     */
    @Test
    void aPublisherHoldsAnEventLoopLeaseUntilItCloses() throws Exception {
        for (ClientEndpoint endpoint :
                new ClientEndpoint[] {
                    ClientEndpoint.serviceDefault(),
                    ClientEndpoint.service(ServiceEndpoint.parse("localhost:1", "endpoint")),
                    ClientEndpoint.emulator(
                            EmulatorEndpoint.parse("localhost:1", "emulatorEndpoint"))
                }) {
            TopicPublisher publisher =
                    new DefaultPublisherFactory(
                                    PubSubPublisherOptions.defaults(),
                                    endpoint,
                                    NoCredentialsProvider.create())
                            .create(TOPIC);
            try {
                assertThat(GrpcEventLoops.isRunning())
                        .as("the publisher holds a lease, %s", endpoint)
                        .isTrue();
            } finally {
                publisher.close();
            }
            assertThat(GrpcEventLoops.isRunning())
                    .as("closing released the lease, %s", endpoint)
                    .isFalse();
        }
    }

    /**
     * {@code Publisher.Builder.build()} declares {@link IOException}, which it throws when the
     * credentials cannot be had; the transport opened for it is released then too, or the group
     * would keep running with no publisher to close it.
     */
    @Test
    void aPublisherThatCannotBeBuiltReleasesItsLease() {
        IOException noCredentials = new IOException("no credentials here");
        DefaultPublisherFactory factory =
                new DefaultPublisherFactory(
                        PubSubPublisherOptions.defaults(),
                        ClientEndpoint.serviceDefault(),
                        () -> {
                            throw noCredentials;
                        });

        assertThatThrownBy(() -> factory.create(TOPIC)).isSameAs(noCredentials);
        assertThat(GrpcEventLoops.isRunning())
                .as("the failed creation released its lease")
                .isFalse();
    }

    /** Connects lazily, so no test here needs anything listening. */
    private static ManagedChannel lazyChannel() {
        return ManagedChannelBuilder.forTarget("localhost:1").usePlaintext().build();
    }

    private static Object field(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }
}
