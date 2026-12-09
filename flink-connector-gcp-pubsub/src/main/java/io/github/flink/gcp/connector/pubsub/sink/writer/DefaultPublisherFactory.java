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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;

import com.google.api.core.ApiFuture;
import com.google.api.gax.batching.BatchingSettings;
import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.TransportChannelProvider;
import com.google.cloud.pubsub.v1.Publisher;
import com.google.pubsub.v1.PubsubMessage;
import io.github.flink.gcp.connector.base.lifecycle.BoundedShutdown;
import io.github.flink.gcp.connector.base.lifecycle.Closers;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.pubsub.PubSubShutdownResidue;
import io.github.flink.gcp.connector.pubsub.PubSubTransports;
import io.github.flink.gcp.connector.pubsub.sink.PubSubPublisherOptions;
import io.github.flink.gcp.connector.pubsub.sink.TopicDestination;
import io.opentelemetry.api.OpenTelemetry;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;

/**
 * {@link PublisherFactory} building {@code google-cloud-pubsub} {@link Publisher} instances
 * configured from {@link PubSubPublisherOptions}; every knob left unset keeps the SDK default
 * (options with no batching or retry overrides leave the publisher builder untouched, so the
 * default configuration is byte-identical to the SDK's).
 *
 * <p>Every publisher runs on a {@link PubSubTransports} transport, with its channels on the
 * connector's gRPC event-loop group (ADR-0208); its teardown releases the transport once the
 * publisher has shut down or been given up on. With an emulator endpoint the publisher connects
 * over a plaintext channel with no credentials. Given an {@link OpenTelemetry} instance, every
 * publisher records the client library's spans into it (ADR-0214).
 */
@Internal
public final class DefaultPublisherFactory implements PublisherFactory {

    private static final long serialVersionUID = 1L;

    /**
     * Mirror of the SDK publisher's default {@code RetrySettings} ({@code
     * Publisher.Builder.DEFAULT_RETRY_SETTINGS} is package-private): retry overrides start from
     * these values so unset knobs keep the SDK behavior. A drift-guard test pins this mirror to the
     * SDK constant.
     */
    @VisibleForTesting
    static final RetrySettings DEFAULT_RETRY_SETTINGS =
            RetrySettings.newBuilder()
                    .setTotalTimeoutDuration(Duration.ofSeconds(600))
                    .setInitialRetryDelayDuration(Duration.ofMillis(100))
                    .setRetryDelayMultiplier(4)
                    .setMaxRetryDelayDuration(Duration.ofSeconds(60))
                    .setInitialRpcTimeoutDuration(Duration.ofSeconds(5))
                    .setRpcTimeoutMultiplier(4)
                    .setMaxRpcTimeoutDuration(Duration.ofSeconds(60))
                    .build();

    private final PubSubPublisherOptions options;
    @Nullable private final EmulatorEndpoint emulatorEndpoint;
    @Nullable private final CredentialsProvider credentialsOverride;

    @Nullable private final OpenTelemetry openTelemetry;

    /**
     * Creates a factory connecting to production Pub/Sub with application-default credentials.
     *
     * @param options the publisher tuning options
     */
    public DefaultPublisherFactory(PubSubPublisherOptions options) {
        this(options, null, null);
    }

    /**
     * Creates the factory.
     *
     * @param options the publisher tuning options
     * @param emulatorEndpoint the emulator endpoint (plaintext, no credentials), or {@code null}
     *     for production Pub/Sub
     */
    public DefaultPublisherFactory(
            PubSubPublisherOptions options, @Nullable EmulatorEndpoint emulatorEndpoint) {
        this(options, emulatorEndpoint, null);
    }

    /**
     * Creates the factory with an optional production credentials override.
     *
     * @param options the publisher tuning options
     * @param emulatorEndpoint the emulator endpoint, or {@code null} for production Pub/Sub
     * @param credentialsOverride credentials to use in production, or {@code null} for ADC
     */
    public DefaultPublisherFactory(
            PubSubPublisherOptions options,
            @Nullable EmulatorEndpoint emulatorEndpoint,
            @Nullable CredentialsProvider credentialsOverride) {
        this(options, emulatorEndpoint, credentialsOverride, null);
    }

    /**
     * Creates the factory with an optional production credentials override and OpenTelemetry
     * tracing.
     *
     * @param options the publisher tuning options
     * @param emulatorEndpoint the emulator endpoint, or {@code null} for production Pub/Sub
     * @param credentialsOverride credentials to use in production, or {@code null} for ADC
     * @param openTelemetry the instance every publisher records the client library's spans into, or
     *     {@code null} to leave the client's tracing off
     */
    public DefaultPublisherFactory(
            PubSubPublisherOptions options,
            @Nullable EmulatorEndpoint emulatorEndpoint,
            @Nullable CredentialsProvider credentialsOverride,
            @Nullable OpenTelemetry openTelemetry) {
        this.options = options;
        this.emulatorEndpoint = emulatorEndpoint;
        this.credentialsOverride = credentialsOverride;
        this.openTelemetry = openTelemetry;
    }

    @Override
    public TopicPublisher create(TopicDestination destination) throws IOException {
        PubSubTransports.Transport transport = PubSubTransports.openForPublisher(emulatorEndpoint);
        try {
            Publisher.Builder builder = newBuilder(destination, transport.channelProvider());
            configure(builder, options);
            return new PublisherAdapter(
                    builder.build(), destination, transport::close, options.getShutdownTimeout());
        } catch (IOException | RuntimeException | Error e) {
            // Owned here until the adapter takes it over on success; which failure is reported is
            // closeAllSuppressing's contract.
            Closers.closeAllSuppressing(e, transport);
            throw e;
        }
    }

    /**
     * Starts the SDK builder on the given transport, with the configured credentials mode and
     * tracing.
     */
    @VisibleForTesting
    Publisher.Builder newBuilder(
            TopicDestination destination, TransportChannelProvider channelProvider) {
        Publisher.Builder builder =
                Publisher.newBuilder(destination.toTopicPath()).setChannelProvider(channelProvider);
        if (emulatorEndpoint != null) {
            builder.setCredentialsProvider(NoCredentialsProvider.create());
        } else if (credentialsOverride != null) {
            builder.setCredentialsProvider(credentialsOverride);
        }
        if (openTelemetry != null) {
            // The client traces only when both are set.
            builder.setOpenTelemetry(openTelemetry).setEnableOpenTelemetryTracing(true);
        }
        return builder;
    }

    /** Applies the options onto the publisher builder; unset knobs are left at SDK defaults. */
    @VisibleForTesting
    static void configure(Publisher.Builder builder, PubSubPublisherOptions options) {
        builder.setEnableMessageOrdering(options.isEnableMessageOrdering());
        if (options.hasBatchingOverrides()) {
            builder.setBatchingSettings(batchingSettings(options));
        }
        if (options.hasRetryOverrides()) {
            builder.setRetrySettings(retrySettings(options));
        }
        if (options.isEnableCompression()) {
            builder.setEnableCompression(true);
            if (options.getCompressionBytesThreshold() != null) {
                builder.setCompressionBytesThreshold(options.getCompressionBytesThreshold());
            }
        }
    }

    /**
     * Builds the SDK batching settings: the SDK defaults overlaid with the set thresholds. The flow
     * controller is left at the SDK default of {@code LimitExceededBehavior.Ignore}, for which
     * {@code Publisher} constructs no controller at all — in-flight publishes are bounded by the
     * writer instead (see {@link PubSubPublisherOptions}).
     */
    @VisibleForTesting
    static BatchingSettings batchingSettings(PubSubPublisherOptions options) {
        BatchingSettings.Builder batching =
                Publisher.Builder.getDefaultBatchingSettings().toBuilder();
        if (options.getBatchElementCountThreshold() != null) {
            batching.setElementCountThreshold(options.getBatchElementCountThreshold());
        }
        if (options.getBatchRequestByteThreshold() != null) {
            batching.setRequestByteThreshold(options.getBatchRequestByteThreshold());
        }
        if (options.getBatchDelayThreshold() != null) {
            batching.setDelayThresholdDuration(options.getBatchDelayThreshold());
        }
        return batching.build();
    }

    /**
     * Builds the SDK retry settings: the mirrored SDK defaults overlaid with the set knobs (the
     * SDK's own defaults are package-private; see {@code DEFAULT_RETRY_SETTINGS}). The two
     * max-versus-initial pairs are checked first; see {@link
     * #checkRetryPairs(PubSubPublisherOptions)}.
     */
    @VisibleForTesting
    static RetrySettings retrySettings(PubSubPublisherOptions options) {
        checkRetryPairs(options);
        RetrySettings.Builder retry = DEFAULT_RETRY_SETTINGS.toBuilder();
        if (options.getRetryTotalTimeout() != null) {
            retry.setTotalTimeoutDuration(options.getRetryTotalTimeout());
        }
        if (options.getRetryInitialDelay() != null) {
            retry.setInitialRetryDelayDuration(options.getRetryInitialDelay());
        }
        if (options.getRetryDelayMultiplier() != null) {
            retry.setRetryDelayMultiplier(options.getRetryDelayMultiplier());
        }
        if (options.getRetryMaxDelay() != null) {
            retry.setMaxRetryDelayDuration(options.getRetryMaxDelay());
        }
        if (options.getRetryInitialRpcTimeout() != null) {
            retry.setInitialRpcTimeoutDuration(options.getRetryInitialRpcTimeout());
        }
        if (options.getRetryRpcTimeoutMultiplier() != null) {
            retry.setRpcTimeoutMultiplier(options.getRetryRpcTimeoutMultiplier());
        }
        if (options.getRetryMaxRpcTimeout() != null) {
            retry.setMaxRpcTimeoutDuration(options.getRetryMaxRpcTimeout());
        }
        if (options.getRetryMaxAttempts() != null) {
            retry.setMaxAttempts(options.getRetryMaxAttempts());
        }
        return retry.build();
    }

    /**
     * Checks each retry maximum against its initial value, naming the knobs as the builder spells
     * them; see {@link #checkRetryPairs(PubSubPublisherOptions, String, String, String, String)}.
     *
     * @param options the publisher options
     * @throws IllegalArgumentException if a maximum is shorter than its initial value
     */
    public static void checkRetryPairs(PubSubPublisherOptions options) {
        checkRetryPairs(
                options,
                "retryInitialDelay",
                "retryMaxDelay",
                "retryInitialRpcTimeout",
                "retryMaxRpcTimeout");
    }

    /**
     * Checks each retry maximum against its initial value, counting an unset one as the SDK's: gax
     * refuses a maximum retry delay shorter than the initial one, and a maximum RPC timeout shorter
     * than the initial one, with a message that names no option. A single knob set alone can break
     * a pair against the SDK default on the other side, so this names both knobs and which value is
     * the SDK's. The sink's builder and the Table layer call it too, so the refusal happens before
     * the job is submitted rather than when a writer opens a publisher; the Table layer passes its
     * option keys as the names.
     *
     * @param options the publisher options
     * @param initialDelayName the caller's name for {@code retryInitialDelay}
     * @param maxDelayName the caller's name for {@code retryMaxDelay}
     * @param initialRpcTimeoutName the caller's name for {@code retryInitialRpcTimeout}
     * @param maxRpcTimeoutName the caller's name for {@code retryMaxRpcTimeout}
     * @throws IllegalArgumentException if a maximum is shorter than its initial value
     */
    public static void checkRetryPairs(
            PubSubPublisherOptions options,
            String initialDelayName,
            String maxDelayName,
            String initialRpcTimeoutName,
            String maxRpcTimeoutName) {
        checkPair(
                options.getRetryMaxDelay(),
                DEFAULT_RETRY_SETTINGS.getMaxRetryDelayDuration(),
                maxDelayName,
                options.getRetryInitialDelay(),
                DEFAULT_RETRY_SETTINGS.getInitialRetryDelayDuration(),
                initialDelayName);
        checkPair(
                options.getRetryMaxRpcTimeout(),
                DEFAULT_RETRY_SETTINGS.getMaxRpcTimeoutDuration(),
                maxRpcTimeoutName,
                options.getRetryInitialRpcTimeout(),
                DEFAULT_RETRY_SETTINGS.getInitialRpcTimeoutDuration(),
                initialRpcTimeoutName);
    }

    private static void checkPair(
            @Nullable Duration max,
            Duration sdkMax,
            String maxName,
            @Nullable Duration initial,
            Duration sdkInitial,
            String initialName) {
        Duration effectiveMax = max != null ? max : sdkMax;
        Duration effectiveInitial = initial != null ? initial : sdkInitial;
        if (effectiveMax.compareTo(effectiveInitial) < 0) {
            throw new IllegalArgumentException(
                    String.format(
                            "%s (%s%s) must not be shorter than %s (%s%s). Raise the first or lower"
                                    + " the second.",
                            maxName,
                            effectiveMax,
                            max != null ? "" : ", the SDK default because it is unset",
                            initialName,
                            effectiveInitial,
                            initial != null ? "" : ", the SDK default because it is unset"));
        }
    }

    /** Adapts the SDK {@link Publisher} to the writer-facing {@link TopicPublisher} interface. */
    @VisibleForTesting
    static final class PublisherAdapter implements TopicPublisher {

        private final Publisher publisher;

        /** Package-private so a test can read the budget {@link #create} handed over. */
        @VisibleForTesting final BoundedShutdown teardown;

        /**
         * Package-private so a test can hand it a release it can then assert on.
         *
         * @param release releases the publisher's transport once the teardown has finished or given
         *     up, whatever happened; {@code null} when there is nothing to release
         */
        @VisibleForTesting
        PublisherAdapter(
                Publisher publisher,
                TopicDestination destination,
                @Nullable Runnable release,
                Duration shutdownTimeout) {
            this.publisher = publisher;
            this.teardown =
                    new BoundedShutdown(
                            publisher::shutdown,
                            publisher::awaitTermination,
                            "topic " + destination,
                            release,
                            shutdownTimeout,
                            PubSubShutdownResidue.PUBLISHER_SHUTDOWNS_ABANDONED);
        }

        @Override
        public ApiFuture<String> publish(PubsubMessage message) {
            return publisher.publish(message);
        }

        @Override
        public void resumePublish(String orderingKey) {
            publisher.resumePublish(orderingKey);
        }

        @Override
        public void flushOutstanding() {
            publisher.publishAllOutstanding();
        }

        @Override
        public void shutdown() {
            teardown.start();
        }

        @Override
        public boolean wasShutdownIncomplete() {
            return teardown.wasIncomplete();
        }

        @Override
        public void close() throws Exception {
            teardown.close();
        }
    }
}
