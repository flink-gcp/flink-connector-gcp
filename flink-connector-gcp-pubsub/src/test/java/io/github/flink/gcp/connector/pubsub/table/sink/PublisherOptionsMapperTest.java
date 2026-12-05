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

package io.github.flink.gcp.connector.pubsub.table.sink;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.ValidationException;

import io.github.flink.gcp.connector.pubsub.sink.PubSubPublisherOptions;
import io.github.flink.gcp.connector.pubsub.table.PubSubConnectorOptions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PublisherOptionsMapper}. */
class PublisherOptionsMapperTest {

    /**
     * Every {@code PubSubPublisherOptions.Builder} setter and the option that feeds it.
     *
     * <p>Written out rather than derived, because the option keys are grouped ({@code
     * sink.batching.*}, {@code sink.retry.*}) and no naming rule turns one into the other. The
     * reflection test below is what makes the table exhaustive.
     */
    private static final Map<String, ConfigOption<?>> SETTER_TO_OPTION = new LinkedHashMap<>();

    static {
        SETTER_TO_OPTION.put(
                "batchElementCountThreshold",
                PubSubConnectorOptions.SINK_BATCHING_ELEMENT_COUNT_THRESHOLD);
        SETTER_TO_OPTION.put(
                "batchRequestByteThreshold",
                PubSubConnectorOptions.SINK_BATCHING_REQUEST_BYTE_THRESHOLD);
        SETTER_TO_OPTION.put(
                "batchDelayThreshold", PubSubConnectorOptions.SINK_BATCHING_DELAY_THRESHOLD);
        SETTER_TO_OPTION.put("enableCompression", PubSubConnectorOptions.SINK_COMPRESSION_ENABLED);
        SETTER_TO_OPTION.put(
                "compressionBytesThreshold",
                PubSubConnectorOptions.SINK_COMPRESSION_BYTES_THRESHOLD);
        SETTER_TO_OPTION.put("retryTotalTimeout", PubSubConnectorOptions.SINK_RETRY_TOTAL_TIMEOUT);
        SETTER_TO_OPTION.put("retryInitialDelay", PubSubConnectorOptions.SINK_RETRY_INITIAL_DELAY);
        SETTER_TO_OPTION.put(
                "retryDelayMultiplier", PubSubConnectorOptions.SINK_RETRY_DELAY_MULTIPLIER);
        SETTER_TO_OPTION.put("retryMaxDelay", PubSubConnectorOptions.SINK_RETRY_MAX_DELAY);
        SETTER_TO_OPTION.put(
                "retryInitialRpcTimeout", PubSubConnectorOptions.SINK_RETRY_INITIAL_RPC_TIMEOUT);
        SETTER_TO_OPTION.put(
                "retryRpcTimeoutMultiplier",
                PubSubConnectorOptions.SINK_RETRY_RPC_TIMEOUT_MULTIPLIER);
        SETTER_TO_OPTION.put(
                "retryMaxRpcTimeout", PubSubConnectorOptions.SINK_RETRY_MAX_RPC_TIMEOUT);
        SETTER_TO_OPTION.put("retryMaxAttempts", PubSubConnectorOptions.SINK_RETRY_MAX_ATTEMPTS);
        SETTER_TO_OPTION.put(
                "enableMessageOrdering", PubSubConnectorOptions.SINK_MESSAGE_ORDERING_ENABLED);
        SETTER_TO_OPTION.put(
                "maxInFlightMessages", PubSubConnectorOptions.SINK_IN_FLIGHT_MAX_MESSAGES);
        SETTER_TO_OPTION.put("maxInFlightBytes", PubSubConnectorOptions.SINK_IN_FLIGHT_MAX_BYTES);
        SETTER_TO_OPTION.put(
                "maxConsecutiveRejections", PubSubConnectorOptions.SINK_MAX_CONSECUTIVE_REJECTIONS);
        SETTER_TO_OPTION.put(
                "publishProgressTimeout", PubSubConnectorOptions.SINK_PUBLISH_PROGRESS_TIMEOUT);
        SETTER_TO_OPTION.put(
                "recoveryInitialBackoff", PubSubConnectorOptions.SINK_RECOVERY_INITIAL_BACKOFF);
        SETTER_TO_OPTION.put(
                "recoveryMaxBackoff", PubSubConnectorOptions.SINK_RECOVERY_MAX_BACKOFF);
        SETTER_TO_OPTION.put(
                "recoveryMaxAttempts", PubSubConnectorOptions.SINK_RECOVERY_MAX_ATTEMPTS);
        SETTER_TO_OPTION.put("shutdownTimeout", PubSubConnectorOptions.SINK_SHUTDOWN_TIMEOUT);
        SETTER_TO_OPTION.put(
                "maxActivePublishers", PubSubConnectorOptions.SINK_MAX_ACTIVE_PUBLISHERS);
        SETTER_TO_OPTION.put(
                "destinationIdleTimeout", PubSubConnectorOptions.SINK_DESTINATION_IDLE_TIMEOUT);
        SETTER_TO_OPTION.put(
                "perDestinationMetrics", PubSubConnectorOptions.SINK_METRICS_PER_DESTINATION);
    }

    @Test
    void everyPublisherKnobHasAnOption() {
        // Deliberately not filtered on arity: the sibling SubscriptionCreateOptions.Builder already
        // has a no-arg setter and a two-arg one, so an arity filter here would let a knob of either
        // shape slip in unmapped — which is precisely what this guard exists to prevent.
        Set<String> setters =
                Arrays.stream(PubSubPublisherOptions.Builder.class.getDeclaredMethods())
                        .filter(m -> Modifier.isPublic(m.getModifiers()))
                        .filter(m -> m.getReturnType() == PubSubPublisherOptions.Builder.class)
                        .map(Method::getName)
                        .collect(Collectors.toSet());

        // Both directions: a new knob without an option, and an option whose knob was removed.
        assertThat(setters).isEqualTo(SETTER_TO_OPTION.keySet());
    }

    @Test
    void anEmptyConfigProducesExactlyTheConnectorDefaults() {
        assertThat(PublisherOptionsMapper.map(new Configuration()))
                .isEqualTo(PubSubPublisherOptions.defaults());
    }

    @Test
    void rejectsPublisherLifecycleValuesInDdlVocabulary() {
        Configuration maxActive = new Configuration();
        maxActive.set(PubSubConnectorOptions.SINK_MAX_ACTIVE_PUBLISHERS, 0);
        assertThatThrownBy(() -> PublisherOptionsMapper.map(maxActive))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'sink.max-active-publishers' is invalid")
                .hasMessageNotContaining("Option 'maxActivePublishers'");

        Configuration idle = new Configuration();
        idle.set(PubSubConnectorOptions.SINK_DESTINATION_IDLE_TIMEOUT, Duration.ZERO);
        assertThatThrownBy(() -> PublisherOptionsMapper.map(idle))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'sink.destination-idle-timeout' is invalid")
                .hasMessageNotContaining("Option 'destinationIdleTimeout'");
    }

    /**
     * Every option except the two that {@code sink.message-ordering.enabled} rejects (#310); the
     * sibling below maps those two on their own, so together they still cover every key.
     */
    @Test
    void mapsEveryOptionOntoItsKnob() {
        Map<String, String> options = new HashMap<>();
        options.put("sink.batching.element-count-threshold", "17");
        options.put("sink.batching.request-byte-threshold", "3 kb");
        options.put("sink.batching.delay-threshold", "40 ms");
        options.put("sink.compression.enabled", "true");
        options.put("sink.compression.bytes-threshold", "2 kb");
        options.put("sink.retry.initial-delay", "7 s");
        options.put("sink.retry.delay-multiplier", "1.5");
        options.put("sink.retry.max-delay", "9 s");
        options.put("sink.retry.initial-rpc-timeout", "11 s");
        options.put("sink.retry.rpc-timeout-multiplier", "2.5");
        options.put("sink.retry.max-rpc-timeout", "13 s");
        options.put("sink.message-ordering.enabled", "true");
        options.put("sink.in-flight.max-messages", "23");
        options.put("sink.in-flight.max-bytes", "5 mb");
        options.put("sink.max-consecutive-rejections", "7");
        options.put("sink.recovery.initial-backoff", "600 ms");
        options.put("sink.recovery.max-backoff", "20 s");
        options.put("sink.recovery.max-attempts", "6");
        options.put("sink.publish-progress-timeout", "90 s");
        options.put("sink.shutdown-timeout", "45 s");
        options.put("sink.max-active-publishers", "31");
        options.put("sink.destination-idle-timeout", "15 min");
        options.put("sink.metrics.per-destination", "true");

        PubSubPublisherOptions mapped = PublisherOptionsMapper.map(Configuration.fromMap(options));

        assertThat(mapped.getBatchElementCountThreshold()).isEqualTo(17L);
        assertThat(mapped.getBatchRequestByteThreshold()).isEqualTo(3L * 1024);
        assertThat(mapped.getBatchDelayThreshold()).isEqualTo(Duration.ofMillis(40));
        assertThat(mapped.isEnableCompression()).isTrue();
        assertThat(mapped.getCompressionBytesThreshold()).isEqualTo(2L * 1024);
        assertThat(mapped.getRetryInitialDelay()).isEqualTo(Duration.ofSeconds(7));
        assertThat(mapped.getRetryDelayMultiplier()).isEqualTo(1.5);
        assertThat(mapped.getRetryMaxDelay()).isEqualTo(Duration.ofSeconds(9));
        assertThat(mapped.getRetryInitialRpcTimeout()).isEqualTo(Duration.ofSeconds(11));
        assertThat(mapped.getRetryRpcTimeoutMultiplier()).isEqualTo(2.5);
        assertThat(mapped.getRetryMaxRpcTimeout()).isEqualTo(Duration.ofSeconds(13));
        assertThat(mapped.isEnableMessageOrdering()).isTrue();
        assertThat(mapped.getMaxInFlightMessages()).isEqualTo(23);
        assertThat(mapped.getMaxInFlightBytes()).isEqualTo(5L * 1024 * 1024);
        assertThat(mapped.getMaxConsecutiveRejections()).isEqualTo(7);
        assertThat(mapped.getRecoveryInitialBackoff()).isEqualTo(Duration.ofMillis(600));
        assertThat(mapped.getRecoveryMaxBackoff()).isEqualTo(Duration.ofSeconds(20));
        assertThat(mapped.getRecoveryMaxAttempts()).isEqualTo(6);
        assertThat(mapped.getPublishProgressTimeout()).isEqualTo(Duration.ofSeconds(90));
        assertThat(mapped.getShutdownTimeout()).isEqualTo(Duration.ofSeconds(45));
        assertThat(mapped.getMaxActivePublishers()).isEqualTo(31);
        assertThat(mapped.getDestinationIdleTimeout()).isEqualTo(Duration.ofMinutes(15));
        assertThat(mapped.isPerDestinationMetrics()).isTrue();
    }

    /** The other two keys, without the ordering flag that rejects them. */
    @Test
    void mapsTheTwoRetryKeysMessageOrderingWouldReject() {
        Map<String, String> options = new HashMap<>();
        options.put("sink.retry.total-timeout", "5 min");
        options.put("sink.retry.max-attempts", "4");

        PubSubPublisherOptions mapped = PublisherOptionsMapper.map(Configuration.fromMap(options));

        assertThat(mapped.getRetryTotalTimeout()).isEqualTo(Duration.ofMinutes(5));
        assertThat(mapped.getRetryMaxAttempts()).isEqualTo(4);
        assertThat(mapped.isEnableMessageOrdering()).isFalse();
    }

    /**
     * The mapper restates the builder's check in the keys a {@code WITH} clause spells, so the
     * message names {@code sink.retry.*} and not {@code retryTotalTimeout(...)} — see the class
     * javadoc for why the builder's own message cannot serve a SQL user. The wrapping a user
     * actually sees is asserted at the factory level, in {@code PubSubDynamicTableFactoryTest}.
     */
    @Test
    void combiningThemWithMessageOrderingIsRejectedInDdlVocabulary() {
        Map<String, String> options = new HashMap<>();
        options.put("sink.retry.total-timeout", "5 min");
        options.put("sink.message-ordering.enabled", "true");
        Configuration config = Configuration.fromMap(options);

        assertThatThrownBy(() -> PublisherOptionsMapper.map(config))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("'sink.retry.total-timeout'")
                .hasMessageContaining("'sink.message-ordering.enabled'")
                // Only the key that was set: being told to remove one you never configured is how
                // a correct message still costs a reader time.
                .hasMessageNotContaining("sink.retry.max-attempts");
    }

    @Test
    void theRejectionNamesBothKeysWhenBothAreSet() {
        Map<String, String> options = new HashMap<>();
        options.put("sink.retry.total-timeout", "5 min");
        options.put("sink.retry.max-attempts", "4");
        options.put("sink.message-ordering.enabled", "true");
        Configuration config = Configuration.fromMap(options);

        assertThatThrownBy(() -> PublisherOptionsMapper.map(config))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("'sink.retry.total-timeout' and 'sink.retry.max-attempts'");
    }

    /**
     * The retry pair check in the keys a {@code WITH} clause spells (#1570): a zero cap alone meets
     * the SDK's initial value, which the message marks as the default it collided with.
     */
    @Test
    void aZeroMaxDelayAloneIsRejectedInDdlVocabulary() {
        Configuration config =
                Configuration.fromMap(
                        java.util.Collections.singletonMap("sink.retry.max-delay", "0 s"));

        assertThatThrownBy(() -> PublisherOptionsMapper.map(config))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "'sink.retry.max-delay' (PT0S) must not be shorter than"
                                + " 'sink.retry.initial-delay' (PT0.1S, the SDK default because it"
                                + " is unset). Raise the first or lower the second.")
                .hasCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void anInitialRpcTimeoutAboveTheSdkMaximumIsRejectedInDdlVocabulary() {
        Configuration config =
                Configuration.fromMap(
                        java.util.Collections.singletonMap(
                                "sink.retry.initial-rpc-timeout", "90 s"));

        assertThatThrownBy(() -> PublisherOptionsMapper.map(config))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "'sink.retry.max-rpc-timeout' (PT1M, the SDK default because it is unset)"
                                + " must not be shorter than 'sink.retry.initial-rpc-timeout'"
                                + " (PT1M30S). Raise the first or lower the second.");
    }

    /**
     * The SDK publisher's own minimum reaches a SQL user under the key they wrote: the setter
     * refuses it, and {@code OptionSetters} renames the refusal (#1570, ADR-0133).
     */
    @Test
    void aTotalTimeoutBelowThePublishersMinimumNamesItsKey() {
        Configuration config =
                Configuration.fromMap(
                        java.util.Collections.singletonMap("sink.retry.total-timeout", "0 s"));

        assertThatThrownBy(() -> PublisherOptionsMapper.map(config))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'sink.retry.total-timeout' is invalid")
                .hasMessageContaining(
                        "retryTotalTimeout must be at least PT10S, the Pub/Sub publisher's"
                                + " minimum");
    }

    /**
     * The builder's threshold-without-compression check in the keys a {@code WITH} clause spells:
     * the builder's own sentence would name {@code compressionBytesThreshold(...)}.
     */
    @Test
    void aCompressionThresholdWithoutCompressionIsRejectedInDdlVocabulary() {
        Configuration config =
                Configuration.fromMap(
                        java.util.Collections.singletonMap(
                                "sink.compression.bytes-threshold", "1 kb"));

        assertThatThrownBy(() -> PublisherOptionsMapper.map(config))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "'sink.compression.bytes-threshold' has no effect without"
                                + " 'sink.compression.enabled' = 'true'. Enable compression, or"
                                + " remove 'sink.compression.bytes-threshold'.");
    }

    @Test
    void aCompressionThresholdBesideCompressionDisabledExplicitlyIsRejected() {
        Map<String, String> options = new HashMap<>();
        options.put("sink.compression.bytes-threshold", "1 kb");
        options.put("sink.compression.enabled", "false");

        assertThatThrownBy(() -> PublisherOptionsMapper.map(Configuration.fromMap(options)))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "'sink.compression.bytes-threshold' has no effect without"
                                + " 'sink.compression.enabled' = 'true'.");
    }

    @Test
    void aZeroCompressionThresholdIsAccepted() {
        Map<String, String> options = new HashMap<>();
        options.put("sink.compression.enabled", "true");
        options.put("sink.compression.bytes-threshold", "0 b");

        PubSubPublisherOptions mapped = PublisherOptionsMapper.map(Configuration.fromMap(options));

        assertThat(mapped.isEnableCompression()).isTrue();
        assertThat(mapped.getCompressionBytesThreshold()).isZero();
    }

    @Test
    void messageOrderingDisabledExplicitlyIsNotAConflict() {
        // `false` is present-but-not-ordering: the guard reads the value, not the key's presence.
        Map<String, String> options = new HashMap<>();
        options.put("sink.retry.total-timeout", "5 min");
        options.put("sink.message-ordering.enabled", "false");

        PubSubPublisherOptions mapped = PublisherOptionsMapper.map(Configuration.fromMap(options));

        assertThat(mapped.getRetryTotalTimeout()).isEqualTo(Duration.ofMinutes(5));
        assertThat(mapped.isEnableMessageOrdering()).isFalse();
    }

    @Test
    void anOptionLeftOutStaysUnsetRatherThanTakingAValue() {
        PubSubPublisherOptions mapped =
                PublisherOptionsMapper.map(
                        Configuration.fromMap(
                                java.util.Collections.singletonMap(
                                        "sink.retry.max-attempts", "3")));

        assertThat(mapped.getRetryMaxAttempts()).isEqualTo(3);
        assertThat(mapped.hasRetryOverrides()).isTrue();
        assertThat(mapped.hasBatchingOverrides()).isFalse();
        assertThat(mapped.getRetryTotalTimeout()).isNull();
    }

    @Test
    void namesTheOptionKeyWhenAValueIsRejected() {
        Map<String, String> options = new HashMap<>();
        options.put("sink.in-flight.max-messages", "0");

        assertThatThrownBy(() -> PublisherOptionsMapper.map(Configuration.fromMap(options)))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'sink.in-flight.max-messages' is invalid")
                .hasMessageContaining("maxInFlightMessages must be positive");
    }
}
