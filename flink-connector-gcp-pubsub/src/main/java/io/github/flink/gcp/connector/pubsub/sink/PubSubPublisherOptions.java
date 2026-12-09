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

package io.github.flink.gcp.connector.pubsub.sink;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.Public;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.options.OptionChecks;
import io.github.flink.gcp.connector.base.retry.RetrySchedule;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Tuning options for the sink's Pub/Sub publishers and its writer: SDK batching, request
 * compression and publish-retry settings, message ordering, the writer's in-flight caps, the
 * backoff budget of the topic auto-creation recovery, and the writer's shutdown budget.
 *
 * <p>Set via {@link PubSubSinkBuilder#publisherOptions(PubSubPublisherOptions)}; optional — every
 * knob left unset keeps the SDK's (or the sink's) default behavior, so {@link #defaults()} is
 * equivalent to not setting options at all.
 *
 * <p>In-flight publishes are bounded by the writer itself, along both dimensions that matter:
 * {@link Builder#maxInFlightMessages(int)} and {@link Builder#maxInFlightBytes(long)}. Both yield
 * to the task mailbox rather than blocking the task thread, and both apply with message ordering
 * enabled. The SDK publisher's own flow controller is deliberately <b>not</b> exposed; the
 * connector documentation records why.
 *
 * <p>Instances are immutable and serializable.
 */
@Public
public final class PubSubPublisherOptions implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * The default {@link Builder#maxConsecutiveRejections(int)}: enough confirmed rejections in a
     * row to say the stream's data is broken rather than anomalous, at an isolation cost of about a
     * hundred solo publishes — one {@code Publish} round trip each — before the job fails.
     */
    public static final int DEFAULT_MAX_CONSECUTIVE_REJECTIONS = 100;

    /** The default maximum number of publishers retained by one sink writer subtask. */
    public static final int DEFAULT_MAX_ACTIVE_PUBLISHERS = 100;

    /** The default time an unused publisher remains active before a checkpoint releases it. */
    public static final Duration DEFAULT_DESTINATION_IDLE_TIMEOUT = Duration.ofHours(1);

    /** {@link Builder#maxConsecutiveRejections(int)} value under which the bound never fires. */
    public static final int UNBOUNDED = -1;

    /**
     * Mirror of {@code Publisher.Builder.MIN_TOTAL_TIMEOUT} (package-private in the SDK), which
     * {@code Publisher.Builder.setRetrySettings} enforces with a message naming nothing. A
     * drift-guard test pins this to the SDK constant.
     */
    @VisibleForTesting static final Duration SDK_MIN_TOTAL_TIMEOUT = Duration.ofSeconds(10);

    /**
     * Mirror of {@code Publisher.Builder.MIN_RPC_TIMEOUT}, enforced on the initial RPC timeout the
     * same way; pinned by the same drift-guard test.
     */
    @VisibleForTesting static final Duration SDK_MIN_RPC_TIMEOUT = Duration.ofMillis(10);

    private static final PubSubPublisherOptions DEFAULTS = builder().build();

    @Nullable private final Long batchElementCountThreshold;
    @Nullable private final Long batchRequestByteThreshold;
    @Nullable private final Duration batchDelayThreshold;
    private final boolean enableCompression;
    @Nullable private final Long compressionBytesThreshold;
    @Nullable private final Duration retryTotalTimeout;
    @Nullable private final Duration retryInitialDelay;
    @Nullable private final Double retryDelayMultiplier;
    @Nullable private final Duration retryMaxDelay;
    @Nullable private final Duration retryInitialRpcTimeout;
    @Nullable private final Double retryRpcTimeoutMultiplier;
    @Nullable private final Duration retryMaxRpcTimeout;
    @Nullable private final Integer retryMaxAttempts;
    private final boolean enableMessageOrdering;
    private final int maxInFlightMessages;
    private final long maxInFlightBytes;
    private final Duration publishProgressTimeout;
    private final Duration recoveryInitialBackoff;
    private final Duration recoveryMaxBackoff;
    private final int recoveryMaxAttempts;
    private final Duration shutdownTimeout;
    private final int maxActivePublishers;
    private final Duration destinationIdleTimeout;
    private final boolean perDestinationMetrics;
    private final int maxConsecutiveRejections;

    private PubSubPublisherOptions(Builder builder) {
        this.batchElementCountThreshold = builder.batchElementCountThreshold;
        this.batchRequestByteThreshold = builder.batchRequestByteThreshold;
        this.batchDelayThreshold = builder.batchDelayThreshold;
        this.enableCompression = builder.enableCompression;
        this.compressionBytesThreshold = builder.compressionBytesThreshold;
        this.retryTotalTimeout = builder.retryTotalTimeout;
        this.retryInitialDelay = builder.retryInitialDelay;
        this.retryDelayMultiplier = builder.retryDelayMultiplier;
        this.retryMaxDelay = builder.retryMaxDelay;
        this.retryInitialRpcTimeout = builder.retryInitialRpcTimeout;
        this.retryRpcTimeoutMultiplier = builder.retryRpcTimeoutMultiplier;
        this.retryMaxRpcTimeout = builder.retryMaxRpcTimeout;
        this.retryMaxAttempts = builder.retryMaxAttempts;
        this.enableMessageOrdering = builder.enableMessageOrdering;
        this.maxInFlightMessages = builder.maxInFlightMessages;
        this.maxInFlightBytes = builder.maxInFlightBytes;
        this.publishProgressTimeout = builder.publishProgressTimeout;
        this.recoveryInitialBackoff = builder.recoveryInitialBackoff;
        this.recoveryMaxBackoff = builder.recoveryMaxBackoff;
        this.recoveryMaxAttempts = builder.recoveryMaxAttempts;
        this.shutdownTimeout = builder.shutdownTimeout;
        this.maxActivePublishers = builder.maxActivePublishers;
        this.destinationIdleTimeout = builder.destinationIdleTimeout;
        this.perDestinationMetrics = builder.perDestinationMetrics;
        this.maxConsecutiveRejections = builder.maxConsecutiveRejections;
    }

    /**
     * Creates a new {@link Builder}.
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Returns the default options: every knob left where {@link Builder} initialises it, which is
     * the SDK's own default wherever the sink has no reason to pick one.
     *
     * <p>The values themselves are on the {@code reference/pubsub.md} table, one row per setter,
     * rather than enumerated here.
     *
     * @return the default options
     */
    public static PubSubPublisherOptions defaults() {
        return DEFAULTS;
    }

    /** Returns the batch element-count threshold, or {@code null} for the SDK default. */
    @Nullable
    public Long getBatchElementCountThreshold() {
        return batchElementCountThreshold;
    }

    /** Returns the batch request-byte threshold, or {@code null} for the SDK default. */
    @Nullable
    public Long getBatchRequestByteThreshold() {
        return batchRequestByteThreshold;
    }

    /** Returns the batch delay threshold, or {@code null} for the SDK default. */
    @Nullable
    public Duration getBatchDelayThreshold() {
        return batchDelayThreshold;
    }

    /** Returns whether publishers gzip-compress publish requests. */
    public boolean isEnableCompression() {
        return enableCompression;
    }

    /**
     * Returns the request size from which an enabled compression applies, or {@code null} for the
     * SDK default.
     */
    @Nullable
    public Long getCompressionBytesThreshold() {
        return compressionBytesThreshold;
    }

    /** Returns the publish-retry total timeout, or {@code null} for the SDK default. */
    @Nullable
    public Duration getRetryTotalTimeout() {
        return retryTotalTimeout;
    }

    /** Returns the initial publish-retry delay, or {@code null} for the SDK default. */
    @Nullable
    public Duration getRetryInitialDelay() {
        return retryInitialDelay;
    }

    /** Returns the publish-retry delay multiplier, or {@code null} for the SDK default. */
    @Nullable
    public Double getRetryDelayMultiplier() {
        return retryDelayMultiplier;
    }

    /** Returns the maximum publish-retry delay, or {@code null} for the SDK default. */
    @Nullable
    public Duration getRetryMaxDelay() {
        return retryMaxDelay;
    }

    /** Returns the initial per-RPC timeout, or {@code null} for the SDK default. */
    @Nullable
    public Duration getRetryInitialRpcTimeout() {
        return retryInitialRpcTimeout;
    }

    /** Returns the per-RPC timeout multiplier, or {@code null} for the SDK default. */
    @Nullable
    public Double getRetryRpcTimeoutMultiplier() {
        return retryRpcTimeoutMultiplier;
    }

    /** Returns the maximum per-RPC timeout, or {@code null} for the SDK default. */
    @Nullable
    public Duration getRetryMaxRpcTimeout() {
        return retryMaxRpcTimeout;
    }

    /**
     * Returns the maximum publish attempts, or {@code null} for the SDK default (bounded only by
     * the total timeout).
     */
    @Nullable
    public Integer getRetryMaxAttempts() {
        return retryMaxAttempts;
    }

    /** Returns whether publishers honor message ordering keys. */
    public boolean isEnableMessageOrdering() {
        return enableMessageOrdering;
    }

    /** Returns the writer's cap on unacknowledged publishes. */
    public int getMaxInFlightMessages() {
        return maxInFlightMessages;
    }

    /** Returns the writer's cap on the serialized bytes of unacknowledged publishes. */
    public long getMaxInFlightBytes() {
        return maxInFlightBytes;
    }

    /** Returns the first backoff of the topic auto-creation recovery. */
    public Duration getRecoveryInitialBackoff() {
        return recoveryInitialBackoff;
    }

    /** Returns the backoff cap of the topic auto-creation recovery. */
    public Duration getRecoveryMaxBackoff() {
        return recoveryMaxBackoff;
    }

    /** Returns the maximum republish attempts of the topic auto-creation recovery. */
    public int getRecoveryMaxAttempts() {
        return recoveryMaxAttempts;
    }

    /** Returns how long the writer waits with no publish completing before it fails. */
    public Duration getPublishProgressTimeout() {
        return publishProgressTimeout;
    }

    /** Returns how long one publisher release waits for shutdown. */
    public Duration getShutdownTimeout() {
        return shutdownTimeout;
    }

    /** Returns the maximum number of publishers retained by one sink writer subtask. */
    public int getMaxActivePublishers() {
        return maxActivePublishers;
    }

    /** Returns how long an unused publisher remains active before a checkpoint releases it. */
    public Duration getDestinationIdleTimeout() {
        return destinationIdleTimeout;
    }

    /** Returns whether the writer registers per-topic send counters. */
    public boolean isPerDestinationMetrics() {
        return perDestinationMetrics;
    }

    /**
     * Returns how many consecutive confirmed rejections fail the job, or {@link #UNBOUNDED} for
     * none.
     */
    public int getMaxConsecutiveRejections() {
        return maxConsecutiveRejections;
    }

    /**
     * Returns the topic auto-creation recovery schedule the {@code recovery*} knobs describe.
     * Jittered: every subtask that parked publishes for the same missing topic resumes against the
     * same freshly created topic, so unjittered they would republish in lockstep.
     */
    @Internal
    public RetrySchedule toRecoverySchedule() {
        return new RetrySchedule(
                recoveryInitialBackoff.toMillis(),
                recoveryMaxBackoff.toMillis(),
                recoveryMaxAttempts,
                RetrySchedule.DEFAULT_JITTER_RATIO);
    }

    /** Returns whether any batching knob deviates from the SDK default. */
    public boolean hasBatchingOverrides() {
        return batchElementCountThreshold != null
                || batchRequestByteThreshold != null
                || batchDelayThreshold != null;
    }

    /** Returns whether any publish-retry knob deviates from the SDK default. */
    public boolean hasRetryOverrides() {
        return retryTotalTimeout != null
                || retryInitialDelay != null
                || retryDelayMultiplier != null
                || retryMaxDelay != null
                || retryInitialRpcTimeout != null
                || retryRpcTimeoutMultiplier != null
                || retryMaxRpcTimeout != null
                || retryMaxAttempts != null;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        PubSubPublisherOptions that = (PubSubPublisherOptions) o;
        return enableMessageOrdering == that.enableMessageOrdering
                && perDestinationMetrics == that.perDestinationMetrics
                && maxConsecutiveRejections == that.maxConsecutiveRejections
                && maxInFlightMessages == that.maxInFlightMessages
                && maxInFlightBytes == that.maxInFlightBytes
                && maxActivePublishers == that.maxActivePublishers
                && publishProgressTimeout.equals(that.publishProgressTimeout)
                && recoveryMaxAttempts == that.recoveryMaxAttempts
                && Objects.equals(batchElementCountThreshold, that.batchElementCountThreshold)
                && Objects.equals(batchRequestByteThreshold, that.batchRequestByteThreshold)
                && Objects.equals(batchDelayThreshold, that.batchDelayThreshold)
                && enableCompression == that.enableCompression
                && Objects.equals(compressionBytesThreshold, that.compressionBytesThreshold)
                && Objects.equals(retryTotalTimeout, that.retryTotalTimeout)
                && Objects.equals(retryInitialDelay, that.retryInitialDelay)
                && Objects.equals(retryDelayMultiplier, that.retryDelayMultiplier)
                && Objects.equals(retryMaxDelay, that.retryMaxDelay)
                && Objects.equals(retryInitialRpcTimeout, that.retryInitialRpcTimeout)
                && Objects.equals(retryRpcTimeoutMultiplier, that.retryRpcTimeoutMultiplier)
                && Objects.equals(retryMaxRpcTimeout, that.retryMaxRpcTimeout)
                && Objects.equals(retryMaxAttempts, that.retryMaxAttempts)
                && recoveryInitialBackoff.equals(that.recoveryInitialBackoff)
                && recoveryMaxBackoff.equals(that.recoveryMaxBackoff)
                && shutdownTimeout.equals(that.shutdownTimeout)
                && destinationIdleTimeout.equals(that.destinationIdleTimeout);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                batchElementCountThreshold,
                batchRequestByteThreshold,
                batchDelayThreshold,
                enableCompression,
                compressionBytesThreshold,
                retryTotalTimeout,
                retryInitialDelay,
                retryDelayMultiplier,
                retryMaxDelay,
                retryInitialRpcTimeout,
                retryRpcTimeoutMultiplier,
                retryMaxRpcTimeout,
                retryMaxAttempts,
                enableMessageOrdering,
                maxInFlightMessages,
                maxInFlightBytes,
                publishProgressTimeout,
                recoveryInitialBackoff,
                recoveryMaxBackoff,
                recoveryMaxAttempts,
                shutdownTimeout,
                maxActivePublishers,
                destinationIdleTimeout,
                perDestinationMetrics,
                maxConsecutiveRejections);
    }

    @Override
    public String toString() {
        return "PubSubPublisherOptions{batchElementCountThreshold="
                + batchElementCountThreshold
                + ", batchRequestByteThreshold="
                + batchRequestByteThreshold
                + ", batchDelayThreshold="
                + batchDelayThreshold
                + ", enableCompression="
                + enableCompression
                + ", compressionBytesThreshold="
                + compressionBytesThreshold
                + ", retryTotalTimeout="
                + retryTotalTimeout
                + ", retryInitialDelay="
                + retryInitialDelay
                + ", retryDelayMultiplier="
                + retryDelayMultiplier
                + ", retryMaxDelay="
                + retryMaxDelay
                + ", retryInitialRpcTimeout="
                + retryInitialRpcTimeout
                + ", retryRpcTimeoutMultiplier="
                + retryRpcTimeoutMultiplier
                + ", retryMaxRpcTimeout="
                + retryMaxRpcTimeout
                + ", retryMaxAttempts="
                + retryMaxAttempts
                + ", enableMessageOrdering="
                + enableMessageOrdering
                + ", maxInFlightMessages="
                + maxInFlightMessages
                + ", maxInFlightBytes="
                + maxInFlightBytes
                + ", publishProgressTimeout="
                + publishProgressTimeout
                + ", recoveryInitialBackoff="
                + recoveryInitialBackoff
                + ", recoveryMaxBackoff="
                + recoveryMaxBackoff
                + ", recoveryMaxAttempts="
                + recoveryMaxAttempts
                + ", shutdownTimeout="
                + shutdownTimeout
                + ", maxActivePublishers="
                + maxActivePublishers
                + ", destinationIdleTimeout="
                + destinationIdleTimeout
                + ", perDestinationMetrics="
                + perDestinationMetrics
                + ", maxConsecutiveRejections="
                + maxConsecutiveRejections
                + "}";
    }

    /** Builder for {@link PubSubPublisherOptions}. */
    @Public
    public static final class Builder {

        @Nullable private Long batchElementCountThreshold;
        @Nullable private Long batchRequestByteThreshold;
        @Nullable private Duration batchDelayThreshold;
        private boolean enableCompression;
        @Nullable private Long compressionBytesThreshold;
        @Nullable private Duration retryTotalTimeout;
        @Nullable private Duration retryInitialDelay;
        @Nullable private Double retryDelayMultiplier;
        @Nullable private Duration retryMaxDelay;
        @Nullable private Duration retryInitialRpcTimeout;
        @Nullable private Double retryRpcTimeoutMultiplier;
        @Nullable private Duration retryMaxRpcTimeout;
        @Nullable private Integer retryMaxAttempts;
        private boolean enableMessageOrdering;
        private int maxInFlightMessages = 1000;
        private long maxInFlightBytes = 64L * 1024 * 1024;

        private Duration publishProgressTimeout = Duration.ofSeconds(600);
        private Duration recoveryInitialBackoff = Duration.ofMillis(500);
        private Duration recoveryMaxBackoff = Duration.ofSeconds(10);
        private int recoveryMaxAttempts = 10;
        private Duration shutdownTimeout = Duration.ofSeconds(30);
        private int maxActivePublishers = DEFAULT_MAX_ACTIVE_PUBLISHERS;
        private Duration destinationIdleTimeout = DEFAULT_DESTINATION_IDLE_TIMEOUT;
        private boolean perDestinationMetrics;
        private int maxConsecutiveRejections = DEFAULT_MAX_CONSECUTIVE_REJECTIONS;

        private Builder() {}

        /**
         * Sets how many messages a publisher batches into one publish request. Optional; defaults
         * to the SDK's threshold.
         *
         * @param batchElementCountThreshold the element-count threshold, positive
         * @return this builder
         */
        public Builder batchElementCountThreshold(long batchElementCountThreshold) {
            Preconditions.checkArgument(
                    batchElementCountThreshold > 0, "batchElementCountThreshold must be positive");
            this.batchElementCountThreshold = batchElementCountThreshold;
            return this;
        }

        /**
         * Sets how many bytes a publisher batches into one publish request. Optional; defaults to
         * the SDK's threshold.
         *
         * @param batchRequestByteThreshold the request-byte threshold, positive
         * @return this builder
         */
        public Builder batchRequestByteThreshold(long batchRequestByteThreshold) {
            Preconditions.checkArgument(
                    batchRequestByteThreshold > 0, "batchRequestByteThreshold must be positive");
            this.batchRequestByteThreshold = batchRequestByteThreshold;
            return this;
        }

        /**
         * Sets how long a publisher waits for a batch to fill before sending it. Optional; defaults
         * to the SDK's threshold.
         *
         * @param batchDelayThreshold the delay threshold, positive
         * @return this builder
         */
        public Builder batchDelayThreshold(Duration batchDelayThreshold) {
            this.batchDelayThreshold =
                    OptionChecks.checkPositive(batchDelayThreshold, "batchDelayThreshold");
            return this;
        }

        /**
         * Sets whether publishers gzip-compress publish requests. Defaults to {@code false}.
         *
         * <p>A publisher compresses a request whose uncompressed size reaches {@link
         * #compressionBytesThreshold(long)}. The size is that of the whole request, so it is the
         * batching knobs that decide how large a request gets: compression pays off when batches
         * carry kilobytes of compressible data, such as JSON. It spends publisher CPU to send fewer
         * bytes over the network; it does not lower Pub/Sub charges.
         *
         * @param enableCompression whether to compress publish requests
         * @return this builder
         */
        public Builder enableCompression(boolean enableCompression) {
            this.enableCompression = enableCompression;
            return this;
        }

        /**
         * Sets the uncompressed size from which a publish request is compressed. Optional; defaults
         * to the SDK's threshold. {@code 0} compresses every request.
         *
         * <p><b>Requires {@link #enableCompression(boolean) enableCompression(true)}</b>, which
         * {@link #build()} checks: the SDK ignores the threshold while compression is off.
         *
         * <p>A request holds one batch, so keep the threshold below {@link
         * #batchRequestByteThreshold(long)}, set or the SDK's. A publisher sends a batch of several
         * messages before it reaches that size, so at or above it only a request that carries a
         * single message can reach the threshold.
         *
         * @param compressionBytesThreshold the threshold in bytes, non-negative
         * @return this builder
         */
        public Builder compressionBytesThreshold(long compressionBytesThreshold) {
            Preconditions.checkArgument(
                    compressionBytesThreshold >= 0,
                    "compressionBytesThreshold must not be negative");
            this.compressionBytesThreshold = compressionBytesThreshold;
            return this;
        }

        /**
         * Sets the total time budget of a publish including its retries. Optional; defaults to the
         * SDK's timeout.
         *
         * <p><b>Cannot be combined with {@link #enableMessageOrdering(boolean)
         * enableMessageOrdering(true)}</b>, which {@link #build()} rejects: an ordering-enabled SDK
         * publisher replaces this and {@link #retryMaxAttempts(int)} with an effectively infinite
         * budget, so setting either would promise a bound the publisher does not have.
         *
         * <p><b>At least 10 seconds</b>, the SDK publisher's own minimum. gax reads a zero total
         * timeout as "bound retries by the attempt count instead", but the publisher refuses zero
         * and anything under 10 seconds when the writer opens it, with a message naming no option,
         * so this setter refuses them instead (#1570).
         *
         * @param retryTotalTimeout the total timeout, at least 10 s
         * @return this builder
         */
        public Builder retryTotalTimeout(Duration retryTotalTimeout) {
            this.retryTotalTimeout =
                    checkAtLeastSdkMinimum(
                            retryTotalTimeout, SDK_MIN_TOTAL_TIMEOUT, "retryTotalTimeout");
            return this;
        }

        /**
         * Sets the delay before the first publish retry. Optional; defaults to the SDK's delay.
         *
         * <p>At most {@link #retryMaxDelay(Duration)}, counting an unset maximum as the SDK's: the
         * sink's builder refuses a longer initial delay, which gax would otherwise refuse on the
         * TaskManager with a message naming no option.
         *
         * <p><b>{@code Duration.ZERO} is settable</b> and means what gax means by it: no delay
         * before the first retry, which is gax's own default. A setting this connector forwards to
         * the SDK stays settable as the SDK defines it; a positive sub-millisecond value is refused
         * instead, because gax reads this with {@code toMillis()} and it would silently become that
         * zero (ADR-0068).
         *
         * @param retryInitialDelay the initial retry delay, at least 1 ms or {@code Duration.ZERO}
         * @return this builder
         */
        public Builder retryInitialDelay(Duration retryInitialDelay) {
            this.retryInitialDelay =
                    OptionChecks.checkAtLeastOneMilliOrZero(retryInitialDelay, "retryInitialDelay");
            return this;
        }

        /**
         * Sets the factor the retry delay grows by per attempt. Optional; defaults to the SDK's
         * multiplier.
         *
         * @param retryDelayMultiplier the delay multiplier, at least 1.0
         * @return this builder
         */
        public Builder retryDelayMultiplier(double retryDelayMultiplier) {
            Preconditions.checkArgument(
                    retryDelayMultiplier >= 1.0, "retryDelayMultiplier must be at least 1.0");
            this.retryDelayMultiplier = retryDelayMultiplier;
            return this;
        }

        /**
         * Caps the delay between publish retries. Optional; defaults to the SDK's cap.
         *
         * <p>At least {@link #retryInitialDelay(Duration)}, counting an unset initial delay as the
         * SDK's: the sink's builder refuses a shorter cap, which gax would otherwise refuse on the
         * TaskManager with a message naming no option.
         *
         * <p><b>{@code Duration.ZERO} is settable</b> and means what gax means by it: a cap of
         * zero, which clamps every retry delay to none. It therefore needs a zero {@code
         * retryInitialDelay} beside it. A setting this connector forwards to the SDK stays settable
         * as the SDK defines it; a positive sub-millisecond value is refused instead, because gax
         * reads this with {@code toMillis()} and it would silently become that zero (ADR-0068).
         *
         * @param retryMaxDelay the maximum retry delay, at least 1 ms or {@code Duration.ZERO}
         * @return this builder
         */
        public Builder retryMaxDelay(Duration retryMaxDelay) {
            this.retryMaxDelay =
                    OptionChecks.checkAtLeastOneMilliOrZero(retryMaxDelay, "retryMaxDelay");
            return this;
        }

        /**
         * Sets the timeout of the first publish RPC attempt. Optional; defaults to the SDK's
         * timeout.
         *
         * <p>At most {@link #retryMaxRpcTimeout(Duration)}, counting an unset maximum as the SDK's:
         * the sink's builder refuses a longer initial timeout, which gax would otherwise refuse on
         * the TaskManager with a message naming no option.
         *
         * <p><b>At least 10 milliseconds</b>, the SDK publisher's own minimum. gax reads a zero RPC
         * timeout as "let the call run indefinitely", but the publisher refuses zero and anything
         * under 10 milliseconds when the writer opens it, with a message naming no option, so this
         * setter refuses them instead (#1570).
         *
         * @param retryInitialRpcTimeout the initial per-RPC timeout, at least 10 ms
         * @return this builder
         */
        public Builder retryInitialRpcTimeout(Duration retryInitialRpcTimeout) {
            this.retryInitialRpcTimeout =
                    checkAtLeastSdkMinimum(
                            retryInitialRpcTimeout, SDK_MIN_RPC_TIMEOUT, "retryInitialRpcTimeout");
            return this;
        }

        /**
         * Sets the factor the per-RPC timeout grows by per attempt. Optional; defaults to the SDK's
         * multiplier.
         *
         * @param retryRpcTimeoutMultiplier the timeout multiplier, at least 1.0
         * @return this builder
         */
        public Builder retryRpcTimeoutMultiplier(double retryRpcTimeoutMultiplier) {
            Preconditions.checkArgument(
                    retryRpcTimeoutMultiplier >= 1.0,
                    "retryRpcTimeoutMultiplier must be at least 1.0");
            this.retryRpcTimeoutMultiplier = retryRpcTimeoutMultiplier;
            return this;
        }

        /**
         * Caps the timeout of a publish RPC attempt. Optional; defaults to the SDK's cap.
         *
         * <p>At least {@link #retryInitialRpcTimeout(Duration)}, counting an unset initial timeout
         * as the SDK's: the sink's builder refuses a shorter cap, which gax would otherwise refuse
         * on the TaskManager with a message naming no option.
         *
         * <p><b>At least 10 milliseconds</b>, because the initial timeout it may not be shorter
         * than is. gax reads a zero cap as "let every call run indefinitely", but no zero cap can
         * sit beside an initial timeout the SDK publisher accepts, so this setter refuses it rather
         * than leaving the refusal to the pair check (#1570).
         *
         * @param retryMaxRpcTimeout the maximum per-RPC timeout, at least 10 ms
         * @return this builder
         */
        public Builder retryMaxRpcTimeout(Duration retryMaxRpcTimeout) {
            this.retryMaxRpcTimeout =
                    checkAtLeastSdkMinimum(
                            retryMaxRpcTimeout, SDK_MIN_RPC_TIMEOUT, "retryMaxRpcTimeout");
            return this;
        }

        /**
         * Caps the publish attempts. Optional; defaults to the SDK's behavior of bounding retries
         * only by the total timeout ({@code 0} means the same).
         *
         * <p><b>Cannot be combined with {@link #enableMessageOrdering(boolean)
         * enableMessageOrdering(true)}</b>; see {@link #retryTotalTimeout(Duration)}.
         *
         * @param retryMaxAttempts the maximum attempts, non-negative
         * @return this builder
         */
        public Builder retryMaxAttempts(int retryMaxAttempts) {
            Preconditions.checkArgument(
                    retryMaxAttempts >= 0, "retryMaxAttempts must not be negative");
            this.retryMaxAttempts = retryMaxAttempts;
            return this;
        }

        /**
         * Sets whether publishers honor message ordering keys. Defaults to {@code false}; the
         * writer rejects messages carrying an ordering key while this is disabled.
         *
         * <p>Enabling it costs the publish retry budget: {@link #build()} rejects an explicit
         * {@link #retryTotalTimeout(Duration)} or {@link #retryMaxAttempts(int)} beside it, because
         * the SDK publisher would replace both.
         *
         * @param enableMessageOrdering whether to enable message ordering
         * @return this builder
         */
        public Builder enableMessageOrdering(boolean enableMessageOrdering) {
            this.enableMessageOrdering = enableMessageOrdering;
            return this;
        }

        /**
         * Caps the writer's unacknowledged publishes; a write at the cap yields to the task mailbox
         * until completions bring the count back down. Defaults to 1000.
         *
         * @param maxInFlightMessages the in-flight cap, positive
         * @return this builder
         */
        public Builder maxInFlightMessages(int maxInFlightMessages) {
            Preconditions.checkArgument(
                    maxInFlightMessages > 0, "maxInFlightMessages must be positive");
            this.maxInFlightMessages = maxInFlightMessages;
            return this;
        }

        /**
         * Caps the total {@code PubsubMessage.getSerializedSize()} of the writer's unacknowledged
         * publishes, bounding sink memory where the message count cannot: Pub/Sub allows 10 MiB per
         * message, so {@link #maxInFlightMessages(int)} alone leaves the retained payload
         * unbounded. Defaults to 64 MiB per writer subtask — with the default message cap of 1000
         * that binds only above ~64 KiB per message, so small-message pipelines keep today's
         * behavior.
         *
         * <p><b>Sizing:</b> this value, times the sink subtasks sharing a TaskManager, must fit
         * that TaskManager's heap budget. The counter measures serialized protobuf size, which
         * under-counts actual JVM retention — leave headroom.
         *
         * <p>Like the message cap, a write at the cap yields to the task mailbox rather than
         * blocking the task thread, and it applies with {@link #enableMessageOrdering(boolean)}
         * enabled. A message larger than the cap is still published rather than rejected, exceeding
         * the cap until it completes. Pass {@link Long#MAX_VALUE} to bound by message count only.
         *
         * @param maxInFlightBytes the in-flight byte cap, positive
         * @return this builder
         */
        public Builder maxInFlightBytes(long maxInFlightBytes) {
            Preconditions.checkArgument(maxInFlightBytes > 0, "maxInFlightBytes must be positive");
            this.maxInFlightBytes = maxInFlightBytes;
            return this;
        }

        /**
         * Sets the first backoff of the topic auto-creation recovery (republishing after creating a
         * missing topic). Defaults to 500 ms.
         *
         * @param recoveryInitialBackoff the first backoff, at least 1 ms
         * @return this builder
         */
        public Builder recoveryInitialBackoff(Duration recoveryInitialBackoff) {
            this.recoveryInitialBackoff =
                    OptionChecks.checkAtLeastOneMilli(
                            recoveryInitialBackoff, "recoveryInitialBackoff");
            return this;
        }

        /**
         * Caps the backoff of the topic auto-creation recovery. Defaults to 10 s.
         *
         * @param recoveryMaxBackoff the backoff cap, at least 1 ms and at least the initial backoff
         * @return this builder
         */
        public Builder recoveryMaxBackoff(Duration recoveryMaxBackoff) {
            this.recoveryMaxBackoff =
                    OptionChecks.checkAtLeastOneMilli(recoveryMaxBackoff, "recoveryMaxBackoff");
            return this;
        }

        /**
         * Caps the republish attempts of the topic auto-creation recovery. Defaults to 10.
         *
         * @param recoveryMaxAttempts the maximum attempts, positive
         * @return this builder
         */
        public Builder recoveryMaxAttempts(int recoveryMaxAttempts) {
            Preconditions.checkArgument(
                    recoveryMaxAttempts > 0, "recoveryMaxAttempts must be positive");
            this.recoveryMaxAttempts = recoveryMaxAttempts;
            return this;
        }

        /**
         * Sets how long the writer may wait with <em>no</em> publish completing before it fails.
         * Defaults to 600 seconds.
         *
         * <p>This bounds a stall, not a slow topic: the budget restarts at every completion, so a
         * topic that keeps answering — however slowly, and however long the wait in total — never
         * spends it, while a publisher that has stopped resolving anything at all fails the job
         * once. It covers every publish-completion wait the writer makes on the task thread: the
         * in-flight admission gate in {@code write}, and drains at a checkpoint, before a capacity
         * eviction, during failure repair, or during per-message isolation. Which path a stalled
         * sink is parked in depends on the work that first needs a completion.
         *
         * <p>Without {@code enableMessageOrdering} this rarely fires: a publish gives up at {@code
         * retryTotalTimeout} (600 s by default), which fails the job by itself. With ordering the
         * SDK retries a publish without limit, so nothing <em>inside the sink</em> ends an outage
         * but this. Outside it, Flink's own {@code execution.checkpointing.timeout} still fails the
         * job — later, and naming nothing about Pub/Sub — after one timeout at the default {@code
         * execution.checkpointing.tolerable-failed-checkpoints} of 0, and after about N + 1
         * timeouts when that is raised to N. At its unlimited value, {@code 2147483647}, this
         * budget is the only thing left (issues #333 and #1963).
         *
         * <p>Expiry fails the job and drops nothing: the sink is at-least-once and stores nothing
         * in Flink state, so the records behind the unresolved publishes are replayed from the last
         * completed checkpoint. The cost of that is real and is the reason this is a knob: a
         * disturbance that outlasts the budget now restarts the job where the SDK's retries used to
         * absorb it, and a persistent one becomes a restart loop.
         *
         * @param publishProgressTimeout the no-progress budget, positive and at most {@code
         *     Duration.ofNanos(Long.MAX_VALUE)}
         * @return this builder
         */
        public Builder publishProgressTimeout(Duration publishProgressTimeout) {
            OptionChecks.checkPositive(publishProgressTimeout, "publishProgressTimeout");
            // Expressible in nanoseconds, because that is the arithmetic the writer's wait does:
            // a Duration past that throws from toNanos() on a TaskManager rather than here, at the
            // first wait the writer makes. The rule every such budget follows is ADR-0068.
            this.publishProgressTimeout =
                    OptionChecks.checkExpressibleInNanos(
                            publishProgressTimeout, "publishProgressTimeout");
            return this;
        }

        /**
         * Sets how long one publisher release waits for shutdown. Defaults to 30 seconds. A
         * capacity eviction can spend this budget in {@code write}, an idle eviction in a
         * successful non-terminal {@code flush}, and final teardown in {@code close}.
         *
         * <p>The budget is measured from the moment the writer asks the publisher to shut down, and
         * every publisher selected by one release is asked before any is waited on, so that release
         * costs this once however many publishers it covers. Keep it under Flink's {@code
         * task.cancellation.timeout} (180 s by default) for final close; for running eviction it
         * bounds the shutdown part of the task-thread stall one release causes. After it, each
         * released publisher lets go of the connector's gRPC event-loop group one after another:
         * against an emulator each waits up to 10 seconds for its channel, and a release that
         * leaves the group with no client waits up to about 10 seconds more for it to stop.
         *
         * <p>If a running-task release gives up while publisher shutdown work or resources are
         * still alive, the writer fails before opening a replacement. The pinned SDK can otherwise
         * strand its shutdown waiter after an ordering-key cascade, and continuing destination
         * churn would accumulate abandoned threads and transport resources despite the
         * active-publisher cap.
         *
         * @param shutdownTimeout the shutdown budget, positive and at most {@code
         *     Duration.ofNanos(Long.MAX_VALUE)}
         * @return this builder
         */
        public Builder shutdownTimeout(Duration shutdownTimeout) {
            OptionChecks.checkPositive(shutdownTimeout, "shutdownTimeout");
            // Expressible in nanoseconds, for the reason publishProgressTimeout is: this budget
            // reaches BoundedShutdown, which converts it with toNanos() when any publisher release
            // starts — so a longer one throws ArithmeticException on a TaskManager rather than at
            // the user's setter (#334; ADR-0068). BoundedShutdown checks it too, for a caller that
            // reaches no setter.
            this.shutdownTimeout =
                    OptionChecks.checkExpressibleInNanos(shutdownTimeout, "shutdownTimeout");
            return this;
        }

        /**
         * Caps the publishers retained by one writer subtask. Defaults to {@value
         * #DEFAULT_MAX_ACTIVE_PUBLISHERS}. When a new destination reaches the cap, the writer
         * releases the least-recently-used clean publisher; if every publisher still has work, it
         * drains them first so no message or ordering repair is discarded. The replacement is not
         * opened until the released publisher finishes its bounded shutdown; if shutdown overruns,
         * the write fails rather than accumulating abandoned publisher resources.
         *
         * @param maxActivePublishers the active publisher cap, positive
         * @return this builder
         */
        public Builder maxActivePublishers(int maxActivePublishers) {
            Preconditions.checkArgument(
                    maxActivePublishers > 0, "maxActivePublishers must be positive");
            this.maxActivePublishers = maxActivePublishers;
            return this;
        }

        /**
         * Sets how long a destination may go unused before a successful non-terminal flush releases
         * its publisher. Defaults to {@link #DEFAULT_DESTINATION_IDLE_TIMEOUT}. A later record
         * recreates the publisher transparently.
         *
         * @param destinationIdleTimeout the idle timeout, positive and at most {@code
         *     Duration.ofNanos(Long.MAX_VALUE)}
         * @return this builder
         */
        public Builder destinationIdleTimeout(Duration destinationIdleTimeout) {
            OptionChecks.checkPositive(destinationIdleTimeout, "destinationIdleTimeout");
            this.destinationIdleTimeout =
                    OptionChecks.checkExpressibleInNanos(
                            destinationIdleTimeout, "destinationIdleTimeout");
            return this;
        }

        /**
         * Registers per-topic {@code recordsSend} and {@code sendErrors} counters beside the
         * writer's totals. Defaults to {@code false}.
         *
         * <p>Off by default because Flink cannot unregister a metric: with per-record destinations
         * the topic set is unbounded, so every topic the job ever writes to keeps a row in the
         * metric registry for the lifetime of the task. Switch it on for a sink whose destinations
         * are few and known.
         *
         * @param perDestinationMetrics whether to register per-topic counters
         * @return this builder
         */
        public Builder perDestinationMetrics(boolean perDestinationMetrics) {
            this.perDestinationMetrics = perDestinationMetrics;
            return this;
        }

        /**
         * Sets how many <em>consecutive</em> confirmed rejections fail the job. Defaults to {@value
         * #DEFAULT_MAX_CONSECUTIVE_REJECTIONS}; {@link #UNBOUNDED} (-1) never fails it.
         *
         * <p>This bound only matters beside a dropping {@code failedMessageHandler} — under the
         * default {@code failJob()} the first confirmed rejection fails the job anyway. A dropping
         * policy is a decision to keep running through <em>anomalous</em> records, and the repair's
         * isolation pass pays one solo publish per rejection to isolate each from the good messages
         * batched with it. When every message is being refused, that is no longer a stream with
         * anomalies but a broken pipeline degraded to unbatched publishes under a green job — so
         * once this many confirmed rejections arrive in a row, with not one successfully published
         * message between them, the job fails with a message naming this option. Any successful
         * publish resets the count: an occasional bad record can never accumulate into a failure,
         * however long the job runs.
         *
         * <p>Only rejections the isolation pass has <em>confirmed</em> solo count; records the
         * serializer rejects do not, since they say nothing about the service's view of the stream.
         * The count is per writer subtask, across its destinations — a success on any topic resets
         * it.
         *
         * @param maxConsecutiveRejections the bound, positive or {@link #UNBOUNDED}
         * @return this builder
         */
        public Builder maxConsecutiveRejections(int maxConsecutiveRejections) {
            Preconditions.checkArgument(
                    maxConsecutiveRejections > 0 || maxConsecutiveRejections == UNBOUNDED,
                    "maxConsecutiveRejections must be positive or -1 (unbounded)");
            this.maxConsecutiveRejections = maxConsecutiveRejections;
            return this;
        }

        /**
         * Builds the options.
         *
         * @return the options
         */
        public PubSubPublisherOptions build() {
            Preconditions.checkState(
                    recoveryMaxBackoff.compareTo(recoveryInitialBackoff) >= 0,
                    "recoveryMaxBackoff must be at least recoveryInitialBackoff.");
            // Rejected rather than ignored: the SDK reads the threshold only when compression is
            // on, so a threshold set alone would promise a compression nothing performs.
            Preconditions.checkState(
                    compressionBytesThreshold == null || enableCompression,
                    "compressionBytesThreshold(...) has no effect without enableCompression(true)."
                            + " Enable compression, or remove compressionBytesThreshold(...).");
            // Rejected rather than ignored: the SDK publisher's constructor replaces both of these
            // with "retry forever" whenever ordering is on, so a budget set here would silently
            // not be one. Only an explicitly set knob is a conflict — the SDK's own defaults are
            // what an ordering-enabled publisher is expected to override.
            if (enableMessageOrdering) {
                List<String> bounded = new ArrayList<>(2);
                if (retryTotalTimeout != null) {
                    bounded.add("retryTotalTimeout(...)");
                }
                if (retryMaxAttempts != null) {
                    bounded.add("retryMaxAttempts(...)");
                }
                // Names the knob that was actually set rather than both, as PubSubSourceBuilder's
                // cross-checks do: being told to remove something you never configured is the way
                // a correct message still costs a reader time.
                String names = String.join(" and ", bounded);
                Preconditions.checkState(
                        bounded.isEmpty(),
                        "%s cannot be combined with enableMessageOrdering(true): an ordering-enabled"
                                + " SDK publisher retries without limit, so neither an attempt cap"
                                + " nor a total timeout can bound a publish there — for messages"
                                + " without an ordering key too. Remove %s, or disable message"
                                + " ordering. The other six retry knobs are unaffected.",
                        names,
                        names);
            }
            return new PubSubPublisherOptions(this);
        }
    }

    /**
     * Checks a retry duration against a minimum the SDK publisher enforces itself. The minimums are
     * whole milliseconds, so this also refuses the positive sub-millisecond values gax would
     * truncate to zero (ADR-0068). The comparison is in milliseconds on purpose: gax converts these
     * with {@code toMillis()}, so a duration too long for that throws {@code ArithmeticException}
     * here, on the client, rather than on a TaskManager.
     */
    private static Duration checkAtLeastSdkMinimum(Duration value, Duration minimum, String name) {
        Preconditions.checkNotNull(value, "%s must not be null", name);
        Preconditions.checkArgument(
                value.toMillis() >= minimum.toMillis(),
                "%s must be at least %s, the Pub/Sub publisher's minimum: %s",
                name,
                minimum,
                value);
        return value;
    }
}
