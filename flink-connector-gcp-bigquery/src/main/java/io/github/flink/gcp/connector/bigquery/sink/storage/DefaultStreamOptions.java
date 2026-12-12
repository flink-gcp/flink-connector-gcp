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

package io.github.flink.gcp.connector.bigquery.sink.storage;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.Public;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.options.OptionChecks;
import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySinkBuilder;
import io.github.flink.gcp.connector.bigquery.sink.MissingValueInterpretation;
import io.github.flink.gcp.connector.bigquery.sink.OrderingMode;
import io.github.flink.gcp.connector.bigquery.sink.WriteMethod;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;

/**
 * Options specific to {@link WriteMethod#STORAGE_API_AT_LEAST_ONCE}: how large append requests may
 * grow, how the connector-driven re-append budget backs off, how the SDK retries retriable append
 * failures in-stream, how the SDK's connection pool (multiplexing) is sized, the writer's
 * housekeeping ({@code destinationIdleTimeout}, {@code flushInterval}), the order a table's rows
 * commit in ({@code orderingMode}), and what BigQuery writes for a field without a value ({@code
 * missingValueInterpretation*}).
 *
 * <p>Set via {@link BigQuerySinkBuilder#defaultStreamOptions(DefaultStreamOptions)}; optional for a
 * {@code STORAGE_API_AT_LEAST_ONCE} sink (all knobs are defaulted, and an unconfigured sink uses
 * the defaults) and rejected for every other write method.
 *
 * <p>Three groups of knobs configure three distinct layers:
 *
 * <ul>
 *   <li><b>{@code recovery*} and {@code maxAppendRequestBytes}</b> — the connector's own bounded
 *       recovery budget: re-appends on a rebuilt stream writer after a failure surfaced past the
 *       SDK's retries (same vocabulary as {@link BufferedStreamOptions}). The schedule pacing
 *       schema-update propagation waits is deliberately not exposed: it tracks a BigQuery service
 *       property, not a workload property.
 *   <li><b>{@code retry*} and {@code maxRetryDuration}</b> — the SDK's in-stream retry of retriable
 *       append failures on default streams, handed to the stream writer as {@code RetrySettings} /
 *       {@code setMaxRetryDuration}, spelled the SDK's way.
 *   <li><b>{@code maxInflight*} and {@code *ConnectionsPerRegion}</b> — the SDK's connection pool.
 * </ul>
 *
 * <p><b>The SDK connection pool is JVM-static per (location, credentials, endpoint).</b> The first
 * stream writer built for a pool key bakes its in-flight limits, SDK retry settings and {@code
 * maxRetryDuration} into that pool permanently; later writers' values are silently dropped by the
 * SDK. All writers of one sink carry the same options, so within a job the pool is consistent — but
 * on a session cluster, or with another BigQuery Storage Write API client in the same JVM,
 * whichever builds first wins. The {@code *ConnectionsPerRegion} knobs are likewise JVM-global
 * ({@code ConnectionWorkerPool.setOptions}): the connector applies them once per JVM before
 * building its first writer, the floor is latched when a pool is constructed, and a second sink
 * configuring different pool bounds in the same JVM is ignored with a warning.
 *
 * <p>Instances are immutable and serializable.
 */
@Public
public final class DefaultStreamOptions implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * Default for {@link Builder#maxAppendRequestBytes(long)}: 512 KiB of serialized rows per
     * append request, well under the 10 MB request limit while amortizing per-request overhead.
     * Smaller batches bound memory and latency instead.
     */
    public static final long DEFAULT_MAX_APPEND_REQUEST_BYTES = 512 * 1024;

    /** Default for {@link Builder#recoveryInitialBackoff(Duration)}. */
    public static final Duration DEFAULT_RECOVERY_INITIAL_BACKOFF = Duration.ofMillis(500);

    /** Default for {@link Builder#recoveryMaxBackoff(Duration)}. */
    public static final Duration DEFAULT_RECOVERY_MAX_BACKOFF = Duration.ofSeconds(10);

    /** Default for {@link Builder#recoveryMaxAttempts(int)}. */
    public static final int DEFAULT_RECOVERY_MAX_ATTEMPTS = 10;

    /** Default for {@link Builder#retryInitialDelay(Duration)}. */
    public static final Duration DEFAULT_RETRY_INITIAL_DELAY = Duration.ofMillis(500);

    /** Default for {@link Builder#retryDelayMultiplier(double)}. */
    public static final double DEFAULT_RETRY_DELAY_MULTIPLIER = 2.0;

    /** Default for {@link Builder#retryMaxDelay(Duration)}. */
    public static final Duration DEFAULT_RETRY_MAX_DELAY = Duration.ofSeconds(30);

    /** Default for {@link Builder#retryMaxAttempts(int)}. */
    public static final int DEFAULT_RETRY_MAX_ATTEMPTS = 5;

    /**
     * Default for {@link Builder#maxRetryDuration(Duration)}: the SDK's own default, read from
     * {@code StreamWriter.Builder} in google-cloud-bigquerystorage 3.30.0. Pinned here rather than
     * inherited, so a later SDK default does not silently change this path's behavior — but that
     * also means this constant no longer tracks the SDK, which is why it names the version it was
     * taken from.
     */
    public static final Duration DEFAULT_MAX_RETRY_DURATION = Duration.ofMinutes(5);

    /**
     * Default for {@link Builder#maxInflightRequests(int)}: 100, following the official
     * multiplexing guidance, and deliberately below the SDK's own default of 1000. A pooled
     * connection counts as busy above 20% of this limit, so the SDK default would let a connection
     * queue 200 requests before the pool considers scaling up; 100 makes load-based scale-up
     * actually trigger.
     */
    public static final int DEFAULT_MAX_INFLIGHT_REQUESTS = 100;

    /** Default for {@link Builder#maxInflightBytes(long)}: the SDK's own default of 100 MiB. */
    public static final long DEFAULT_MAX_INFLIGHT_BYTES = 100L * 1024 * 1024;

    /** Default for {@link Builder#minConnectionsPerRegion(int)}: the SDK's own default. */
    public static final int DEFAULT_MIN_CONNECTIONS_PER_REGION = 2;

    /** Default for {@link Builder#maxConnectionsPerRegion(int)}: the SDK's own default. */
    public static final int DEFAULT_MAX_CONNECTIONS_PER_REGION = 20;

    /**
     * Default for {@link Builder#destinationIdleTimeout(Duration)}: one hour. Coarse on purpose —
     * eviction is memory hygiene for long-lived jobs with dynamic destinations (for example
     * date-suffixed tables), and an evicted destination that receives a record again just rebuilds
     * its stream writer once.
     */
    public static final Duration DEFAULT_DESTINATION_IDLE_TIMEOUT = Duration.ofHours(1);

    private final long maxAppendRequestBytes;
    private final Duration recoveryInitialBackoff;
    private final Duration recoveryMaxBackoff;
    private final int recoveryMaxAttempts;
    private final Duration retryInitialDelay;
    private final double retryDelayMultiplier;
    private final Duration retryMaxDelay;
    private final int retryMaxAttempts;
    private final Duration maxRetryDuration;
    private final int maxInflightRequests;
    private final long maxInflightBytes;
    private final int minConnectionsPerRegion;
    private final int maxConnectionsPerRegion;
    private final Duration destinationIdleTimeout;
    @Nullable private final Duration flushInterval;
    private final boolean perDestinationMetrics;
    private final OrderingMode orderingMode;
    private final MissingValueInterpretation missingValueInterpretation;
    private final Map<String, MissingValueInterpretation> missingValueInterpretations;

    private DefaultStreamOptions(Builder builder) {
        this.maxAppendRequestBytes = builder.maxAppendRequestBytes;
        this.recoveryInitialBackoff = builder.recoveryInitialBackoff;
        this.recoveryMaxBackoff = builder.recoveryMaxBackoff;
        this.recoveryMaxAttempts = builder.recoveryMaxAttempts;
        this.retryInitialDelay = builder.retryInitialDelay;
        this.retryDelayMultiplier = builder.retryDelayMultiplier;
        this.retryMaxDelay = builder.retryMaxDelay;
        this.retryMaxAttempts = builder.retryMaxAttempts;
        this.maxRetryDuration = builder.maxRetryDuration;
        this.maxInflightRequests = builder.maxInflightRequests;
        this.maxInflightBytes = builder.maxInflightBytes;
        this.minConnectionsPerRegion = builder.minConnectionsPerRegion;
        this.maxConnectionsPerRegion = builder.maxConnectionsPerRegion;
        this.destinationIdleTimeout = builder.destinationIdleTimeout;
        this.flushInterval = builder.flushInterval;
        this.perDestinationMetrics = builder.perDestinationMetrics;
        this.orderingMode = builder.orderingMode;
        this.missingValueInterpretation = builder.missingValueInterpretation;
        this.missingValueInterpretations = builder.missingValueInterpretations;
    }

    /**
     * Creates a new {@link Builder}.
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns the largest serialized-row payload sent in one append request, in bytes. */
    public long getMaxAppendRequestBytes() {
        return maxAppendRequestBytes;
    }

    /** Returns the first backoff of the connector-driven recovery schedule. */
    public Duration getRecoveryInitialBackoff() {
        return recoveryInitialBackoff;
    }

    /** Returns the backoff cap of the connector-driven recovery schedule. */
    public Duration getRecoveryMaxBackoff() {
        return recoveryMaxBackoff;
    }

    /** Returns the maximum number of attempts of the connector-driven recovery schedule. */
    public int getRecoveryMaxAttempts() {
        return recoveryMaxAttempts;
    }

    /**
     * Returns the connector-driven recovery schedule the {@code recovery*} knobs describe.
     * Jittered: parallel subtasks recovering from the same table creation, or from the same backend
     * hiccup, would otherwise re-append in lockstep.
     */
    @Internal
    public RetrySchedule toRecoverySchedule() {
        return new RetrySchedule(
                recoveryInitialBackoff.toMillis(),
                recoveryMaxBackoff.toMillis(),
                recoveryMaxAttempts,
                RetrySchedule.DEFAULT_JITTER_RATIO);
    }

    /** Returns the first delay of the SDK's in-stream retry schedule. */
    public Duration getRetryInitialDelay() {
        return retryInitialDelay;
    }

    /** Returns the delay multiplier of the SDK's in-stream retry schedule. */
    public double getRetryDelayMultiplier() {
        return retryDelayMultiplier;
    }

    /** Returns the delay cap of the SDK's in-stream retry schedule. */
    public Duration getRetryMaxDelay() {
        return retryMaxDelay;
    }

    /** Returns the maximum number of attempts of the SDK's in-stream retry schedule. */
    public int getRetryMaxAttempts() {
        return retryMaxAttempts;
    }

    /** Returns the SDK's overall ceiling on retrying one retriable in-stream failure. */
    public Duration getMaxRetryDuration() {
        return maxRetryDuration;
    }

    /** Returns the SDK's in-flight append request cap per pooled connection. */
    public int getMaxInflightRequests() {
        return maxInflightRequests;
    }

    /** Returns the SDK's in-flight append bytes cap per pooled connection. */
    public long getMaxInflightBytes() {
        return maxInflightBytes;
    }

    /**
     * Returns the connection pool's starting connection count per (location, credentials,
     * endpoint).
     */
    public int getMinConnectionsPerRegion() {
        return minConnectionsPerRegion;
    }

    /** Returns the connection pool's connection ceiling per (location, credentials, endpoint). */
    public int getMaxConnectionsPerRegion() {
        return maxConnectionsPerRegion;
    }

    /** Returns how long a destination may go without records before its writer is evicted. */
    public Duration getDestinationIdleTimeout() {
        return destinationIdleTimeout;
    }

    /** Returns the periodic flush interval, or {@code null} when periodic flushing is disabled. */
    @Nullable
    public Duration getFlushInterval() {
        return flushInterval;
    }

    /** Returns whether per-destination send counters are registered. */
    public boolean isPerDestinationMetrics() {
        return perDestinationMetrics;
    }

    /** Returns the order a table's rows commit in. */
    public OrderingMode getOrderingMode() {
        return orderingMode;
    }

    /** Returns what BigQuery writes for a field without a value, unless a column overrides it. */
    public MissingValueInterpretation getMissingValueInterpretation() {
        return missingValueInterpretation;
    }

    /**
     * Returns the per-column overrides of {@link #getMissingValueInterpretation()}, unmodifiable.
     */
    public Map<String, MissingValueInterpretation> getMissingValueInterpretations() {
        return missingValueInterpretations;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        DefaultStreamOptions that = (DefaultStreamOptions) o;
        return maxAppendRequestBytes == that.maxAppendRequestBytes
                && recoveryMaxAttempts == that.recoveryMaxAttempts
                && Double.compare(retryDelayMultiplier, that.retryDelayMultiplier) == 0
                && retryMaxAttempts == that.retryMaxAttempts
                && maxInflightRequests == that.maxInflightRequests
                && maxInflightBytes == that.maxInflightBytes
                && minConnectionsPerRegion == that.minConnectionsPerRegion
                && maxConnectionsPerRegion == that.maxConnectionsPerRegion
                && recoveryInitialBackoff.equals(that.recoveryInitialBackoff)
                && recoveryMaxBackoff.equals(that.recoveryMaxBackoff)
                && retryInitialDelay.equals(that.retryInitialDelay)
                && retryMaxDelay.equals(that.retryMaxDelay)
                && maxRetryDuration.equals(that.maxRetryDuration)
                && destinationIdleTimeout.equals(that.destinationIdleTimeout)
                && Objects.equals(flushInterval, that.flushInterval)
                && perDestinationMetrics == that.perDestinationMetrics
                && orderingMode == that.orderingMode
                && missingValueInterpretation == that.missingValueInterpretation
                && missingValueInterpretations.equals(that.missingValueInterpretations);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                maxAppendRequestBytes,
                recoveryInitialBackoff,
                recoveryMaxBackoff,
                recoveryMaxAttempts,
                retryInitialDelay,
                retryDelayMultiplier,
                retryMaxDelay,
                retryMaxAttempts,
                maxRetryDuration,
                maxInflightRequests,
                maxInflightBytes,
                minConnectionsPerRegion,
                maxConnectionsPerRegion,
                destinationIdleTimeout,
                flushInterval,
                perDestinationMetrics,
                orderingMode,
                missingValueInterpretation,
                missingValueInterpretations);
    }

    @Override
    public String toString() {
        return "DefaultStreamOptions{maxAppendRequestBytes="
                + maxAppendRequestBytes
                + ", recoveryInitialBackoff="
                + recoveryInitialBackoff
                + ", recoveryMaxBackoff="
                + recoveryMaxBackoff
                + ", recoveryMaxAttempts="
                + recoveryMaxAttempts
                + ", retryInitialDelay="
                + retryInitialDelay
                + ", retryDelayMultiplier="
                + retryDelayMultiplier
                + ", retryMaxDelay="
                + retryMaxDelay
                + ", retryMaxAttempts="
                + retryMaxAttempts
                + ", maxRetryDuration="
                + maxRetryDuration
                + ", maxInflightRequests="
                + maxInflightRequests
                + ", maxInflightBytes="
                + maxInflightBytes
                + ", minConnectionsPerRegion="
                + minConnectionsPerRegion
                + ", maxConnectionsPerRegion="
                + maxConnectionsPerRegion
                + ", destinationIdleTimeout="
                + destinationIdleTimeout
                + ", flushInterval="
                + flushInterval
                + ", perDestinationMetrics="
                + perDestinationMetrics
                + ", orderingMode="
                + orderingMode
                + ", missingValueInterpretation="
                + missingValueInterpretation
                + ", missingValueInterpretations="
                + missingValueInterpretations
                + "}";
    }

    /** Builder for {@link DefaultStreamOptions}. */
    @Public
    public static final class Builder {

        private long maxAppendRequestBytes = DEFAULT_MAX_APPEND_REQUEST_BYTES;
        private Duration recoveryInitialBackoff = DEFAULT_RECOVERY_INITIAL_BACKOFF;
        private Duration recoveryMaxBackoff = DEFAULT_RECOVERY_MAX_BACKOFF;
        private int recoveryMaxAttempts = DEFAULT_RECOVERY_MAX_ATTEMPTS;
        private Duration retryInitialDelay = DEFAULT_RETRY_INITIAL_DELAY;
        private double retryDelayMultiplier = DEFAULT_RETRY_DELAY_MULTIPLIER;
        private Duration retryMaxDelay = DEFAULT_RETRY_MAX_DELAY;
        private int retryMaxAttempts = DEFAULT_RETRY_MAX_ATTEMPTS;
        private Duration maxRetryDuration = DEFAULT_MAX_RETRY_DURATION;
        private int maxInflightRequests = DEFAULT_MAX_INFLIGHT_REQUESTS;
        private long maxInflightBytes = DEFAULT_MAX_INFLIGHT_BYTES;
        private int minConnectionsPerRegion = DEFAULT_MIN_CONNECTIONS_PER_REGION;
        private int maxConnectionsPerRegion = DEFAULT_MAX_CONNECTIONS_PER_REGION;
        private Duration destinationIdleTimeout = DEFAULT_DESTINATION_IDLE_TIMEOUT;
        @Nullable private Duration flushInterval;
        private boolean perDestinationMetrics;
        private OrderingMode orderingMode = OrderingMode.NONE;
        private MissingValueInterpretation missingValueInterpretation =
                MissingValueInterpretation.NULL_VALUE;
        private Map<String, MissingValueInterpretation> missingValueInterpretations =
                Collections.emptyMap();

        private Builder() {}

        /**
         * Sets the largest serialized-row payload sent in one append request. Larger rows are still
         * sent (one row per request); the Storage Write API rejects requests over 10 MB. Defaults
         * to {@link #DEFAULT_MAX_APPEND_REQUEST_BYTES}.
         *
         * @param maxAppendRequestBytes the request payload cap in bytes
         * @return this builder
         */
        public Builder maxAppendRequestBytes(long maxAppendRequestBytes) {
            Preconditions.checkArgument(
                    maxAppendRequestBytes > 0,
                    "maxAppendRequestBytes must be positive: %s",
                    maxAppendRequestBytes);
            this.maxAppendRequestBytes = maxAppendRequestBytes;
            return this;
        }

        /**
         * Sets the first backoff of the connector-driven recovery schedule (re-appends after table
         * auto-creation, transient append failures past the SDK's own retries, stale-writer
         * refreshes). Defaults to {@link #DEFAULT_RECOVERY_INITIAL_BACKOFF}.
         *
         * @param recoveryInitialBackoff the first backoff, at least 1 ms
         * @return this builder
         */
        public Builder recoveryInitialBackoff(Duration recoveryInitialBackoff) {
            OptionChecks.checkAtLeastOneMilli(recoveryInitialBackoff, "recoveryInitialBackoff");
            this.recoveryInitialBackoff = recoveryInitialBackoff;
            return this;
        }

        /**
         * Sets the backoff cap of the connector-driven recovery schedule. Must be at least the
         * initial backoff. Defaults to {@link #DEFAULT_RECOVERY_MAX_BACKOFF}.
         *
         * @param recoveryMaxBackoff the backoff cap, at least 1 ms
         * @return this builder
         */
        public Builder recoveryMaxBackoff(Duration recoveryMaxBackoff) {
            OptionChecks.checkAtLeastOneMilli(recoveryMaxBackoff, "recoveryMaxBackoff");
            this.recoveryMaxBackoff = recoveryMaxBackoff;
            return this;
        }

        /**
         * Sets the maximum number of attempts of the connector-driven recovery schedule. Defaults
         * to {@link #DEFAULT_RECOVERY_MAX_ATTEMPTS}.
         *
         * @param recoveryMaxAttempts the attempt cap
         * @return this builder
         */
        public Builder recoveryMaxAttempts(int recoveryMaxAttempts) {
            Preconditions.checkArgument(
                    recoveryMaxAttempts > 0,
                    "recoveryMaxAttempts must be positive: %s",
                    recoveryMaxAttempts);
            this.recoveryMaxAttempts = recoveryMaxAttempts;
            return this;
        }

        /**
         * Sets the first delay of the SDK's in-stream retry of retriable append failures (for
         * example {@code ABORTED}, {@code UNAVAILABLE} and quota {@code RESOURCE_EXHAUSTED}).
         * Defaults to {@link #DEFAULT_RETRY_INITIAL_DELAY}.
         *
         * <p>The connection pool adopts the first writer's SDK retry settings per JVM; see the
         * class javadoc.
         *
         * <p><b>{@code Duration.ZERO} is settable</b> and means what gax means by it: no delay
         * before the first retry, which is gax's own default. A setting this connector forwards to
         * the SDK stays settable as the SDK defines it; a positive sub-millisecond value is refused
         * instead, because gax reads this with {@code toMillis()} and it would silently become that
         * zero (ADR-0068).
         *
         * @param retryInitialDelay the first retry delay, at least 1 ms or {@code Duration.ZERO}
         * @return this builder
         */
        public Builder retryInitialDelay(Duration retryInitialDelay) {
            OptionChecks.checkAtLeastOneMilliOrZero(retryInitialDelay, "retryInitialDelay");
            this.retryInitialDelay = retryInitialDelay;
            return this;
        }

        /**
         * Sets the delay multiplier of the SDK's in-stream retry schedule. Defaults to {@link
         * #DEFAULT_RETRY_DELAY_MULTIPLIER}.
         *
         * @param retryDelayMultiplier the multiplier, at least 1.0
         * @return this builder
         */
        public Builder retryDelayMultiplier(double retryDelayMultiplier) {
            Preconditions.checkArgument(
                    retryDelayMultiplier >= 1.0,
                    "retryDelayMultiplier must be at least 1.0: %s",
                    retryDelayMultiplier);
            this.retryDelayMultiplier = retryDelayMultiplier;
            return this;
        }

        /**
         * Sets the delay cap of the SDK's in-stream retry schedule. Must be at least the initial
         * delay. Defaults to {@link #DEFAULT_RETRY_MAX_DELAY}.
         *
         * <p><b>{@code Duration.ZERO} is settable</b> and means what gax means by it: a cap of
         * zero, which clamps every retry delay to none. A setting this connector forwards to the
         * SDK stays settable as the SDK defines it; a positive sub-millisecond value is refused
         * instead, because gax reads this with {@code toMillis()} and it would silently become that
         * zero (ADR-0068).
         *
         * @param retryMaxDelay the delay cap, at least 1 ms or {@code Duration.ZERO}
         * @return this builder
         */
        public Builder retryMaxDelay(Duration retryMaxDelay) {
            OptionChecks.checkAtLeastOneMilliOrZero(retryMaxDelay, "retryMaxDelay");
            this.retryMaxDelay = retryMaxDelay;
            return this;
        }

        /**
         * Sets the maximum number of attempts of the SDK's in-stream retry schedule. Defaults to
         * {@link #DEFAULT_RETRY_MAX_ATTEMPTS}.
         *
         * @param retryMaxAttempts the attempt cap
         * @return this builder
         */
        public Builder retryMaxAttempts(int retryMaxAttempts) {
            Preconditions.checkArgument(
                    retryMaxAttempts > 0,
                    "retryMaxAttempts must be positive: %s",
                    retryMaxAttempts);
            this.retryMaxAttempts = retryMaxAttempts;
            return this;
        }

        /**
         * Sets the SDK's overall ceiling on retrying one retriable in-stream failure, across all
         * attempts. Defaults to {@link #DEFAULT_MAX_RETRY_DURATION}, the SDK's own default.
         *
         * <p><b>{@code Duration.ZERO} means no time limit</b>, which is the SDK's own reading of
         * the value it is handed rather than anything this connector invents: {@code
         * StreamWriter.Builder.setMaxRetryDuration} documents it as allowing unlimited retry, and
         * {@code ConnectionWorker} implements it by skipping the elapsed-time comparison
         * altogether. An SDK setting this connector merely forwards stays settable as the SDK
         * defines it.
         *
         * @param maxRetryDuration the overall retry ceiling, at least 1 ms — or {@code
         *     Duration.ZERO} for no limit
         * @return this builder
         */
        public Builder maxRetryDuration(Duration maxRetryDuration) {
            OptionChecks.checkAtLeastOneMilliOrZero(maxRetryDuration, "maxRetryDuration");
            this.maxRetryDuration = maxRetryDuration;
            return this;
        }

        /**
         * Sets the in-flight append request cap per pooled connection. The writer blocks once a
         * connection reaches it, and the pool considers a connection busy — a scale-up candidate —
         * above 20% of it. Defaults to {@link #DEFAULT_MAX_INFLIGHT_REQUESTS}, which is 100
         * following the official multiplexing guidance rather than the SDK's 1000: with the SDK
         * default, load-based pool scale-up rarely triggers.
         *
         * @param maxInflightRequests the per-connection in-flight request cap
         * @return this builder
         */
        public Builder maxInflightRequests(int maxInflightRequests) {
            Preconditions.checkArgument(
                    maxInflightRequests > 0,
                    "maxInflightRequests must be positive: %s",
                    maxInflightRequests);
            this.maxInflightRequests = maxInflightRequests;
            return this;
        }

        /**
         * Sets the in-flight append bytes cap per pooled connection. Defaults to {@link
         * #DEFAULT_MAX_INFLIGHT_BYTES}, the SDK's own default.
         *
         * @param maxInflightBytes the per-connection in-flight bytes cap
         * @return this builder
         */
        public Builder maxInflightBytes(long maxInflightBytes) {
            Preconditions.checkArgument(
                    maxInflightBytes > 0,
                    "maxInflightBytes must be positive: %s",
                    maxInflightBytes);
            this.maxInflightBytes = maxInflightBytes;
            return this;
        }

        /**
         * Sets the connection pool's starting connection count per (location, credentials,
         * endpoint). Latched by the SDK when the pool is constructed, so it only takes effect if
         * this sink builds the JVM's first pooled writer for the key. Defaults to {@link
         * #DEFAULT_MIN_CONNECTIONS_PER_REGION}, the SDK's own default.
         *
         * @param minConnectionsPerRegion the starting connection count
         * @return this builder
         */
        public Builder minConnectionsPerRegion(int minConnectionsPerRegion) {
            Preconditions.checkArgument(
                    minConnectionsPerRegion > 0,
                    "minConnectionsPerRegion must be positive: %s",
                    minConnectionsPerRegion);
            this.minConnectionsPerRegion = minConnectionsPerRegion;
            return this;
        }

        /**
         * Sets the connection pool's connection ceiling per (location, credentials, endpoint). Must
         * be at least {@code minConnectionsPerRegion}. Defaults to {@link
         * #DEFAULT_MAX_CONNECTIONS_PER_REGION}, the SDK's own default.
         *
         * @param maxConnectionsPerRegion the connection ceiling
         * @return this builder
         */
        public Builder maxConnectionsPerRegion(int maxConnectionsPerRegion) {
            Preconditions.checkArgument(
                    maxConnectionsPerRegion > 0,
                    "maxConnectionsPerRegion must be positive: %s",
                    maxConnectionsPerRegion);
            this.maxConnectionsPerRegion = maxConnectionsPerRegion;
            return this;
        }

        /**
         * Sets how long a destination may go without records before the writer closes and drops its
         * stream writer. Eviction is memory hygiene for long-lived jobs with dynamic destinations
         * (for example date-suffixed tables), whose per-destination state otherwise grows without
         * bound; correctness is unaffected, and a destination that receives a record again after
         * eviction rebuilds its stream writer transparently. The sweep runs at the end of each
         * successful flush, when nothing is pending or in flight. Defaults to {@link
         * #DEFAULT_DESTINATION_IDLE_TIMEOUT}; to never evict, set a very large duration — up to
         * {@code Duration.ofNanos(Long.MAX_VALUE)}, about 292 years, which is as long as the
         * writer's nanosecond clock can express.
         *
         * @param destinationIdleTimeout the idle timeout, positive and at most {@code
         *     Duration.ofNanos(Long.MAX_VALUE)}
         * @return this builder
         */
        public Builder destinationIdleTimeout(Duration destinationIdleTimeout) {
            OptionChecks.checkPositive(destinationIdleTimeout, "destinationIdleTimeout");
            // This knob's own documentation offers a very large duration as the way to say "never
            // evict", so the ceiling is what keeps that instruction from throwing
            // ArithmeticException from the writer's constructor on a TaskManager, failing the job
            // as it starts rather than here (ADR-0068).
            this.destinationIdleTimeout =
                    OptionChecks.checkExpressibleInNanos(
                            destinationIdleTimeout, "destinationIdleTimeout");
            return this;
        }

        /**
         * Enables a periodic time-based flush: every interval, the writer appends all pending
         * batches and awaits every in-flight append, exactly as the checkpoint flush does. Disabled
         * by default.
         *
         * <p>This is a mitigation for streaming jobs running <em>without</em> checkpointing, where
         * Flink only flushes at end of input, so sub-threshold buffers would otherwise sit
         * unacknowledged indefinitely and be lost on failure. It bounds that window; it does not
         * replace the documented at-least-once guarantee, which requires checkpointing.
         *
         * @param flushInterval the flush interval, at least 1 ms
         * @return this builder
         */
        public Builder flushInterval(Duration flushInterval) {
            OptionChecks.checkAtLeastOneMilli(flushInterval, "flushInterval");
            this.flushInterval = flushInterval;
            return this;
        }

        /**
         * Registers per-table {@code recordsSend} and {@code sendErrors} counters beside the
         * writer's totals. Defaults to {@code false}.
         *
         * <p>Off by default because Flink cannot unregister a metric: with a per-record {@code
         * destinationResolver} the table set is unbounded — a table per day, a table per tenant —
         * so every table the job ever writes to keeps a row in the metric registry for the lifetime
         * of the task, which is exactly the growth {@code destinationIdleTimeout} evicts the
         * writer's own state to avoid. Switch it on for a sink whose destinations are few and
         * known. Counters survive eviction: a destination seen again resumes its own totals.
         *
         * @param perDestinationMetrics whether to register per-table counters
         * @return this builder
         */
        public Builder perDestinationMetrics(boolean perDestinationMetrics) {
            this.perDestinationMetrics = perDestinationMetrics;
            return this;
        }

        /**
         * Sets whether a table's append requests commit in the order the subtask sent them.
         * Defaults to {@link OrderingMode#NONE}.
         *
         * <p>{@link OrderingMode#PER_TABLE} sends a table's next append request only after the
         * previous one has committed, or after its failed rows have been re-sent or handed to the
         * failure handler. A table then has one request in flight at a time, so its throughput is
         * bounded by one round trip per request of up to {@link #maxAppendRequestBytes(long)}. The
         * order is the order one subtask received, so the input must send every row whose order
         * matters to the same subtask. For a CDC write, a request also ends before a row whose
         * primary key it already holds, since BigQuery states no order among the rows of one
         * request; see {@link OrderingMode}.
         *
         * @param orderingMode the ordering mode
         * @return this builder
         */
        public Builder orderingMode(OrderingMode orderingMode) {
            this.orderingMode =
                    Preconditions.checkNotNull(orderingMode, "orderingMode must not be null");
            return this;
        }

        /**
         * Sets what BigQuery writes into a column whose field is in the row schema but has no value
         * in the row. Defaults to {@link MissingValueInterpretation#NULL_VALUE}.
         *
         * <p>{@link MissingValueInterpretation#DEFAULT_VALUE} writes the column's default
         * expression instead, which BigQuery evaluates for each row, so a row the writer appends
         * again is evaluated again. A serialized row cannot tell an explicit {@code NULL} from an
         * omitted value, so a {@code NULL} written to a column with a default becomes the default
         * too; {@link #missingValueInterpretations(Map)} scopes that to chosen columns. A column
         * absent from the row schema receives its default under either value.
         *
         * <p>The writer names each field that takes its default in the append request itself. It
         * never sets the table-wide interpretation, which BigQuery keeps for the connection and the
         * SDK's connection pool would carry to another stream writer's requests.
         *
         * @param missingValueInterpretation the interpretation for every column the overrides do
         *     not name
         * @return this builder
         */
        public Builder missingValueInterpretation(
                MissingValueInterpretation missingValueInterpretation) {
            this.missingValueInterpretation =
                    Preconditions.checkNotNull(
                            missingValueInterpretation,
                            "missingValueInterpretation must not be null");
            return this;
        }

        /**
         * Sets per-column overrides of {@link
         * #missingValueInterpretation(MissingValueInterpretation)}, keyed by top-level column name
         * and matched ignoring case, as BigQuery matches column names; a nested field path names no
         * column. Defaults to no overrides.
         *
         * <p>A name that matches no top-level column of a destination's row schema fails the writer
         * when it opens that destination, and again when it reopens it after the serializer's
         * schema changes.
         *
         * @param missingValueInterpretations the interpretation of each named column
         * @return this builder
         */
        public Builder missingValueInterpretations(
                Map<String, MissingValueInterpretation> missingValueInterpretations) {
            this.missingValueInterpretations =
                    MissingValueInterpretationChecks.checkOverrides(missingValueInterpretations);
            return this;
        }

        /**
         * Builds the options.
         *
         * @return the options
         */
        public DefaultStreamOptions build() {
            Preconditions.checkState(
                    recoveryMaxBackoff.compareTo(recoveryInitialBackoff) >= 0,
                    "recoveryMaxBackoff must be >= recoveryInitialBackoff: %s < %s",
                    recoveryMaxBackoff,
                    recoveryInitialBackoff);
            Preconditions.checkState(
                    retryMaxDelay.compareTo(retryInitialDelay) >= 0,
                    "retryMaxDelay must be >= retryInitialDelay: %s < %s",
                    retryMaxDelay,
                    retryInitialDelay);
            Preconditions.checkState(
                    maxConnectionsPerRegion >= minConnectionsPerRegion,
                    "maxConnectionsPerRegion must be >= minConnectionsPerRegion: %s < %s",
                    maxConnectionsPerRegion,
                    minConnectionsPerRegion);
            return new DefaultStreamOptions(this);
        }
    }
}
