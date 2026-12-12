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

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.Preconditions;

import com.google.cloud.tasks.v2.RetryConfig;
import com.google.protobuf.Duration;

import java.math.BigDecimal;

/**
 * Checks a task-level {@link RetryConfig} shared by all sink APIs (issue #1996, {@code
 * docs/adr/0218}).
 *
 * <p>Only what the service documents, rejects, or what no service could read as a value, is
 * refused: {@code max_attempts} below -1 (the proto's documented lower bound), a negative {@code
 * max_doublings}, a duration that is negative or outside the range protobuf defines for {@code
 * Duration}, and a {@code min_backoff} above {@code max_backoff}, which Cloud Tasks rejects with
 * {@code INVALID_ARGUMENT} after filling an unset bound with its default. A zero {@code
 * max_attempts}, {@code max_doublings}, {@code min_backoff} or {@code max_backoff}, which Cloud
 * Tasks reads as unset, passes; the Table layer, where a written zero is distinguishable from an
 * omitted key, refuses it there.
 *
 * <p>The per-field checks exist so the Table layer applies the same bounds under each option key.
 */
@Internal
public final class TaskRetryConfigChecks {

    /** The largest seconds value protobuf's {@code Duration} defines, about 10,000 years. */
    private static final long MAX_DURATION_SECONDS = 315_576_000_000L;

    /**
     * The minimum backoff Cloud Tasks gives a task-level configuration that leaves it unset or
     * zero, as measured on 2026-12-12 ({@code docs/adr/0218}); no reference page commits to it.
     */
    private static final Duration DEFAULT_MIN_BACKOFF =
            Duration.newBuilder().setNanos(100_000_000).build();

    /** The maximum backoff counterpart of {@code DEFAULT_MIN_BACKOFF}. */
    private static final Duration DEFAULT_MAX_BACKOFF =
            Duration.newBuilder().setSeconds(3600).build();

    /** Validates a task-level retry configuration. */
    public static RetryConfig checkRetryConfig(RetryConfig value, String name) {
        Preconditions.checkNotNull(value, "%s must not be null", name);
        checkMaxAttempts(value.getMaxAttempts(), name + ".max_attempts");
        checkMaxDoublings(value.getMaxDoublings(), name + ".max_doublings");
        if (value.hasMaxRetryDuration()) {
            checkDuration(value.getMaxRetryDuration(), name + ".max_retry_duration");
        }
        if (value.hasMinBackoff()) {
            checkDuration(value.getMinBackoff(), name + ".min_backoff");
        }
        if (value.hasMaxBackoff()) {
            checkDuration(value.getMaxBackoff(), name + ".max_backoff");
        }
        return checkBackoffOrder(value, name + ".min_backoff", name + ".max_backoff");
    }

    /**
     * Validates that the minimum backoff does not exceed the maximum, counting an unset or zero
     * bound at Cloud Tasks' default, which is how the service reads the pair before it rejects the
     * task.
     */
    public static RetryConfig checkBackoffOrder(RetryConfig value, String minName, String maxName) {
        Duration min =
                boundOrDefault(value.hasMinBackoff(), value.getMinBackoff(), DEFAULT_MIN_BACKOFF);
        Duration max =
                boundOrDefault(value.hasMaxBackoff(), value.getMaxBackoff(), DEFAULT_MAX_BACKOFF);
        if (min.getSeconds() > max.getSeconds()
                || (min.getSeconds() == max.getSeconds() && min.getNanos() > max.getNanos())) {
            // Formatted only on failure: the staged envelope check runs this for every task.
            throw new IllegalArgumentException(
                    String.format(
                            "%s (%s) must not exceed %s (%s), or Cloud Tasks rejects the task; it"
                                    + " reads an unset or zero bound as its default of %s or %s",
                            minName,
                            format(min),
                            maxName,
                            format(max),
                            format(DEFAULT_MIN_BACKOFF),
                            format(DEFAULT_MAX_BACKOFF)));
        }
        return value;
    }

    /** Validates {@code max_attempts}: at least -1, which means unlimited. */
    public static int checkMaxAttempts(int value, String name) {
        Preconditions.checkArgument(
                value >= -1, "%s must be at least -1 (unlimited): %s", name, value);
        return value;
    }

    /** Validates {@code max_doublings}: not negative. */
    public static int checkMaxDoublings(int value, String name) {
        Preconditions.checkArgument(value >= 0, "%s must not be negative: %s", name, value);
        return value;
    }

    /** Validates a retry duration: non-negative and within protobuf's {@code Duration} range. */
    public static Duration checkDuration(Duration value, String name) {
        Preconditions.checkArgument(
                value.getSeconds() >= 0
                        && value.getSeconds() <= MAX_DURATION_SECONDS
                        && value.getNanos() >= 0
                        && value.getNanos() < 1_000_000_000,
                "%s must be a non-negative duration of at most %s seconds: %ss %sns",
                name,
                MAX_DURATION_SECONDS,
                value.getSeconds(),
                value.getNanos());
        return value;
    }

    private static Duration boundOrDefault(boolean present, Duration bound, Duration fallback) {
        return present && (bound.getSeconds() != 0 || bound.getNanos() != 0) ? bound : fallback;
    }

    private static String format(Duration value) {
        return BigDecimal.valueOf(value.getSeconds())
                        .add(BigDecimal.valueOf(value.getNanos(), 9))
                        .stripTrailingZeros()
                        .toPlainString()
                + "s";
    }

    private TaskRetryConfigChecks() {}
}
