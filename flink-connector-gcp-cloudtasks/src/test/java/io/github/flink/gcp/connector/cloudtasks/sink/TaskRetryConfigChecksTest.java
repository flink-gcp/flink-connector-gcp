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

import com.google.cloud.tasks.v2.RetryConfig;
import com.google.protobuf.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.function.BiFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link TaskRetryConfigChecks}. */
class TaskRetryConfigChecksTest {

    @Test
    void acceptsTheDocumentedBoundsAndTheProtoReadingOfUnset() {
        RetryConfig bounds =
                RetryConfig.newBuilder()
                        .setMaxAttempts(-1)
                        .setMaxDoublings(0)
                        .setMaxRetryDuration(Duration.getDefaultInstance())
                        .setMinBackoff(Duration.newBuilder().setNanos(999_999_999))
                        .setMaxBackoff(Duration.newBuilder().setSeconds(315_576_000_000L))
                        .build();

        assertThat(TaskRetryConfigChecks.checkRetryConfig(bounds, "retryConfig")).isSameAs(bounds);
        assertThat(
                        TaskRetryConfigChecks.checkRetryConfig(
                                RetryConfig.getDefaultInstance(), "retryConfig"))
                .isEqualTo(RetryConfig.getDefaultInstance());
    }

    @Test
    void namesTheNullConfiguration() {
        assertThatThrownBy(() -> TaskRetryConfigChecks.checkRetryConfig(null, "retryConfig"))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("retryConfig must not be null");
    }

    @Test
    void refusesCountsBelowTheirBounds() {
        assertThatThrownBy(
                        () ->
                                TaskRetryConfigChecks.checkRetryConfig(
                                        RetryConfig.newBuilder().setMaxAttempts(-2).build(), "rc"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("rc.max_attempts must be at least -1 (unlimited): -2");
        assertThatThrownBy(
                        () ->
                                TaskRetryConfigChecks.checkRetryConfig(
                                        RetryConfig.newBuilder().setMaxDoublings(-1).build(), "rc"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("rc.max_doublings must not be negative: -1");
    }

    @ParameterizedTest
    @CsvSource({
        "max_retry_duration, -1, 0",
        "min_backoff, -1, 0",
        "max_backoff, -1, 0",
        "max_retry_duration, 0, -1",
        "min_backoff, 0, 1000000000",
        "max_backoff, 315576000001, 0"
    })
    void refusesEveryDurationOutsideProtobufsRange(String field, long seconds, int nanos) {
        Duration duration = Duration.newBuilder().setSeconds(seconds).setNanos(nanos).build();
        BiFunction<RetryConfig.Builder, Duration, RetryConfig.Builder> setter;
        switch (field) {
            case "max_retry_duration":
                setter = RetryConfig.Builder::setMaxRetryDuration;
                break;
            case "min_backoff":
                setter = RetryConfig.Builder::setMinBackoff;
                break;
            default:
                setter = RetryConfig.Builder::setMaxBackoff;
        }
        RetryConfig config = setter.apply(RetryConfig.newBuilder(), duration).build();

        assertThatThrownBy(() -> TaskRetryConfigChecks.checkRetryConfig(config, "rc"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("rc." + field + " must be a non-negative duration");
    }

    @ParameterizedTest
    @CsvSource({
        // min seconds, min nanos, max seconds, max nanos (-1 = unset), accepted
        "7200, 0, -1, 0, false", // measured: INVALID_ARGUMENT against the default 3600 s maximum
        "3600, 0, -1, 0, true",
        "-1, 0, 0, 50000000, false", // the default 0.1 s minimum exceeds a 0.05 s maximum
        "-1, 0, 0, 100000000, true",
        "0, 0, 0, 50000000, false", // a zero minimum is read as unset
        "10, 0, 0, 0, true", // a zero maximum is read as unset, so 3600 s
        "5, 1, 5, 0, false",
        "5, 0, 5, 0, true"
    })
    void refusesAMinimumBackoffAboveTheMaximumCountingUnsetBoundsAtTheirDefault(
            long minSeconds, int minNanos, long maxSeconds, int maxNanos, boolean accepted) {
        RetryConfig.Builder builder = RetryConfig.newBuilder();
        if (minSeconds >= 0) {
            builder.setMinBackoff(Duration.newBuilder().setSeconds(minSeconds).setNanos(minNanos));
        }
        if (maxSeconds >= 0) {
            builder.setMaxBackoff(Duration.newBuilder().setSeconds(maxSeconds).setNanos(maxNanos));
        }
        RetryConfig config = builder.build();

        if (accepted) {
            assertThat(TaskRetryConfigChecks.checkRetryConfig(config, "rc")).isSameAs(config);
        } else {
            assertThatThrownBy(() -> TaskRetryConfigChecks.checkRetryConfig(config, "rc"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageStartingWith("rc.min_backoff (");
        }
    }

    @Test
    void namesBothBackoffsAndTheDefaultsWhenTheOrderIsWrong() {
        RetryConfig config =
                RetryConfig.newBuilder()
                        .setMinBackoff(Duration.newBuilder().setSeconds(7200))
                        .build();

        assertThatThrownBy(() -> TaskRetryConfigChecks.checkRetryConfig(config, "rc"))
                .hasMessage(
                        "rc.min_backoff (7200s) must not exceed rc.max_backoff (3600s), or Cloud"
                                + " Tasks rejects the task; it reads an unset or zero bound as its"
                                + " default of 0.1s or 3600s");
    }
}
