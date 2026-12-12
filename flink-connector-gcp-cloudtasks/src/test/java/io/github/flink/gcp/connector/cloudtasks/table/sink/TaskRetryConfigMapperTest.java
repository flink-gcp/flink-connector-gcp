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

package io.github.flink.gcp.connector.cloudtasks.table.sink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.ValidationException;

import com.google.cloud.tasks.v2.RetryConfig;
import io.github.flink.gcp.connector.cloudtasks.table.CloudTasksConnectorOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link TaskRetryConfigMapper}. */
class TaskRetryConfigMapperTest {

    @Test
    void mapsNoOptionToNoConfiguration() {
        assertThat(TaskRetryConfigMapper.map(new Configuration())).isNull();
    }

    @Test
    void keepsAZeroDurationAsAPresentField() {
        // A zero max-retry-duration is documented as unlimited; unlike the two counts it is a
        // message field, so the zero reaches the request as a present field rather than as unset.
        Configuration config = new Configuration();
        config.set(CloudTasksConnectorOptions.TASK_RETRY_MAX_RETRY_DURATION, Duration.ZERO);

        RetryConfig mapped = TaskRetryConfigMapper.map(config);

        assertThat(mapped).isNotNull();
        assertThat(mapped.hasMaxRetryDuration()).isTrue();
        assertThat(mapped.getMaxRetryDuration().getSeconds()).isZero();
    }

    @Test
    void rejectsANegativeDurationNamingItsOption() {
        Configuration config = new Configuration();
        config.set(CloudTasksConnectorOptions.TASK_RETRY_MIN_BACKOFF, Duration.ofSeconds(-1));

        assertThatThrownBy(() -> TaskRetryConfigMapper.map(config))
                .isInstanceOf(ValidationException.class)
                .hasMessageStartingWith(
                        "Option 'task.retry.min-backoff' is invalid: min_backoff must be a"
                                + " non-negative duration");
    }

    @Test
    void rejectsADurationBeyondProtobufsRangeNamingItsOption() {
        Configuration config = new Configuration();
        config.set(
                CloudTasksConnectorOptions.TASK_RETRY_MAX_RETRY_DURATION,
                Duration.ofSeconds(315_576_000_001L));

        assertThatThrownBy(() -> TaskRetryConfigMapper.map(config))
                .isInstanceOf(ValidationException.class)
                .hasMessageStartingWith(
                        "Option 'task.retry.max-retry-duration' is invalid: max_retry_duration");
    }

    @ParameterizedTest
    @CsvSource({"task.retry.min-backoff, 0 s", "task.retry.max-backoff, 0 ms"})
    void rejectsAZeroBackoffCloudTasksWouldReadAsUnset(String key, String value) {
        assertThatThrownBy(
                        () -> TaskRetryConfigMapper.map(Configuration.fromMap(Map.of(key, value))))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "Option '"
                                + key
                                + "' must not be 0: Cloud Tasks reads 0 as unset and substitutes"
                                + " its own default.");
    }

    @Test
    void rejectsAMinimumBackoffAboveTheDefaultMaximumNamingBothKeys() {
        Configuration config = new Configuration();
        config.set(CloudTasksConnectorOptions.TASK_RETRY_MIN_BACKOFF, Duration.ofHours(2));

        assertThatThrownBy(() -> TaskRetryConfigMapper.map(config))
                .isInstanceOf(ValidationException.class)
                .hasMessageStartingWith(
                        "Options 'task.retry.min-backoff' and 'task.retry.max-backoff' are invalid:"
                                + " min_backoff (7200s) must not exceed max_backoff (3600s)");
    }

    @ParameterizedTest
    @CsvSource({
        "task.retry.max-attempts, 7",
        "task.retry.max-retry-duration, 30 s",
        "task.retry.min-backoff, 2 s",
        "task.retry.max-backoff, 1 min",
        "task.retry.max-doublings, 3"
    })
    void anyOneKeyAloneProducesAConfigurationCarryingOnlyThatField(String key, String value) {
        RetryConfig mapped = TaskRetryConfigMapper.map(Configuration.fromMap(Map.of(key, value)));

        RetryConfig.Builder expected = RetryConfig.newBuilder();
        switch (key) {
            case "task.retry.max-attempts":
                expected.setMaxAttempts(7);
                break;
            case "task.retry.max-retry-duration":
                expected.setMaxRetryDuration(
                        com.google.protobuf.Duration.newBuilder().setSeconds(30));
                break;
            case "task.retry.min-backoff":
                expected.setMinBackoff(com.google.protobuf.Duration.newBuilder().setSeconds(2));
                break;
            case "task.retry.max-backoff":
                expected.setMaxBackoff(com.google.protobuf.Duration.newBuilder().setSeconds(60));
                break;
            default:
                expected.setMaxDoublings(3);
        }
        assertThat(mapped).isEqualTo(expected.build());
    }
}
