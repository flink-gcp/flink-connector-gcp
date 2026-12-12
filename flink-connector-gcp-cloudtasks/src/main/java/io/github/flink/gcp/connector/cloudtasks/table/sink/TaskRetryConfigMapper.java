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

import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;

import com.google.cloud.tasks.v2.RetryConfig;
import com.google.protobuf.Duration;
import io.github.flink.gcp.connector.base.table.OptionSetters;
import io.github.flink.gcp.connector.cloudtasks.sink.TaskRetryConfigChecks;
import io.github.flink.gcp.connector.cloudtasks.table.CloudTasksConnectorOptions;

import javax.annotation.Nullable;

import java.util.List;
import java.util.function.Consumer;

/**
 * Maps the {@code task.retry.*} options onto a task-level {@link RetryConfig} (issue #1996, {@code
 * docs/adr/0218}).
 *
 * <p>No option set means no configuration at all, so the queue's policy applies: an empty {@code
 * RetryConfig} would instead give every task Cloud Tasks' defaults. Each value goes through the
 * shared {@link TaskRetryConfigChecks} under its option key ({@code docs/adr/0133}), and the two
 * backoffs are then checked as a pair. A written {@code 0} for {@code max-attempts}, {@code
 * max-doublings}, {@code min-backoff} or {@code max-backoff} is refused here as well, because Cloud
 * Tasks silently reads it as unset and substitutes its own default.
 */
@Internal
public final class TaskRetryConfigMapper {

    private static final List<ConfigOption<?>> OPTIONS =
            List.of(
                    CloudTasksConnectorOptions.TASK_RETRY_MAX_ATTEMPTS,
                    CloudTasksConnectorOptions.TASK_RETRY_MAX_RETRY_DURATION,
                    CloudTasksConnectorOptions.TASK_RETRY_MIN_BACKOFF,
                    CloudTasksConnectorOptions.TASK_RETRY_MAX_BACKOFF,
                    CloudTasksConnectorOptions.TASK_RETRY_MAX_DOUBLINGS);

    /** The options whose written {@code 0} Cloud Tasks would read as unset. */
    private static final List<ConfigOption<?>> ZERO_MEANS_UNSET =
            List.of(
                    CloudTasksConnectorOptions.TASK_RETRY_MAX_ATTEMPTS,
                    CloudTasksConnectorOptions.TASK_RETRY_MAX_DOUBLINGS,
                    CloudTasksConnectorOptions.TASK_RETRY_MIN_BACKOFF,
                    CloudTasksConnectorOptions.TASK_RETRY_MAX_BACKOFF);

    private TaskRetryConfigMapper() {}

    /** Returns the configured task-level retry configuration, or {@code null} when none is set. */
    @Nullable
    public static RetryConfig map(ReadableConfig config) {
        if (OPTIONS.stream().noneMatch(option -> config.getOptional(option).isPresent())) {
            return null;
        }
        RetryConfig.Builder builder = RetryConfig.newBuilder();
        for (ConfigOption<?> option : ZERO_MEANS_UNSET) {
            if (config.getOptional(option).filter(TaskRetryConfigMapper::isZero).isPresent()) {
                throw new ValidationException(
                        String.format(
                                "Option '%s' must not be 0: Cloud Tasks reads 0 as unset and"
                                        + " substitutes its own default.",
                                option.key()));
            }
        }
        count(
                config,
                CloudTasksConnectorOptions.TASK_RETRY_MAX_ATTEMPTS,
                value ->
                        builder.setMaxAttempts(
                                TaskRetryConfigChecks.checkMaxAttempts(value, "max_attempts")));
        count(
                config,
                CloudTasksConnectorOptions.TASK_RETRY_MAX_DOUBLINGS,
                value ->
                        builder.setMaxDoublings(
                                TaskRetryConfigChecks.checkMaxDoublings(value, "max_doublings")));
        duration(
                config,
                CloudTasksConnectorOptions.TASK_RETRY_MAX_RETRY_DURATION,
                "max_retry_duration",
                builder::setMaxRetryDuration);
        duration(
                config,
                CloudTasksConnectorOptions.TASK_RETRY_MIN_BACKOFF,
                "min_backoff",
                builder::setMinBackoff);
        duration(
                config,
                CloudTasksConnectorOptions.TASK_RETRY_MAX_BACKOFF,
                "max_backoff",
                builder::setMaxBackoff);
        RetryConfig retryConfig = builder.build();
        try {
            return TaskRetryConfigChecks.checkBackoffOrder(
                    retryConfig, "min_backoff", "max_backoff");
        } catch (IllegalArgumentException e) {
            throw new ValidationException(
                    String.format(
                            "Options '%s' and '%s' are invalid: %s",
                            CloudTasksConnectorOptions.TASK_RETRY_MIN_BACKOFF.key(),
                            CloudTasksConnectorOptions.TASK_RETRY_MAX_BACKOFF.key(),
                            e.getMessage()),
                    e);
        }
    }

    private static boolean isZero(Object value) {
        return value instanceof Integer
                ? (Integer) value == 0
                : ((java.time.Duration) value).isZero();
    }

    private static void count(
            ReadableConfig config, ConfigOption<Integer> option, Consumer<Integer> setter) {
        OptionSetters.accept(option.key(), config.getOptional(option).orElse(null), setter);
    }

    private static void duration(
            ReadableConfig config,
            ConfigOption<java.time.Duration> option,
            String field,
            Consumer<Duration> setter) {
        OptionSetters.accept(
                option.key(),
                config.getOptional(option).orElse(null),
                value ->
                        setter.accept(
                                TaskRetryConfigChecks.checkDuration(
                                        Duration.newBuilder()
                                                .setSeconds(value.getSeconds())
                                                .setNanos(value.getNano())
                                                .build(),
                                        field)));
    }
}
