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

import org.apache.flink.util.InstantiationUtil;

import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.bigquery.sink.MissingValueInterpretation;
import io.github.flink.gcp.connector.bigquery.sink.OrderingMode;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/** Tests for {@link DefaultStreamOptions}. */
class DefaultStreamOptionsTest {

    @Test
    void defaultsAreValid() {
        DefaultStreamOptions options = DefaultStreamOptions.builder().build();

        assertThat(options.getMaxAppendRequestBytes())
                .isEqualTo(DefaultStreamOptions.DEFAULT_MAX_APPEND_REQUEST_BYTES);
        assertThat(options.getRecoveryInitialBackoff())
                .isEqualTo(DefaultStreamOptions.DEFAULT_RECOVERY_INITIAL_BACKOFF);
        assertThat(options.getRecoveryMaxBackoff())
                .isEqualTo(DefaultStreamOptions.DEFAULT_RECOVERY_MAX_BACKOFF);
        assertThat(options.getRecoveryMaxAttempts())
                .isEqualTo(DefaultStreamOptions.DEFAULT_RECOVERY_MAX_ATTEMPTS);
        assertThat(options.getRetryInitialDelay())
                .isEqualTo(DefaultStreamOptions.DEFAULT_RETRY_INITIAL_DELAY);
        assertThat(options.getRetryDelayMultiplier())
                .isEqualTo(DefaultStreamOptions.DEFAULT_RETRY_DELAY_MULTIPLIER);
        assertThat(options.getRetryMaxDelay())
                .isEqualTo(DefaultStreamOptions.DEFAULT_RETRY_MAX_DELAY);
        assertThat(options.getRetryMaxAttempts())
                .isEqualTo(DefaultStreamOptions.DEFAULT_RETRY_MAX_ATTEMPTS);
        assertThat(options.getMaxRetryDuration())
                .isEqualTo(DefaultStreamOptions.DEFAULT_MAX_RETRY_DURATION);
        assertThat(options.getMaxInflightRequests())
                .isEqualTo(DefaultStreamOptions.DEFAULT_MAX_INFLIGHT_REQUESTS);
        assertThat(options.getMaxInflightBytes())
                .isEqualTo(DefaultStreamOptions.DEFAULT_MAX_INFLIGHT_BYTES);
        assertThat(options.getMinConnectionsPerRegion())
                .isEqualTo(DefaultStreamOptions.DEFAULT_MIN_CONNECTIONS_PER_REGION);
        assertThat(options.getMaxConnectionsPerRegion())
                .isEqualTo(DefaultStreamOptions.DEFAULT_MAX_CONNECTIONS_PER_REGION);
        assertThat(options.getDestinationIdleTimeout())
                .isEqualTo(DefaultStreamOptions.DEFAULT_DESTINATION_IDLE_TIMEOUT);
        assertThat(options.getFlushInterval()).isNull();
        assertThat(options.getOrderingMode()).isEqualTo(OrderingMode.NONE);
    }

    @Test
    void theOrderingModeIsPartOfTheValue() throws Exception {
        DefaultStreamOptions options =
                DefaultStreamOptions.builder().orderingMode(OrderingMode.PER_TABLE).build();

        assertThat(options.getOrderingMode()).isEqualTo(OrderingMode.PER_TABLE);
        assertThat(options.toString()).contains("orderingMode=per-table");
        assertThat(options)
                .isEqualTo(
                        DefaultStreamOptions.builder().orderingMode(OrderingMode.PER_TABLE).build())
                .hasSameHashCodeAs(
                        DefaultStreamOptions.builder()
                                .orderingMode(OrderingMode.PER_TABLE)
                                .build());
        assertThat(InstantiationUtil.clone(options)).isEqualTo(options);
        assertThatThrownBy(() -> DefaultStreamOptions.builder().orderingMode(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("orderingMode must not be null");
    }

    /**
     * The multiplexing default deliberately deviates from the SDK's 1000: a pooled connection is a
     * scale-up candidate above 20% of this limit, and the official guidance is to lower it.
     */
    @Test
    void inflightRequestDefaultFollowsMultiplexingGuidanceNotTheSdk() {
        assertThat(DefaultStreamOptions.DEFAULT_MAX_INFLIGHT_REQUESTS).isEqualTo(100);
    }

    @Test
    void carriesConfiguredValues() {
        DefaultStreamOptions options =
                DefaultStreamOptions.builder()
                        .maxAppendRequestBytes(1024)
                        .recoveryInitialBackoff(Duration.ofMillis(100))
                        .recoveryMaxBackoff(Duration.ofSeconds(5))
                        .recoveryMaxAttempts(3)
                        .retryInitialDelay(Duration.ofMillis(250))
                        .retryDelayMultiplier(1.5)
                        .retryMaxDelay(Duration.ofSeconds(15))
                        .retryMaxAttempts(7)
                        .maxRetryDuration(Duration.ofMinutes(2))
                        .maxInflightRequests(50)
                        .maxInflightBytes(1024 * 1024)
                        .minConnectionsPerRegion(1)
                        .maxConnectionsPerRegion(4)
                        .destinationIdleTimeout(Duration.ofMinutes(30))
                        .flushInterval(Duration.ofSeconds(10))
                        .build();

        assertThat(options.getMaxAppendRequestBytes()).isEqualTo(1024);
        assertThat(options.getRecoveryInitialBackoff()).isEqualTo(Duration.ofMillis(100));
        assertThat(options.getRecoveryMaxBackoff()).isEqualTo(Duration.ofSeconds(5));
        assertThat(options.getRecoveryMaxAttempts()).isEqualTo(3);
        assertThat(options.getRetryInitialDelay()).isEqualTo(Duration.ofMillis(250));
        assertThat(options.getRetryDelayMultiplier()).isEqualTo(1.5);
        assertThat(options.getRetryMaxDelay()).isEqualTo(Duration.ofSeconds(15));
        assertThat(options.getRetryMaxAttempts()).isEqualTo(7);
        assertThat(options.getMaxRetryDuration()).isEqualTo(Duration.ofMinutes(2));
        assertThat(options.getMaxInflightRequests()).isEqualTo(50);
        assertThat(options.getMaxInflightBytes()).isEqualTo(1024 * 1024);
        assertThat(options.getMinConnectionsPerRegion()).isEqualTo(1);
        assertThat(options.getMaxConnectionsPerRegion()).isEqualTo(4);
        assertThat(options.getDestinationIdleTimeout()).isEqualTo(Duration.ofMinutes(30));
        assertThat(options.getFlushInterval()).isEqualTo(Duration.ofSeconds(10));
    }

    @Test
    void theRecoveryScheduleIsDerivedFromTheKnobsAndJittered() {
        RetrySchedule schedule =
                DefaultStreamOptions.builder()
                        .recoveryInitialBackoff(Duration.ofSeconds(1))
                        .recoveryMaxBackoff(Duration.ofSeconds(4))
                        .recoveryMaxAttempts(3)
                        .build()
                        .toRecoverySchedule();

        assertThat(schedule.maxAttempts()).isEqualTo(3);
        assertThat(schedule.jitterRatio()).isEqualTo(RetrySchedule.DEFAULT_JITTER_RATIO);
        // The backoffs pin that each duration reaches its own slot, in milliseconds: an
        // ordering swap is already rejected by the schedule's own precondition, a mixed-up field
        // or unit is not.
        assertThat(schedule.backoffMs(1)).isBetween(750L, 1250L);
        assertThat(schedule.backoffMs(2)).isBetween(1500L, 2500L);
    }

    @Test
    void rejectsNonPositiveValues() {
        assertThatThrownBy(() -> DefaultStreamOptions.builder().maxAppendRequestBytes(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () -> DefaultStreamOptions.builder().recoveryInitialBackoff(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DefaultStreamOptions.builder().recoveryMaxBackoff(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DefaultStreamOptions.builder().recoveryMaxAttempts(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                DefaultStreamOptions.builder()
                                        .retryInitialDelay(Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DefaultStreamOptions.builder().retryDelayMultiplier(0.99))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () -> DefaultStreamOptions.builder().retryMaxDelay(Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DefaultStreamOptions.builder().retryMaxAttempts(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DefaultStreamOptions.builder().maxInflightRequests(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DefaultStreamOptions.builder().maxInflightBytes(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DefaultStreamOptions.builder().minConnectionsPerRegion(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DefaultStreamOptions.builder().maxConnectionsPerRegion(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () -> DefaultStreamOptions.builder().destinationIdleTimeout(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DefaultStreamOptions.builder().flushInterval(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Every knob here is spent in whole milliseconds — the recovery pair by {@code RetrySchedule},
     * the retry knobs by gax's own algorithm, the flush interval by a processing-time timer — so a
     * sub-millisecond value means zero at each of them: a schedule that refuses to be built as the
     * writer is constructed, a retry loop with no backoff, and a timer that re-arms in the past and
     * spins on the mailbox thread (ADR-0068).
     */
    @Test
    void rejectsSubMillisecondDurations() {
        Duration halfAMilli = Duration.ofNanos(500_000);

        assertThatThrownBy(() -> DefaultStreamOptions.builder().recoveryInitialBackoff(halfAMilli))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("recoveryInitialBackoff must be at least 1 millisecond");
        assertThatThrownBy(() -> DefaultStreamOptions.builder().recoveryMaxBackoff(halfAMilli))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("recoveryMaxBackoff must be at least 1 millisecond");
        assertThatThrownBy(() -> DefaultStreamOptions.builder().retryInitialDelay(halfAMilli))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retryInitialDelay must be at least 1 millisecond");
        assertThatThrownBy(() -> DefaultStreamOptions.builder().retryMaxDelay(halfAMilli))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retryMaxDelay must be at least 1 millisecond");
        assertThatThrownBy(() -> DefaultStreamOptions.builder().maxRetryDuration(halfAMilli))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxRetryDuration must be at least 1 millisecond");
        assertThatThrownBy(() -> DefaultStreamOptions.builder().flushInterval(halfAMilli))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("flushInterval must be at least 1 millisecond");
    }

    /**
     * The {@code retry*} knobs are forwarded to gax, which gives zero meanings of its own — no
     * delay before the first retry, a cap that clamps every delay to none — so they stay settable
     * as the SDK defines them. A positive sub-millisecond value is refused instead, because gax
     * reads them with {@code toMillis()} and it would silently become that zero (ADR-0068). Both
     * delays are set together because this builder still requires the cap to be at least the
     * initial delay.
     */
    @Test
    void theSdkRetryDelaysTakeTheVendorsZero() {
        DefaultStreamOptions options =
                DefaultStreamOptions.builder()
                        .retryInitialDelay(Duration.ZERO)
                        .retryMaxDelay(Duration.ZERO)
                        .build();

        assertThat(options.getRetryInitialDelay()).isEqualTo(Duration.ZERO);
        assertThat(options.getRetryMaxDelay()).isEqualTo(Duration.ZERO);
        assertThatThrownBy(
                        () ->
                                DefaultStreamOptions.builder()
                                        .retryInitialDelay(Duration.ofNanos(500_000)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retryInitialDelay must be at least 1 millisecond");
        assertThatThrownBy(
                        () ->
                                DefaultStreamOptions.builder()
                                        .retryMaxDelay(Duration.ofNanos(500_000)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retryMaxDelay must be at least 1 millisecond");
    }

    /**
     * Zero is the SDK's own sentinel for "retry without a time limit" — {@code
     * StreamWriter.Builder.setMaxRetryDuration} documents it, {@code ConnectionWorker} implements
     * it by skipping the elapsed-time comparison — so an SDK setting this connector merely forwards
     * stays settable as the SDK defines it. The floor still applies to every other value, and a
     * positive sub-millisecond one is refused precisely because it would silently *become* the
     * sentinel (ADR-0068).
     */
    @Test
    void maxRetryDurationTakesTheSdkSentinelForUnlimitedRetry() {
        assertThat(
                        DefaultStreamOptions.builder()
                                .maxRetryDuration(Duration.ZERO)
                                .build()
                                .getMaxRetryDuration())
                .isEqualTo(Duration.ZERO);
        assertThatThrownBy(
                        () ->
                                DefaultStreamOptions.builder()
                                        .maxRetryDuration(Duration.ofNanos(500_000)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxRetryDuration must be at least 1 millisecond");
        assertThatThrownBy(
                        () ->
                                DefaultStreamOptions.builder()
                                        .maxRetryDuration(Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxRetryDuration must be at least 1 millisecond");
        assertThatThrownBy(() -> DefaultStreamOptions.builder().maxRetryDuration(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("maxRetryDuration must not be null");
    }

    /**
     * The knob's own documentation offers a very large duration as the way to say "never evict", so
     * one too long for {@code Duration.toNanos()} is refused here rather than throwing {@code
     * ArithmeticException} from the writer's constructor on a TaskManager, failing the job as it
     * starts (#334; ADR-0068).
     */
    @Test
    void rejectsAnIdleTimeoutTooLargeForNanoseconds() {
        Duration expressible = Duration.ofNanos(Long.MAX_VALUE);

        assertThatThrownBy(
                        () ->
                                DefaultStreamOptions.builder()
                                        .destinationIdleTimeout(expressible.plusNanos(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("destinationIdleTimeout must be at most")
                .hasMessageContaining("292 years");
        // The boundary itself is accepted, or the message would be describing a value it rejects.
        assertThat(
                        DefaultStreamOptions.builder()
                                .destinationIdleTimeout(expressible)
                                .build()
                                .getDestinationIdleTimeout())
                .isEqualTo(expressible);
    }

    @Test
    void multiplierOfExactlyOneIsAccepted() {
        assertThat(
                        DefaultStreamOptions.builder()
                                .retryDelayMultiplier(1.0)
                                .build()
                                .getRetryDelayMultiplier())
                .isEqualTo(1.0);
    }

    @Test
    void rejectsMaxBackoffBelowInitialBackoff() {
        assertThatThrownBy(
                        () ->
                                DefaultStreamOptions.builder()
                                        .recoveryInitialBackoff(Duration.ofSeconds(5))
                                        .recoveryMaxBackoff(Duration.ofSeconds(1))
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("recoveryMaxBackoff");
    }

    @Test
    void acceptsMaxBackoffEqualToInitialBackoff() {
        DefaultStreamOptions options =
                DefaultStreamOptions.builder()
                        .recoveryInitialBackoff(Duration.ofSeconds(5))
                        .recoveryMaxBackoff(Duration.ofSeconds(5))
                        .build();

        assertThat(options.getRecoveryMaxBackoff()).isEqualTo(Duration.ofSeconds(5));
    }

    @Test
    void rejectsSdkMaxDelayBelowSdkInitialDelay() {
        assertThatThrownBy(
                        () ->
                                DefaultStreamOptions.builder()
                                        .retryInitialDelay(Duration.ofSeconds(5))
                                        .retryMaxDelay(Duration.ofSeconds(1))
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("retryMaxDelay");
    }

    @Test
    void acceptsSdkMaxDelayEqualToSdkInitialDelay() {
        DefaultStreamOptions options =
                DefaultStreamOptions.builder()
                        .retryInitialDelay(Duration.ofSeconds(5))
                        .retryMaxDelay(Duration.ofSeconds(5))
                        .build();

        assertThat(options.getRetryMaxDelay()).isEqualTo(Duration.ofSeconds(5));
    }

    @Test
    void rejectsMaxConnectionsBelowMinConnections() {
        assertThatThrownBy(
                        () ->
                                DefaultStreamOptions.builder()
                                        .minConnectionsPerRegion(5)
                                        .maxConnectionsPerRegion(4)
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("maxConnectionsPerRegion");
    }

    @Test
    void acceptsMaxConnectionsEqualToMinConnections() {
        DefaultStreamOptions options =
                DefaultStreamOptions.builder()
                        .minConnectionsPerRegion(5)
                        .maxConnectionsPerRegion(5)
                        .build();

        assertThat(options.getMaxConnectionsPerRegion()).isEqualTo(5);
    }

    @Test
    void equalsAndHashCodeCoverEveryKnob() {
        DefaultStreamOptions defaults = DefaultStreamOptions.builder().build();

        assertThat(DefaultStreamOptions.builder().build()).isEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().build()).hasSameHashCodeAs(defaults);
        assertThat(DefaultStreamOptions.builder().maxAppendRequestBytes(1).build())
                .isNotEqualTo(defaults);
        assertThat(
                        DefaultStreamOptions.builder()
                                .recoveryInitialBackoff(Duration.ofMillis(1))
                                .build())
                .isNotEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().recoveryMaxBackoff(Duration.ofDays(1)).build())
                .isNotEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().recoveryMaxAttempts(1).build())
                .isNotEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().retryInitialDelay(Duration.ofMillis(1)).build())
                .isNotEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().retryDelayMultiplier(3.0).build())
                .isNotEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().retryMaxDelay(Duration.ofDays(1)).build())
                .isNotEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().retryMaxAttempts(1).build())
                .isNotEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().maxRetryDuration(Duration.ofDays(1)).build())
                .isNotEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().maxInflightRequests(1).build())
                .isNotEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().perDestinationMetrics(true).build())
                .isNotEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().maxInflightBytes(1).build())
                .isNotEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().minConnectionsPerRegion(1).build())
                .isNotEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().maxConnectionsPerRegion(21).build())
                .isNotEqualTo(defaults);
        assertThat(
                        DefaultStreamOptions.builder()
                                .destinationIdleTimeout(Duration.ofMinutes(1))
                                .build())
                .isNotEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().flushInterval(Duration.ofSeconds(1)).build())
                .isNotEqualTo(defaults);
        assertThat(DefaultStreamOptions.builder().orderingMode(OrderingMode.PER_TABLE).build())
                .isNotEqualTo(defaults);
    }

    @Test
    void theMissingValueInterpretationIsPartOfTheValue() throws Exception {
        DefaultStreamOptions defaults = DefaultStreamOptions.builder().build();
        assertThat(defaults.getMissingValueInterpretation())
                .isEqualTo(MissingValueInterpretation.NULL_VALUE);
        assertThat(defaults.getMissingValueInterpretations()).isEmpty();

        Map<String, MissingValueInterpretation> overrides = new HashMap<>();
        overrides.put("created_at", MissingValueInterpretation.NULL_VALUE);
        DefaultStreamOptions options =
                DefaultStreamOptions.builder()
                        .missingValueInterpretation(MissingValueInterpretation.DEFAULT_VALUE)
                        .missingValueInterpretations(overrides)
                        .build();
        overrides.put("updated_at", MissingValueInterpretation.DEFAULT_VALUE);

        assertThat(options.getMissingValueInterpretation())
                .isEqualTo(MissingValueInterpretation.DEFAULT_VALUE);
        assertThat(options.getMissingValueInterpretations())
                .containsExactly(entry("created_at", MissingValueInterpretation.NULL_VALUE));
        assertThatThrownBy(
                        () ->
                                options.getMissingValueInterpretations()
                                        .put("x", MissingValueInterpretation.NULL_VALUE))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(options.toString())
                .contains("missingValueInterpretation=default-value")
                .contains("missingValueInterpretations={created_at=null-value}");
        assertThat(InstantiationUtil.clone(options)).isEqualTo(options);
        assertThat(options).isNotEqualTo(defaults);
        assertThat(
                        DefaultStreamOptions.builder()
                                .missingValueInterpretation(
                                        MissingValueInterpretation.DEFAULT_VALUE)
                                .build())
                .isNotEqualTo(defaults)
                .isNotEqualTo(options);
        assertThat(
                        DefaultStreamOptions.builder()
                                .missingValueInterpretations(
                                        Collections.singletonMap(
                                                "created_at",
                                                MissingValueInterpretation.NULL_VALUE))
                                .build())
                .isNotEqualTo(defaults)
                .hasSameHashCodeAs(
                        DefaultStreamOptions.builder()
                                .missingValueInterpretations(
                                        Collections.singletonMap(
                                                "created_at",
                                                MissingValueInterpretation.NULL_VALUE))
                                .build());
    }

    @Test
    void rejectsAMissingInterpretationOrABlankColumn() {
        assertThatThrownBy(() -> DefaultStreamOptions.builder().missingValueInterpretation(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("missingValueInterpretation must not be null");
        assertThatThrownBy(() -> DefaultStreamOptions.builder().missingValueInterpretations(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("missingValueInterpretations must not be null");
        assertThatThrownBy(
                        () ->
                                DefaultStreamOptions.builder()
                                        .missingValueInterpretations(
                                                Collections.singletonMap(
                                                        " ",
                                                        MissingValueInterpretation.NULL_VALUE)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a missingValueInterpretations column name must not be blank");
        assertThatThrownBy(
                        () ->
                                DefaultStreamOptions.builder()
                                        .missingValueInterpretations(
                                                Collections.singletonMap("created_at", null)))
                .isInstanceOf(NullPointerException.class)
                .hasMessage(
                        "the missingValueInterpretations entry for column created_at must not be"
                                + " null");
        Map<String, MissingValueInterpretation> sameColumn = new LinkedHashMap<>();
        sameColumn.put("created_at", MissingValueInterpretation.NULL_VALUE);
        sameColumn.put("Created_At", MissingValueInterpretation.DEFAULT_VALUE);
        assertThatThrownBy(
                        () ->
                                DefaultStreamOptions.builder()
                                        .missingValueInterpretations(sameColumn))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "missingValueInterpretations names the columns created_at and Created_At,"
                                + " which BigQuery reads as one column");
        Map<String, MissingValueInterpretation> dottedI = new LinkedHashMap<>();
        dottedI.put("\u0130d", MissingValueInterpretation.NULL_VALUE);
        dottedI.put("i\u0307d", MissingValueInterpretation.DEFAULT_VALUE);
        assertThatThrownBy(
                        () -> DefaultStreamOptions.builder().missingValueInterpretations(dottedI))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("which BigQuery reads as one column");
    }
}
