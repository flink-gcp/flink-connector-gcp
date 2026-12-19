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

package io.github.flink.gcp.connector.bigquery.sink.fileloads;

import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.NoCredentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.storage.StorageOptions;
import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.bigquery.sink.WriteDisposition;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FileLoadsOptions}. */
class FileLoadsOptionsTest {

    @Test
    void defaultsAndRequiredStagingPath() {
        FileLoadsOptions options =
                FileLoadsOptions.builder().stagingPath("gs://bucket/prefix").build();

        assertThat(options.getStagingPath()).isEqualTo("gs://bucket/prefix");
        assertThat(options.getTempDataset()).isNull();
        assertThat(options.getWriteDisposition()).isEqualTo(WriteDisposition.WRITE_APPEND);
        assertThat(options.getMinCheckpointInterval()).isEqualTo(Duration.ofMinutes(2));
        // Asserted as a literal rather than against the constant, which would hold whatever the
        // constant became: this default is a measured value and moving it is a decision
        // (docs/adr/0070), so it should cost an edit here.
        assertThat(options.getMaxStagingFileBytes()).isEqualTo(16L * 1024 * 1024);
        // A literal for the same reason: the default is what every committable restored from an
        // older version is planned with.
        assertThat(options.getMaxLoadJobBytes()).isEqualTo(11L * 1024 * 1024 * 1024 * 1024);
        assertThat(options.getMaxOpenDestinations()).isEqualTo(16);
        assertThat(options.getMaxPendingFiles()).isEqualTo(10_000);
        assertThat(options.getDestinationIdleTimeout()).isEqualTo(Duration.ofMinutes(1));
        assertThat(options.getMaxSerializedRowBytes()).isEqualTo(15_000_000L);
        assertThat(options.getStagingFormat()).isEqualTo(StagingFormat.AVRO);
        assertThat(options.getParquetCompression()).isEqualTo(ParquetCompression.ZSTD);
        assertThat(options.getLoadJobPollInitialBackoff())
                .isEqualTo(FileLoadsOptions.DEFAULT_LOAD_JOB_POLL_INITIAL_BACKOFF);
        assertThat(options.getLoadJobPollMaxBackoff())
                .isEqualTo(FileLoadsOptions.DEFAULT_LOAD_JOB_POLL_MAX_BACKOFF);
        assertThat(options.getSchemaReconcileInitialBackoff())
                .isEqualTo(FileLoadsOptions.DEFAULT_SCHEMA_RECONCILE_INITIAL_BACKOFF);
        assertThat(options.getSchemaReconcileMaxBackoff())
                .isEqualTo(FileLoadsOptions.DEFAULT_SCHEMA_RECONCILE_MAX_BACKOFF);
        assertThat(options.getSchemaReconcileMaxAttempts())
                .isEqualTo(FileLoadsOptions.DEFAULT_SCHEMA_RECONCILE_MAX_ATTEMPTS);
        assertThat(options.getStagingRetryInitialDelay())
                .isEqualTo(FileLoadsOptions.DEFAULT_STAGING_RETRY_INITIAL_DELAY);
        assertThat(options.getStagingRetryDelayMultiplier())
                .isEqualTo(FileLoadsOptions.DEFAULT_STAGING_RETRY_DELAY_MULTIPLIER);
        assertThat(options.getStagingRetryMaxDelay())
                .isEqualTo(FileLoadsOptions.DEFAULT_STAGING_RETRY_MAX_DELAY);
        assertThat(options.getStagingRetryMaxAttempts())
                .isEqualTo(FileLoadsOptions.DEFAULT_STAGING_RETRY_MAX_ATTEMPTS);
        assertThat(options.getStagingRetryTotalTimeout())
                .isEqualTo(FileLoadsOptions.DEFAULT_STAGING_RETRY_TOTAL_TIMEOUT);
        assertThat(options.getStagingDeleteInitialBackoff())
                .isEqualTo(FileLoadsOptions.DEFAULT_STAGING_DELETE_INITIAL_BACKOFF);
        assertThat(options.getStagingDeleteMaxBackoff())
                .isEqualTo(FileLoadsOptions.DEFAULT_STAGING_DELETE_MAX_BACKOFF);
        assertThat(options.getStagingDeleteMaxAttempts())
                .isEqualTo(FileLoadsOptions.DEFAULT_STAGING_DELETE_MAX_ATTEMPTS);
    }

    /**
     * The staging retry defaults are pinned rather than inherited, so this fails when a library
     * update moves the client's own defaults, and the pinned values then need a decision.
     */
    @Test
    void theStagingRetryDefaultsAreTheCloudStorageClientsOwn() {
        RetrySettings library = ServiceOptions.getDefaultRetrySettings();

        assertThat(FileLoadsOptions.DEFAULT_STAGING_RETRY_INITIAL_DELAY)
                .isEqualTo(library.getInitialRetryDelayDuration());
        assertThat(FileLoadsOptions.DEFAULT_STAGING_RETRY_DELAY_MULTIPLIER)
                .isEqualTo(library.getRetryDelayMultiplier());
        assertThat(FileLoadsOptions.DEFAULT_STAGING_RETRY_MAX_DELAY)
                .isEqualTo(library.getMaxRetryDelayDuration());
        assertThat(FileLoadsOptions.DEFAULT_STAGING_RETRY_MAX_ATTEMPTS)
                .isEqualTo(library.getMaxAttempts());
        assertThat(FileLoadsOptions.DEFAULT_STAGING_RETRY_TOTAL_TIMEOUT)
                .isEqualTo(library.getTotalTimeoutDuration());
        // The Cloud Storage client starts from those defaults rather than from its own.
        assertThat(
                        StorageOptions.newBuilder()
                                .setProjectId("p")
                                .setCredentials(NoCredentials.getInstance())
                                .build()
                                .getRetrySettings())
                .isEqualTo(library);
    }

    @Test
    void rejectsInvalidStagingRetryKnobs() {
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .stagingRetryInitialDelay(Duration.ofNanos(500_000)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stagingRetryInitialDelay must be at least 1 millisecond");
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .stagingRetryInitialDelay(Duration.ofDays(365L * 300)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stagingRetryInitialDelay must be at most");
        assertThatThrownBy(() -> FileLoadsOptions.builder().stagingRetryDelayMultiplier(0.99))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stagingRetryDelayMultiplier must be at least 1.0");
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .stagingRetryMaxDelay(Duration.ofNanos(500_000)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stagingRetryMaxDelay must be at least 1 millisecond");
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .stagingRetryMaxDelay(Duration.ofDays(365L * 300)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stagingRetryMaxDelay must be at most");
        assertThatThrownBy(() -> FileLoadsOptions.builder().stagingRetryMaxAttempts(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stagingRetryMaxAttempts must be positive");
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .stagingRetryTotalTimeout(Duration.ofMillis(-1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stagingRetryTotalTimeout must not be negative");
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .stagingRetryTotalTimeout(
                                                Duration.ofSeconds(Long.MAX_VALUE)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "stagingRetryTotalTimeout must be convertible to milliseconds without"
                                + " overflow");
        assertThatThrownBy(
                        () ->
                                base().stagingRetryInitialDelay(Duration.ofSeconds(5))
                                        .stagingRetryMaxDelay(Duration.ofSeconds(1))
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("stagingRetryMaxDelay must be >= stagingRetryInitialDelay");
    }

    @Test
    void rejectsInvalidStagingDeleteKnobs() {
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .stagingDeleteInitialBackoff(Duration.ofNanos(500_000)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stagingDeleteInitialBackoff must be at least 1 millisecond");
        assertThatThrownBy(() -> FileLoadsOptions.builder().stagingDeleteMaxBackoff(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stagingDeleteMaxBackoff must be at least 1 millisecond");
        assertThatThrownBy(() -> FileLoadsOptions.builder().stagingDeleteMaxAttempts(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stagingDeleteMaxAttempts must be positive");
        assertThatThrownBy(
                        () ->
                                base().stagingDeleteInitialBackoff(Duration.ofSeconds(5))
                                        .stagingDeleteMaxBackoff(Duration.ofSeconds(1))
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "stagingDeleteMaxBackoff must be >= stagingDeleteInitialBackoff");
    }

    /**
     * The client compares the budget as a {@code Duration}, so a sub-millisecond one is kept as a
     * very short budget rather than refused or truncated to the zero that means no limit.
     */
    @Test
    void aSubMillisecondBudgetIsKeptAsAShortBudget() {
        assertThat(
                        base().stagingRetryTotalTimeout(Duration.ofNanos(500_000))
                                .build()
                                .getStagingRetryTotalTimeout())
                .isEqualTo(Duration.ofNanos(500_000));
    }

    /** The budget is never converted to nanoseconds, so it has no nanosecond ceiling. */
    @Test
    void aBudgetBeyondTheNanosecondRangeIsAccepted() {
        assertThat(
                        base().stagingRetryTotalTimeout(Duration.ofDays(365L * 300))
                                .build()
                                .getStagingRetryTotalTimeout())
                .isEqualTo(Duration.ofDays(365L * 300));
    }

    @Test
    void zeroIsAcceptedWhereTheClientGivesItAMeaning() {
        FileLoadsOptions options =
                base().stagingRetryInitialDelay(Duration.ZERO)
                        .stagingRetryMaxDelay(Duration.ZERO)
                        .stagingRetryTotalTimeout(Duration.ZERO)
                        .build();

        assertThat(options.getStagingRetryInitialDelay()).isZero();
        assertThat(options.getStagingRetryMaxDelay()).isZero();
        assertThat(options.getStagingRetryTotalTimeout()).isZero();
    }

    @Test
    void theLoadJobPollScheduleIsDerivedFromTheKnobsAndUnbounded() {
        RetrySchedule schedule =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket")
                        .loadJobPollInitialBackoff(Duration.ofSeconds(1))
                        .loadJobPollMaxBackoff(Duration.ofSeconds(4))
                        .build()
                        .toLoadJobPollSchedule();

        // No attempt cap to configure: a batch load may legitimately run for hours.
        assertThat(schedule.maxAttempts()).isEqualTo(Integer.MAX_VALUE);
        assertThat(schedule.jitterRatio()).isEqualTo(RetrySchedule.DEFAULT_JITTER_RATIO);
        assertThat(schedule.backoffMs(1)).isBetween(750L, 1250L);
        assertThat(schedule.backoffMs(2)).isBetween(1500L, 2500L);
    }

    @Test
    void anUnsetLoadJobPollCapIsRaisedToALongerInitialBackoff() {
        // An initial backoff set alone between the 5 s default cap and the earlier 30 s one must
        // still build (#2441); a cap that is set stays as set, and a shorter one is rejected.
        assertThat(
                        base().loadJobPollInitialBackoff(Duration.ofSeconds(10))
                                .build()
                                .getLoadJobPollMaxBackoff())
                .isEqualTo(Duration.ofSeconds(10));
        assertThat(
                        base().loadJobPollInitialBackoff(Duration.ofSeconds(2))
                                .build()
                                .getLoadJobPollMaxBackoff())
                .isEqualTo(FileLoadsOptions.DEFAULT_LOAD_JOB_POLL_MAX_BACKOFF);
        assertThat(
                        base().loadJobPollInitialBackoff(Duration.ofSeconds(10))
                                .loadJobPollMaxBackoff(Duration.ofSeconds(20))
                                .build()
                                .getLoadJobPollMaxBackoff())
                .isEqualTo(Duration.ofSeconds(20));
        assertThatThrownBy(
                        () ->
                                base().loadJobPollInitialBackoff(Duration.ofSeconds(10))
                                        .loadJobPollMaxBackoff(Duration.ofSeconds(5))
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("loadJobPollMaxBackoff must be >= loadJobPollInitialBackoff");
    }

    @Test
    void theSchemaReconcileScheduleIsDerivedFromTheKnobs() {
        RetrySchedule schedule =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket")
                        .schemaReconcileInitialBackoff(Duration.ofSeconds(1))
                        .schemaReconcileMaxBackoff(Duration.ofSeconds(4))
                        .schemaReconcileMaxAttempts(3)
                        .build()
                        .toSchemaReconcileSchedule();

        assertThat(schedule.maxAttempts()).isEqualTo(3);
        assertThat(schedule.jitterRatio()).isEqualTo(RetrySchedule.DEFAULT_JITTER_RATIO);
        assertThat(schedule.backoffMs(1)).isBetween(750L, 1250L);
        assertThat(schedule.backoffMs(2)).isBetween(1500L, 2500L);
    }

    @Test
    void theStagingDeleteScheduleIsDerivedFromTheKnobs() {
        RetrySchedule schedule =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket")
                        .stagingDeleteInitialBackoff(Duration.ofSeconds(2))
                        .stagingDeleteMaxBackoff(Duration.ofSeconds(5))
                        .stagingDeleteMaxAttempts(4)
                        .build()
                        .toStagingDeleteSchedule();

        assertThat(schedule.maxAttempts()).isEqualTo(4);
        assertThat(schedule.jitterRatio()).isEqualTo(RetrySchedule.DEFAULT_JITTER_RATIO);
        assertThat(schedule.backoffMs(1)).isBetween(1500L, 2500L);
        assertThat(schedule.backoffMs(3)).isBetween(3750L, 6250L);
    }

    @Test
    void rejectsInvalidScheduleKnobs() {
        assertThatThrownBy(
                        () -> FileLoadsOptions.builder().loadJobPollInitialBackoff(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("loadJobPollInitialBackoff");
        assertThatThrownBy(() -> FileLoadsOptions.builder().schemaReconcileMaxAttempts(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("schemaReconcileMaxAttempts");
        assertThatThrownBy(() -> FileLoadsOptions.builder().schemaReconcileMaxBackoff(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> FileLoadsOptions.builder().loadJobPollMaxBackoff(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("loadJobPollMaxBackoff");
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .schemaReconcileInitialBackoff(Duration.ofNanos(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("schemaReconcileInitialBackoff");
        // Sub-millisecond durations truncate to a zero the schedule rejects at first commit, so
        // they are rejected here instead.
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .loadJobPollInitialBackoff(Duration.ofNanos(500_000)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at least 1 millisecond");
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .stagingPath("gs://bucket")
                                        .loadJobPollInitialBackoff(Duration.ofSeconds(5))
                                        .loadJobPollMaxBackoff(Duration.ofSeconds(1))
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("loadJobPollMaxBackoff");
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .stagingPath("gs://bucket")
                                        .schemaReconcileInitialBackoff(Duration.ofSeconds(5))
                                        .schemaReconcileMaxBackoff(Duration.ofSeconds(1))
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("schemaReconcileMaxBackoff");
    }

    /**
     * One knob at a time, so dropping any single field from {@code equals}/{@code hashCode} fails
     * here — and every new knob appears in {@code toString}, the operator-facing dump.
     */
    @Test
    void equalsAndToStringCoverEachScheduleKnob() {
        FileLoadsOptions defaults = FileLoadsOptions.builder().stagingPath("gs://bucket").build();

        assertThat(base().loadJobPollInitialBackoff(Duration.ofMillis(1)).build())
                .isNotEqualTo(defaults);
        assertThat(base().loadJobPollMaxBackoff(Duration.ofMinutes(1)).build())
                .isNotEqualTo(defaults);
        assertThat(base().schemaReconcileInitialBackoff(Duration.ofMillis(1)).build())
                .isNotEqualTo(defaults);
        assertThat(base().schemaReconcileMaxBackoff(Duration.ofMinutes(1)).build())
                .isNotEqualTo(defaults);
        assertThat(base().schemaReconcileMaxAttempts(3).build()).isNotEqualTo(defaults);
        assertThat(base().stagingRetryInitialDelay(Duration.ofMillis(500)).build())
                .isNotEqualTo(defaults);
        assertThat(base().stagingRetryDelayMultiplier(1.5).build()).isNotEqualTo(defaults);
        assertThat(base().stagingRetryMaxDelay(Duration.ofSeconds(10)).build())
                .isNotEqualTo(defaults);
        assertThat(base().stagingRetryMaxAttempts(3).build()).isNotEqualTo(defaults);
        assertThat(base().stagingRetryTotalTimeout(Duration.ofMinutes(5)).build())
                .isNotEqualTo(defaults);
        assertThat(base().stagingRetryMaxAttempts(3).build().hashCode())
                .isNotEqualTo(defaults.hashCode());
        assertThat(base().stagingDeleteInitialBackoff(Duration.ofMillis(500)).build())
                .isNotEqualTo(defaults);
        assertThat(base().stagingDeleteMaxBackoff(Duration.ofSeconds(10)).build())
                .isNotEqualTo(defaults);
        assertThat(base().stagingDeleteMaxAttempts(3).build()).isNotEqualTo(defaults);
        assertThat(base().stagingDeleteMaxAttempts(3).build().hashCode())
                .isNotEqualTo(defaults.hashCode());
        assertThat(base().maxOpenDestinations(8).build()).isNotEqualTo(defaults);
        assertThat(base().maxPendingFiles(20_000).build()).isNotEqualTo(defaults);
        assertThat(base().maxConcurrentCheckpointFinalizations(4).build()).isNotEqualTo(defaults);
        assertThat(base().maxConcurrentDestinations(4).build()).isNotEqualTo(defaults);
        assertThat(base().maxConcurrentStagingDeleteBatches(4).build()).isNotEqualTo(defaults);
        assertThat(base().maxConcurrentStagingDeleteBatches(8).build()).isEqualTo(defaults);
        assertThat(base().backgroundStagingDeleteEnabled(true).build()).isNotEqualTo(defaults);
        assertThat(base().backgroundStagingDeleteEnabled(false).build()).isEqualTo(defaults);
        assertThat(base().stagingUploadChunkBytes(8L * 1024 * 1024).build()).isNotEqualTo(defaults);
        assertThat(base().backgroundStagingUploadEnabled(false).build()).isNotEqualTo(defaults);
        assertThat(base().backgroundStagingUploadEnabled(true).build()).isEqualTo(defaults);
        assertThat(
                        base().backgroundStagingUploadEnabled(true)
                                .maxInFlightUploadOperations(3)
                                .build())
                .isNotEqualTo(base().backgroundStagingUploadEnabled(true).build());
        assertThat(base().destinationIdleTimeout(Duration.ofSeconds(30)).build())
                .isNotEqualTo(defaults);
        assertThat(base().maxSerializedRowBytes(12_000_000).build()).isNotEqualTo(defaults);
        FileLoadsOptions regional =
                base().stagingEndpoint("storage.us-central1.rep.googleapis.com").build();
        assertThat(regional).isNotEqualTo(defaults);
        // Two spellings of one endpoint are one value, in equals and in hashCode alike.
        assertThat(regional)
                .isEqualTo(
                        base().stagingEndpoint("https://storage.us-central1.rep.googleapis.com:443")
                                .build())
                .hasSameHashCodeAs(
                        base().stagingEndpoint("storage.us-central1.rep.googleapis.com:443")
                                .build());
        assertThat(regional.toString())
                .contains("stagingEndpoint=storage.us-central1.rep.googleapis.com:443");

        assertThat(defaults.toString())
                // The enum renders its DDL spelling here, which is the whole visible cost of
                // WriteDisposition.toString(); nothing parses this string, but nothing pinned the
                // rendering either.
                .contains("writeDisposition=write-append")
                .contains("loadJobPollInitialBackoff=PT1S")
                .contains("loadJobPollMaxBackoff=PT5S")
                .contains("schemaReconcileInitialBackoff=PT0.5S")
                .contains("schemaReconcileMaxBackoff=PT10S")
                .contains("schemaReconcileMaxAttempts=10")
                .contains("stagingRetryInitialDelay=PT1S")
                .contains("stagingRetryDelayMultiplier=2.0")
                .contains("stagingRetryMaxDelay=PT32S")
                .contains("stagingRetryMaxAttempts=6")
                .contains("stagingRetryTotalTimeout=PT50S")
                .contains("stagingDeleteInitialBackoff=PT1S")
                .contains("stagingDeleteMaxBackoff=PT32S")
                .contains("stagingDeleteMaxAttempts=6")
                .contains("maxStagingFileBytes=16777216")
                .contains("maxLoadJobBytes=12094627905536")
                .contains("maxOpenDestinations=16")
                .contains("maxPendingFiles=10000")
                .contains("maxConcurrentCheckpointFinalizations=1")
                .contains("stagingUploadChunkBytes=4194304")
                .contains("backgroundStagingUploadEnabled=true")
                .contains("maxInFlightUploadOperations=2")
                .contains("maxConcurrentDestinations=8")
                .contains("maxConcurrentStagingDeleteBatches=8")
                .contains("backgroundStagingDeleteEnabled=false")
                .contains("destinationIdleTimeout=PT1M")
                .contains("maxSerializedRowBytes=15000000");
    }

    private static FileLoadsOptions.Builder base() {
        return FileLoadsOptions.builder().stagingPath("gs://bucket");
    }

    @Test
    void minCheckpointIntervalOverrideIsKept() {
        FileLoadsOptions options =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket")
                        .minCheckpointInterval(Duration.ofSeconds(30))
                        .build();

        assertThat(options.getMinCheckpointInterval()).isEqualTo(Duration.ofSeconds(30));
    }

    @Test
    void maxStagingFileBytesOverrideIsKept() {
        FileLoadsOptions options =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket")
                        .maxStagingFileBytes(64L * 1024 * 1024)
                        .build();

        assertThat(options.getMaxStagingFileBytes()).isEqualTo(64L * 1024 * 1024);
    }

    @Test
    void maxLoadJobBytesAcceptsItsBoundsAndRejectsBeyondThem() {
        long gib = 1L << 30;
        long tib = 1L << 40;
        assertThat(base().maxLoadJobBytes(gib).build().getMaxLoadJobBytes()).isEqualTo(gib);
        assertThat(base().maxLoadJobBytes(11 * tib).build().getMaxLoadJobBytes())
                .isEqualTo(11 * tib);

        assertThatThrownBy(() -> base().maxLoadJobBytes(gib - 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxLoadJobBytes must be at least 1073741824 (1 GiB)");
        assertThatThrownBy(() -> base().maxLoadJobBytes(11 * tib + 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxLoadJobBytes must be at most 12094627905536 (11 TiB)");
    }

    @Test
    void rejectsNonPositiveMaxStagingFileBytes() {
        assertThatThrownBy(() -> FileLoadsOptions.builder().maxStagingFileBytes(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxStagingFileBytes");
        assertThatThrownBy(() -> FileLoadsOptions.builder().maxStagingFileBytes(-1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void destinationLifecycleOverridesAreKept() {
        FileLoadsOptions options =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket")
                        .maxOpenDestinations(8)
                        .maxPendingFiles(5000)
                        .maxConcurrentCheckpointFinalizations(4)
                        .maxConcurrentDestinations(4)
                        .destinationIdleTimeout(Duration.ofSeconds(30))
                        .maxSerializedRowBytes(12_000_000)
                        .build();

        assertThat(options.getMaxOpenDestinations()).isEqualTo(8);
        assertThat(options.getMaxPendingFiles()).isEqualTo(5000);
        assertThat(options.getMaxConcurrentCheckpointFinalizations()).isEqualTo(4);
        assertThat(options.getMaxConcurrentDestinations()).isEqualTo(4);
        assertThat(options.getDestinationIdleTimeout()).isEqualTo(Duration.ofSeconds(30));
        assertThat(options.getMaxSerializedRowBytes()).isEqualTo(12_000_000);
    }

    @Test
    void stagingUploadOptionsAreKeptAndBounded() {
        FileLoadsOptions defaults = base().build();
        assertThat(defaults.isBackgroundStagingUploadEnabled()).isTrue();
        assertThat(defaults.getMaxInFlightUploadOperations()).isEqualTo(2);
        assertThat(base().maxInFlightUploadOperations(3).build().getMaxInFlightUploadOperations())
                .isEqualTo(3);
        FileLoadsOptions options =
                base().stagingUploadChunkBytes(256L * 1024)
                        .backgroundStagingUploadEnabled(true)
                        .maxInFlightUploadOperations(1)
                        .build();
        assertThat(options.getStagingUploadChunkBytes()).isEqualTo(256L * 1024);
        assertThat(options.isBackgroundStagingUploadEnabled()).isTrue();
        assertThat(options.getMaxInFlightUploadOperations()).isOne();

        // The largest multiple of 256 KiB that the storage client's int chunk size can hold.
        long largest = 2L * 1024 * 1024 * 1024 - 256L * 1024;
        assertThat(base().stagingUploadChunkBytes(largest).build().getStagingUploadChunkBytes())
                .isEqualTo(largest);
        assertThatThrownBy(() -> base().stagingUploadChunkBytes(largest + 256L * 1024))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stagingUploadChunkBytes must be at most " + largest);
        // The client would silently round these up, so the writer's buffers would not match.
        assertThatThrownBy(() -> base().stagingUploadChunkBytes(4L * 1024 * 1024 + 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stagingUploadChunkBytes must be a positive multiple of");
        assertThatThrownBy(() -> base().stagingUploadChunkBytes(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stagingUploadChunkBytes must be a positive multiple of");
        // Deliberately uncapped: the value adds no thread or client, only payload heap (ADR-0195).
        assertThat(
                        base().backgroundStagingUploadEnabled(true)
                                .maxInFlightUploadOperations(Integer.MAX_VALUE)
                                .build()
                                .getMaxInFlightUploadOperations())
                .isEqualTo(Integer.MAX_VALUE);
        assertThatThrownBy(() -> base().maxInFlightUploadOperations(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxInFlightUploadOperations must be positive");
        // A depth with the uploader off would be silently ignored, so it is refused, in either
        // setter order; the explicit default 2 included.
        assertThatThrownBy(
                        () ->
                                base().maxInFlightUploadOperations(2)
                                        .backgroundStagingUploadEnabled(false)
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "maxInFlightUploadOperations is only accepted with"
                                + " backgroundStagingUploadEnabled(true)");
        assertThatThrownBy(
                        () ->
                                base().backgroundStagingUploadEnabled(true)
                                        .maxInFlightUploadOperations(2)
                                        .backgroundStagingUploadEnabled(false)
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("maxInFlightUploadOperations is only accepted with");
        assertThat(
                        base().maxInFlightUploadOperations(3)
                                .backgroundStagingUploadEnabled(true)
                                .build()
                                .getMaxInFlightUploadOperations())
                .isEqualTo(3);
    }

    @Test
    void rejectsInvalidDestinationLifecycleOptions() {
        assertThat(
                        base().maxConcurrentCheckpointFinalizations(1)
                                .build()
                                .getMaxConcurrentCheckpointFinalizations())
                .isOne();
        assertThat(
                        base().maxConcurrentCheckpointFinalizations(8)
                                .build()
                                .getMaxConcurrentCheckpointFinalizations())
                .isEqualTo(8);
        assertThat(base().maxConcurrentDestinations(1).build().getMaxConcurrentDestinations())
                .isOne();
        assertThat(base().maxConcurrentDestinations(64).build().getMaxConcurrentDestinations())
                .isEqualTo(64);
        assertThatThrownBy(() -> FileLoadsOptions.builder().maxOpenDestinations(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxOpenDestinations");
        assertThatThrownBy(() -> FileLoadsOptions.builder().maxPendingFiles(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxPendingFiles");
        assertThatThrownBy(() -> FileLoadsOptions.builder().maxConcurrentCheckpointFinalizations(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxConcurrentCheckpointFinalizations");
        assertThatThrownBy(() -> FileLoadsOptions.builder().maxConcurrentCheckpointFinalizations(9))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at most 8");
        assertThatThrownBy(() -> FileLoadsOptions.builder().maxConcurrentDestinations(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxConcurrentDestinations");
        assertThatThrownBy(() -> FileLoadsOptions.builder().maxConcurrentDestinations(65))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at most 64");
        assertThat(
                        base().maxConcurrentStagingDeleteBatches(1)
                                .build()
                                .getMaxConcurrentStagingDeleteBatches())
                .isOne();
        assertThat(
                        base().maxConcurrentStagingDeleteBatches(64)
                                .build()
                                .getMaxConcurrentStagingDeleteBatches())
                .isEqualTo(64);
        assertThatThrownBy(() -> FileLoadsOptions.builder().maxConcurrentStagingDeleteBatches(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxConcurrentStagingDeleteBatches must be positive");
        assertThatThrownBy(() -> FileLoadsOptions.builder().maxConcurrentStagingDeleteBatches(65))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxConcurrentStagingDeleteBatches must be at most 64");
        assertThatThrownBy(() -> FileLoadsOptions.builder().destinationIdleTimeout(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("destinationIdleTimeout");
        assertThatThrownBy(() -> FileLoadsOptions.builder().destinationIdleTimeout(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> FileLoadsOptions.builder().maxSerializedRowBytes(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxSerializedRowBytes");
    }

    @Test
    void parquetCompressionIsRejectedUnderAvro() {
        // Rejected rather than ignored: a configuration that says "compress Parquet" on an Avro
        // sink has said something contradictory, and silently dropping it is worse than failing.
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .stagingPath("gs://bucket")
                                        .parquetCompression(ParquetCompression.NONE)
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("parquetCompression")
                .hasMessageContaining("PARQUET");
    }

    @Test
    void stagingCodecDefaultsAreZstandardAtItsDefaultLevel() {
        FileLoadsOptions options = base().build();

        assertThat(options.getAvroCompression()).isEqualTo(AvroCompression.ZSTD);
        assertThat(options.getZstdLevel()).isEqualTo(3);
        assertThat(options.toString()).contains("avroCompression=zstd").contains("zstdLevel=3");
        assertThat(base().zstdLevel(-3).build()).isNotEqualTo(options);
        assertThat(base().avroCompression(AvroCompression.NONE).build()).isNotEqualTo(options);
    }

    @Test
    void theLowestLevelIsTheBundledZstandardsFastest() {
        // A zstd-jni bump that moves its range fails here rather than clamping silently.
        assertThat(FileLoadsOptions.MIN_ZSTD_LEVEL)
                .isEqualTo(com.github.luben.zstd.Zstd.minCompressionLevel());
        assertThat(FileLoadsOptions.MAX_ZSTD_LEVEL)
                .isLessThan(com.github.luben.zstd.Zstd.maxCompressionLevel());
    }

    @Test
    void zstdLevelAcceptsTheRangeBelowUltraExceptZero() {
        for (int level :
                new int[] {
                    FileLoadsOptions.MIN_ZSTD_LEVEL, -3, -1, 1, 19, FileLoadsOptions.MAX_ZSTD_LEVEL
                }) {
            assertThat(base().zstdLevel(level).build().getZstdLevel()).isEqualTo(level);
        }
        for (int level :
                new int[] {
                    FileLoadsOptions.MIN_ZSTD_LEVEL - 1, 0, FileLoadsOptions.MAX_ZSTD_LEVEL + 1, 22
                }) {
            assertThatThrownBy(() -> FileLoadsOptions.builder().zstdLevel(level))
                    .as("level %s", level)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("zstdLevel must be from");
        }
    }

    @Test
    void avroCompressionIsRejectedUnderParquet() {
        // Every value, the default included: setting it at all is what the rule refuses.
        for (AvroCompression codec : AvroCompression.values()) {
            assertThatThrownBy(
                            () ->
                                    base().stagingFormat(StagingFormat.PARQUET)
                                            .avroCompression(codec)
                                            .build())
                    .as("%s", codec)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageStartingWith(
                            "avroCompression is only accepted with stagingFormat(AVRO)");
        }
    }

    @Test
    void zstdLevelIsRejectedWhenTheSelectedCodecIsNone() {
        assertThatThrownBy(() -> base().avroCompression(AvroCompression.NONE).zstdLevel(5).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("zstdLevel")
                .hasMessageContaining("AVRO staging codec is NONE");
        assertThatThrownBy(
                        () ->
                                base().stagingFormat(StagingFormat.PARQUET)
                                        .parquetCompression(ParquetCompression.NONE)
                                        .zstdLevel(5)
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("PARQUET staging codec is NONE");
        // The level is about the format in use, not about a codec of the other one.
        assertThat(base().stagingFormat(StagingFormat.PARQUET).zstdLevel(5).build().getZstdLevel())
                .isEqualTo(5);
    }

    @Test
    void parquetCompressionIsAcceptedUnderParquet() {
        // The success side the #289 lesson asks for: a rule that only ever rejects could be
        // rejecting for the wrong reason.
        FileLoadsOptions options =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket")
                        .stagingFormat(StagingFormat.PARQUET)
                        .parquetCompression(ParquetCompression.NONE)
                        .build();

        assertThat(options.getStagingFormat()).isEqualTo(StagingFormat.PARQUET);
        assertThat(options.getParquetCompression()).isEqualTo(ParquetCompression.NONE);
    }

    @Test
    void parquetIsAcceptedBecauseTheDependenciesAreOnTheTestClasspath() {
        // The classpath probe in build() passes here — parquet-avro and hadoop-common are
        // `provided`, which Maven puts on the test classpath. That is what makes this assertion
        // meaningful rather than vacuous: the probe runs, and it succeeds.
        assertThat(
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket")
                                .stagingFormat(StagingFormat.PARQUET)
                                .build()
                                .getStagingFormat())
                .isEqualTo(StagingFormat.PARQUET);
    }

    @Test
    void rejectsNonPositiveMinCheckpointInterval() {
        assertThatThrownBy(() -> FileLoadsOptions.builder().minCheckpointInterval(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("minCheckpointInterval");
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .minCheckpointInterval(Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FileLoadsOptions.builder().minCheckpointInterval(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void stripsTrailingSlashFromStagingPath() {
        assertThat(FileLoadsOptions.builder().stagingPath("gs://bucket/").build().getStagingPath())
                .isEqualTo("gs://bucket");
        assertThat(
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/a/b/")
                                .build()
                                .getStagingPath())
                .isEqualTo("gs://bucket/a/b");
    }

    @Test
    void acceptsBucketOnlyStagingPath() {
        assertThat(FileLoadsOptions.builder().stagingPath("gs://bucket").build().getStagingPath())
                .isEqualTo("gs://bucket");
    }

    @Test
    void rejectsInvalidStagingPath() {
        assertThatThrownBy(() -> FileLoadsOptions.builder().stagingPath("s3://bucket"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("gs://");
        assertThatThrownBy(() -> FileLoadsOptions.builder().stagingPath("gs://"))
                .isInstanceOf(IllegalArgumentException.class);
        // The GCS client and load jobs only accept a lowercase scheme.
        assertThatThrownBy(() -> FileLoadsOptions.builder().stagingPath("GS://bucket"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FileLoadsOptions.builder().stagingPath(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void requiresStagingPath() {
        assertThatThrownBy(() -> FileLoadsOptions.builder().build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("stagingPath");
    }

    @Test
    void pendingFileLimitMustCoverTheOpenDestinationLimit() {
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .stagingPath("gs://bucket")
                                        .maxOpenDestinations(3)
                                        .maxPendingFiles(2)
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("maxPendingFiles must be >= maxOpenDestinations");
    }

    @Test
    void overridesAreKept() {
        FileLoadsOptions options =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket")
                        .tempDataset("temp_dataset")
                        .writeDisposition(WriteDisposition.WRITE_TRUNCATE_DATA)
                        .build();

        assertThat(options.getTempDataset()).isEqualTo("temp_dataset");
        assertThat(options.getWriteDisposition()).isEqualTo(WriteDisposition.WRITE_TRUNCATE_DATA);
    }

    @Test
    void tempTableExpirationDefaultsToADayAndKeepsAnOverride() {
        assertThat(base().build().getTempTableExpiration()).isEqualTo(Duration.ofDays(1));
        FileLoadsOptions options = base().tempTableExpiration(Duration.ofHours(1)).build();

        assertThat(options.getTempTableExpiration()).isEqualTo(Duration.ofHours(1));
        assertThat(options).isNotEqualTo(base().build());
        assertThat(options.toString()).contains("tempTableExpiration=PT1H");
    }

    @Test
    void rejectsATempTableExpirationOutsideItsBounds() {
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .tempTableExpiration(Duration.ofMinutes(59)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("tempTableExpiration must be at least 1 hour");
        assertThatThrownBy(
                        () ->
                                FileLoadsOptions.builder()
                                        .tempTableExpiration(
                                                Duration.ofNanos(Long.MAX_VALUE).plusNanos(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("tempTableExpiration");
        assertThatThrownBy(() -> FileLoadsOptions.builder().tempTableExpiration(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void rejectsBlankTempDataset() {
        assertThatThrownBy(() -> FileLoadsOptions.builder().tempDataset(" "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("tempDataset");
    }

    @Test
    void equalsAndHashCode() {
        FileLoadsOptions a = FileLoadsOptions.builder().stagingPath("gs://bucket").build();
        FileLoadsOptions b = FileLoadsOptions.builder().stagingPath("gs://bucket/").build();
        FileLoadsOptions c =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket")
                        .tempDataset("temp_dataset")
                        .build();
        FileLoadsOptions d =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket")
                        .minCheckpointInterval(Duration.ofMinutes(10))
                        .build();

        FileLoadsOptions e =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket")
                        .perDestinationMetrics(true)
                        .build();
        FileLoadsOptions f =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket")
                        .maxStagingFileBytes(64L * 1024 * 1024)
                        .build();
        FileLoadsOptions g =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket")
                        .maxPendingFiles(20_000)
                        .build();
        FileLoadsOptions h =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket")
                        .maxLoadJobBytes(4L << 30)
                        .build();

        assertThat(a).isEqualTo(b).hasSameHashCodeAs(b);
        assertThat(a).isNotEqualTo(c);
        assertThat(a).isNotEqualTo(d);
        assertThat(a).isNotEqualTo(e);
        assertThat(a).isNotEqualTo(f);
        assertThat(a).isNotEqualTo(g);
        assertThat(a).isNotEqualTo(h);
        assertThat(a.hashCode()).isNotEqualTo(h.hashCode());
    }
}
