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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.Public;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.options.OptionChecks;
import io.github.flink.gcp.connector.base.options.ResourceNames;
import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySinkBuilder;
import io.github.flink.gcp.connector.bigquery.sink.WriteDisposition;
import io.github.flink.gcp.connector.bigquery.sink.WriteMethod;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.time.Duration;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Options specific to {@link WriteMethod#FILE_LOADS}: where staging files go on Cloud Storage, how
 * loaded rows land in tables that already hold data, where oversized loads stage their temporary
 * tables, how checkpoint-triggered loads are paced in streaming execution, and the three schedules
 * the committer backs off on.
 *
 * <p>The three schedules pace different things. {@code loadJobPoll*} is how often a submitted load
 * or copy job's completion is checked — the caller's own {@code jobs.get} rate and how promptly a
 * finished job is noticed — and has deliberately <b>no attempt cap</b>: batch loads may
 * legitimately run for hours, and bounding the polling would fail a load that was progressing
 * normally. Overall timeouts are the Flink job's to enforce.
 *
 * <p>{@code schemaReconcile*} is the budget for losing an etag race while reconciling a destination
 * table's schema. Those races do <b>not</b> come from this job's destination parallelism: the
 * committer runs one task per distinct table, so the same table is never reconciled by two of its
 * workers. They come from anything else updating the same table at the same time: a second Flink
 * job, a Storage Write API sink writing the same destination, or external tooling.
 *
 * <p>{@code stagingDelete*} is the budget for retrying the deletion of a staged file that failed
 * transiently after a commit. It is the committer's own, apart from the {@code stagingRetry*}
 * settings of the Cloud Storage client's upload calls, because the two failures cost different
 * things: an upload that outlasts its retries fails the task, while a deletion that outlasts its
 * retries leaves its file to the bucket's lifecycle rule, and a synchronous deletion holds the
 * commit back while it retries.
 *
 * <p>Set via {@link BigQuerySinkBuilder#fileLoadsOptions(FileLoadsOptions)}; required when building
 * a {@code FILE_LOADS} sink and rejected for every other write method.
 *
 * <p>The staging path should point at a bucket dedicated to load staging — separate from
 * checkpoint/savepoint storage — with a lifecycle rule that expires stale objects, and with soft
 * delete disabled, since a soft-deleted staged file is still charged for its retention period.
 * Staged files are deleted best-effort only after every destination load and temporary-table
 * cleanup complete normally. They are deliberately kept after a load failure or cleanup
 * interruption so a Flink restart can retry deterministically, so orphaned objects can accumulate
 * without a lifecycle rule.
 *
 * <p>Instances are immutable and serializable.
 */
@Public
public final class FileLoadsOptions implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * {@code gs://bucket} or {@code gs://bucket/prefix} (bucket naming checked by GCS itself). The
     * scheme is case-sensitive: the GCS client and BigQuery load jobs only accept lowercase {@code
     * gs://}.
     */
    private static final Pattern STAGING_PATH_PATTERN = Pattern.compile("gs://[^/]+(/.+)?");

    /**
     * Default for {@link Builder#minCheckpointInterval(Duration)}. Two minutes keeps a sustained
     * streaming job at 720 destination-table modifications per day, safely under the 1,500 limit
     * for standard tables.
     */
    public static final Duration DEFAULT_MIN_CHECKPOINT_INTERVAL = Duration.ofMinutes(2);

    /** Default for {@link Builder#loadJobPollInitialBackoff(Duration)}. */
    public static final Duration DEFAULT_LOAD_JOB_POLL_INITIAL_BACKOFF = Duration.ofSeconds(1);

    /**
     * Default for {@link Builder#loadJobPollMaxBackoff(Duration)}, unless the initial backoff is
     * longer. Five seconds, rather than the 30 s of earlier releases, can let a commit notice a
     * finished job sooner, at the cost of more {@code jobs.get} calls while a long job runs.
     */
    public static final Duration DEFAULT_LOAD_JOB_POLL_MAX_BACKOFF = Duration.ofSeconds(5);

    /** Default for {@link Builder#schemaReconcileInitialBackoff(Duration)}. */
    public static final Duration DEFAULT_SCHEMA_RECONCILE_INITIAL_BACKOFF = Duration.ofMillis(500);

    /** Default for {@link Builder#schemaReconcileMaxBackoff(Duration)}. */
    public static final Duration DEFAULT_SCHEMA_RECONCILE_MAX_BACKOFF = Duration.ofSeconds(10);

    /** Default for {@link Builder#schemaReconcileMaxAttempts(int)}. */
    public static final int DEFAULT_SCHEMA_RECONCILE_MAX_ATTEMPTS = 10;

    /**
     * Default for {@link Builder#stagingRetryInitialDelay(Duration)}. Each of the five {@code
     * DEFAULT_STAGING_RETRY_*} constants is the Cloud Storage client's own default, read from
     * {@code ServiceOptions.getDefaultRetrySettings()}. They are pinned here rather than inherited,
     * so a later library default does not silently change how long an upload rides out a Cloud
     * Storage outage.
     */
    public static final Duration DEFAULT_STAGING_RETRY_INITIAL_DELAY = Duration.ofSeconds(1);

    /** Default for {@link Builder#stagingRetryDelayMultiplier(double)}. */
    public static final double DEFAULT_STAGING_RETRY_DELAY_MULTIPLIER = 2.0;

    /** Default for {@link Builder#stagingRetryMaxDelay(Duration)}. */
    public static final Duration DEFAULT_STAGING_RETRY_MAX_DELAY = Duration.ofSeconds(32);

    /** Default for {@link Builder#stagingRetryMaxAttempts(int)}. */
    public static final int DEFAULT_STAGING_RETRY_MAX_ATTEMPTS = 6;

    /** Default for {@link Builder#stagingRetryTotalTimeout(Duration)}. */
    public static final Duration DEFAULT_STAGING_RETRY_TOTAL_TIMEOUT = Duration.ofSeconds(50);

    /**
     * Default for {@link Builder#stagingDeleteInitialBackoff(Duration)}. With the three {@code
     * DEFAULT_STAGING_DELETE_*} constants, a delete batch whose files keep failing backs off for
     * about 31 s in all, 1, 2, 4, 8 and 16 s on average before its five retries, before its files
     * are left to the staging bucket's lifecycle rule.
     */
    public static final Duration DEFAULT_STAGING_DELETE_INITIAL_BACKOFF = Duration.ofSeconds(1);

    /** Default for {@link Builder#stagingDeleteMaxBackoff(Duration)}. */
    public static final Duration DEFAULT_STAGING_DELETE_MAX_BACKOFF = Duration.ofSeconds(32);

    /** Default for {@link Builder#stagingDeleteMaxAttempts(int)}. */
    public static final int DEFAULT_STAGING_DELETE_MAX_ATTEMPTS = 6;

    /**
     * Default for {@link Builder#maxStagingFileBytes(long)}: 16 MiB, chosen from measured load
     * throughput rather than from the URI arithmetic alone that chose its 1.5 GiB predecessor.
     *
     * <p>Measured against real BigQuery on 2026-08-08 — 769 MiB staged as Avro, seven loads per
     * point, configurations interleaved — load duration against staging file size is a basin with a
     * floor near 8 MiB and steep sides: 2 MiB took 15.0 s, 4 MiB 9.7 s, 8 MiB 8.3 s, 16 MiB 9.3 s,
     * 32 MiB 11.1 s and 128 MiB 16.9 s. So smaller is <em>not</em> monotonically better, and any
     * change to this value needs a floor as well as a ceiling.
     *
     * <p>16 MiB rather than the measured optimum because of what the value trades against: a load
     * job takes at most 10,000 source URIs, so this size sets how much of one destination goes
     * through a single load job before the temporary-table plus copy path is needed — ~156 GiB
     * here, ~78 GiB at 8 MiB, ~14.6 TiB at the 1.5 GiB this replaces. Twice the headroom costs 12%
     * of load time.
     *
     * <p>The threshold only fires where a subtask writes more than it to one destination between
     * commits. At high parallelism a checkpoint's data divided by the subtask count is already
     * inside the band, and this value never applies.
     */
    public static final long DEFAULT_MAX_STAGING_FILE_BYTES = 16L * 1024 * 1024;

    /** Default for {@link Builder#maxLoadJobBytes(long)}: 11 TiB, the most it accepts. */
    public static final long DEFAULT_MAX_LOAD_JOB_BYTES = 11L << 40;

    // The least maxLoadJobBytes accepts. Measured against real BigQuery on 2026-12-10 (#2429): even
    // the fastest 1 GiB load of a commit still ran 8-12 s in the shared slot pool, and the commit
    // creates every temporary table and submits every load one after another, about 0.3 s and
    // 0.4 s each, so a smaller budget adds jobs that cost more than they gain.
    private static final long MIN_LOAD_JOB_BYTES = 1L << 30;

    // The most maxLoadJobBytes accepts: a margin under BigQuery's 15 TB limit on one load job's
    // input.
    private static final long MAX_LOAD_JOB_BYTES = 11L << 40;

    /** Default for {@link Builder#maxOpenDestinations(int)}. */
    public static final int DEFAULT_MAX_OPEN_DESTINATIONS = 16;

    /** Default for {@link Builder#maxPendingFiles(int)}. */
    public static final int DEFAULT_MAX_PENDING_FILES = 10_000;

    /** Default for {@link Builder#maxConcurrentCheckpointFinalizations(int)}: serial close. */
    public static final int DEFAULT_MAX_CONCURRENT_CHECKPOINT_FINALIZATIONS = 1;

    private static final int MAX_CONCURRENT_CHECKPOINT_FINALIZATIONS = 8;

    /**
     * Default for {@link Builder#stagingUploadChunkBytes(long)}: 4 MiB, the upload chunk every open
     * destination file holds, chosen to bound writer memory under many open destinations.
     */
    public static final long DEFAULT_STAGING_UPLOAD_CHUNK_BYTES = 4L * 1024 * 1024;

    /** The granularity Cloud Storage resumable uploads require of every chunk but the last. */
    private static final long STAGING_UPLOAD_CHUNK_GRANULARITY = 256L * 1024;

    /** The largest chunk the storage client's {@code int} chunk size can express. */
    private static final long MAX_STAGING_UPLOAD_CHUNK_BYTES =
            Integer.MAX_VALUE / STAGING_UPLOAD_CHUNK_GRANULARITY * STAGING_UPLOAD_CHUNK_GRANULARITY;

    /**
     * Default for {@link Builder#backgroundStagingUploadEnabled(boolean)}: on, so each writer
     * uploads full chunks and finalizes size-rolled, evicted and idle files on one background
     * thread (ADR-0195).
     */
    public static final boolean DEFAULT_BACKGROUND_STAGING_UPLOAD_ENABLED = true;

    /**
     * Default for {@link Builder#maxInFlightUploadOperations(int)}: 2, the smallest value that
     * measured as fast as 4, with the task thread waiting for a permit a few percent of the time at
     * most against 9-14% at 1 (ADR-0195).
     */
    public static final int DEFAULT_MAX_IN_FLIGHT_UPLOAD_OPERATIONS = 2;

    /** Default for {@link Builder#maxConcurrentDestinations(int)}. */
    public static final int DEFAULT_MAX_CONCURRENT_DESTINATIONS = 8;

    private static final int MAX_CONCURRENT_DESTINATIONS = 64;

    /**
     * Default for {@link Builder#maxConcurrentStagingDeleteBatches(int)}: 8. Measured on 2026-12-11
     * (#2442), the 16 batches it splits 1,000 staged files into were deleted in 9 to 10 seconds,
     * against 61 to 71 seconds one batch at a time.
     */
    public static final int DEFAULT_MAX_CONCURRENT_STAGING_DELETE_BATCHES = 8;

    private static final int MAX_CONCURRENT_STAGING_DELETE_BATCHES = 64;

    /**
     * Default for {@link Builder#backgroundStagingDeleteEnabled(boolean)}: off, so a commit returns
     * only after the deletion of its staged files has ended, whether or not every file was deleted,
     * unless the committer thread is interrupted while it waits.
     */
    public static final boolean DEFAULT_BACKGROUND_STAGING_DELETE_ENABLED = false;

    /** Default for {@link Builder#destinationIdleTimeout(Duration)}. */
    public static final Duration DEFAULT_DESTINATION_IDLE_TIMEOUT = Duration.ofMinutes(1);

    /** Default for {@link Builder#tempTableExpiration(Duration)}. */
    public static final Duration DEFAULT_TEMP_TABLE_EXPIRATION = Duration.ofDays(1);

    private static final Duration MIN_TEMP_TABLE_EXPIRATION = Duration.ofHours(1);

    /**
     * Default for {@link Builder#maxSerializedRowBytes(long)}.
     *
     * <p>The limit is applied to the serialized protobuf before it is converted to Avro. The
     * 15,000,000-byte default leaves headroom below BigQuery's 16,000,000-byte Avro block limit,
     * but protobuf and Avro encodings are not byte-for-byte equivalent; schemas whose Avro
     * representation expands substantially may need a lower value.
     */
    public static final long DEFAULT_MAX_SERIALIZED_ROW_BYTES = 15_000_000L;

    /** Default for {@link Builder#stagingFormat(StagingFormat)}. */
    public static final StagingFormat DEFAULT_STAGING_FORMAT = StagingFormat.AVRO;

    /** Default for {@link Builder#parquetCompression(ParquetCompression)}. */
    public static final ParquetCompression DEFAULT_PARQUET_COMPRESSION = ParquetCompression.ZSTD;

    /** Default for {@link Builder#avroCompression(AvroCompression)}. */
    public static final AvroCompression DEFAULT_AVRO_COMPRESSION = AvroCompression.ZSTD;

    /** Default for {@link Builder#zstdLevel(int)}: zstandard's own default level. */
    public static final int DEFAULT_ZSTD_LEVEL = 3;

    /** The lowest level {@link Builder#zstdLevel(int)} accepts: zstandard's fastest. */
    static final int MIN_ZSTD_LEVEL = -(1 << 17);

    /**
     * The highest level {@link Builder#zstdLevel(int)} accepts: 19, the highest zstandard offers
     * without its "ultra" opt-in. Both codecs build a fresh compression context for every Avro
     * block or Parquet page, and zstandard estimates that context at about 90 MiB of native memory
     * at 19 against 194 MiB at 20 and 778 MiB at 22, outside Flink's memory budget.
     */
    static final int MAX_ZSTD_LEVEL = 19;

    private final String stagingPath;
    @Nullable private final ServiceEndpoint stagingEndpoint;
    @Nullable private final String tempDataset;
    private final Duration tempTableExpiration;
    private final WriteDisposition writeDisposition;
    private final Duration minCheckpointInterval;
    private final long maxStagingFileBytes;
    private final long maxLoadJobBytes;
    private final int maxOpenDestinations;
    private final int maxPendingFiles;
    private final int maxConcurrentCheckpointFinalizations;
    private final long stagingUploadChunkBytes;
    private final boolean backgroundStagingUploadEnabled;
    private final int maxInFlightUploadOperations;
    private final int maxConcurrentDestinations;
    private final int maxConcurrentStagingDeleteBatches;
    private final boolean backgroundStagingDeleteEnabled;
    private final Duration destinationIdleTimeout;
    private final long maxSerializedRowBytes;
    private final StagingFormat stagingFormat;
    private final ParquetCompression parquetCompression;
    private final AvroCompression avroCompression;
    private final int zstdLevel;
    private final Duration loadJobPollInitialBackoff;
    private final Duration loadJobPollMaxBackoff;
    private final Duration schemaReconcileInitialBackoff;
    private final Duration schemaReconcileMaxBackoff;
    private final int schemaReconcileMaxAttempts;
    private final Duration stagingRetryInitialDelay;
    private final double stagingRetryDelayMultiplier;
    private final Duration stagingRetryMaxDelay;
    private final int stagingRetryMaxAttempts;
    private final Duration stagingRetryTotalTimeout;
    private final Duration stagingDeleteInitialBackoff;
    private final Duration stagingDeleteMaxBackoff;
    private final int stagingDeleteMaxAttempts;
    private final boolean perDestinationMetrics;

    private FileLoadsOptions(Builder builder) {
        this.loadJobPollInitialBackoff = builder.loadJobPollInitialBackoff;
        this.loadJobPollMaxBackoff = builder.effectiveLoadJobPollMaxBackoff();
        this.schemaReconcileInitialBackoff = builder.schemaReconcileInitialBackoff;
        this.schemaReconcileMaxBackoff = builder.schemaReconcileMaxBackoff;
        this.schemaReconcileMaxAttempts = builder.schemaReconcileMaxAttempts;
        this.stagingRetryInitialDelay = builder.stagingRetryInitialDelay;
        this.stagingRetryDelayMultiplier = builder.stagingRetryDelayMultiplier;
        this.stagingRetryMaxDelay = builder.stagingRetryMaxDelay;
        this.stagingRetryMaxAttempts = builder.stagingRetryMaxAttempts;
        this.stagingRetryTotalTimeout = builder.stagingRetryTotalTimeout;
        this.stagingDeleteInitialBackoff = builder.stagingDeleteInitialBackoff;
        this.stagingDeleteMaxBackoff = builder.stagingDeleteMaxBackoff;
        this.stagingDeleteMaxAttempts = builder.stagingDeleteMaxAttempts;
        this.stagingPath = builder.stagingPath;
        this.stagingEndpoint = builder.stagingEndpoint;
        this.tempDataset = builder.tempDataset;
        this.tempTableExpiration = builder.tempTableExpiration;
        this.writeDisposition = builder.writeDisposition;
        this.minCheckpointInterval = builder.minCheckpointInterval;
        this.maxStagingFileBytes = builder.maxStagingFileBytes;
        this.maxLoadJobBytes = builder.maxLoadJobBytes;
        this.maxOpenDestinations = builder.maxOpenDestinations;
        this.maxPendingFiles = builder.maxPendingFiles;
        this.maxConcurrentCheckpointFinalizations = builder.maxConcurrentCheckpointFinalizations;
        this.stagingUploadChunkBytes = builder.stagingUploadChunkBytes;
        this.backgroundStagingUploadEnabled = builder.backgroundStagingUploadEnabled;
        this.maxInFlightUploadOperations =
                builder.maxInFlightUploadOperations == null
                        ? DEFAULT_MAX_IN_FLIGHT_UPLOAD_OPERATIONS
                        : builder.maxInFlightUploadOperations;
        this.maxConcurrentDestinations = builder.maxConcurrentDestinations;
        this.maxConcurrentStagingDeleteBatches = builder.maxConcurrentStagingDeleteBatches;
        this.backgroundStagingDeleteEnabled = builder.backgroundStagingDeleteEnabled;
        this.destinationIdleTimeout = builder.destinationIdleTimeout;
        this.maxSerializedRowBytes = builder.maxSerializedRowBytes;
        this.stagingFormat = builder.stagingFormat;
        this.parquetCompression =
                builder.parquetCompression == null
                        ? DEFAULT_PARQUET_COMPRESSION
                        : builder.parquetCompression;
        this.avroCompression =
                builder.avroCompression == null
                        ? DEFAULT_AVRO_COMPRESSION
                        : builder.avroCompression;
        this.zstdLevel = builder.zstdLevel == null ? DEFAULT_ZSTD_LEVEL : builder.zstdLevel;
        this.perDestinationMetrics = builder.perDestinationMetrics;
    }

    /**
     * Creates a new {@link Builder}.
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns the Cloud Storage path staged files are written under, without a trailing slash. */
    public String getStagingPath() {
        return stagingPath;
    }

    /**
     * Returns the Cloud Storage endpoint staged files are written to and deleted through, or {@code
     * null} for the API's default endpoint.
     */
    @Internal
    @Nullable
    public ServiceEndpoint getStagingEndpoint() {
        return stagingEndpoint;
    }

    /**
     * Returns the dataset holding temporary tables for loads exceeding per-job limits, or {@code
     * null} to use each destination table's own dataset.
     */
    @Nullable
    public String getTempDataset() {
        return tempDataset;
    }

    /** Returns how long a temporary table lives after a commit attempt creates it or extends it. */
    public Duration getTempTableExpiration() {
        return tempTableExpiration;
    }

    /** Returns how loaded rows land in a destination table that already contains data. */
    public WriteDisposition getWriteDisposition() {
        return writeDisposition;
    }

    /**
     * Returns the smallest checkpoint interval accepted for streaming execution. Ignored in batch
     * execution.
     */
    public Duration getMinCheckpointInterval() {
        return minCheckpointInterval;
    }

    /** Returns the size at which an open staging file is finished and the next one opened. */
    public long getMaxStagingFileBytes() {
        return maxStagingFileBytes;
    }

    /** Returns the most staged bytes one load job of a commit takes. */
    public long getMaxLoadJobBytes() {
        return maxLoadJobBytes;
    }

    /** Returns the maximum number of destination files held open by each writer subtask. */
    public int getMaxOpenDestinations() {
        return maxOpenDestinations;
    }

    /** Returns the maximum staging files retained for the next commit by each writer subtask. */
    public int getMaxPendingFiles() {
        return maxPendingFiles;
    }

    /** Returns how many open files each writer may finalize concurrently at a checkpoint. */
    public int getMaxConcurrentCheckpointFinalizations() {
        return maxConcurrentCheckpointFinalizations;
    }

    /** Returns the size of the upload chunk each open staging file buffers. */
    public long getStagingUploadChunkBytes() {
        return stagingUploadChunkBytes;
    }

    /** Returns whether each writer uploads its staging files on a background staging uploader. */
    public boolean isBackgroundStagingUploadEnabled() {
        return backgroundStagingUploadEnabled;
    }

    /**
     * Returns how many upload operations each writer's background staging uploader may hold, queued
     * or running. Meaningful only while {@link #isBackgroundStagingUploadEnabled()}.
     */
    public int getMaxInFlightUploadOperations() {
        return maxInFlightUploadOperations;
    }

    /** Returns the maximum destination actions this committer executes concurrently. */
    public int getMaxConcurrentDestinations() {
        return maxConcurrentDestinations;
    }

    /** Returns how many staged-file delete batches the committer sends at once. */
    public int getMaxConcurrentStagingDeleteBatches() {
        return maxConcurrentStagingDeleteBatches;
    }

    /** Returns whether a commit returns before its staged files are deleted. */
    public boolean isBackgroundStagingDeleteEnabled() {
        return backgroundStagingDeleteEnabled;
    }

    /** Returns how long an inactive destination file remains open. */
    public Duration getDestinationIdleTimeout() {
        return destinationIdleTimeout;
    }

    /** Returns the largest serialized protobuf row accepted by the staging writer. */
    public long getMaxSerializedRowBytes() {
        return maxSerializedRowBytes;
    }

    /**
     * Returns the format staging files are written in, before the per-destination {@code JSON}
     * override the writer applies.
     */
    public StagingFormat getStagingFormat() {
        return stagingFormat;
    }

    /** Returns how Parquet staging files are compressed; meaningless under Avro. */
    public ParquetCompression getParquetCompression() {
        return parquetCompression;
    }

    /**
     * Returns how Avro staging files are compressed, including the Avro files a Parquet sink stages
     * for a destination with a {@code JSON} column, which are always zstandard.
     */
    public AvroCompression getAvroCompression() {
        return avroCompression;
    }

    /** Returns the zstandard level of every staging file written with zstandard. */
    public int getZstdLevel() {
        return zstdLevel;
    }

    /** Returns the first backoff between load- or copy-job completion polls. */
    public Duration getLoadJobPollInitialBackoff() {
        return loadJobPollInitialBackoff;
    }

    /** Returns the backoff cap between load- or copy-job completion polls. */
    public Duration getLoadJobPollMaxBackoff() {
        return loadJobPollMaxBackoff;
    }

    /** Returns the first backoff of the schema-reconcile budget. */
    public Duration getSchemaReconcileInitialBackoff() {
        return schemaReconcileInitialBackoff;
    }

    /** Returns the backoff cap of the schema-reconcile budget. */
    public Duration getSchemaReconcileMaxBackoff() {
        return schemaReconcileMaxBackoff;
    }

    /** Returns the maximum number of attempts of the schema-reconcile budget. */
    public int getSchemaReconcileMaxAttempts() {
        return schemaReconcileMaxAttempts;
    }

    /** Returns the first delay of the staging client's retries. */
    public Duration getStagingRetryInitialDelay() {
        return stagingRetryInitialDelay;
    }

    /** Returns the factor the staging client's retry delays grow by. */
    public double getStagingRetryDelayMultiplier() {
        return stagingRetryDelayMultiplier;
    }

    /** Returns the ceiling the staging client's retry delays grow to. */
    public Duration getStagingRetryMaxDelay() {
        return stagingRetryMaxDelay;
    }

    /** Returns how many attempts the staging client makes at one upload call. */
    public int getStagingRetryMaxAttempts() {
        return stagingRetryMaxAttempts;
    }

    /**
     * Returns the wall-clock budget the staging client spends retrying one upload call, or {@code
     * Duration.ZERO} for no time limit.
     */
    public Duration getStagingRetryTotalTimeout() {
        return stagingRetryTotalTimeout;
    }

    /** Returns the first backoff of the staged-file deletion budget. */
    public Duration getStagingDeleteInitialBackoff() {
        return stagingDeleteInitialBackoff;
    }

    /** Returns the backoff cap of the staged-file deletion budget. */
    public Duration getStagingDeleteMaxBackoff() {
        return stagingDeleteMaxBackoff;
    }

    /** Returns the maximum number of attempts of the staged-file deletion budget. */
    public int getStagingDeleteMaxAttempts() {
        return stagingDeleteMaxAttempts;
    }

    /** Returns whether per-destination send counters are registered. */
    public boolean isPerDestinationMetrics() {
        return perDestinationMetrics;
    }

    /**
     * Returns the load-job completion polling schedule. Effectively unbounded in attempts, so a
     * long-running batch load is awaited rather than abandoned.
     */
    @Internal
    public RetrySchedule toLoadJobPollSchedule() {
        return new RetrySchedule(
                loadJobPollInitialBackoff.toMillis(),
                loadJobPollMaxBackoff.toMillis(),
                Integer.MAX_VALUE,
                RetrySchedule.DEFAULT_JITTER_RATIO);
    }

    /** Returns the schema-reconcile budget the {@code schemaReconcile*} knobs describe. */
    @Internal
    public RetrySchedule toSchemaReconcileSchedule() {
        return new RetrySchedule(
                schemaReconcileInitialBackoff.toMillis(),
                schemaReconcileMaxBackoff.toMillis(),
                schemaReconcileMaxAttempts,
                RetrySchedule.DEFAULT_JITTER_RATIO);
    }

    /** Returns the staged-file deletion budget the {@code stagingDelete*} knobs describe. */
    @Internal
    public RetrySchedule toStagingDeleteSchedule() {
        return new RetrySchedule(
                stagingDeleteInitialBackoff.toMillis(),
                stagingDeleteMaxBackoff.toMillis(),
                stagingDeleteMaxAttempts,
                RetrySchedule.DEFAULT_JITTER_RATIO);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        FileLoadsOptions that = (FileLoadsOptions) o;
        return stagingPath.equals(that.stagingPath)
                && Objects.equals(stagingEndpoint, that.stagingEndpoint)
                && Objects.equals(tempDataset, that.tempDataset)
                && tempTableExpiration.equals(that.tempTableExpiration)
                && writeDisposition == that.writeDisposition
                && minCheckpointInterval.equals(that.minCheckpointInterval)
                && maxStagingFileBytes == that.maxStagingFileBytes
                && maxLoadJobBytes == that.maxLoadJobBytes
                && maxOpenDestinations == that.maxOpenDestinations
                && maxPendingFiles == that.maxPendingFiles
                && maxConcurrentCheckpointFinalizations == that.maxConcurrentCheckpointFinalizations
                && stagingUploadChunkBytes == that.stagingUploadChunkBytes
                && backgroundStagingUploadEnabled == that.backgroundStagingUploadEnabled
                && maxInFlightUploadOperations == that.maxInFlightUploadOperations
                && maxConcurrentDestinations == that.maxConcurrentDestinations
                && maxConcurrentStagingDeleteBatches == that.maxConcurrentStagingDeleteBatches
                && backgroundStagingDeleteEnabled == that.backgroundStagingDeleteEnabled
                && destinationIdleTimeout.equals(that.destinationIdleTimeout)
                && maxSerializedRowBytes == that.maxSerializedRowBytes
                && stagingFormat == that.stagingFormat
                && parquetCompression == that.parquetCompression
                && avroCompression == that.avroCompression
                && zstdLevel == that.zstdLevel
                && loadJobPollInitialBackoff.equals(that.loadJobPollInitialBackoff)
                && loadJobPollMaxBackoff.equals(that.loadJobPollMaxBackoff)
                && schemaReconcileInitialBackoff.equals(that.schemaReconcileInitialBackoff)
                && schemaReconcileMaxBackoff.equals(that.schemaReconcileMaxBackoff)
                && schemaReconcileMaxAttempts == that.schemaReconcileMaxAttempts
                && stagingRetryInitialDelay.equals(that.stagingRetryInitialDelay)
                && Double.compare(stagingRetryDelayMultiplier, that.stagingRetryDelayMultiplier)
                        == 0
                && stagingRetryMaxDelay.equals(that.stagingRetryMaxDelay)
                && stagingRetryMaxAttempts == that.stagingRetryMaxAttempts
                && stagingRetryTotalTimeout.equals(that.stagingRetryTotalTimeout)
                && stagingDeleteInitialBackoff.equals(that.stagingDeleteInitialBackoff)
                && stagingDeleteMaxBackoff.equals(that.stagingDeleteMaxBackoff)
                && stagingDeleteMaxAttempts == that.stagingDeleteMaxAttempts
                && perDestinationMetrics == that.perDestinationMetrics;
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                stagingPath,
                stagingEndpoint,
                tempDataset,
                tempTableExpiration,
                writeDisposition,
                minCheckpointInterval,
                maxStagingFileBytes,
                maxLoadJobBytes,
                maxOpenDestinations,
                maxPendingFiles,
                maxConcurrentCheckpointFinalizations,
                stagingUploadChunkBytes,
                backgroundStagingUploadEnabled,
                maxInFlightUploadOperations,
                maxConcurrentDestinations,
                maxConcurrentStagingDeleteBatches,
                backgroundStagingDeleteEnabled,
                destinationIdleTimeout,
                maxSerializedRowBytes,
                stagingFormat,
                parquetCompression,
                avroCompression,
                zstdLevel,
                loadJobPollInitialBackoff,
                loadJobPollMaxBackoff,
                schemaReconcileInitialBackoff,
                schemaReconcileMaxBackoff,
                schemaReconcileMaxAttempts,
                stagingRetryInitialDelay,
                stagingRetryDelayMultiplier,
                stagingRetryMaxDelay,
                stagingRetryMaxAttempts,
                stagingRetryTotalTimeout,
                stagingDeleteInitialBackoff,
                stagingDeleteMaxBackoff,
                stagingDeleteMaxAttempts,
                perDestinationMetrics);
    }

    @Override
    public String toString() {
        return "FileLoadsOptions{stagingPath="
                + stagingPath
                + ", stagingEndpoint="
                + stagingEndpoint
                + ", tempDataset="
                + tempDataset
                + ", tempTableExpiration="
                + tempTableExpiration
                + ", writeDisposition="
                + writeDisposition
                + ", minCheckpointInterval="
                + minCheckpointInterval
                + ", maxStagingFileBytes="
                + maxStagingFileBytes
                + ", maxLoadJobBytes="
                + maxLoadJobBytes
                + ", maxOpenDestinations="
                + maxOpenDestinations
                + ", maxPendingFiles="
                + maxPendingFiles
                + ", maxConcurrentCheckpointFinalizations="
                + maxConcurrentCheckpointFinalizations
                + ", stagingUploadChunkBytes="
                + stagingUploadChunkBytes
                + ", backgroundStagingUploadEnabled="
                + backgroundStagingUploadEnabled
                + ", maxInFlightUploadOperations="
                + maxInFlightUploadOperations
                + ", maxConcurrentDestinations="
                + maxConcurrentDestinations
                + ", maxConcurrentStagingDeleteBatches="
                + maxConcurrentStagingDeleteBatches
                + ", backgroundStagingDeleteEnabled="
                + backgroundStagingDeleteEnabled
                + ", destinationIdleTimeout="
                + destinationIdleTimeout
                + ", maxSerializedRowBytes="
                + maxSerializedRowBytes
                + ", stagingFormat="
                + stagingFormat
                + ", parquetCompression="
                + parquetCompression
                + ", avroCompression="
                + avroCompression
                + ", zstdLevel="
                + zstdLevel
                + ", loadJobPollInitialBackoff="
                + loadJobPollInitialBackoff
                + ", loadJobPollMaxBackoff="
                + loadJobPollMaxBackoff
                + ", schemaReconcileInitialBackoff="
                + schemaReconcileInitialBackoff
                + ", schemaReconcileMaxBackoff="
                + schemaReconcileMaxBackoff
                + ", schemaReconcileMaxAttempts="
                + schemaReconcileMaxAttempts
                + ", stagingRetryInitialDelay="
                + stagingRetryInitialDelay
                + ", stagingRetryDelayMultiplier="
                + stagingRetryDelayMultiplier
                + ", stagingRetryMaxDelay="
                + stagingRetryMaxDelay
                + ", stagingRetryMaxAttempts="
                + stagingRetryMaxAttempts
                + ", stagingRetryTotalTimeout="
                + stagingRetryTotalTimeout
                + ", stagingDeleteInitialBackoff="
                + stagingDeleteInitialBackoff
                + ", stagingDeleteMaxBackoff="
                + stagingDeleteMaxBackoff
                + ", stagingDeleteMaxAttempts="
                + stagingDeleteMaxAttempts
                + ", perDestinationMetrics="
                + perDestinationMetrics
                + "}";
    }

    /** Builder for {@link FileLoadsOptions}. */
    @Public
    public static final class Builder {

        private String stagingPath;
        @Nullable private ServiceEndpoint stagingEndpoint;
        @Nullable private String tempDataset;
        private Duration tempTableExpiration = DEFAULT_TEMP_TABLE_EXPIRATION;
        private WriteDisposition writeDisposition = WriteDisposition.WRITE_APPEND;
        private Duration minCheckpointInterval = DEFAULT_MIN_CHECKPOINT_INTERVAL;
        private long maxStagingFileBytes = DEFAULT_MAX_STAGING_FILE_BYTES;
        private long maxLoadJobBytes = DEFAULT_MAX_LOAD_JOB_BYTES;
        private int maxOpenDestinations = DEFAULT_MAX_OPEN_DESTINATIONS;
        private int maxPendingFiles = DEFAULT_MAX_PENDING_FILES;
        private int maxConcurrentCheckpointFinalizations =
                DEFAULT_MAX_CONCURRENT_CHECKPOINT_FINALIZATIONS;
        private long stagingUploadChunkBytes = DEFAULT_STAGING_UPLOAD_CHUNK_BYTES;
        private boolean backgroundStagingUploadEnabled = DEFAULT_BACKGROUND_STAGING_UPLOAD_ENABLED;
        // Null until set, so build() can reject a depth given while the uploader is off rather
        // than silently ignoring it.
        @Nullable private Integer maxInFlightUploadOperations;
        private int maxConcurrentDestinations = DEFAULT_MAX_CONCURRENT_DESTINATIONS;
        private int maxConcurrentStagingDeleteBatches =
                DEFAULT_MAX_CONCURRENT_STAGING_DELETE_BATCHES;
        private boolean backgroundStagingDeleteEnabled = DEFAULT_BACKGROUND_STAGING_DELETE_ENABLED;
        private Duration destinationIdleTimeout = DEFAULT_DESTINATION_IDLE_TIMEOUT;
        private long maxSerializedRowBytes = DEFAULT_MAX_SERIALIZED_ROW_BYTES;
        private StagingFormat stagingFormat = DEFAULT_STAGING_FORMAT;
        // Null until set, so build() can tell "explicitly chose the default" from "never
        // touched it" and reject the option under Avro rather than silently ignoring it.
        @Nullable private ParquetCompression parquetCompression;
        // Null until set, for the same reason: rejected under Parquet rather than ignored.
        @Nullable private AvroCompression avroCompression;
        // Null until set, so build() can reject a level for a codec that has none.
        @Nullable private Integer zstdLevel;
        private Duration loadJobPollInitialBackoff = DEFAULT_LOAD_JOB_POLL_INITIAL_BACKOFF;
        // Null until set, so an unset cap can follow an initial backoff longer than its default.
        @Nullable private Duration loadJobPollMaxBackoff;
        private Duration schemaReconcileInitialBackoff = DEFAULT_SCHEMA_RECONCILE_INITIAL_BACKOFF;
        private Duration schemaReconcileMaxBackoff = DEFAULT_SCHEMA_RECONCILE_MAX_BACKOFF;
        private int schemaReconcileMaxAttempts = DEFAULT_SCHEMA_RECONCILE_MAX_ATTEMPTS;
        private Duration stagingRetryInitialDelay = DEFAULT_STAGING_RETRY_INITIAL_DELAY;
        private double stagingRetryDelayMultiplier = DEFAULT_STAGING_RETRY_DELAY_MULTIPLIER;
        private Duration stagingRetryMaxDelay = DEFAULT_STAGING_RETRY_MAX_DELAY;
        private int stagingRetryMaxAttempts = DEFAULT_STAGING_RETRY_MAX_ATTEMPTS;
        private Duration stagingRetryTotalTimeout = DEFAULT_STAGING_RETRY_TOTAL_TIMEOUT;
        private Duration stagingDeleteInitialBackoff = DEFAULT_STAGING_DELETE_INITIAL_BACKOFF;
        private Duration stagingDeleteMaxBackoff = DEFAULT_STAGING_DELETE_MAX_BACKOFF;
        private int stagingDeleteMaxAttempts = DEFAULT_STAGING_DELETE_MAX_ATTEMPTS;
        private boolean perDestinationMetrics;

        private Builder() {}

        /**
         * Sets the Cloud Storage path staged files are written under. Required; must be of the form
         * {@code gs://bucket} or {@code gs://bucket/prefix}. A trailing slash is stripped.
         *
         * @param stagingPath the staging path
         * @return this builder
         */
        public Builder stagingPath(String stagingPath) {
            Preconditions.checkNotNull(stagingPath, "stagingPath must not be null");
            String normalized =
                    stagingPath.endsWith("/")
                            ? stagingPath.substring(0, stagingPath.length() - 1)
                            : stagingPath;
            Preconditions.checkArgument(
                    STAGING_PATH_PATTERN.matcher(normalized).matches(),
                    "stagingPath must be of the form gs://bucket[/prefix]: '%s'",
                    stagingPath);
            this.stagingPath = normalized;
            return this;
        }

        /**
         * Sends the sink's Cloud Storage requests, the uploads of staged files and their deletion,
         * to a production endpoint in place of the API's default one: a regional endpoint such as
         * {@code storage.us-central1.rep.googleapis.com}, or a Private Service Connect endpoint.
         * The requests reach it over TLS with the sink's usual credentials. Optional; when unset
         * they go to the default endpoint.
         *
         * <p>Written as {@code host}, {@code host:port}, {@code https://host} or {@code
         * https://host:port}, with 443 when no port is given; no host suffix is required. A sink
         * with this set requires {@link BigQuerySinkBuilder#restEndpoint(String)} beside it, since
         * the load jobs and the table metadata go to the BigQuery API on a separate host; {@link
         * BigQuerySinkBuilder#build()} refuses one without the other.
         *
         * <p>With an endpoint set, staged files are deleted one request per object instead of in
         * JSON batch requests, which Cloud Storage's regional endpoints refuse: measured on
         * 2026-12-12, a batch sent to {@code storage.us-central1.rep.googleapis.com} was answered
         * {@code 404 Invalid batch request URL path} and deleted nothing, where the same request to
         * the global endpoint deleted its object. The connector does not tell a regional endpoint
         * from a Private Service Connect one, so this holds for every configured endpoint. Each of
         * the {@link #maxConcurrentStagingDeleteBatches(int)} slots then sends its batch's objects
         * one after another, which takes longer than one batch request.
         *
         * @param stagingEndpoint the Cloud Storage endpoint
         * @return this builder
         * @throws IllegalArgumentException if the endpoint has none of the accepted forms
         */
        public Builder stagingEndpoint(String stagingEndpoint) {
            this.stagingEndpoint = ServiceEndpoint.parse(stagingEndpoint, "stagingEndpoint");
            return this;
        }

        /**
         * Sets the dataset holding temporary tables when a table's staged files exceed the
         * per-load-job limits or replacement rows span staging formats. Rows go through leaf
         * tables, optional intermediate copy levels, and one final copy or query. Optional;
         * defaults to each destination table's own dataset. The temporary and final datasets must
         * share a BigQuery location. Each temporary table carries its own expiration ({@link
         * #tempTableExpiration(Duration)}), so one a hard failure orphans is removed without a
         * default table expiration on the dataset. Each staged file records the dataset its run
         * resolved, so a commit restored under another value finishes in the dataset its files
         * recorded, and a change applies to files staged after the restore. Files an earlier
         * connector version staged record none and commit in the configured dataset, so keep this
         * unchanged in the redeploy that restores such state.
         *
         * @param tempDataset the dataset id, in the same project as the destination table
         * @return this builder
         */
        public Builder tempDataset(String tempDataset) {
            this.tempDataset = ResourceNames.checkComponent(tempDataset, "tempDataset");
            return this;
        }

        /**
         * Sets how long a temporary table lives after a commit attempt creates it or extends it.
         * Every temporary table is created before the job that fills it, because a load job cannot
         * set an expiration and a partitioned table may not take its dataset's default table
         * expiration; one laid out for a column- or range-partitioned or clustered destination also
         * takes that destination's partitioning and clustering so the final copy is accepted. Every
         * attempt of the commit extends it again, and a table that expired before a retry is
         * created and filled anew from the staged files, so a commit left pending for longer than
         * this loads those files again and needs them still staged. Defaults to {@link
         * FileLoadsOptions#DEFAULT_TEMP_TABLE_EXPIRATION}.
         *
         * @param tempTableExpiration the expiration, at least one hour
         * @return this builder
         */
        public Builder tempTableExpiration(Duration tempTableExpiration) {
            Preconditions.checkNotNull(tempTableExpiration, "tempTableExpiration must not be null");
            Preconditions.checkArgument(
                    tempTableExpiration.compareTo(MIN_TEMP_TABLE_EXPIRATION) >= 0,
                    "tempTableExpiration must be at least 1 hour: %s",
                    tempTableExpiration);
            this.tempTableExpiration =
                    OptionChecks.checkExpressibleInNanos(
                            tempTableExpiration, "tempTableExpiration");
            return this;
        }

        /**
         * Sets how loaded rows land in a destination table that already contains data. Defaults to
         * {@link WriteDisposition#WRITE_APPEND}. Non-append dispositions are batch-only. {@link
         * WriteDisposition#WRITE_TRUNCATE_DATA} preserves the destination table's schema and
         * constraints, while {@link WriteDisposition#WRITE_TRUNCATE} replaces its schema.
         *
         * @param writeDisposition the write disposition
         * @return this builder
         */
        public Builder writeDisposition(WriteDisposition writeDisposition) {
            this.writeDisposition =
                    Preconditions.checkNotNull(
                            writeDisposition, "writeDisposition must not be null");
            return this;
        }

        /**
         * Sets the smallest checkpoint interval accepted for streaming execution; a configured
         * interval below it is rejected when the job graph is built. Defaults to {@link
         * FileLoadsOptions#DEFAULT_MIN_CHECKPOINT_INTERVAL}. Lowering it is an explicit opt-in for
         * jobs whose daily destination-table modification count stays safe despite fast checkpoints
         * (e.g. short-lived streaming jobs): each checkpoint issues a direct load or, on overflow,
         * one final copy per destination. Ignored in batch execution.
         *
         * @param minCheckpointInterval the smallest accepted checkpoint interval
         * @return this builder
         */
        public Builder minCheckpointInterval(Duration minCheckpointInterval) {
            OptionChecks.checkPositive(minCheckpointInterval, "minCheckpointInterval");
            this.minCheckpointInterval = minCheckpointInterval;
            return this;
        }

        /**
         * Sets the size at which an open staging file is finished and the next one opened. Defaults
         * to {@link FileLoadsOptions#DEFAULT_MAX_STAGING_FILE_BYTES}, whose javadoc carries the
         * measurement the value comes from.
         *
         * <p>Worth setting only where the default's trade-off does not fit the deployment, and the
         * two directions are not symmetric. <b>Raise it</b> for a job writing a very large volume
         * to a single destination, which the 10,000-URI cap would otherwise push onto the
         * temporary-table plus copy path — the cap is a file count, so the ceiling moves with this
         * value. <b>Lowering it</b> buys little: the measured floor is around 8 MiB and load time
         * climbs steeply below it.
         *
         * <p>At high parallelism this knob does nothing at all, since a checkpoint's data divided
         * by the subtask count already produces smaller files than any sensible threshold.
         *
         * @param maxStagingFileBytes the roll threshold in bytes, positive
         * @return this builder
         */
        public Builder maxStagingFileBytes(long maxStagingFileBytes) {
            Preconditions.checkArgument(
                    maxStagingFileBytes > 0,
                    "maxStagingFileBytes must be positive: %s",
                    maxStagingFileBytes);
            this.maxStagingFileBytes = maxStagingFileBytes;
            return this;
        }

        /**
         * Sets the most staged bytes a commit groups into one load job, from 1 GiB through 11 TiB,
         * a margin under BigQuery's 15 TB limit on one load job's input. Defaults to {@link
         * FileLoadsOptions#DEFAULT_MAX_LOAD_JOB_BYTES}. The commit groups whole files, so a staged
         * file larger than it still loads alone.
         *
         * <p>When a destination's files of one staging format take more than one load job in one
         * commit, they are loaded through temporary tables, whose loads run concurrently, and one
         * final copy, or under {@code WRITE_TRUNCATE_DATA} one query, into the destination, which
         * still counts as one modification of that table. Lower it where one load job per
         * destination cannot keep up with the volume a commit brings. Concurrent load jobs were
         * given more slots than one job, both in the shared slot pool and in a reservation, which
         * one load job did not fill: measured against real BigQuery on 2026-12-10 (#2429),
         * splitting 32 GiB into eight 4 GiB jobs cut the temporary-table preparation, loads and
         * copy from 69 s to 24 s in the shared pool (median of five rounds), and from 109 s to 59 s
         * in a 100-slot reservation (median of three); schema reconciliation and cleanup were not
         * timed. Smaller budgets gained less, because the commit creates the temporary tables and
         * submits the jobs one after another, and even the fastest 1 GiB load of a commit still
         * took 8-12 s.
         *
         * <p>Each commit records the budget its files were staged under and is planned with that
         * value, so changing it applies to files staged after the change, and a restored commit
         * re-attaches to the jobs its earlier attempt ran.
         *
         * @param maxLoadJobBytes the budget in bytes, from 1 GiB through 11 TiB
         * @return this builder
         */
        public Builder maxLoadJobBytes(long maxLoadJobBytes) {
            Preconditions.checkArgument(
                    maxLoadJobBytes >= MIN_LOAD_JOB_BYTES,
                    "maxLoadJobBytes must be at least %s (1 GiB): %s",
                    MIN_LOAD_JOB_BYTES,
                    maxLoadJobBytes);
            Preconditions.checkArgument(
                    maxLoadJobBytes <= MAX_LOAD_JOB_BYTES,
                    "maxLoadJobBytes must be at most %s (11 TiB): %s",
                    MAX_LOAD_JOB_BYTES,
                    maxLoadJobBytes);
            this.maxLoadJobBytes = maxLoadJobBytes;
            return this;
        }

        /**
         * Sets the maximum number of destination files held open by each writer subtask. When a new
         * destination would exceed the limit, the least recently used file is finished before the
         * new one is opened. Defaults to {@link FileLoadsOptions#DEFAULT_MAX_OPEN_DESTINATIONS}.
         *
         * @param maxOpenDestinations the per-subtask active-destination limit, positive
         * @return this builder
         */
        public Builder maxOpenDestinations(int maxOpenDestinations) {
            Preconditions.checkArgument(
                    maxOpenDestinations > 0,
                    "maxOpenDestinations must be positive: %s",
                    maxOpenDestinations);
            this.maxOpenDestinations = maxOpenDestinations;
            return this;
        }

        /**
         * Sets the maximum number of staging files each writer subtask may retain for the next
         * commit, including files that are still open. Reaching the limit fails the task before
         * opening another file, rather than allowing destination churn or size-based rolls to grow
         * heap without bound. The limit must be at least {@code maxOpenDestinations}. Defaults to
         * {@link FileLoadsOptions#DEFAULT_MAX_PENDING_FILES}.
         *
         * @param maxPendingFiles the per-subtask pending-file limit, positive and at least the
         *     configured maximum open destinations
         * @return this builder
         */
        public Builder maxPendingFiles(int maxPendingFiles) {
            Preconditions.checkArgument(
                    maxPendingFiles > 0, "maxPendingFiles must be positive: %s", maxPendingFiles);
            this.maxPendingFiles = maxPendingFiles;
            return this;
        }

        /**
         * Sets the maximum number of open staging files this writer subtask finalizes concurrently
         * when a checkpoint or end of input calls {@code prepareCommit()}. Defaults to {@link
         * FileLoadsOptions#DEFAULT_MAX_CONCURRENT_CHECKPOINT_FINALIZATIONS}. Values above 8 are
         * rejected: eight was the smallest measured bound to improve both 10- and 50-destination 5
         * MiB workloads by at least 25%, while a 16-way large-file arm did not complete.
         *
         * <p>This option does not parallelize appends, size-based rolls, capacity evictions, or
         * idle closes. Each worker closes one independent Cloud Storage upload, adding a thread and
         * a concurrent finalization request but no queued row buffer. It is useful when several
         * destinations reach one writer and sink parallelism cannot be raised; one open file has
         * nothing to parallelize.
         *
         * @param maxConcurrentCheckpointFinalizations the per-writer bound, from 1 through 8
         * @return this builder
         */
        public Builder maxConcurrentCheckpointFinalizations(
                int maxConcurrentCheckpointFinalizations) {
            Preconditions.checkArgument(
                    maxConcurrentCheckpointFinalizations > 0,
                    "maxConcurrentCheckpointFinalizations must be positive: %s",
                    maxConcurrentCheckpointFinalizations);
            Preconditions.checkArgument(
                    maxConcurrentCheckpointFinalizations <= MAX_CONCURRENT_CHECKPOINT_FINALIZATIONS,
                    "maxConcurrentCheckpointFinalizations must be at most %s: %s",
                    MAX_CONCURRENT_CHECKPOINT_FINALIZATIONS,
                    maxConcurrentCheckpointFinalizations);
            this.maxConcurrentCheckpointFinalizations = maxConcurrentCheckpointFinalizations;
            return this;
        }

        /**
         * Sets the size of the Cloud Storage upload chunk each open staging file buffers before
         * sending it. Every open destination file holds one chunk, so a writer's upload buffers
         * grow with this value times {@code maxOpenDestinations}. Defaults to {@link
         * FileLoadsOptions#DEFAULT_STAGING_UPLOAD_CHUNK_BYTES}.
         *
         * <p>A larger chunk sends a file in fewer resumable-upload requests, which saves their
         * round trips but not the time spent transferring bytes. A chunk larger than every file the
         * writer stages defers the whole upload to the file's close; matching {@code
         * maxStagingFileBytes} is not enough for Avro, whose file finishes only once its bytes
         * reach that size, a block later, while Parquet usually closes within about half a row
         * group of it when its row groups are of similar size.
         *
         * @param stagingUploadChunkBytes the chunk size in bytes, a positive multiple of 256 KiB
         *     that the storage client's {@code int} chunk size can express
         * @return this builder
         */
        public Builder stagingUploadChunkBytes(long stagingUploadChunkBytes) {
            Preconditions.checkArgument(
                    stagingUploadChunkBytes > 0
                            && stagingUploadChunkBytes % STAGING_UPLOAD_CHUNK_GRANULARITY == 0,
                    "stagingUploadChunkBytes must be a positive multiple of %s: %s",
                    STAGING_UPLOAD_CHUNK_GRANULARITY,
                    stagingUploadChunkBytes);
            Preconditions.checkArgument(
                    stagingUploadChunkBytes <= MAX_STAGING_UPLOAD_CHUNK_BYTES,
                    "stagingUploadChunkBytes must be at most %s: %s",
                    MAX_STAGING_UPLOAD_CHUNK_BYTES,
                    stagingUploadChunkBytes);
            this.stagingUploadChunkBytes = stagingUploadChunkBytes;
            return this;
        }

        /**
         * Sets whether each writer subtask uploads its staging files on a background staging
         * uploader. Defaults to {@link FileLoadsOptions#DEFAULT_BACKGROUND_STAGING_UPLOAD_ENABLED}.
         * Disabled, the writer starts no thread and sends every chunk and finalizes every
         * size-rolled, evicted, or idle file on the task thread.
         *
         * <p>Enabled, each writer starts one upload thread, which runs upload operations in the
         * order the task thread submits them while the task thread keeps encoding into the next
         * chunk. An upload operation is one full upload chunk, or the close of a size-rolled,
         * evicted, or idle file together with its last chunk, if any. A checkpoint or end of input
         * waits for the uploader to drain before it finalizes the remaining open files, which
         * {@code maxConcurrentCheckpointFinalizations} still governs. The uploader moves the upload
         * wait, not encoding or compression, off the task thread.
         *
         * <p>It helps most where data crosses upload chunks or rolls files between checkpoints. A
         * writer with many destinations, whose files mostly upload at the checkpoint, gains from it
         * only together with {@code maxConcurrentCheckpointFinalizations}.
         *
         * @param backgroundStagingUploadEnabled whether to start the background staging uploader
         * @return this builder
         */
        public Builder backgroundStagingUploadEnabled(boolean backgroundStagingUploadEnabled) {
            this.backgroundStagingUploadEnabled = backgroundStagingUploadEnabled;
            return this;
        }

        /**
         * Sets how many upload operations each writer subtask's background staging uploader may
         * hold, queued or running. Rejected with {@link #backgroundStagingUploadEnabled(boolean)}
         * off. Defaults to {@link FileLoadsOptions#DEFAULT_MAX_IN_FLIGHT_UPLOAD_OPERATIONS}.
         *
         * <p>Once this many operations are queued or running, the task thread blocks until one
         * completes. One already lets encoding overlap one upload but measured the task thread
         * waiting for the permit; a larger value only lets more work queue, since the uploader
         * never uploads in parallel. The uploader adds at most this many chunks of upload payload
         * per writer, independent of the number of open destinations; the open files' own chunks
         * are separate. No upper bound is imposed, because the value adds no thread or client, only
         * that heap.
         *
         * @param maxInFlightUploadOperations the per-writer operation bound, positive
         * @return this builder
         */
        public Builder maxInFlightUploadOperations(int maxInFlightUploadOperations) {
            Preconditions.checkArgument(
                    maxInFlightUploadOperations > 0,
                    "maxInFlightUploadOperations must be positive: %s",
                    maxInFlightUploadOperations);
            this.maxInFlightUploadOperations = maxInFlightUploadOperations;
            return this;
        }

        /**
         * Sets the maximum number of destination actions this committer executes concurrently. Each
         * pooled worker owns one thread and one BigQuery REST client. Before the pool is
         * initialized, a single-destination phase instead runs on the caller; later singleton
         * phases reuse the pool. Defaults to {@link
         * FileLoadsOptions#DEFAULT_MAX_CONCURRENT_DESTINATIONS}; values above 64 are rejected to
         * keep client, thread, and in-flight state bounded.
         *
         * @param maxConcurrentDestinations the committer-wide destination bound, from 1 through 64
         * @return this builder
         */
        public Builder maxConcurrentDestinations(int maxConcurrentDestinations) {
            Preconditions.checkArgument(
                    maxConcurrentDestinations > 0,
                    "maxConcurrentDestinations must be positive: %s",
                    maxConcurrentDestinations);
            Preconditions.checkArgument(
                    maxConcurrentDestinations <= MAX_CONCURRENT_DESTINATIONS,
                    "maxConcurrentDestinations must be at most %s: %s",
                    MAX_CONCURRENT_DESTINATIONS,
                    maxConcurrentDestinations);
            this.maxConcurrentDestinations = maxConcurrentDestinations;
            return this;
        }

        /**
         * Sets how many delete batches the committer sends to Cloud Storage at once when it deletes
         * a commit's staged files. Defaults to {@link
         * FileLoadsOptions#DEFAULT_MAX_CONCURRENT_STAGING_DELETE_BATCHES}; 1 sends one batch at a
         * time, and without {@link #backgroundStagingDeleteEnabled(boolean)} does so on the
         * committer thread and starts no thread.
         *
         * <p>A batch is one Cloud Storage batch request of at most 100 objects. A request of 100
         * objects took 3 to 8 seconds however many were in flight when measured, so the deletion
         * time follows the number of batches in flight rather than their size: a commit's files are
         * split into as many batches as keep every slot busy, down to 10 objects a batch. One batch
         * in flight deleted about 15 objects a second when measured, and the rate grew nearly
         * linearly with the batches in flight up to 16.
         *
         * <p>Every deletion counts as one object write against the staging bucket's request rate,
         * which Cloud Storage initially supports at about 1,000 writes a second and scales up from
         * gradually; the writers' uploads count against the same rate. Above about 32 batches in
         * flight the deletions alone can approach it. A deletion the service refuses is counted in
         * {@code stagingFilesNotDeleted} and left to the bucket's lifecycle rule; it does not fail
         * the commit. Values above 64 are rejected to keep the committer's threads bounded.
         *
         * @param maxConcurrentStagingDeleteBatches the delete batches in flight, from 1 through 64
         * @return this builder
         */
        public Builder maxConcurrentStagingDeleteBatches(int maxConcurrentStagingDeleteBatches) {
            Preconditions.checkArgument(
                    maxConcurrentStagingDeleteBatches > 0,
                    "maxConcurrentStagingDeleteBatches must be positive: %s",
                    maxConcurrentStagingDeleteBatches);
            Preconditions.checkArgument(
                    maxConcurrentStagingDeleteBatches <= MAX_CONCURRENT_STAGING_DELETE_BATCHES,
                    "maxConcurrentStagingDeleteBatches must be at most %s: %s",
                    MAX_CONCURRENT_STAGING_DELETE_BATCHES,
                    maxConcurrentStagingDeleteBatches);
            this.maxConcurrentStagingDeleteBatches = maxConcurrentStagingDeleteBatches;
            return this;
        }

        /**
         * Sets whether a commit returns before its staged files are deleted. Defaults to {@link
         * FileLoadsOptions#DEFAULT_BACKGROUND_STAGING_DELETE_ENABLED}: off, a commit returns once
         * the deletion of its staged files has ended, or once the committer thread is interrupted
         * while it waits, leaving the batches already sent to finish.
         *
         * <p>Enabled, the committer hands the files to a background deletion once every load, copy
         * and terminal query of the commit has succeeded and its temporary-table cleanup has
         * returned normally, the same point a synchronous deletion starts at, and the commit
         * returns. At most one commit's deletion is outstanding: the next commit waits for it after
         * its own jobs have finished, so a deletion that falls behind delays checkpoints rather
         * than queueing. When the committer closes, at the end of a bounded input, on
         * stop-with-savepoint, or on cancellation, it waits up to 30 seconds for an outstanding
         * deletion and leaves the rest to the staging bucket's lifecycle rule. {@link
         * #maxConcurrentStagingDeleteBatches(int)} applies in both modes.
         *
         * @param backgroundStagingDeleteEnabled whether a commit returns before its staged files
         *     are deleted
         * @return this builder
         */
        public Builder backgroundStagingDeleteEnabled(boolean backgroundStagingDeleteEnabled) {
            this.backgroundStagingDeleteEnabled = backgroundStagingDeleteEnabled;
            return this;
        }

        /**
         * Sets how long an inactive destination file remains open before it is finished and its
         * conversion state is released. Defaults to {@link
         * FileLoadsOptions#DEFAULT_DESTINATION_IDLE_TIMEOUT}.
         *
         * @param destinationIdleTimeout the idle timeout, at least 1 ms
         * @return this builder
         */
        public Builder destinationIdleTimeout(Duration destinationIdleTimeout) {
            this.destinationIdleTimeout =
                    OptionChecks.checkAtLeastOneMilli(
                            destinationIdleTimeout, "destinationIdleTimeout");
            return this;
        }

        /**
         * Sets the largest serialized protobuf row accepted by the staging writer. Larger rows are
         * routed to the configured failure handler before conversion state or a staging file is
         * created. Defaults to {@link FileLoadsOptions#DEFAULT_MAX_SERIALIZED_ROW_BYTES}.
         *
         * @param maxSerializedRowBytes the serialized row limit in bytes, positive
         * @return this builder
         */
        public Builder maxSerializedRowBytes(long maxSerializedRowBytes) {
            Preconditions.checkArgument(
                    maxSerializedRowBytes > 0,
                    "maxSerializedRowBytes must be positive: %s",
                    maxSerializedRowBytes);
            this.maxSerializedRowBytes = maxSerializedRowBytes;
            return this;
        }

        /**
         * Sets the format staging files are written in. Defaults to {@link StagingFormat#AVRO},
         * which is the recommended value; see {@link StagingFormat#PARQUET} for what choosing the
         * other one costs.
         *
         * <p>Selecting {@code PARQUET} requires {@code org.apache.parquet:parquet-avro} on the
         * runtime classpath, and — unless {@link ParquetCompression#NONE} is also selected — a
         * Hadoop runtime, neither of which this connector ships. Both are checked here, on the
         * client, so a missing dependency fails when the job graph is built rather than on a
         * TaskManager when the first staging file is opened. A client whose classpath differs from
         * the cluster's can still defeat that, which is why the docs name the artifacts.
         *
         * @param stagingFormat the staging format
         * @return this builder
         */
        public Builder stagingFormat(StagingFormat stagingFormat) {
            this.stagingFormat =
                    Preconditions.checkNotNull(stagingFormat, "stagingFormat must not be null");
            return this;
        }

        /**
         * Sets how {@link StagingFormat#PARQUET} staging files are compressed. Defaults to {@link
         * ParquetCompression#ZSTD}. Rejected when the staging format is {@link StagingFormat#AVRO},
         * whose codec {@link #avroCompression(AvroCompression)} sets — an ignored option is worse
         * than a rejected one.
         *
         * @param parquetCompression the Parquet codec
         * @return this builder
         */
        public Builder parquetCompression(ParquetCompression parquetCompression) {
            this.parquetCompression =
                    Preconditions.checkNotNull(
                            parquetCompression, "parquetCompression must not be null");
            return this;
        }

        /**
         * Sets how {@link StagingFormat#AVRO} staging files are compressed. Defaults to {@link
         * AvroCompression#ZSTD}. Rejected when the staging format is {@link StagingFormat#PARQUET},
         * whose codec {@link #parquetCompression(ParquetCompression)} sets.
         *
         * <p>{@link AvroCompression#NONE} spends the least CPU on the writer's task thread and
         * stages the most bytes; the datastream page's tuning section gives the measured trade-off.
         *
         * @param avroCompression the Avro codec
         * @return this builder
         */
        public Builder avroCompression(AvroCompression avroCompression) {
            this.avroCompression =
                    Preconditions.checkNotNull(avroCompression, "avroCompression must not be null");
            return this;
        }

        /**
         * Sets the zstandard level of every staging file written with zstandard: Avro files under
         * {@link AvroCompression#ZSTD}, and Parquet files under {@link ParquetCompression#ZSTD}.
         * Defaults to {@link FileLoadsOptions#DEFAULT_ZSTD_LEVEL}. Rejected when the selected codec
         * is {@code NONE}, which has no level.
         *
         * <p>A negative level is one of zstandard's fast levels: less CPU and more bytes. A level
         * above the default buys little size for much more CPU, and each Avro block or Parquet page
         * then allocates a larger native compression context: zstandard estimates about 90 MiB at
         * 19, the highest level accepted. {@code 0} is rejected because zstandard reads it as its
         * default level, which {@code 3} states plainly.
         *
         * @param zstdLevel the level, from -131,072 to 19, not {@code 0}
         * @return this builder
         */
        public Builder zstdLevel(int zstdLevel) {
            Preconditions.checkArgument(
                    zstdLevel >= MIN_ZSTD_LEVEL && zstdLevel <= MAX_ZSTD_LEVEL && zstdLevel != 0,
                    "zstdLevel must be from %s to %s and not 0: %s",
                    MIN_ZSTD_LEVEL,
                    MAX_ZSTD_LEVEL,
                    zstdLevel);
            this.zstdLevel = zstdLevel;
            return this;
        }

        /**
         * Sets the first backoff between polls of a submitted load, copy, or query job's
         * completion. Defaults to {@link FileLoadsOptions#DEFAULT_LOAD_JOB_POLL_INITIAL_BACKOFF}.
         * The longer it is, the later a commit may notice that a short job it waits for has
         * finished; lowering it can shorten such a commit at the cost of more {@code jobs.get}
         * calls. There is no attempt cap to configure — see the class javadoc.
         *
         * @param loadJobPollInitialBackoff the first poll backoff, at least 1 ms
         * @return this builder
         */
        public Builder loadJobPollInitialBackoff(Duration loadJobPollInitialBackoff) {
            this.loadJobPollInitialBackoff =
                    OptionChecks.checkAtLeastOneMilli(
                            loadJobPollInitialBackoff, "loadJobPollInitialBackoff");
            return this;
        }

        /**
         * Caps the backoff between polls of a submitted load, copy, or query job's completion. Must
         * be at least the initial backoff. Defaults to {@link
         * FileLoadsOptions#DEFAULT_LOAD_JOB_POLL_MAX_BACKOFF}, or to the initial backoff when that
         * is longer.
         *
         * <p>The longer the cap, the later a commit may notice that a long job it waits for has
         * finished, and a commit waits for its loads, copies, and terminal query one after another,
         * so that delay can recur at each of those waits. Lowering the cap can shorten such a
         * commit at the cost of more {@code jobs.get} calls.
         *
         * @param loadJobPollMaxBackoff the poll backoff cap, at least 1 ms
         * @return this builder
         */
        public Builder loadJobPollMaxBackoff(Duration loadJobPollMaxBackoff) {
            this.loadJobPollMaxBackoff =
                    OptionChecks.checkAtLeastOneMilli(
                            loadJobPollMaxBackoff, "loadJobPollMaxBackoff");
            return this;
        }

        /**
         * Sets the first backoff after losing an etag race while reconciling a destination table's
         * schema. Defaults to {@link FileLoadsOptions#DEFAULT_SCHEMA_RECONCILE_INITIAL_BACKOFF}.
         *
         * @param schemaReconcileInitialBackoff the first backoff, at least 1 ms
         * @return this builder
         */
        public Builder schemaReconcileInitialBackoff(Duration schemaReconcileInitialBackoff) {
            this.schemaReconcileInitialBackoff =
                    OptionChecks.checkAtLeastOneMilli(
                            schemaReconcileInitialBackoff, "schemaReconcileInitialBackoff");
            return this;
        }

        /**
         * Caps the backoff of the schema-reconcile budget. Must be at least the initial backoff.
         * Defaults to {@link FileLoadsOptions#DEFAULT_SCHEMA_RECONCILE_MAX_BACKOFF}.
         *
         * @param schemaReconcileMaxBackoff the backoff cap, at least 1 ms
         * @return this builder
         */
        public Builder schemaReconcileMaxBackoff(Duration schemaReconcileMaxBackoff) {
            this.schemaReconcileMaxBackoff =
                    OptionChecks.checkAtLeastOneMilli(
                            schemaReconcileMaxBackoff, "schemaReconcileMaxBackoff");
            return this;
        }

        /**
         * Caps the attempts at reconciling a destination table's schema. Defaults to {@link
         * FileLoadsOptions#DEFAULT_SCHEMA_RECONCILE_MAX_ATTEMPTS}. Each attempt is a fresh read,
         * union and etag-conditioned update, so only lost races consume attempts — raise it when
         * something outside this job updates the same table concurrently.
         *
         * @param schemaReconcileMaxAttempts the attempt cap, positive
         * @return this builder
         */
        public Builder schemaReconcileMaxAttempts(int schemaReconcileMaxAttempts) {
            Preconditions.checkArgument(
                    schemaReconcileMaxAttempts > 0,
                    "schemaReconcileMaxAttempts must be positive: %s",
                    schemaReconcileMaxAttempts);
            this.schemaReconcileMaxAttempts = schemaReconcileMaxAttempts;
            return this;
        }

        /**
         * Sets the first delay of the staging client's retries. Defaults to {@link
         * FileLoadsOptions#DEFAULT_STAGING_RETRY_INITIAL_DELAY}.
         *
         * <p>The five {@code stagingRetry*} settings are the Cloud Storage client's retry settings,
         * and they govern the calls the client retries itself: opening, writing and finalizing a
         * staging upload. Together they bound how long an upload rides out a Cloud Storage outage
         * before it fails the task. The client does not retry a deletion that fails transiently;
         * the committer retries one on its own budget, the {@code stagingDelete*} settings,
         * starting with {@link #stagingDeleteInitialBackoff(Duration)}.
         *
         * <p><b>{@code Duration.ZERO} is settable</b> and removes every delay, not only the first:
         * each later delay grows from the one before it, so it stays zero. A positive
         * sub-millisecond value is refused, because the client sleeps for each retry delay in whole
         * milliseconds and it would silently become that zero (ADR-0068).
         *
         * @param stagingRetryInitialDelay the first retry delay, at least 1 ms or {@code
         *     Duration.ZERO}, and at most {@code Duration.ofNanos(Long.MAX_VALUE)}
         * @return this builder
         */
        public Builder stagingRetryInitialDelay(Duration stagingRetryInitialDelay) {
            OptionChecks.checkAtLeastOneMilliOrZero(
                    stagingRetryInitialDelay, "stagingRetryInitialDelay");
            // The client's retrier converts each retry delay to nanoseconds, so both delay
            // settings are bounded there (ADR-0068). The budget is compared, never converted to
            // nanoseconds.
            this.stagingRetryInitialDelay =
                    OptionChecks.checkExpressibleInNanos(
                            stagingRetryInitialDelay, "stagingRetryInitialDelay");
            return this;
        }

        /**
         * Sets the factor the staging client's retry delays grow by. Defaults to {@link
         * FileLoadsOptions#DEFAULT_STAGING_RETRY_DELAY_MULTIPLIER}. See {@link
         * #stagingRetryInitialDelay(Duration)} for what the staging retry settings govern.
         *
         * @param stagingRetryDelayMultiplier the multiplier, at least 1.0
         * @return this builder
         */
        public Builder stagingRetryDelayMultiplier(double stagingRetryDelayMultiplier) {
            Preconditions.checkArgument(
                    stagingRetryDelayMultiplier >= 1.0,
                    "stagingRetryDelayMultiplier must be at least 1.0: %s",
                    stagingRetryDelayMultiplier);
            this.stagingRetryDelayMultiplier = stagingRetryDelayMultiplier;
            return this;
        }

        /**
         * Caps the staging client's retry delays. Must be at least the initial delay. Defaults to
         * {@link FileLoadsOptions#DEFAULT_STAGING_RETRY_MAX_DELAY}. See {@link
         * #stagingRetryInitialDelay(Duration)} for what the staging retry settings govern.
         *
         * <p><b>{@code Duration.ZERO} is settable</b>, with a zero {@link
         * #stagingRetryInitialDelay(Duration)}, and clamps every retry delay to none. A positive
         * sub-millisecond value is refused, because the client sleeps for each retry delay in whole
         * milliseconds and it would silently become that zero (ADR-0068).
         *
         * @param stagingRetryMaxDelay the delay cap, at least 1 ms or {@code Duration.ZERO}, and at
         *     most {@code Duration.ofNanos(Long.MAX_VALUE)}
         * @return this builder
         */
        public Builder stagingRetryMaxDelay(Duration stagingRetryMaxDelay) {
            OptionChecks.checkAtLeastOneMilliOrZero(stagingRetryMaxDelay, "stagingRetryMaxDelay");
            this.stagingRetryMaxDelay =
                    OptionChecks.checkExpressibleInNanos(
                            stagingRetryMaxDelay, "stagingRetryMaxDelay");
            return this;
        }

        /**
         * Caps the attempts the staging client makes at one upload call, the first one included, so
         * {@code 1} turns retries off. Defaults to {@link
         * FileLoadsOptions#DEFAULT_STAGING_RETRY_MAX_ATTEMPTS}. See {@link
         * #stagingRetryInitialDelay(Duration)} for what the staging retry settings govern.
         *
         * @param stagingRetryMaxAttempts the attempt cap, positive
         * @return this builder
         */
        public Builder stagingRetryMaxAttempts(int stagingRetryMaxAttempts) {
            Preconditions.checkArgument(
                    stagingRetryMaxAttempts > 0,
                    "stagingRetryMaxAttempts must be positive: %s",
                    stagingRetryMaxAttempts);
            this.stagingRetryMaxAttempts = stagingRetryMaxAttempts;
            return this;
        }

        /**
         * Sets the wall-clock budget the staging client spends retrying one upload call, whichever
         * attempt it is on. The client checks it between attempts, so a request already sent when
         * it runs out is still answered, within the client's HTTP timeouts. Defaults to {@link
         * FileLoadsOptions#DEFAULT_STAGING_RETRY_TOTAL_TIMEOUT}. See {@link
         * #stagingRetryInitialDelay(Duration)} for what the staging retry settings govern.
         *
         * <p><b>{@code Duration.ZERO} means no time limit</b>, which is the client's own reading of
         * it: only {@link #stagingRetryMaxAttempts(int)} then ends the retries. The client compares
         * a positive budget as a {@code Duration}, without truncating it, so a sub-millisecond one
         * is a very short budget rather than a zero (ADR-0068).
         *
         * @param stagingRetryTotalTimeout the retry budget, zero or positive, and at most {@code
         *     Duration.ofMillis(Long.MAX_VALUE)}
         * @return this builder
         */
        public Builder stagingRetryTotalTimeout(Duration stagingRetryTotalTimeout) {
            Preconditions.checkNotNull(
                    stagingRetryTotalTimeout, "stagingRetryTotalTimeout must not be null");
            Preconditions.checkArgument(
                    !stagingRetryTotalTimeout.isNegative(),
                    "stagingRetryTotalTimeout must not be negative: %s",
                    stagingRetryTotalTimeout);
            // gax's RetrySettings checks the budget with toMillis() when the client's settings are
            // built, which would otherwise throw there.
            Preconditions.checkArgument(
                    stagingRetryTotalTimeout.compareTo(Duration.ofMillis(Long.MAX_VALUE)) <= 0,
                    "stagingRetryTotalTimeout must be convertible to milliseconds without"
                            + " overflow: %s",
                    stagingRetryTotalTimeout);
            this.stagingRetryTotalTimeout = stagingRetryTotalTimeout;
            return this;
        }

        /**
         * Sets the first backoff before the committer sends again the deletions of staged files
         * that failed transiently after a commit. Defaults to {@link
         * FileLoadsOptions#DEFAULT_STAGING_DELETE_INITIAL_BACKOFF}.
         *
         * <p>The three {@code stagingDelete*} settings are the committer's budget for those
         * retries, which the Cloud Storage client does not make. The backoff doubles up to {@link
         * #stagingDeleteMaxBackoff(Duration)}, and {@link #stagingDeleteMaxAttempts(int)} bounds
         * the attempts, the first one included, at the deletion of one delete batch of up to 100
         * files. A deletion still failing when they are spent leaves its file to the bucket's
         * lifecycle rule; a synchronous deletion holds the commit back while it retries.
         *
         * @param stagingDeleteInitialBackoff the first backoff, at least 1 ms
         * @return this builder
         */
        public Builder stagingDeleteInitialBackoff(Duration stagingDeleteInitialBackoff) {
            this.stagingDeleteInitialBackoff =
                    OptionChecks.checkAtLeastOneMilli(
                            stagingDeleteInitialBackoff, "stagingDeleteInitialBackoff");
            return this;
        }

        /**
         * Caps the backoff of the staged-file deletion budget. Must be at least the initial
         * backoff. Defaults to {@link FileLoadsOptions#DEFAULT_STAGING_DELETE_MAX_BACKOFF}. See
         * {@link #stagingDeleteInitialBackoff(Duration)} for what the budget governs.
         *
         * @param stagingDeleteMaxBackoff the backoff cap, at least 1 ms
         * @return this builder
         */
        public Builder stagingDeleteMaxBackoff(Duration stagingDeleteMaxBackoff) {
            this.stagingDeleteMaxBackoff =
                    OptionChecks.checkAtLeastOneMilli(
                            stagingDeleteMaxBackoff, "stagingDeleteMaxBackoff");
            return this;
        }

        /**
         * Caps the attempts at deleting a delete batch's staged files, the first one included, so
         * {@code 1} turns the deletion retries off. Defaults to {@link
         * FileLoadsOptions#DEFAULT_STAGING_DELETE_MAX_ATTEMPTS}. See {@link
         * #stagingDeleteInitialBackoff(Duration)} for what the budget governs.
         *
         * @param stagingDeleteMaxAttempts the attempt cap, positive
         * @return this builder
         */
        public Builder stagingDeleteMaxAttempts(int stagingDeleteMaxAttempts) {
            Preconditions.checkArgument(
                    stagingDeleteMaxAttempts > 0,
                    "stagingDeleteMaxAttempts must be positive: %s",
                    stagingDeleteMaxAttempts);
            this.stagingDeleteMaxAttempts = stagingDeleteMaxAttempts;
            return this;
        }

        /**
         * Registers per-table {@code recordsSend} and {@code sendErrors} counters beside the
         * writer's totals. Defaults to {@code false}.
         *
         * <p>Off by default because Flink cannot unregister a metric: with a per-record {@code
         * destinationResolver} the table set is unbounded — a table per day, a table per tenant —
         * so every table the job ever writes to keeps a row in the metric registry for the lifetime
         * of the task. Switch it on for a sink whose destinations are few and known.
         *
         * @param perDestinationMetrics whether to register per-table counters
         * @return this builder
         */
        public Builder perDestinationMetrics(boolean perDestinationMetrics) {
            this.perDestinationMetrics = perDestinationMetrics;
            return this;
        }

        /**
         * The cap {@link #build()} uses: the one set, or else the default raised to the initial
         * backoff, so an initial backoff set alone above the default still builds.
         */
        private Duration effectiveLoadJobPollMaxBackoff() {
            if (loadJobPollMaxBackoff != null) {
                return loadJobPollMaxBackoff;
            }
            return DEFAULT_LOAD_JOB_POLL_MAX_BACKOFF.compareTo(loadJobPollInitialBackoff) >= 0
                    ? DEFAULT_LOAD_JOB_POLL_MAX_BACKOFF
                    : loadJobPollInitialBackoff;
        }

        /**
         * Builds the options.
         *
         * @return the options
         */
        public FileLoadsOptions build() {
            Preconditions.checkState(
                    stagingPath != null, "stagingPath is required: set stagingPath(\"gs://...\").");
            Preconditions.checkState(
                    maxPendingFiles >= maxOpenDestinations,
                    "maxPendingFiles must be >= maxOpenDestinations: %s < %s",
                    maxPendingFiles,
                    maxOpenDestinations);
            Preconditions.checkState(
                    effectiveLoadJobPollMaxBackoff().compareTo(loadJobPollInitialBackoff) >= 0,
                    "loadJobPollMaxBackoff must be >= loadJobPollInitialBackoff: %s < %s",
                    loadJobPollMaxBackoff,
                    loadJobPollInitialBackoff);
            Preconditions.checkState(
                    backgroundStagingUploadEnabled || maxInFlightUploadOperations == null,
                    "maxInFlightUploadOperations is only accepted with"
                            + " backgroundStagingUploadEnabled(true): without the uploader nothing"
                            + " queues.");
            Preconditions.checkState(
                    stagingFormat == StagingFormat.PARQUET || parquetCompression == null,
                    "parquetCompression is only accepted with stagingFormat(PARQUET): use"
                            + " avroCompression(...) for the Avro staging codec.");
            Preconditions.checkState(
                    stagingFormat == StagingFormat.AVRO || avroCompression == null,
                    "avroCompression is only accepted with stagingFormat(AVRO): use"
                            + " parquetCompression(...) for the Parquet staging codec.");
            boolean uncompressed =
                    stagingFormat == StagingFormat.AVRO
                            ? avroCompression == AvroCompression.NONE
                            : parquetCompression == ParquetCompression.NONE;
            Preconditions.checkState(
                    zstdLevel == null || !uncompressed,
                    "zstdLevel is only accepted with a zstandard codec: the %s staging codec is"
                            + " NONE.",
                    stagingFormat.name());
            if (stagingFormat == StagingFormat.PARQUET) {
                checkParquetOnClasspath(
                        parquetCompression == null
                                ? DEFAULT_PARQUET_COMPRESSION
                                : parquetCompression);
            }
            Preconditions.checkState(
                    schemaReconcileMaxBackoff.compareTo(schemaReconcileInitialBackoff) >= 0,
                    "schemaReconcileMaxBackoff must be >= schemaReconcileInitialBackoff: %s < %s",
                    schemaReconcileMaxBackoff,
                    schemaReconcileInitialBackoff);
            Preconditions.checkState(
                    stagingRetryMaxDelay.compareTo(stagingRetryInitialDelay) >= 0,
                    "stagingRetryMaxDelay must be >= stagingRetryInitialDelay: %s < %s",
                    stagingRetryMaxDelay,
                    stagingRetryInitialDelay);
            Preconditions.checkState(
                    stagingDeleteMaxBackoff.compareTo(stagingDeleteInitialBackoff) >= 0,
                    "stagingDeleteMaxBackoff must be >= stagingDeleteInitialBackoff: %s < %s",
                    stagingDeleteMaxBackoff,
                    stagingDeleteInitialBackoff);
            return new FileLoadsOptions(this);
        }

        /**
         * Fails at graph construction, with the artifact to add, rather than on a TaskManager with
         * a {@code NoClassDefFoundError} the first time a staging file is opened.
         *
         * <p>Two probes, not one: compressed Parquet also needs Hadoop, because every codec in
         * {@code parquet-hadoop} is resolved through Hadoop's {@code CompressionCodec} SPI — so a
         * classpath with parquet and no Hadoop works for {@link ParquetCompression#NONE} and fails
         * for anything else, and the message has to say which of the two is missing.
         */
        private static void checkParquetOnClasspath(ParquetCompression compression) {
            checkClass(
                    "org.apache.parquet.avro.AvroParquetWriter",
                    "stagingFormat(PARQUET) needs org.apache.parquet:parquet-avro on the runtime"
                            + " classpath; this connector does not ship it.");
            if (compression != ParquetCompression.NONE) {
                checkClass(
                        "org.apache.hadoop.conf.Configuration",
                        "stagingFormat(PARQUET) with parquetCompression("
                                + compression.name()
                                + ") needs a Hadoop runtime (org.apache.hadoop:hadoop-common and"
                                + " its dependencies) on the runtime classpath: every Parquet codec"
                                + " is resolved through Hadoop's CompressionCodec SPI. Use"
                                + " parquetCompression(NONE) to stage Parquet without Hadoop, at"
                                + " the cost of substantially larger staging files.");
            }
        }

        private static void checkClass(String className, String message) {
            try {
                Class.forName(className, false, FileLoadsOptions.class.getClassLoader());
            } catch (ClassNotFoundException | LinkageError e) {
                throw new IllegalStateException(message, e);
            }
        }
    }
}
