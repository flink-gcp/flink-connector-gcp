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

package io.github.flink.gcp.connector.bigquery.table.sink;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;

import io.github.flink.gcp.connector.base.table.OptionSetters;
import io.github.flink.gcp.connector.bigquery.sink.WriteMethod;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsOptions;
import io.github.flink.gcp.connector.bigquery.table.BigQueryConnectorOptions;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/**
 * Maps the {@code sink.file-loads.*} options onto {@link FileLoadsOptions}.
 *
 * <p>Under the same contract as {@code DefaultStreamOptionsMapper}: every knob is applied through
 * {@link OptionSetters}, no default is introduced, and each bound — a staging path that is not a
 * {@code gs://} URI, a blank temp dataset, a sub-millisecond backoff — stays with the builder,
 * whose rejection is renamed to the option key (issue #1030).
 *
 * <p><b>It always builds</b>, for the reason {@code BufferedStreamOptionsMapper} states: {@code
 * fileLoadsOptions(...)} is <em>required</em> for {@code FILE_LOADS}, so whether an options object
 * is wanted is decided by the write method — which the factory knows — and not by key presence.
 * {@link #presentKeys(ReadableConfig)} survives for the factory's wrong-family check.
 *
 * <p>Two rules are owned here rather than left to the builder. The first fires on an
 * <em>absent</em> option, which no setter ever sees: <b>a missing staging path</b>. {@code
 * FileLoadsOptions.build()} rejects it too, but names {@code stagingPath("gs://...")}, a builder
 * method a SQL user cannot call — and this is the one option on the whole table surface that has no
 * default, so its message is all that stands between a DDL and a write method with nowhere to
 * stage. The second compares two options and therefore names both DDL keys before the builder can
 * reject the same relationship in Java setter vocabulary.
 */
@Internal
public final class FileLoadsOptionsMapper {

    /** Every key of the family, for the "is any of these set?" scan. */
    @VisibleForTesting
    static final List<ConfigOption<?>> FAMILY =
            Arrays.asList(
                    BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_PATH,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_ENDPOINT,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_TEMP_DATASET,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_TEMP_TABLE_EXPIRATION,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_WRITE_DISPOSITION,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_MIN_CHECKPOINT_INTERVAL,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_STAGING_FILE_BYTES,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_LOAD_JOB_BYTES,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_OPEN_DESTINATIONS,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_PENDING_FILES,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_UPLOAD_CHUNK_BYTES,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_BACKGROUND_STAGING_UPLOAD_ENABLED,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_IN_FLIGHT_MAX_UPLOAD_OPERATIONS,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_CONCURRENT_STAGING_DELETE_BATCHES,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_BACKGROUND_STAGING_DELETE_ENABLED,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_DESTINATION_IDLE_TIMEOUT,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_SERIALIZED_ROW_BYTES,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_FORMAT,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_PARQUET_COMPRESSION,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_AVRO_COMPRESSION,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_ZSTD_LEVEL,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_LOAD_JOB_POLL_INITIAL_BACKOFF,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_LOAD_JOB_POLL_MAX_BACKOFF,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_SCHEMA_RECONCILE_INITIAL_BACKOFF,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_SCHEMA_RECONCILE_MAX_BACKOFF,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_SCHEMA_RECONCILE_MAX_ATTEMPTS,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_INITIAL_DELAY,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_DELAY_MULTIPLIER,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_MAX_DELAY,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_MAX_ATTEMPTS,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_TOTAL_TIMEOUT,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_DELETE_INITIAL_BACKOFF,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_DELETE_MAX_BACKOFF,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_DELETE_MAX_ATTEMPTS,
                    BigQueryConnectorOptions.SINK_FILE_LOADS_METRICS_PER_DESTINATION);

    private FileLoadsOptionsMapper() {}

    /** Returns the keys of the family that the given configuration sets, in declaration order. */
    public static List<String> presentKeys(ReadableConfig config) {
        List<String> present = new ArrayList<>();
        for (ConfigOption<?> option : FAMILY) {
            if (config.getOptional(option).isPresent()) {
                present.add(option.key());
            }
        }
        return present;
    }

    /**
     * Builds the options, leaving every knob the configuration does not set at its default.
     *
     * @param config the table's options
     * @return the options, never {@code null}
     * @throws ValidationException if the staging path, which has no default, is not set
     */
    public static FileLoadsOptions map(ReadableConfig config) {
        Optional<String> stagingPath =
                config.getOptional(BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_PATH);
        if (!stagingPath.isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' is required when '%s' is '%s': that write method stages"
                                    + " rows as files on Cloud Storage before loading them, and"
                                    + " there is no default location to stage them in.",
                            BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_PATH.key(),
                            BigQueryConnectorOptions.SINK_WRITE_METHOD.key(),
                            WriteMethod.FILE_LOADS));
        }
        // Before the setters, as the Firestore mapper does, so a depth given without the uploader
        // is
        // named for that rather than for its value.
        rejectUploadDepthWithoutUploader(config);
        FileLoadsOptions.Builder builder = FileLoadsOptions.builder();
        OptionSetters.accept(
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_PATH.key(),
                stagingPath.get(),
                builder::stagingPath);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_ENDPOINT,
                builder::stagingEndpoint);

        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_TEMP_DATASET,
                builder::tempDataset);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_TEMP_TABLE_EXPIRATION,
                builder::tempTableExpiration);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_WRITE_DISPOSITION,
                builder::writeDisposition);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_MIN_CHECKPOINT_INTERVAL,
                builder::minCheckpointInterval);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_STAGING_FILE_BYTES,
                size -> builder.maxStagingFileBytes(size.getBytes()));
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_LOAD_JOB_BYTES,
                size -> builder.maxLoadJobBytes(size.getBytes()));
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_OPEN_DESTINATIONS,
                builder::maxOpenDestinations);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_PENDING_FILES,
                builder::maxPendingFiles);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_UPLOAD_CHUNK_BYTES,
                size -> builder.stagingUploadChunkBytes(size.getBytes()));
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_BACKGROUND_STAGING_UPLOAD_ENABLED,
                builder::backgroundStagingUploadEnabled);
        // Applied unconditionally, so the builder's "only with the uploader" rule holds; the check
        // above restates it in option keys, which a cross-field build() failure cannot name.
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_IN_FLIGHT_MAX_UPLOAD_OPERATIONS,
                builder::maxInFlightUploadOperations);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_CONCURRENT_STAGING_DELETE_BATCHES,
                builder::maxConcurrentStagingDeleteBatches);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_BACKGROUND_STAGING_DELETE_ENABLED,
                builder::backgroundStagingDeleteEnabled);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_DESTINATION_IDLE_TIMEOUT,
                builder::destinationIdleTimeout);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_SERIALIZED_ROW_BYTES,
                size -> builder.maxSerializedRowBytes(size.getBytes()));
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_FORMAT,
                builder::stagingFormat);
        // Applied unconditionally, so the builder's "only with PARQUET" rule fires for a DDL that
        // sets it under Avro rather than the mapper quietly dropping it.
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_PARQUET_COMPRESSION,
                builder::parquetCompression);
        // Likewise unconditional: the builder rejects the Avro codec under Parquet, and a level
        // for a codec that has none.
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_AVRO_COMPRESSION,
                builder::avroCompression);
        OptionSetters.apply(
                config, BigQueryConnectorOptions.SINK_FILE_LOADS_ZSTD_LEVEL, builder::zstdLevel);

        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_LOAD_JOB_POLL_INITIAL_BACKOFF,
                builder::loadJobPollInitialBackoff);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_LOAD_JOB_POLL_MAX_BACKOFF,
                builder::loadJobPollMaxBackoff);

        // The keys are spelled after the schemaReconcile* setters and getters, which is what
        // keeps them clear of the unrelated sink.schema-update.* family.
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_SCHEMA_RECONCILE_INITIAL_BACKOFF,
                builder::schemaReconcileInitialBackoff);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_SCHEMA_RECONCILE_MAX_BACKOFF,
                builder::schemaReconcileMaxBackoff);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_SCHEMA_RECONCILE_MAX_ATTEMPTS,
                builder::schemaReconcileMaxAttempts);

        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_INITIAL_DELAY,
                builder::stagingRetryInitialDelay);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_DELAY_MULTIPLIER,
                builder::stagingRetryDelayMultiplier);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_MAX_DELAY,
                builder::stagingRetryMaxDelay);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_MAX_ATTEMPTS,
                builder::stagingRetryMaxAttempts);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_TOTAL_TIMEOUT,
                builder::stagingRetryTotalTimeout);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_DELETE_INITIAL_BACKOFF,
                builder::stagingDeleteInitialBackoff);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_DELETE_MAX_BACKOFF,
                builder::stagingDeleteMaxBackoff);
        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_DELETE_MAX_ATTEMPTS,
                builder::stagingDeleteMaxAttempts);

        OptionSetters.apply(
                config,
                BigQueryConnectorOptions.SINK_FILE_LOADS_METRICS_PER_DESTINATION,
                builder::perDestinationMetrics);

        int maxOpenDestinations =
                config.getOptional(BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_OPEN_DESTINATIONS)
                        .orElse(FileLoadsOptions.DEFAULT_MAX_OPEN_DESTINATIONS);
        int maxPendingFiles =
                config.getOptional(BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_PENDING_FILES)
                        .orElse(FileLoadsOptions.DEFAULT_MAX_PENDING_FILES);
        if (maxPendingFiles < maxOpenDestinations) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' (%d) must be at least option '%s' (%d).",
                            BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_PENDING_FILES.key(),
                            maxPendingFiles,
                            BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_OPEN_DESTINATIONS.key(),
                            maxOpenDestinations));
        }

        return builder.build();
    }

    /** The builder's background-staging-upload check, in option keys. */
    private static void rejectUploadDepthWithoutUploader(ReadableConfig config) {
        boolean enabled =
                config.getOptional(
                                BigQueryConnectorOptions
                                        .SINK_FILE_LOADS_BACKGROUND_STAGING_UPLOAD_ENABLED)
                        .orElse(FileLoadsOptions.DEFAULT_BACKGROUND_STAGING_UPLOAD_ENABLED);
        if (!enabled
                && config.getOptional(
                                BigQueryConnectorOptions
                                        .SINK_FILE_LOADS_IN_FLIGHT_MAX_UPLOAD_OPERATIONS)
                        .isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' sizes the background staging uploader, so it requires"
                                    + " option '%s' = true.",
                            BigQueryConnectorOptions.SINK_FILE_LOADS_IN_FLIGHT_MAX_UPLOAD_OPERATIONS
                                    .key(),
                            BigQueryConnectorOptions
                                    .SINK_FILE_LOADS_BACKGROUND_STAGING_UPLOAD_ENABLED
                                    .key()));
        }
    }
}
