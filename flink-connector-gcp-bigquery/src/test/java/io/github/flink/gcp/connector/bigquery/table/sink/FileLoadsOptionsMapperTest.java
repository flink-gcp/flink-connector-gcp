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

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.ValidationException;

import io.github.flink.gcp.connector.bigquery.sink.WriteDisposition;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.AvroCompression;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsOptions;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.ParquetCompression;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.StagingFormat;
import io.github.flink.gcp.connector.bigquery.table.BigQueryConnectorOptions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FileLoadsOptionsMapper}. */
class FileLoadsOptionsMapperTest {

    /** The key prefix the whole family shares, for the reflective coverage test below. */
    private static final String PREFIX = "sink.file-loads.";

    /**
     * Every {@code FileLoadsOptions.Builder} setter and the option that feeds it.
     *
     * <p>Keyed by <b>setter</b>, which is what a mapper calls. The keys are spelled after the
     * {@code schemaReconcile*} vocabulary, which keeps them clear of the unrelated {@code
     * sink.schema-update.*} family.
     */
    private static final Map<String, ConfigOption<?>> SETTER_TO_OPTION = new LinkedHashMap<>();

    static {
        SETTER_TO_OPTION.put("stagingPath", BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_PATH);
        SETTER_TO_OPTION.put(
                "stagingEndpoint", BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_ENDPOINT);
        SETTER_TO_OPTION.put("tempDataset", BigQueryConnectorOptions.SINK_FILE_LOADS_TEMP_DATASET);
        SETTER_TO_OPTION.put(
                "tempTableExpiration",
                BigQueryConnectorOptions.SINK_FILE_LOADS_TEMP_TABLE_EXPIRATION);
        SETTER_TO_OPTION.put(
                "writeDisposition", BigQueryConnectorOptions.SINK_FILE_LOADS_WRITE_DISPOSITION);
        SETTER_TO_OPTION.put(
                "minCheckpointInterval",
                BigQueryConnectorOptions.SINK_FILE_LOADS_MIN_CHECKPOINT_INTERVAL);
        SETTER_TO_OPTION.put(
                "maxStagingFileBytes",
                BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_STAGING_FILE_BYTES);
        SETTER_TO_OPTION.put(
                "maxLoadJobBytes", BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_LOAD_JOB_BYTES);
        SETTER_TO_OPTION.put(
                "maxOpenDestinations",
                BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_OPEN_DESTINATIONS);
        SETTER_TO_OPTION.put(
                "maxPendingFiles", BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_PENDING_FILES);
        SETTER_TO_OPTION.put(
                "stagingUploadChunkBytes",
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_UPLOAD_CHUNK_BYTES);
        SETTER_TO_OPTION.put(
                "backgroundStagingUploadEnabled",
                BigQueryConnectorOptions.SINK_FILE_LOADS_BACKGROUND_STAGING_UPLOAD_ENABLED);
        SETTER_TO_OPTION.put(
                "maxInFlightUploadOperations",
                BigQueryConnectorOptions.SINK_FILE_LOADS_IN_FLIGHT_MAX_UPLOAD_OPERATIONS);
        SETTER_TO_OPTION.put(
                "maxConcurrentStagingDeleteBatches",
                BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_CONCURRENT_STAGING_DELETE_BATCHES);
        SETTER_TO_OPTION.put(
                "backgroundStagingDeleteEnabled",
                BigQueryConnectorOptions.SINK_FILE_LOADS_BACKGROUND_STAGING_DELETE_ENABLED);
        SETTER_TO_OPTION.put(
                "destinationIdleTimeout",
                BigQueryConnectorOptions.SINK_FILE_LOADS_DESTINATION_IDLE_TIMEOUT);
        SETTER_TO_OPTION.put(
                "maxSerializedRowBytes",
                BigQueryConnectorOptions.SINK_FILE_LOADS_MAX_SERIALIZED_ROW_BYTES);
        SETTER_TO_OPTION.put(
                "stagingFormat", BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_FORMAT);
        SETTER_TO_OPTION.put(
                "parquetCompression", BigQueryConnectorOptions.SINK_FILE_LOADS_PARQUET_COMPRESSION);
        SETTER_TO_OPTION.put(
                "avroCompression", BigQueryConnectorOptions.SINK_FILE_LOADS_AVRO_COMPRESSION);
        SETTER_TO_OPTION.put("zstdLevel", BigQueryConnectorOptions.SINK_FILE_LOADS_ZSTD_LEVEL);
        SETTER_TO_OPTION.put(
                "loadJobPollInitialBackoff",
                BigQueryConnectorOptions.SINK_FILE_LOADS_LOAD_JOB_POLL_INITIAL_BACKOFF);
        SETTER_TO_OPTION.put(
                "loadJobPollMaxBackoff",
                BigQueryConnectorOptions.SINK_FILE_LOADS_LOAD_JOB_POLL_MAX_BACKOFF);
        SETTER_TO_OPTION.put(
                "schemaReconcileInitialBackoff",
                BigQueryConnectorOptions.SINK_FILE_LOADS_SCHEMA_RECONCILE_INITIAL_BACKOFF);
        SETTER_TO_OPTION.put(
                "schemaReconcileMaxBackoff",
                BigQueryConnectorOptions.SINK_FILE_LOADS_SCHEMA_RECONCILE_MAX_BACKOFF);
        SETTER_TO_OPTION.put(
                "schemaReconcileMaxAttempts",
                BigQueryConnectorOptions.SINK_FILE_LOADS_SCHEMA_RECONCILE_MAX_ATTEMPTS);
        SETTER_TO_OPTION.put(
                "stagingRetryInitialDelay",
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_INITIAL_DELAY);
        SETTER_TO_OPTION.put(
                "stagingRetryDelayMultiplier",
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_DELAY_MULTIPLIER);
        SETTER_TO_OPTION.put(
                "stagingRetryMaxDelay",
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_MAX_DELAY);
        SETTER_TO_OPTION.put(
                "stagingRetryMaxAttempts",
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_MAX_ATTEMPTS);
        SETTER_TO_OPTION.put(
                "stagingRetryTotalTimeout",
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_RETRY_TOTAL_TIMEOUT);
        SETTER_TO_OPTION.put(
                "stagingDeleteInitialBackoff",
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_DELETE_INITIAL_BACKOFF);
        SETTER_TO_OPTION.put(
                "stagingDeleteMaxBackoff",
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_DELETE_MAX_BACKOFF);
        SETTER_TO_OPTION.put(
                "stagingDeleteMaxAttempts",
                BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_DELETE_MAX_ATTEMPTS);
        SETTER_TO_OPTION.put(
                "perDestinationMetrics",
                BigQueryConnectorOptions.SINK_FILE_LOADS_METRICS_PER_DESTINATION);
    }

    private static String key(String setter) {
        return SETTER_TO_OPTION.get(setter).key();
    }

    private static FileLoadsOptions map(Map<String, String> options) {
        return FileLoadsOptionsMapper.map(Configuration.fromMap(options));
    }

    /** The staging path alone, which is the least a FILE_LOADS table can configure. */
    private static Map<String, String> staged() {
        Map<String, String> options = new HashMap<>();
        options.put(key("stagingPath"), "gs://bucket/prefix");
        return options;
    }

    @Test
    void everyFileLoadsKnobHasAnOption() {
        // Not filtered on arity or name: a knob of any shape must appear, which is the whole point
        // of this guard.
        Set<String> setters =
                Arrays.stream(FileLoadsOptions.Builder.class.getDeclaredMethods())
                        .filter(m -> Modifier.isPublic(m.getModifiers()))
                        .filter(m -> m.getReturnType() == FileLoadsOptions.Builder.class)
                        .map(Method::getName)
                        .collect(Collectors.toSet());

        // Table sinks have one fixed destination, so each writer has one open checkpoint file and
        // the committer has one destination. Keep these DataStream-only concurrency knobs visible
        // in the reflection result before excluding them from this mapper's two-way coverage.
        assertThat(setters)
                .contains("maxConcurrentCheckpointFinalizations", "maxConcurrentDestinations");
        setters.remove("maxConcurrentCheckpointFinalizations");
        setters.remove("maxConcurrentDestinations");

        // Both directions: a new Table-relevant knob without an option, and an option whose knob
        // was removed.
        assertThat(setters).isEqualTo(SETTER_TO_OPTION.keySet());
    }

    @Test
    void everyOptionOfTheFamilyFeedsAKnob() {
        // The other half of the guard above, and the one a new key would otherwise slip past: an
        // option declared under the prefix that no setter consumes. The expected side is read out
        // of BigQueryConnectorOptions rather than written here — a literal list would only restate
        // SETTER_TO_OPTION and could never disagree with it.
        Set<String> declared = OptionFamilies.declaredKeysUnder(PREFIX);
        // Guards the reflection itself: an empty set would make the assertion vacuous.
        assertThat(declared).isNotEmpty();

        Set<String> mapped =
                SETTER_TO_OPTION.values().stream()
                        .map(ConfigOption::key)
                        .collect(Collectors.toSet());

        assertThat(mapped).isEqualTo(declared);
    }

    @Test
    void theWrongFamilyScanSeesEveryOptionOfTheFamily() {
        // presentKeys feeds the factory's wrong-family check: a key missing from its list would be
        // accepted and ignored on a table of another write method instead of rejected.
        Set<String> scanned =
                FileLoadsOptionsMapper.FAMILY.stream()
                        .map(ConfigOption::key)
                        .collect(Collectors.toSet());

        assertThat(scanned).isEqualTo(OptionFamilies.declaredKeysUnder(PREFIX));
    }

    @Test
    void aMissingStagingPathIsReportedInOptionKeys() {
        // The one rule this mapper owns. FileLoadsOptions.build() rejects it too, naming
        // stagingPath("gs://...") — a builder method a SQL user cannot call.
        assertThatThrownBy(() -> map(new HashMap<>()))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(key("stagingPath"))
                .hasMessageContaining("no default location to stage them in");
    }

    @Test
    void theStagingPathAloneLeavesEveryOtherKnobAtItsDefault() {
        // Unlike DefaultStreamOptionsMapper, which returns null when its family is untouched: the
        // builder requires this object for FILE_LOADS, so a DDL that names only the staging path
        // must still get one.
        assertThat(map(staged()))
                .isEqualTo(FileLoadsOptions.builder().stagingPath("gs://bucket/prefix").build());
    }

    @Test
    void mapsEveryOptionOntoItsKnob() {
        Map<String, String> options = staged();
        options.put(key("tempDataset"), "staging_dataset");
        options.put(key("writeDisposition"), "write-truncate-data");
        options.put(key("minCheckpointInterval"), "30 s");
        // A MemorySize key, so the unit suffix is the point: a plain "64" would also parse, and
        // would pass whether or not the mapper converted the value.
        options.put(key("maxStagingFileBytes"), "64 mb");
        options.put(key("maxLoadJobBytes"), "4 gb");
        options.put(key("maxOpenDestinations"), "8");
        options.put(key("maxPendingFiles"), "5000");
        options.put(key("stagingUploadChunkBytes"), "8 mb");
        options.put(key("backgroundStagingUploadEnabled"), "true");
        options.put(key("maxInFlightUploadOperations"), "3");
        options.put(key("maxConcurrentStagingDeleteBatches"), "16");
        // false is the default, so true is the value that shows the key was read.
        options.put(key("backgroundStagingDeleteEnabled"), "true");
        options.put(key("destinationIdleTimeout"), "30 s");
        options.put(key("maxSerializedRowBytes"), "12 mb");
        options.put(key("stagingFormat"), "parquet");
        options.put(key("parquetCompression"), "none");
        options.put(key("loadJobPollInitialBackoff"), "2 s");
        options.put(key("loadJobPollMaxBackoff"), "40 s");
        options.put(key("schemaReconcileInitialBackoff"), "1 s");
        options.put(key("schemaReconcileMaxBackoff"), "20 s");
        options.put(key("schemaReconcileMaxAttempts"), "3");
        options.put(key("stagingRetryInitialDelay"), "2 s");
        options.put(key("stagingRetryDelayMultiplier"), "1.5");
        options.put(key("stagingRetryMaxDelay"), "16 s");
        options.put(key("stagingRetryMaxAttempts"), "10");
        options.put(key("stagingRetryTotalTimeout"), "2 min");
        options.put(key("stagingDeleteInitialBackoff"), "3 s");
        options.put(key("stagingDeleteMaxBackoff"), "12 s");
        options.put(key("stagingDeleteMaxAttempts"), "4");
        options.put(key("perDestinationMetrics"), "true");

        FileLoadsOptions mapped = map(options);

        assertThat(mapped.getStagingPath()).isEqualTo("gs://bucket/prefix");
        assertThat(mapped.getTempDataset()).isEqualTo("staging_dataset");
        assertThat(mapped.getWriteDisposition()).isEqualTo(WriteDisposition.WRITE_TRUNCATE_DATA);
        assertThat(mapped.getMinCheckpointInterval()).isEqualTo(Duration.ofSeconds(30));
        assertThat(mapped.getMaxStagingFileBytes()).isEqualTo(64L * 1024 * 1024);
        assertThat(mapped.getMaxLoadJobBytes()).isEqualTo(4L << 30);
        assertThat(mapped.getMaxOpenDestinations()).isEqualTo(8);
        assertThat(mapped.getMaxPendingFiles()).isEqualTo(5000);
        assertThat(mapped.getStagingUploadChunkBytes()).isEqualTo(8L * 1024 * 1024);
        assertThat(mapped.isBackgroundStagingUploadEnabled()).isTrue();
        assertThat(mapped.getMaxInFlightUploadOperations()).isEqualTo(3);
        assertThat(mapped.getMaxConcurrentStagingDeleteBatches()).isEqualTo(16);
        assertThat(mapped.isBackgroundStagingDeleteEnabled()).isTrue();
        assertThat(mapped.getDestinationIdleTimeout()).isEqualTo(Duration.ofSeconds(30));
        assertThat(mapped.getMaxSerializedRowBytes()).isEqualTo(12L * 1024 * 1024);
        assertThat(mapped.getStagingFormat()).isEqualTo(StagingFormat.PARQUET);
        assertThat(mapped.getParquetCompression()).isEqualTo(ParquetCompression.NONE);
        assertThat(mapped.getLoadJobPollInitialBackoff()).isEqualTo(Duration.ofSeconds(2));
        assertThat(mapped.getLoadJobPollMaxBackoff()).isEqualTo(Duration.ofSeconds(40));
        assertThat(mapped.getSchemaReconcileInitialBackoff()).isEqualTo(Duration.ofSeconds(1));
        assertThat(mapped.getSchemaReconcileMaxBackoff()).isEqualTo(Duration.ofSeconds(20));
        assertThat(mapped.getSchemaReconcileMaxAttempts()).isEqualTo(3);
        assertThat(mapped.getStagingRetryInitialDelay()).isEqualTo(Duration.ofSeconds(2));
        assertThat(mapped.getStagingRetryDelayMultiplier()).isEqualTo(1.5);
        assertThat(mapped.getStagingRetryMaxDelay()).isEqualTo(Duration.ofSeconds(16));
        assertThat(mapped.getStagingRetryMaxAttempts()).isEqualTo(10);
        assertThat(mapped.getStagingRetryTotalTimeout()).isEqualTo(Duration.ofMinutes(2));
        assertThat(mapped.getStagingDeleteInitialBackoff()).isEqualTo(Duration.ofSeconds(3));
        assertThat(mapped.getStagingDeleteMaxBackoff()).isEqualTo(Duration.ofSeconds(12));
        assertThat(mapped.getStagingDeleteMaxAttempts()).isEqualTo(4);
        assertThat(mapped.isPerDestinationMetrics()).isTrue();
    }

    @Test
    void stagingDeleteRejectionsNameTheTableOptionKeys() {
        Map<String, String> backoff = staged();
        backoff.put(key("stagingDeleteInitialBackoff"), "500000 ns");
        assertThatThrownBy(() -> map(backoff))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "Option '" + key("stagingDeleteInitialBackoff") + "' is invalid")
                .hasMessageContaining("stagingDeleteInitialBackoff must be at least 1 millisecond");

        Map<String, String> maxBackoff = staged();
        maxBackoff.put(key("stagingDeleteMaxBackoff"), "0 s");
        assertThatThrownBy(() -> map(maxBackoff))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option '" + key("stagingDeleteMaxBackoff") + "' is invalid")
                .hasMessageContaining("stagingDeleteMaxBackoff must be at least 1 millisecond");

        Map<String, String> attempts = staged();
        attempts.put(key("stagingDeleteMaxAttempts"), "0");
        assertThatThrownBy(() -> map(attempts))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option '" + key("stagingDeleteMaxAttempts") + "' is invalid")
                .hasMessageContaining("stagingDeleteMaxAttempts must be positive");
    }

    @Test
    void stagingRetryRejectionsNameTheTableOptionKeys() {
        Map<String, String> delay = staged();
        delay.put(key("stagingRetryInitialDelay"), "500000 ns");
        assertThatThrownBy(() -> map(delay))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option '" + key("stagingRetryInitialDelay") + "' is invalid")
                .hasMessageContaining("stagingRetryInitialDelay must be at least 1 millisecond");

        Map<String, String> multiplier = staged();
        multiplier.put(key("stagingRetryDelayMultiplier"), "0.5");
        assertThatThrownBy(() -> map(multiplier))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "Option '" + key("stagingRetryDelayMultiplier") + "' is invalid")
                .hasMessageContaining("stagingRetryDelayMultiplier must be at least 1.0");

        Map<String, String> maxDelay = staged();
        maxDelay.put(key("stagingRetryMaxDelay"), "500000 ns");
        assertThatThrownBy(() -> map(maxDelay))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option '" + key("stagingRetryMaxDelay") + "' is invalid")
                .hasMessageContaining("stagingRetryMaxDelay must be at least 1 millisecond");

        Map<String, String> attempts = staged();
        attempts.put(key("stagingRetryMaxAttempts"), "0");
        assertThatThrownBy(() -> map(attempts))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option '" + key("stagingRetryMaxAttempts") + "' is invalid")
                .hasMessageContaining("stagingRetryMaxAttempts must be positive");

        Map<String, String> budget = staged();
        budget.put(key("stagingRetryTotalTimeout"), "300000000000 d");
        assertThatThrownBy(() -> map(budget))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option '" + key("stagingRetryTotalTimeout") + "' is invalid")
                .hasMessageContaining(
                        "stagingRetryTotalTimeout must be convertible to milliseconds without"
                                + " overflow");
    }

    @Test
    void anInitialPollBackoffSetAloneAboveTheDefaultCapStillBuilds() {
        // The key carries no default, so the mapper leaves the cap to the builder, whose default
        // must not reject what the 30 s cap accepted (#2441).
        Map<String, String> options = staged();
        options.put(key("loadJobPollInitialBackoff"), "10 s");

        FileLoadsOptions mapped = map(options);

        assertThat(mapped.getLoadJobPollMaxBackoff()).isEqualTo(Duration.ofSeconds(10));
    }

    @Test
    void parquetCompressionUnderAvroIsRejectedRatherThanIgnored() {
        // The mapper applies it unconditionally so the builder's rule fires. A DDL that sets a
        // Parquet codec on an Avro table has said something contradictory, and silently dropping
        // it is the outcome this repository treats as worse than an error.
        Map<String, String> options = staged();
        options.put(key("parquetCompression"), "none");

        assertThatThrownBy(() -> map(options))
                .hasMessageContaining("parquetCompression")
                .hasMessageContaining("PARQUET");
    }

    @Test
    void mapsTheAvroCodecAndTheZstandardLevel() {
        // Not in mapsEveryOptionOntoItsKnob, which stages Parquet uncompressed: the Avro codec is
        // rejected under Parquet, and a level under NONE.
        Map<String, String> fast = staged();
        fast.put(key("avroCompression"), "zstd");
        fast.put(key("zstdLevel"), "-3");
        FileLoadsOptions mappedFast = map(fast);
        assertThat(mappedFast.getAvroCompression()).isEqualTo(AvroCompression.ZSTD);
        assertThat(mappedFast.getZstdLevel()).isEqualTo(-3);

        Map<String, String> uncompressed = staged();
        uncompressed.put(key("avroCompression"), "none");
        assertThat(map(uncompressed).getAvroCompression()).isEqualTo(AvroCompression.NONE);
    }

    @Test
    void codecRejectionsReachTheSqlCaller() {
        Map<String, String> zero = staged();
        zero.put(key("zstdLevel"), "0");
        assertThatThrownBy(() -> map(zero))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'sink.file-loads.zstd-level' is invalid")
                .hasMessageContaining("zstdLevel must be from");

        // Cross-field build() rules are not renamed to one key (ADR-0133); they name the knobs.
        Map<String, String> avroUnderParquet = staged();
        avroUnderParquet.put(key("stagingFormat"), "parquet");
        avroUnderParquet.put(key("avroCompression"), "none");
        assertThatThrownBy(() -> map(avroUnderParquet))
                .hasMessageContaining("avroCompression is only accepted with stagingFormat(AVRO)");

        Map<String, String> levelWithoutCodec = staged();
        levelWithoutCodec.put(key("avroCompression"), "none");
        levelWithoutCodec.put(key("zstdLevel"), "5");
        assertThatThrownBy(() -> map(levelWithoutCodec))
                .hasMessageContaining("zstdLevel")
                .hasMessageContaining("NONE");
    }

    @Test
    void aValueTheBuilderRejectsIsRenamedToItsOptionKey() {
        // The bound is the builder's; the mapper renames its rejection to the key the SQL caller
        // wrote and keeps the builder's sentence as the detail (#1030).
        Map<String, String> options = new HashMap<>();
        options.put(key("stagingPath"), "s3://bucket/prefix");
        assertThatThrownBy(() -> map(options))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'sink.file-loads.staging-path' is invalid")
                .hasMessageContaining("stagingPath must be of the form gs://bucket[/prefix]");
    }

    @Test
    void reportsWhichKeysOfTheFamilyAreSet() {
        Map<String, String> options = staged();
        options.put(key("schemaReconcileMaxAttempts"), "3");

        assertThat(FileLoadsOptionsMapper.presentKeys(Configuration.fromMap(options)))
                .containsExactly(key("stagingPath"), key("schemaReconcileMaxAttempts"));
    }

    @Test
    void namesTheOptionKeyWhenAValueIsRejected() {
        Map<String, String> options = new HashMap<>();
        options.put("sink.file-loads.staging-path", "gs://bucket/prefix");
        options.put("sink.file-loads.max-staging-file-bytes", "0");

        assertThatThrownBy(() -> map(options))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'sink.file-loads.max-staging-file-bytes' is invalid")
                .hasMessageContaining("maxStagingFileBytes must be positive");
    }

    @Test
    void namesTheOptionKeyWhenALoadJobBudgetIsOutOfRange() {
        Map<String, String> tooSmall = staged();
        tooSmall.put("sink.file-loads.max-load-job-bytes", "512 mb");
        assertThatThrownBy(() -> map(tooSmall))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'sink.file-loads.max-load-job-bytes' is invalid")
                .hasMessageContaining("maxLoadJobBytes must be at least");

        Map<String, String> tooLarge = staged();
        tooLarge.put("sink.file-loads.max-load-job-bytes", "12 tb");
        assertThatThrownBy(() -> map(tooLarge))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'sink.file-loads.max-load-job-bytes' is invalid")
                .hasMessageContaining("maxLoadJobBytes must be at most");
    }

    @Test
    void newLifecycleRejectionsNameTheTableOptionKeys() {
        Map<String, String> maxOpen = staged();
        maxOpen.put(key("maxOpenDestinations"), "0");
        assertThatThrownBy(() -> map(maxOpen))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option '" + key("maxOpenDestinations") + "' is invalid")
                .hasMessageContaining("maxOpenDestinations must be positive");

        Map<String, String> maxPending = staged();
        maxPending.put(key("maxPendingFiles"), "0");
        assertThatThrownBy(() -> map(maxPending))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option '" + key("maxPendingFiles") + "' is invalid")
                .hasMessageContaining("maxPendingFiles must be positive");

        Map<String, String> idle = staged();
        idle.put(key("destinationIdleTimeout"), "0 ms");
        assertThatThrownBy(() -> map(idle))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option '" + key("destinationIdleTimeout") + "' is invalid")
                .hasMessageContaining("destinationIdleTimeout must be at least 1 millisecond");

        Map<String, String> maxRow = staged();
        maxRow.put(key("maxSerializedRowBytes"), "0 b");
        assertThatThrownBy(() -> map(maxRow))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option '" + key("maxSerializedRowBytes") + "' is invalid")
                .hasMessageContaining("maxSerializedRowBytes must be positive");

        Map<String, String> chunk = staged();
        chunk.put(key("stagingUploadChunkBytes"), "100 kb");
        assertThatThrownBy(() -> map(chunk))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option '" + key("stagingUploadChunkBytes") + "' is invalid")
                .hasMessageContaining(
                        "stagingUploadChunkBytes must be a positive multiple of 262144");

        Map<String, String> inFlight = staged();
        inFlight.put(key("backgroundStagingUploadEnabled"), "true");
        inFlight.put(key("maxInFlightUploadOperations"), "0");
        assertThatThrownBy(() -> map(inFlight))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "Option '" + key("maxInFlightUploadOperations") + "' is invalid")
                .hasMessageContaining("maxInFlightUploadOperations must be positive");

        Map<String, String> deletes = staged();
        deletes.put(key("maxConcurrentStagingDeleteBatches"), "65");
        assertThatThrownBy(() -> map(deletes))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "Option '" + key("maxConcurrentStagingDeleteBatches") + "' is invalid")
                .hasMessageContaining("maxConcurrentStagingDeleteBatches must be at most 64");

        Map<String, String> noDeletes = staged();
        noDeletes.put(key("maxConcurrentStagingDeleteBatches"), "0");
        assertThatThrownBy(() -> map(noDeletes))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "Option '" + key("maxConcurrentStagingDeleteBatches") + "' is invalid")
                .hasMessageContaining("maxConcurrentStagingDeleteBatches must be positive");

        Map<String, String> expiration = staged();
        expiration.put(key("tempTableExpiration"), "59 min");
        assertThatThrownBy(() -> map(expiration))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option '" + key("tempTableExpiration") + "' is invalid")
                .hasMessageContaining("tempTableExpiration must be at least 1 hour");
    }

    @Test
    void theUploaderSwitchMapsOff() {
        // true is the default, so the full mapping above cannot tell whether the key was read.
        Map<String, String> options = staged();
        options.put(key("backgroundStagingUploadEnabled"), "false");
        assertThat(map(options).isBackgroundStagingUploadEnabled()).isFalse();
        assertThat(map(staged()).isBackgroundStagingUploadEnabled()).isTrue();
    }

    @Test
    void anUploadDepthWithoutTheUploaderNamesBothTableOptionKeys() {
        // The uploader is on by default, so a depth alone is accepted.
        Map<String, String> options = staged();
        options.put(key("maxInFlightUploadOperations"), "3");
        assertThat(map(options).getMaxInFlightUploadOperations()).isEqualTo(3);

        options.put(key("backgroundStagingUploadEnabled"), "false");
        assertThatThrownBy(() -> map(options))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option '" + key("maxInFlightUploadOperations") + "'")
                .hasMessageContaining(
                        "option '" + key("backgroundStagingUploadEnabled") + "' = true");

        // Checked before the value is applied, so a depth of 0 without the uploader is reported for
        // the missing uploader rather than for its value.
        Map<String, String> zero = staged();
        zero.put(key("backgroundStagingUploadEnabled"), "false");
        zero.put(key("maxInFlightUploadOperations"), "0");
        assertThatThrownBy(() -> map(zero))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "option '" + key("backgroundStagingUploadEnabled") + "' = true");
    }

    @Test
    void pendingFileBoundNamesBothTableOptionKeys() {
        Map<String, String> options = staged();
        options.put(key("maxPendingFiles"), "8");

        assertThatThrownBy(() -> map(options))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option '" + key("maxPendingFiles") + "' (8)")
                .hasMessageContaining("option '" + key("maxOpenDestinations") + "' (16)");
    }
}
