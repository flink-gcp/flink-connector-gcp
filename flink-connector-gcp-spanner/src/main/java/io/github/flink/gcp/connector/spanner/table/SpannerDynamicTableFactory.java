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

package io.github.flink.gcp.connector.spanner.table;

import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.FallbackKey;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;

import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerTableName;
import io.github.flink.gcp.connector.spanner.SpannerTracing;
import io.github.flink.gcp.connector.spanner.table.sink.SpannerDynamicSink;
import io.github.flink.gcp.connector.spanner.table.sink.WriterOptionsMapper;
import io.github.flink.gcp.connector.spanner.table.source.ChangeStreamCoordinateColumns;
import io.github.flink.gcp.connector.spanner.table.source.ChangeStreamRowLayout;
import io.github.flink.gcp.connector.spanner.table.source.DebeziumEnvelopeLayout;
import io.github.flink.gcp.connector.spanner.table.source.SpannerChangeStreamDynamicSource;
import io.github.flink.gcp.connector.spanner.table.source.SpannerDynamicSource;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Creates the {@code spanner} table source and sink from a SQL DDL.
 *
 * <p>A source rejects the options the other scan mode owns rather than ignoring them, and {@code
 * scan.mode = change-stream} selects a source-only table: an {@code INSERT INTO} over one is
 * refused instead of silently writing into the table being watched, as are the change-stream
 * options on any table being written to. The bounded-scan and lookup options of a table that is
 * also read stay accepted on a sink.
 */
@Internal
public final class SpannerDynamicTableFactory
        implements DynamicTableSinkFactory, DynamicTableSourceFactory {

    public static final String IDENTIFIER = "spanner";

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return new HashSet<>(
                Arrays.asList(
                        SpannerConnectorOptions.PROJECT,
                        SpannerConnectorOptions.INSTANCE,
                        SpannerConnectorOptions.DATABASE,
                        SpannerConnectorOptions.TABLE));
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return new HashSet<>(
                Arrays.asList(
                        SpannerConnectorOptions.ENDPOINT,
                        SpannerConnectorOptions.EMULATOR_ENDPOINT,
                        SpannerConnectorOptions.SERVICE_ACCOUNT_KEY_FILE,
                        SpannerConnectorOptions.CLIENT_METRICS_EXPORT_TO_FLINK,
                        SpannerConnectorOptions.CLIENT_METRICS_EXPORT_TO_CLOUD_MONITORING,
                        SpannerConnectorOptions.OPENTELEMETRY_TRACING_ENABLED,
                        SpannerConnectorOptions.DIRECTED_READ,
                        SpannerConnectorOptions.DIALECT,
                        SpannerConnectorOptions.NAMED_SCHEMA,
                        SpannerConnectorOptions.JSON_FIELD_PATHS,
                        SpannerConnectorOptions.UUID_FIELD_PATHS,
                        SpannerConnectorOptions.GENERATED_COLUMNS,
                        SpannerConnectorOptions.PROTO_TYPE_NAMES,
                        SpannerConnectorOptions.ENUM_TYPE_NAMES,
                        SpannerConnectorOptions.SCAN_MODE,
                        SpannerConnectorOptions.SCAN_CHANGE_STREAM_NAME,
                        SpannerConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE,
                        SpannerConnectorOptions.SCAN_CHANGE_STREAM_COMMIT_TIMESTAMP_COLUMN,
                        SpannerConnectorOptions.SCAN_CHANGE_STREAM_SEQUENCE_COLUMN,
                        SpannerConnectorOptions.SCAN_CHANGE_STREAM_MOD_NUMBER_COLUMN,
                        SpannerConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX,
                        SpannerConnectorOptions.SCAN_STARTUP_MODE,
                        SpannerConnectorOptions.SCAN_STARTUP_TIMESTAMP_MILLIS,
                        SpannerConnectorOptions.SCAN_RESUME_FALLBACK_MODE,
                        SpannerConnectorOptions.SCAN_RESUME_FALLBACK_TIMESTAMP_MILLIS,
                        SpannerConnectorOptions.SCAN_BOUNDED_TIMESTAMP_MILLIS,
                        SpannerConnectorOptions.SCAN_CHANGE_STREAM_ABSENT_RETENTION_FALLBACK,
                        SpannerConnectorOptions.SCAN_CHANGE_STREAM_HEARTBEAT_INTERVAL,
                        SpannerConnectorOptions.SCAN_MAX_CONCURRENT_QUERIES_PER_SUBTASK,
                        SpannerConnectorOptions.SCAN_CHANGE_STREAM_PARTITION_HANDOFF,
                        SpannerConnectorOptions.SCAN_FIRST_CHECKPOINT_TIMEOUT,
                        SpannerConnectorOptions.SCAN_INDEX,
                        SpannerConnectorOptions.SCAN_PARTITION_MAX_PARTITIONS,
                        SpannerConnectorOptions.SCAN_PARTITION_SIZE_BYTES,
                        SpannerConnectorOptions.SCAN_MAX_ROWS_PER_FETCH,
                        SpannerConnectorOptions.SCAN_MAX_BYTES_PER_FETCH,
                        SpannerConnectorOptions.SCAN_DATA_BOOST_ENABLED,
                        SpannerConnectorOptions.SCAN_RPC_PRIORITY,
                        SpannerConnectorOptions.SCAN_TIMESTAMP_BOUND_READ_TIMESTAMP,
                        SpannerConnectorOptions.SCAN_TIMESTAMP_BOUND_EXACT_STALENESS,
                        SpannerConnectorOptions.LOOKUP_ASYNC,
                        LookupOptions.CACHE_TYPE,
                        LookupOptions.MAX_RETRIES,
                        LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_ACCESS,
                        LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_WRITE,
                        LookupOptions.PARTIAL_CACHE_CACHE_MISSING_KEY,
                        LookupOptions.PARTIAL_CACHE_MAX_ROWS,
                        LookupOptions.FULL_CACHE_RELOAD_STRATEGY,
                        LookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL,
                        LookupOptions.FULL_CACHE_PERIODIC_RELOAD_SCHEDULE_MODE,
                        LookupOptions.FULL_CACHE_TIMED_RELOAD_ISO_TIME,
                        LookupOptions.FULL_CACHE_TIMED_RELOAD_INTERVAL_IN_DAYS,
                        SpannerConnectorOptions.SINK_BUFFER_FLUSH_MAX_CELLS,
                        SpannerConnectorOptions.SINK_BUFFER_FLUSH_MAX_MUTATIONS,
                        SpannerConnectorOptions.SINK_BUFFER_FLUSH_MAX_SIZE,
                        SpannerConnectorOptions.SINK_RPC_PRIORITY,
                        SpannerConnectorOptions.SINK_EXCLUDE_TXN_FROM_CHANGE_STREAMS,
                        SpannerConnectorOptions.SINK_TRANSACTION_TAG,
                        SpannerConnectorOptions.SINK_BATCH_WRITE_TIMEOUT,
                        SpannerConnectorOptions.SINK_RECOVERY_INITIAL_BACKOFF,
                        SpannerConnectorOptions.SINK_RECOVERY_MAX_BACKOFF,
                        SpannerConnectorOptions.SINK_RECOVERY_MAX_ATTEMPTS,
                        SpannerConnectorOptions.SINK_ORDERING_MODE,
                        FactoryUtil.SINK_PARALLELISM,
                        FactoryUtil.SOURCE_PARALLELISM));
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        // Before validating, as Bigtable's sink does: a table that cannot be written to at all is
        // the reason to report, not whichever secondary complaint validate() reaches first.
        checkNotAChangeStreamTable(helper.getOptions());
        rejectBothSpellings(context.getCatalogTable().getOptions());
        helper.validate();
        ReadableConfig config = helper.getOptions();
        validateCredentialsMode(config);
        rejectChangeStreamOptions(context.getCatalogTable().getOptions(), "a sink");
        checkOpenTelemetryTracing(config);
        // After the check that refuses an option outright; see validateEndpoints.
        validateEndpoints(config);
        DataType physicalType = context.getPhysicalRowDataType();
        SpannerTableSchemaConverter schema = createSchema(context, config, physicalType);
        SpannerTableName table = tableName(context.getCatalogTable().getOptions(), config);

        return SpannerDynamicSink.builder()
                .schema(schema)
                .database(
                        DatabaseDestination.of(
                                config.get(SpannerConnectorOptions.PROJECT),
                                config.get(SpannerConnectorOptions.INSTANCE),
                                config.get(SpannerConnectorOptions.DATABASE)))
                .table(table.apiName())
                .dialect(table.dialect())
                .lengthsEnforced(
                        context.getConfiguration()
                                        .get(
                                                ExecutionConfigOptions
                                                        .TABLE_EXEC_SINK_TYPE_LENGTH_ENFORCER)
                                == ExecutionConfigOptions.TypeLengthEnforcer.TRIM_PAD)
                .writerOptions(WriterOptionsMapper.map(config))
                .endpoint(config.getOptional(SpannerConnectorOptions.ENDPOINT).orElse(null))
                .emulatorEndpoint(
                        config.getOptional(SpannerConnectorOptions.EMULATOR_ENDPOINT).orElse(null))
                .serviceAccountKeyFile(
                        config.getOptional(SpannerConnectorOptions.SERVICE_ACCOUNT_KEY_FILE)
                                .orElse(null))
                .parallelism(config.getOptional(FactoryUtil.SINK_PARALLELISM).orElse(null))
                .clientMetrics(SpannerClientMetricsConfig.from(config))
                .openTelemetryTracing(
                        config.getOptional(SpannerConnectorOptions.OPENTELEMETRY_TRACING_ENABLED)
                                .orElse(false))
                .build(
                        SpannerTableLineage.from(
                                context.getObjectIdentifier().asSummaryString(), config));
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        CurrentDeleteScan.clear();
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        rejectBothSpellings(context.getCatalogTable().getOptions());
        helper.validate();
        ReadableConfig config = helper.getOptions();
        validateCredentialsMode(config);
        DataType physicalType = context.getPhysicalRowDataType();
        RowType row = (RowType) physicalType.getLogicalType();
        int[] key = context.getPrimaryKeyIndexes();
        ChangeStreamRowLayout layout = null;
        if (config.get(SpannerConnectorOptions.SCAN_MODE) == ScanMode.CHANGE_STREAM) {
            String stream = changeStreamName(config);
            ChangeStreamChangelogMode mode =
                    config.getOptional(SpannerConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE)
                            .orElseThrow(
                                    () ->
                                            new ValidationException(
                                                    "scan.change-stream.changelog-mode is required when scan.mode=change-stream."));
            if (mode != ChangeStreamChangelogMode.DEBEZIUM) {
                rejectSupplied(
                        context.getCatalogTable().getOptions(),
                        "scan.change-stream.changelog-mode=" + mode,
                        SpannerConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX);
            }
            layout =
                    switch (mode) {
                        case FULL -> {
                            rejectCoordinates(
                                    context,
                                    "scan.change-stream.changelog-mode=full. Coordinates are valid only when scan.change-stream.changelog-mode=upsert. Read the commit-timestamp, sequence and mod-number metadata columns instead");
                            yield new ChangeStreamRowLayout.Full();
                        }
                        case UPSERT -> {
                            ChangeStreamCoordinateColumns coordinateColumns =
                                    ChangeStreamCoordinateColumns.resolve(
                                            row,
                                            key,
                                            optionalNonBlank(
                                                    config,
                                                    SpannerConnectorOptions
                                                            .SCAN_CHANGE_STREAM_COMMIT_TIMESTAMP_COLUMN),
                                            optionalNonBlank(
                                                    config,
                                                    SpannerConnectorOptions
                                                            .SCAN_CHANGE_STREAM_SEQUENCE_COLUMN),
                                            optionalNonBlank(
                                                    config,
                                                    SpannerConnectorOptions
                                                            .SCAN_CHANGE_STREAM_MOD_NUMBER_COLUMN));
                            if (coordinateColumns != null) {
                                rejectMarkedCoordinateColumns(config, coordinateColumns);
                                row = coordinateColumns.getDataType();
                                key = coordinateColumns.getDataPrimaryKeyIndexes();
                            }
                            if (key.length == 0) {
                                throw new ValidationException(
                                        "scan.change-stream.changelog-mode=upsert requires a PRIMARY KEY declared NOT ENFORCED in the table DDL.");
                            }
                            yield new ChangeStreamRowLayout.Upsert(coordinateColumns);
                        }
                        case DEBEZIUM -> {
                            rejectCoordinates(
                                    context, "scan.change-stream.changelog-mode=debezium");
                            String keyPrefix = debeziumKeyPrefix(config);
                            if (key.length != 0) {
                                throw new ValidationException(
                                        "scan.change-stream.changelog-mode=debezium does not allow a PRIMARY KEY. Write a CREATE TABLE statement with before and after rows and optional "
                                                + keyPrefix
                                                + "<column> copies. An OPTIONS hint on a catalog table retains its PRIMARY KEY.");
                            }
                            DebeziumEnvelopeLayout envelope =
                                    new DebeziumEnvelopeLayout(
                                            row,
                                            DatabaseDestination.of(
                                                    config.get(SpannerConnectorOptions.PROJECT),
                                                    config.get(SpannerConnectorOptions.INSTANCE),
                                                    config.get(SpannerConnectorOptions.DATABASE)),
                                            stream,
                                            keyPrefix);
                            row = envelope.getImageType();
                            key = envelope.getKeyIndexes();
                            rejectNotNullImageFieldsOutsideKeyCopies(row, key, keyPrefix);
                            yield envelope;
                        }
                    };
        }
        SpannerTableSchemaConverter schema =
                createSchema(
                        config,
                        row,
                        key,
                        layout instanceof DebeziumEnvelopeLayout
                                ? SpannerTableSchemaConverter.Declaration.KEY_COPIES
                                : SpannerTableSchemaConverter.Declaration.TABLE);
        validateSourceMode(context.getCatalogTable().getOptions(), config, schema);
        checkOpenTelemetryTracing(config);
        // After the check that refuses an option outright; see validateEndpoints.
        validateEndpoints(config);
        // Before anything else parses the name, so a malformed one is reported under the key the
        // DDL wrote.
        SpannerTableName table = tableName(context.getCatalogTable().getOptions(), config);
        if (layout != null) {
            return SpannerChangeStreamDynamicSource.from(
                    schema,
                    layout,
                    physicalType,
                    config,
                    table,
                    SpannerTableLineage.from(
                            context.getObjectIdentifier().asSummaryString(), config));
        }
        return new SpannerDynamicSource(
                schema,
                DatabaseDestination.of(
                        config.get(SpannerConnectorOptions.PROJECT),
                        config.get(SpannerConnectorOptions.INSTANCE),
                        config.get(SpannerConnectorOptions.DATABASE)),
                config.get(SpannerConnectorOptions.TABLE),
                physicalType,
                config,
                SpannerTableLineage.from(context.getObjectIdentifier().asSummaryString(), config));
    }

    /** Refuses tracing in the SQL connector jar, before the job is submitted. */
    private static void checkOpenTelemetryTracing(ReadableConfig config) {
        String refusal =
                SpannerTracing.optionRefusal(
                        config.getOptional(SpannerConnectorOptions.OPENTELEMETRY_TRACING_ENABLED)
                                .orElse(false),
                        SpannerConnectorOptions.OPENTELEMETRY_TRACING_ENABLED);
        if (refusal != null) {
            throw new ValidationException(refusal);
        }
    }

    /**
     * Refuses an option written under both its key and a deprecated key, in the table's options or
     * through an {@code OPTIONS} hint Flink has merged into them. Flink would read the current key
     * and ignore the other without a word, and two values for the named schema would address two
     * different tables.
     */
    private void rejectBothSpellings(Map<String, String> supplied) {
        Set<ConfigOption<?>> options = new HashSet<>(requiredOptions());
        options.addAll(optionalOptions());
        for (ConfigOption<?> option : options) {
            for (FallbackKey deprecated : option.fallbackKeys()) {
                if (deprecated.isDeprecated()
                        && suppliedUnder(supplied, option, option.key())
                        && suppliedUnder(supplied, option, deprecated.getKey())) {
                    throw new ValidationException(
                            option.key()
                                    + " and its deprecated key "
                                    + deprecated.getKey()
                                    + " are both set; set only one of them, and in an OPTIONS"
                                    + " hint use the key the table already sets.");
                }
            }
        }
    }

    /** The key {@code option} was written under: its own, or the fallback key that supplied it. */
    private static String suppliedKey(Map<String, String> supplied, ConfigOption<?> option) {
        for (FallbackKey fallback : option.fallbackKeys()) {
            if (suppliedUnder(supplied, option, fallback.getKey())) {
                return fallback.getKey();
            }
        }
        return option.key();
    }

    /**
     * Whether {@code option} is set under {@code key}, once the entries under its other keys are
     * removed. Flink's own lookup decides what counts as set, so a map option's {@code key.name}
     * entries count and a string option's do not.
     */
    private static boolean suppliedUnder(
            Map<String, String> supplied, ConfigOption<?> option, String key) {
        Set<String> others = new HashSet<>();
        others.add(option.key());
        option.fallbackKeys().forEach(fallback -> others.add(fallback.getKey()));
        others.remove(key);
        Map<String, String> remaining = new HashMap<>(supplied);
        remaining
                .keySet()
                .removeIf(
                        entry ->
                                others.stream()
                                        .anyMatch(
                                                other ->
                                                        entry.equals(other)
                                                                || entry.startsWith(other + ".")));
        return Configuration.fromMap(remaining).contains(option);
    }

    private static void validateSourceMode(
            Map<String, String> supplied,
            ReadableConfig config,
            SpannerTableSchemaConverter schema) {
        ScanMode mode = config.get(SpannerConnectorOptions.SCAN_MODE);
        if (mode == ScanMode.BOUNDED) {
            String boundKey = SpannerConnectorOptions.SCAN_BOUNDED_TIMESTAMP_MILLIS.key();
            if (supplied.containsKey(boundKey)) {
                throw new ValidationException(
                        String.format(
                                "%s is incompatible with %2$s=bounded: it stops a change-stream"
                                        + " source, while %2$s=bounded selects a batch read of the"
                                        + " current table. Remove it or set %2$s=change-stream.",
                                boundKey, SpannerConnectorOptions.SCAN_MODE.key()));
            }
            rejectChangeStreamOptions(supplied, "scan.mode=bounded");
            return;
        }
        rejectSupplied(
                supplied,
                "scan.mode=change-stream",
                SpannerConnectorOptions.SCAN_INDEX,
                SpannerConnectorOptions.SCAN_PARTITION_MAX_PARTITIONS,
                SpannerConnectorOptions.SCAN_PARTITION_SIZE_BYTES,
                SpannerConnectorOptions.SCAN_MAX_ROWS_PER_FETCH,
                SpannerConnectorOptions.SCAN_MAX_BYTES_PER_FETCH,
                SpannerConnectorOptions.SCAN_DATA_BOOST_ENABLED,
                SpannerConnectorOptions.SCAN_TIMESTAMP_BOUND_READ_TIMESTAMP,
                SpannerConnectorOptions.SCAN_TIMESTAMP_BOUND_EXACT_STALENESS,
                SpannerConnectorOptions.LOOKUP_ASYNC,
                LookupOptions.CACHE_TYPE,
                LookupOptions.MAX_RETRIES,
                LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_ACCESS,
                LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_WRITE,
                LookupOptions.PARTIAL_CACHE_CACHE_MISSING_KEY,
                LookupOptions.PARTIAL_CACHE_MAX_ROWS,
                LookupOptions.FULL_CACHE_RELOAD_STRATEGY,
                LookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL,
                LookupOptions.FULL_CACHE_PERIODIC_RELOAD_SCHEDULE_MODE,
                LookupOptions.FULL_CACHE_TIMED_RELOAD_ISO_TIME,
                LookupOptions.FULL_CACHE_TIMED_RELOAD_INTERVAL_IN_DAYS);
        List<String> unwatched = schema.unwatchedGeneratedColumns();
        if (!unwatched.isEmpty()) {
            String remedy =
                    switch (config.get(SpannerConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE)) {
                        case FULL, UPSERT ->
                                ", which are outside the declared PRIMARY KEY. Declare the table's Spanner primary key";
                        case DEBEZIUM -> {
                            String copies = debeziumKeyPrefix(config) + "<column> copies";
                            yield ", which have no "
                                    + copies
                                    + ". Declare "
                                    + copies
                                    + " for the entire Spanner primary key";
                        }
                    };
            throw new ValidationException(
                    "scan.mode=change-stream cannot read the generated columns "
                            + unwatched
                            + remedy
                            + " or omit these fields from the schema and generated-columns.");
        }
        ChangeStreamStartPositionMapper.validate(config, supplied);
    }

    /**
     * Rejects a change-stream table written to. Nothing downstream catches it: a change-stream DDL
     * declares the watched table's own columns and {@link #createSchema(Context, ReadableConfig,
     * DataType)} builds it identically for both directions, so the write lands in the table being
     * watched.
     */
    private static void checkNotAChangeStreamTable(ReadableConfig config) {
        if (config.get(SpannerConnectorOptions.SCAN_MODE) == ScanMode.CHANGE_STREAM) {
            throw new ValidationException(
                    "scan.mode=change-stream selects a source-only table and cannot be written to;"
                            + " write to a table declared without it.");
        }
    }

    private static void rejectChangeStreamOptions(
            Map<String, String> supplied, String incompatibleWith) {
        rejectSupplied(
                supplied,
                incompatibleWith,
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_NAME,
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE,
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_COMMIT_TIMESTAMP_COLUMN,
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_SEQUENCE_COLUMN,
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_MOD_NUMBER_COLUMN,
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX,
                SpannerConnectorOptions.SCAN_STARTUP_MODE,
                SpannerConnectorOptions.SCAN_STARTUP_TIMESTAMP_MILLIS,
                SpannerConnectorOptions.SCAN_RESUME_FALLBACK_MODE,
                SpannerConnectorOptions.SCAN_RESUME_FALLBACK_TIMESTAMP_MILLIS,
                SpannerConnectorOptions.SCAN_BOUNDED_TIMESTAMP_MILLIS,
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_ABSENT_RETENTION_FALLBACK,
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_HEARTBEAT_INTERVAL,
                SpannerConnectorOptions.SCAN_MAX_CONCURRENT_QUERIES_PER_SUBTASK,
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_PARTITION_HANDOFF,
                SpannerConnectorOptions.SCAN_FIRST_CHECKPOINT_TIMEOUT);
    }

    @SafeVarargs
    private static void rejectSupplied(
            Map<String, String> supplied, String incompatibleWith, ConfigOption<?>... options) {
        for (ConfigOption<?> option : options) {
            if (supplied.containsKey(option.key())) {
                throw new ValidationException(
                        option.key() + " is incompatible with " + incompatibleWith + ".");
            }
        }
    }

    private static void rejectCoordinates(Context context, String incompatibleWith) {
        rejectSupplied(
                context.getCatalogTable().getOptions(),
                incompatibleWith,
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_COMMIT_TIMESTAMP_COLUMN,
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_SEQUENCE_COLUMN,
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_MOD_NUMBER_COLUMN);
    }

    /**
     * Refuses a NOT NULL image field without a key copy, because such a field is null whenever a
     * change does not send its value. The DataStream adapter makes those fields nullable itself, so
     * only a SQL table can declare one.
     */
    private static void rejectNotNullImageFieldsOutsideKeyCopies(
            RowType image, int[] keyCopies, String keyPrefix) {
        Set<Integer> copied = new HashSet<>();
        for (int index : keyCopies) {
            copied.add(index);
        }
        for (int i = 0; i < image.getFieldCount(); i++) {
            if (!copied.contains(i) && !image.getTypeAt(i).isNullable()) {
                throw new ValidationException(
                        "scan.change-stream.changelog-mode=debezium: image field '"
                                + image.getFieldNames().get(i)
                                + "' is NOT NULL, but an image field without a "
                                + keyPrefix
                                + "<column> copy"
                                + " is null whenever a change does not send its value. Declare it"
                                + " nullable or, if it is a primary-key column, copy every"
                                + " primary-key column as "
                                + keyPrefix
                                + "<column>; the copies must cover the"
                                + " whole primary key, which is checked only against records.");
            }
        }
    }

    /**
     * Refuses a type marker on a coordinate column. The schema is built without the coordinate
     * columns, so without this check the marker's own validation would report a column the DDL
     * declares as unknown and name neither option.
     */
    private static void rejectMarkedCoordinateColumns(
            ReadableConfig config, ChangeStreamCoordinateColumns coordinateColumns) {
        Map<ConfigOption<?>, Collection<String>> markers = new LinkedHashMap<>();
        markers.put(
                SpannerConnectorOptions.JSON_FIELD_PATHS,
                config.getOptional(SpannerConnectorOptions.JSON_FIELD_PATHS)
                        .orElse(Collections.emptyList()));
        markers.put(
                SpannerConnectorOptions.UUID_FIELD_PATHS,
                config.getOptional(SpannerConnectorOptions.UUID_FIELD_PATHS)
                        .orElse(Collections.emptyList()));
        markers.put(
                SpannerConnectorOptions.GENERATED_COLUMNS,
                config.getOptional(SpannerConnectorOptions.GENERATED_COLUMNS)
                        .orElse(Collections.emptyList()));
        markers.put(
                SpannerConnectorOptions.PROTO_TYPE_NAMES,
                config.getOptional(SpannerConnectorOptions.PROTO_TYPE_NAMES)
                        .orElse(Collections.emptyMap())
                        .keySet());
        markers.put(
                SpannerConnectorOptions.ENUM_TYPE_NAMES,
                config.getOptional(SpannerConnectorOptions.ENUM_TYPE_NAMES)
                        .orElse(Collections.emptyMap())
                        .keySet());
        for (Map.Entry<ConfigOption<?>, Collection<String>> marker : markers.entrySet()) {
            for (String path : marker.getValue()) {
                // A marker path addresses a nested field or element as column.field or column[].
                String column = path.split("[.\\[]", 2)[0];
                String coordinateOption = coordinateColumns.optionKeyFor(column);
                if (coordinateOption != null) {
                    throw new ValidationException(
                            marker.getKey().key()
                                    + " names '"
                                    + path
                                    + "', a column "
                                    + coordinateOption
                                    + " fills with a change-stream coordinate rather than a"
                                    + " Spanner value; remove it from "
                                    + marker.getKey().key()
                                    + ".");
                }
            }
        }
    }

    /** Returns an option that was not required, rejecting it when it was set but blank. */
    @Nullable
    private static String optionalNonBlank(ReadableConfig config, ConfigOption<String> option) {
        String value = config.getOptional(option).orElse(null);
        if (value != null && value.isBlank()) {
            throw new ValidationException(option.key() + " must not be blank.");
        }
        return value;
    }

    private static String debeziumKeyPrefix(ReadableConfig config) {
        ConfigOption<String> option =
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX;
        optionalNonBlank(config, option);
        return config.get(option);
    }

    private static String changeStreamName(ReadableConfig config) {
        ConfigOption<String> option = SpannerConnectorOptions.SCAN_CHANGE_STREAM_NAME;
        String value =
                config.getOptional(option)
                        .orElseThrow(
                                () ->
                                        new ValidationException(
                                                option.key()
                                                        + " is required when scan.mode=change-stream."));
        if (value.isBlank()) {
            throw new ValidationException(option.key() + " must not be blank.");
        }
        if (!value.equals(value.trim())) {
            throw new ValidationException(
                    option.key() + " must not have leading or trailing whitespace.");
        }
        return value;
    }

    /**
     * Refuses a blank key file, a key file beside an emulator endpoint, which connects without
     * credentials, and a production endpoint beside an emulator endpoint. Shared with the catalog
     * factory, which reads the same keys.
     *
     * <p>The pair is refused here, before either endpoint is parsed, so that a statement told to
     * remove one of them is not answered about either value's shape.
     *
     * @param config the options
     */
    public static void validateCredentialsMode(ReadableConfig config) {
        String keyFile =
                config.getOptional(SpannerConnectorOptions.SERVICE_ACCOUNT_KEY_FILE).orElse(null);
        if (keyFile != null && keyFile.isBlank()) {
            throw new ValidationException("service-account-key-file must not be blank.");
        }
        boolean emulator =
                config.getOptional(SpannerConnectorOptions.EMULATOR_ENDPOINT).isPresent();
        if (keyFile != null && emulator) {
            throw new ValidationException(
                    "service-account-key-file cannot be combined with emulator-endpoint.");
        }
        if (emulator && config.getOptional(SpannerConnectorOptions.ENDPOINT).isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Options '%s' and '%s' cannot be combined: the first reaches the"
                                    + " service over TLS with credentials, the second an emulator"
                                    + " over plaintext without them. Remove one of the two"
                                    + " options.",
                            SpannerConnectorOptions.ENDPOINT.key(),
                            SpannerConnectorOptions.EMULATOR_ENDPOINT.key()));
        }
    }

    /**
     * Checks the production and the emulator endpoint's grammar, each under its option key, which
     * the lookup path, parsing them only when it opens on a TaskManager, would otherwise report
     * there (issue #1013, {@code docs/adr/0127}, {@code docs/adr/0213}).
     *
     * <p>Call it after every check that refuses an option outright, never before one. Either
     * endpoint is itself legal in every Spanner mode, but {@code validateSourceMode} and {@code
     * rejectChangeStreamOptions} refuse <em>other</em> options, and a DDL told to remove one of
     * those is not helped by an answer about an endpoint's shape.
     */
    private static void validateEndpoints(ReadableConfig config) {
        config.getOptional(SpannerConnectorOptions.ENDPOINT)
                .ifPresent(
                        value ->
                                ServiceEndpoint.parse(
                                        value, SpannerConnectorOptions.ENDPOINT.key()));
        config.getOptional(SpannerConnectorOptions.EMULATOR_ENDPOINT)
                .ifPresent(
                        value ->
                                EmulatorEndpoint.parse(
                                        value, SpannerConnectorOptions.EMULATOR_ENDPOINT.key()));
    }

    private static SpannerTableName tableName(Map<String, String> supplied, ReadableConfig config) {
        return SpannerTableName.of(
                config.getOptional(SpannerConnectorOptions.NAMED_SCHEMA).orElse(null),
                suppliedKey(supplied, SpannerConnectorOptions.NAMED_SCHEMA),
                config.get(SpannerConnectorOptions.TABLE),
                config.get(SpannerConnectorOptions.DIALECT));
    }

    private static SpannerTableSchemaConverter createSchema(
            Context context, ReadableConfig config, DataType physicalType) {
        return createSchema(
                config,
                (RowType) physicalType.getLogicalType(),
                context.getPrimaryKeyIndexes(),
                SpannerTableSchemaConverter.Declaration.TABLE);
    }

    private static SpannerTableSchemaConverter createSchema(
            ReadableConfig config,
            RowType rowType,
            int[] primaryKeyIndexes,
            SpannerTableSchemaConverter.Declaration declaration) {
        return SpannerTableSchemaConverter.of(
                rowType,
                primaryKeyIndexes,
                config.get(SpannerConnectorOptions.DIALECT),
                config.getOptional(SpannerConnectorOptions.JSON_FIELD_PATHS)
                        .orElse(Collections.emptyList()),
                config.getOptional(SpannerConnectorOptions.UUID_FIELD_PATHS)
                        .orElse(Collections.emptyList()),
                config.getOptional(SpannerConnectorOptions.GENERATED_COLUMNS)
                        .orElse(Collections.emptyList()),
                config.getOptional(SpannerConnectorOptions.PROTO_TYPE_NAMES)
                        .orElse(Collections.emptyMap()),
                config.getOptional(SpannerConnectorOptions.ENUM_TYPE_NAMES)
                        .orElse(Collections.emptyMap()),
                declaration);
    }
}
