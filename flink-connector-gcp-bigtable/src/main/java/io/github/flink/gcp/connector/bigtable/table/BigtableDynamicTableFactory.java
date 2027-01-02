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

package io.github.flink.gcp.connector.bigtable.table;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.format.DecodingFormat;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.DeserializationFormatFactory;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;

import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.base.table.OptionSetters;
import io.github.flink.gcp.connector.bigtable.BigtableEndpoints;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;
import io.github.flink.gcp.connector.bigtable.BigtableTargets;
import io.github.flink.gcp.connector.bigtable.BigtableTracing;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.sink.BigtableDeliveryGuarantee;
import io.github.flink.gcp.connector.bigtable.sink.BigtableStagedOptions;
import io.github.flink.gcp.connector.bigtable.sink.BigtableWriterOptions;
import io.github.flink.gcp.connector.bigtable.sink.ColumnFamilyType;
import io.github.flink.gcp.connector.bigtable.sink.CreateDisposition;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.BigtableRequestOptions;
import io.github.flink.gcp.connector.bigtable.source.PartitionHandoff;
import io.github.flink.gcp.connector.bigtable.table.sink.AggregateOptionsMapper;
import io.github.flink.gcp.connector.bigtable.table.sink.BigtableConditionalDynamicSink;
import io.github.flink.gcp.connector.bigtable.table.sink.BigtableDynamicSink;
import io.github.flink.gcp.connector.bigtable.table.sink.ReadModifyWriteSchemaChecks;
import io.github.flink.gcp.connector.bigtable.table.sink.RequestOptionsMapper;
import io.github.flink.gcp.connector.bigtable.table.sink.StagedOptionsMapper;
import io.github.flink.gcp.connector.bigtable.table.sink.TableCreateOptionsMapper;
import io.github.flink.gcp.connector.bigtable.table.sink.WriteModeOptionChecks;
import io.github.flink.gcp.connector.bigtable.table.sink.WriterOptionsMapper;
import io.github.flink.gcp.connector.bigtable.table.source.BigtableChangeStreamDynamicSource;
import io.github.flink.gcp.connector.bigtable.table.source.BigtableChangeStreamEnvelopeSchema;
import io.github.flink.gcp.connector.bigtable.table.source.BigtableDynamicSource;
import io.github.flink.gcp.connector.bigtable.table.source.ChangeStreamStartPositionMapper;
import io.github.flink.gcp.connector.bigtable.table.source.DebeziumRowLayout;

import javax.annotation.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Creates the {@code bigtable} table sink and table source from a {@code CREATE TABLE} statement's
 * options.
 *
 * <p>This is the only place a DDL option becomes a value. Value bounds stay in the connector's own
 * builders, and a value they reject is renamed to its option key ({@code OptionSetters}, issue
 * #1030); what this class owns are the checks whose message has to name <em>option keys</em> or
 * <em>columns</em> outright, which a builder's cannot — among them the shape of the DDL schema, the
 * primary key, a scan bound the client would silently widen, an option belonging to the scan mode
 * this DDL did not select, a Change Streams table used as a write target, and the credential keys
 * that are mutually exclusive. A table-creation key set under a disposition that creates nothing is
 * rejected on the same grounds, by the option mapper this class calls.
 *
 * <p>The identifier {@code bigtable} is also google/flink-connector-gcp's. A classpath carrying
 * both fails factory discovery loudly, which is the acceptable outcome: the natural name wins.
 *
 * <p>Nothing here reads the session configuration. The default Bigtable sink is at-least-once in
 * both execution modes. Staged exactly-once delivery validates streaming checkpoint settings when
 * its runtime graph is translated. A source selects the bounded HBase-compatible row shape, the
 * exact generic Change Streams mutation envelope, or the constrained selected-cell upsert shape;
 * the first is bounded and the other two are unbounded unless an end timestamp bounds them. A
 * source rejects the other mode's options instead of ignoring them, and a Change Streams table is
 * source-only: an {@code INSERT INTO} over one is rejected rather than served as an ordinary upsert
 * sink that discards those options, and a table being written to is refused them too. What a sink
 * keeps are the scan and lookup options of a table it is also read with.
 */
@Internal
public class BigtableDynamicTableFactory
        implements DynamicTableSinkFactory, DynamicTableSourceFactory {

    /** The value of {@code 'connector'} that selects this factory. */
    public static final String IDENTIFIER = "bigtable";

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        // 'table' is required too, unless a source reads 'materialized-view-id' instead; the
        // factory checks the pair itself (requireTable, checkReadTarget).
        return new HashSet<>(
                Arrays.asList(BigtableConnectorOptions.PROJECT, BigtableConnectorOptions.INSTANCE));
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return new HashSet<>(
                Arrays.asList(
                        BigtableConnectorOptions.TABLE,
                        BigtableConnectorOptions.MATERIALIZED_VIEW_ID,
                        BigtableConnectorOptions.AUTHORIZED_VIEW_ID,
                        BigtableConnectorOptions.ENDPOINT,
                        BigtableConnectorOptions.ADMIN_ENDPOINT,
                        BigtableConnectorOptions.EMULATOR_ENDPOINT,
                        BigtableConnectorOptions.SERVICE_ACCOUNT_KEY_FILE,
                        BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_FLINK,
                        BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_CLOUD_MONITORING,
                        BigtableConnectorOptions.OPENTELEMETRY_TRACING_ENABLED,
                        BigtableConnectorOptions.NULL_STRING_LITERAL,
                        BigtableConnectorOptions.DECODE_TRAILING_BYTES,
                        BigtableConnectorOptions.SCAN_MODE,
                        BigtableConnectorOptions.SCAN_APP_PROFILE_ID,
                        BigtableConnectorOptions.SCAN_MAX_ROWS_PER_FETCH,
                        BigtableConnectorOptions.SCAN_MAX_BYTES_PER_FETCH,
                        BigtableConnectorOptions.SCAN_ROW_KEY_ENCODING,
                        BigtableConnectorOptions.SCAN_ROW_PREFIX,
                        BigtableConnectorOptions.SCAN_ROW_RANGE_START_CLOSED,
                        BigtableConnectorOptions.SCAN_ROW_RANGE_END_OPEN,
                        BigtableConnectorOptions.SCAN_ROW_RANGES,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_INPUT_MODE,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_SELECTED_CELL_FAMILY,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_SELECTED_CELL_QUALIFIER_BASE64,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_SELECTED_CELL_SOURCE_CLUSTER_ID,
                        BigtableConnectorOptions
                                .SCAN_CHANGE_STREAM_SELECTED_CELL_GARBAGE_COLLECTION,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_COMMIT_TIMESTAMP_COLUMN,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_TIE_BREAKER_COLUMN,
                        BigtableConnectorOptions.VALUE_FORMAT,
                        BigtableConnectorOptions.SCAN_STARTUP_MODE,
                        BigtableConnectorOptions.SCAN_STARTUP_TIMESTAMP_MILLIS,
                        BigtableConnectorOptions.SCAN_RESUME_FALLBACK_MODE,
                        BigtableConnectorOptions.SCAN_RESUME_FALLBACK_TIMESTAMP_MILLIS,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_PARTITION_HANDOFF,
                        BigtableConnectorOptions.SCAN_FIRST_CHECKPOINT_TIMEOUT,
                        BigtableConnectorOptions.SCAN_BOUNDED_TIMESTAMP_MILLIS,
                        BigtableConnectorOptions.SCAN_MAX_CONCURRENT_STREAMS_PER_SUBTASK,
                        FactoryUtil.SOURCE_PARALLELISM,
                        BigtableConnectorOptions.LOOKUP_ASYNC,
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
                        BigtableConnectorOptions.SINK_WRITE_MODE,
                        BigtableConnectorOptions.SINK_DELIVERY_GUARANTEE,
                        BigtableConnectorOptions.SINK_STAGED_MARKER_FAMILY,
                        BigtableConnectorOptions.SINK_STAGED_MAX_ENTRIES,
                        BigtableConnectorOptions.SINK_STAGED_MAX_BYTES,
                        BigtableConnectorOptions.SINK_AGGREGATE_COLUMN_FAMILY_TYPES,
                        BigtableConnectorOptions.SINK_CONDITIONAL_EMPTY_BRANCH_POLICY,
                        BigtableConnectorOptions.SINK_CONDITIONAL_ROW_KEY_COLUMN,
                        BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE,
                        BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE_FAMILY,
                        BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE_QUALIFIER,
                        BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE_QUALIFIER_BASE64,
                        BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE_VALUE_COLUMN,
                        BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE_VALUE_UTF8,
                        BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE_VALUE_BASE64,
                        BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE_VALUE_INT64,
                        BigtableConnectorOptions.SINK_CONDITIONAL_THEN,
                        BigtableConnectorOptions.SINK_CONDITIONAL_OTHERWISE,
                        BigtableConnectorOptions.SINK_REQUEST_TIMEOUT,
                        BigtableConnectorOptions.SINK_IN_FLIGHT_MAX_REQUESTS,
                        BigtableConnectorOptions.SINK_APP_PROFILE_ID,
                        BigtableConnectorOptions.SINK_CREATE_DISPOSITION,
                        BigtableConnectorOptions.SINK_INSERT_ONLY_INPUT_MODE,
                        BigtableConnectorOptions.SINK_CELL_TIMESTAMP_TRUNCATE_TO_MILLIS,
                        BigtableConnectorOptions.SINK_MAP_FAMILY_UPDATE_MODE,
                        BigtableConnectorOptions.SINK_TABLE_CREATE_GC_RULE_MAX_VERSIONS,
                        BigtableConnectorOptions.SINK_TABLE_CREATE_GC_RULE_MAX_AGE,
                        BigtableConnectorOptions.SINK_TABLE_CREATE_TIMESTAMP_GRANULARITY,
                        BigtableConnectorOptions.SINK_BATCHING_ELEMENT_COUNT_THRESHOLD,
                        BigtableConnectorOptions.SINK_BATCHING_REQUEST_BYTE_THRESHOLD,
                        BigtableConnectorOptions.SINK_IN_FLIGHT_MAX_ENTRIES,
                        BigtableConnectorOptions.SINK_IN_FLIGHT_MAX_BYTES,
                        BigtableConnectorOptions.SINK_MAX_CONSECUTIVE_REJECTIONS,
                        BigtableConnectorOptions.SINK_RECOVERY_INITIAL_BACKOFF,
                        BigtableConnectorOptions.SINK_RECOVERY_MAX_BACKOFF,
                        BigtableConnectorOptions.SINK_RECOVERY_MAX_ATTEMPTS,
                        BigtableConnectorOptions.SINK_DESTINATION_IDLE_TIMEOUT,
                        BigtableConnectorOptions.SINK_MAX_ACTIVE_INSTANCES,
                        BigtableConnectorOptions.SINK_METRICS_PER_DESTINATION,
                        BigtableConnectorOptions.SINK_ORDERING_MODE,
                        FactoryUtil.SINK_PARALLELISM));
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        // Read the scan mode before validating, as the source does: a selected-cell DDL carries
        // value.<format>.* keys this direction discovers no format for, so helper.validate() would
        // reject those first and bury the reason the table cannot be written to at all.
        ReadableConfig config = helper.getOptions();
        checkNotAChangeStreamTable(config.get(BigtableConnectorOptions.SCAN_MODE));
        helper.validate();

        checkNotWrittenToAMaterializedView(config);
        requireTable(config);
        validateCredentialsMode(config);
        checkSinkHasNoChangeStreamOptions(context);
        WriteMode writeMode = config.get(BigtableConnectorOptions.SINK_WRITE_MODE);
        BigtableDeliveryGuarantee guarantee =
                config.getOptional(BigtableConnectorOptions.SINK_DELIVERY_GUARANTEE)
                        .orElse(BigtableDeliveryGuarantee.AT_LEAST_ONCE);
        boolean staged = guarantee == BigtableDeliveryGuarantee.EXACTLY_ONCE;
        // Before the per-mode checks, which would otherwise ask for settings (a staged app profile
        // and marker family, aggregate family types) of a mode a view cannot serve at all.
        checkAuthorizedViewWrite(config, writeMode, staged);
        WriteModeOptionChecks.validate(context.getCatalogTable().getOptions(), writeMode, staged);
        BigtableStagedOptions stagedOptions = StagedOptionsMapper.map(config, staged);
        // After the checks that refuse an option outright; see validateEndpoints.
        boolean openTelemetryTracing = openTelemetryTracing(config);
        validateEndpoints(
                config,
                WriteModeOptionChecks.usesBatchWriter(writeMode),
                "a sink with 'sink.write-mode' 'upsert', 'keep-latest' or 'aggregate', which"
                        + " may create or check its table through the Admin API");
        if (writeMode == WriteMode.CONDITIONAL) {
            return BigtableConditionalDynamicSink.create(context, config, openTelemetryTracing);
        }
        DataType physicalDataType = context.getPhysicalRowDataType();
        BigtableTableSchema schema =
                BigtableTableSchema.of((RowType) physicalDataType.getLogicalType());
        checkPrimaryKeyIsTheRowKey(context, schema);
        checkSinkHasSomewhereToWrite(schema);
        checkMapFamilyUpdateModeHasAMapFamily(context, schema);
        ReadModifyWriteSchemaChecks.validate(schema, writeMode);
        Map<String, ColumnFamilyType> aggregateTypes = AggregateOptionsMapper.map(config, schema);
        if (staged
                && schema.getFamilies().stream()
                        .anyMatch(
                                family ->
                                        family.getName().equals(stagedOptions.getMarkerFamily()))) {
            throw new ValidationException(
                    "Option 'sink.staged.marker-family' must name a reserved family outside the DDL data families.");
        }

        BigtableDynamicSink.Builder sink = BigtableDynamicSink.builder();
        OptionSetters.apply(
                config,
                BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_FLINK,
                sink::exportClientMetricsToFlink);
        OptionSetters.apply(
                config,
                BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_CLOUD_MONITORING,
                sink::exportClientMetricsToCloudMonitoring);
        return sink.openTelemetryTracing(openTelemetryTracing)
                .deliveryGuarantee(guarantee)
                .stagedOptions(stagedOptions)
                .lineageTableName(context.getObjectIdentifier().asSummaryString())
                .schema(schema)
                .destination(
                        TableDestination.of(
                                config.get(BigtableConnectorOptions.PROJECT),
                                config.get(BigtableConnectorOptions.INSTANCE),
                                config.get(BigtableConnectorOptions.TABLE)))
                .nullStringLiteral(config.get(BigtableConnectorOptions.NULL_STRING_LITERAL))
                .appProfileId(
                        optionalNonBlank(config, BigtableConnectorOptions.SINK_APP_PROFILE_ID))
                .authorizedViewId(authorizedViewId(config))
                .serviceAccountKeyFile(
                        config.getOptional(BigtableConnectorOptions.SERVICE_ACCOUNT_KEY_FILE)
                                .orElse(null))
                .writerOptions(
                        WriteModeOptionChecks.usesBatchWriter(writeMode) && !staged
                                ? WriterOptionsMapper.map(config)
                                : BigtableWriterOptions.builder().build())
                .writeMode(writeMode)
                .aggregateTypes(aggregateTypes)
                .requestOptions(
                        !WriteModeOptionChecks.usesBatchWriter(writeMode) || staged
                                ? RequestOptionsMapper.map(config)
                                : BigtableRequestOptions.builder().build())
                .emptyBranchPolicy(
                        config.getOptional(
                                        BigtableConnectorOptions
                                                .SINK_CONDITIONAL_EMPTY_BRANCH_POLICY)
                                .orElse(null))
                .createDisposition(
                        config.getOptional(BigtableConnectorOptions.SINK_CREATE_DISPOSITION)
                                .orElse(null))
                .insertOnlyInputMode(
                        config.get(BigtableConnectorOptions.SINK_INSERT_ONLY_INPUT_MODE))
                .truncateCellTimestampToMillis(
                        config.get(BigtableConnectorOptions.SINK_CELL_TIMESTAMP_TRUNCATE_TO_MILLIS))
                .mapFamilyUpdateMode(
                        config.get(BigtableConnectorOptions.SINK_MAP_FAMILY_UPDATE_MODE))
                .tableCreateOptions(TableCreateOptionsMapper.map(config, schema, aggregateTypes))
                .endpoint(config.getOptional(BigtableConnectorOptions.ENDPOINT).orElse(null))
                .adminEndpoint(
                        config.getOptional(BigtableConnectorOptions.ADMIN_ENDPOINT).orElse(null))
                .emulatorEndpoint(
                        config.getOptional(BigtableConnectorOptions.EMULATOR_ENDPOINT).orElse(null))
                .parallelism(config.getOptional(FactoryUtil.SINK_PARALLELISM).orElse(null))
                // A declared primary key is the row-key column alone, checked above, so the
                // planner's upsert key is the row key and a key-only delete carries it (#470).
                .keyOnlyDeletesAreSafe(context.getPrimaryKeyIndexes().length > 0)
                .build();
    }

    /**
     * Builds the change-stream source. The decoding format is {@code null} unless the changelog
     * mode is selected-cell, which is the only mode that decodes a cell value through a format.
     */
    private static DynamicTableSource createChangeStreamSource(
            Context context,
            ReadableConfig config,
            DataType physicalDataType,
            @Nullable DecodingFormat<DeserializationSchema<RowData>> decodingFormat,
            boolean openTelemetryTracing) {
        ChangeStreamChangelogMode changelogMode =
                config.getOptional(BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE)
                        .orElseThrow(
                                () ->
                                        new ValidationException(
                                                String.format(
                                                        "Option '%s' is required when '%s' ="
                                                                + " '%s'. Set it to one of: %s.",
                                                        BigtableConnectorOptions
                                                                .SCAN_CHANGE_STREAM_CHANGELOG_MODE
                                                                .key(),
                                                        BigtableConnectorOptions.SCAN_MODE.key(),
                                                        ScanMode.CHANGE_STREAM,
                                                        changelogModeValues())));
        validateChangeStreamChangelogOptions(context, changelogMode);
        String appProfileId =
                config.getOptional(BigtableConnectorOptions.SCAN_APP_PROFILE_ID)
                        .orElseThrow(
                                () ->
                                        new ValidationException(
                                                String.format(
                                                        "Option '%s' is required when '%s' ="
                                                                + " '%s' because Bigtable Change"
                                                                + " Streams require a single-cluster"
                                                                + " application profile.",
                                                        BigtableConnectorOptions.SCAN_APP_PROFILE_ID
                                                                .key(),
                                                        BigtableConnectorOptions.SCAN_MODE.key(),
                                                        ScanMode.CHANGE_STREAM)));
        checkNotBlank(appProfileId, BigtableConnectorOptions.SCAN_APP_PROFILE_ID);
        Integer maxConcurrentStreams =
                config.getOptional(BigtableConnectorOptions.SCAN_MAX_CONCURRENT_STREAMS_PER_SUBTASK)
                        .orElse(null);
        if (maxConcurrentStreams != null && maxConcurrentStreams <= 0) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' must be positive, but was %d.",
                            BigtableConnectorOptions.SCAN_MAX_CONCURRENT_STREAMS_PER_SUBTASK.key(),
                            maxConcurrentStreams));
        }

        TableDestination destination =
                TableDestination.of(
                        config.get(BigtableConnectorOptions.PROJECT),
                        config.get(BigtableConnectorOptions.INSTANCE),
                        config.get(BigtableConnectorOptions.TABLE));
        String serviceAccountKeyFile =
                config.getOptional(BigtableConnectorOptions.SERVICE_ACCOUNT_KEY_FILE).orElse(null);
        StartPosition startPosition =
                ChangeStreamStartPositionMapper.map(
                        config,
                        BigtableConnectorOptions.SCAN_STARTUP_MODE,
                        BigtableConnectorOptions.SCAN_STARTUP_TIMESTAMP_MILLIS);
        StartPosition resumeFallback =
                ChangeStreamStartPositionMapper.map(
                        config,
                        BigtableConnectorOptions.SCAN_RESUME_FALLBACK_MODE,
                        BigtableConnectorOptions.SCAN_RESUME_FALLBACK_TIMESTAMP_MILLIS);
        Instant boundedTimestamp =
                config.getOptional(BigtableConnectorOptions.SCAN_BOUNDED_TIMESTAMP_MILLIS)
                        .map(millis -> Instant.ofEpochMilli(millis.longValue()))
                        .orElse(null);
        Integer parallelism = config.getOptional(FactoryUtil.SOURCE_PARALLELISM).orElse(null);
        Duration firstCheckpointTimeout =
                config.getOptional(BigtableConnectorOptions.SCAN_FIRST_CHECKPOINT_TIMEOUT)
                        .orElse(null);
        PartitionHandoff partitionHandoff =
                config.getOptional(BigtableConnectorOptions.SCAN_CHANGE_STREAM_PARTITION_HANDOFF)
                        .orElse(null);

        BigtableChangeStreamDynamicSource.Builder source =
                BigtableChangeStreamDynamicSource.builder()
                        .lineageTableName(context.getObjectIdentifier().asSummaryString())
                        .destination(destination)
                        .appProfileId(appProfileId)
                        .serviceAccountKeyFile(serviceAccountKeyFile)
                        .endpoint(
                                config.getOptional(BigtableConnectorOptions.ENDPOINT).orElse(null))
                        .adminEndpoint(
                                config.getOptional(BigtableConnectorOptions.ADMIN_ENDPOINT)
                                        .orElse(null))
                        .exportClientMetricsToFlink(
                                config.getOptional(
                                                BigtableConnectorOptions
                                                        .CLIENT_METRICS_EXPORT_TO_FLINK)
                                        .orElse(null))
                        .exportClientMetricsToCloudMonitoring(
                                config.getOptional(
                                                BigtableConnectorOptions
                                                        .CLIENT_METRICS_EXPORT_TO_CLOUD_MONITORING)
                                        .orElse(null))
                        .openTelemetryTracing(openTelemetryTracing)
                        .startPosition(startPosition)
                        .resumeFallback(resumeFallback)
                        .boundedTimestamp(boundedTimestamp)
                        .maxConcurrentStreamsPerSubtask(maxConcurrentStreams)
                        .firstCheckpointTimeout(firstCheckpointTimeout)
                        .partitionHandoff(partitionHandoff)
                        .parallelism(parallelism);

        switch (changelogMode) {
            case ENVELOPE:
                BigtableChangeStreamEnvelopeSchema.validate(physicalDataType);
                if (context.getPrimaryKeyIndexes().length > 0) {
                    throw new ValidationException(
                            "A 'bigtable' Change Streams envelope is an insert-only mutation log"
                                    + " and must not declare a primary key.");
                }
                checkEnvelopeDecodesNoCell(context);
                return source.physicalDataType(physicalDataType).build();
            case SELECTED_CELL:
                checkInsertOnlyFormat(config, decodingFormat, SelectedCellInput.KEYED);
                SelectedCellTableSchema schema =
                        SelectedCellTableSchema.of(
                                physicalDataType,
                                context.getPrimaryKeyIndexes(),
                                optionalNonBlank(
                                        config,
                                        BigtableConnectorOptions
                                                .SCAN_CHANGE_STREAM_COMMIT_TIMESTAMP_COLUMN),
                                optionalNonBlank(
                                        config,
                                        BigtableConnectorOptions
                                                .SCAN_CHANGE_STREAM_TIE_BREAKER_COLUMN));
                return selectedCell(
                                source.selectedCellSchema(schema),
                                config,
                                decodingFormat,
                                SelectedCellInput.KEYED)
                        .build();
            case DEBEZIUM:
                ChangeStreamDebeziumInputMode input =
                        config.getOptional(
                                        BigtableConnectorOptions
                                                .SCAN_CHANGE_STREAM_DEBEZIUM_INPUT_MODE)
                                .orElseThrow(
                                        () ->
                                                new ValidationException(
                                                        String.format(
                                                                "Option '%s' is required when"
                                                                        + " '%s' = '%s'. Set it to"
                                                                        + " 'envelope' or"
                                                                        + " 'selected-cell'.",
                                                                BigtableConnectorOptions
                                                                        .SCAN_CHANGE_STREAM_DEBEZIUM_INPUT_MODE
                                                                        .key(),
                                                                BigtableConnectorOptions
                                                                        .SCAN_CHANGE_STREAM_CHANGELOG_MODE
                                                                        .key(),
                                                                ChangeStreamChangelogMode
                                                                        .DEBEZIUM)));
                if (context.getPrimaryKeyIndexes().length > 0) {
                    throw new ValidationException(
                            String.format(
                                    "A 'bigtable' Change Streams table with '%s' = '%s' is an"
                                            + " insert-only log of Debezium records and must not"
                                            + " declare a primary key.",
                                    BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE
                                            .key(),
                                    ChangeStreamChangelogMode.DEBEZIUM));
                }
                checkDebeziumInputOptions(context, input);
                String keyPrefix =
                        config.get(BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX);
                checkNotBlank(
                        keyPrefix, BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX);
                DebeziumRowLayout layout =
                        DebeziumRowLayout.of(
                                input,
                                (RowType) physicalDataType.getLogicalType(),
                                keyPrefix,
                                destination,
                                appProfileId);
                source.physicalDataType(physicalDataType).debeziumLayout(layout);
                if (input == ChangeStreamDebeziumInputMode.ENVELOPE) {
                    return source.build();
                }
                checkInsertOnlyFormat(config, decodingFormat, SelectedCellInput.DEBEZIUM);
                return selectedCell(source, config, decodingFormat, SelectedCellInput.DEBEZIUM)
                        .build();
            default:
                throw new IllegalStateException("Unknown changelog mode " + changelogMode);
        }
    }

    /**
     * The two configurations that read the selected-cell protocol, each named in a refusal the way
     * the user selected it.
     */
    private enum SelectedCellInput {
        KEYED("in Bigtable selected-cell mode", "UPDATE_AFTER and DELETE"),
        DEBEZIUM(
                String.format(
                        "when '%s' = '%s' with '%s' = '%s'",
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE.key(),
                        ChangeStreamChangelogMode.DEBEZIUM,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_INPUT_MODE.key(),
                        ChangeStreamDebeziumInputMode.SELECTED_CELL),
                "the 'u' and 'd' records");

        private final String configuration;
        private final String derived;

        SelectedCellInput(String configuration, String derived) {
            this.configuration = configuration;
            this.derived = derived;
        }
    }

    private static void checkInsertOnlyFormat(
            ReadableConfig config,
            DecodingFormat<DeserializationSchema<RowData>> decodingFormat,
            SelectedCellInput input) {
        if (!decodingFormat.getChangelogMode().equals(ChangelogMode.insertOnly())) {
            throw new ValidationException(
                    String.format(
                            "Format '%s' must be insert-only %s; the connector derives %s from the"
                                    + " atomic mutation protocol.",
                            config.get(BigtableConnectorOptions.VALUE_FORMAT),
                            input.configuration,
                            input.derived));
        }
    }

    /** Applies the selected-cell group both the keyed changelog and its Debezium output read. */
    private static BigtableChangeStreamDynamicSource.Builder selectedCell(
            BigtableChangeStreamDynamicSource.Builder source,
            ReadableConfig config,
            DecodingFormat<DeserializationSchema<RowData>> decodingFormat,
            SelectedCellInput input) {
        String family =
                requireNonBlank(
                        config,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_SELECTED_CELL_FAMILY,
                        input);
        String qualifier =
                requireConfigured(
                        config,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_SELECTED_CELL_QUALIFIER_BASE64,
                        input);
        String sourceClusterId =
                requireNonBlank(
                        config,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_SELECTED_CELL_SOURCE_CLUSTER_ID,
                        input);
        return source.decodingFormat(decodingFormat)
                .selectedCellFamily(family)
                .selectedCellQualifier(
                        RowKeyDecoder.decodeBase64(
                                BigtableConnectorOptions
                                        .SCAN_CHANGE_STREAM_SELECTED_CELL_QUALIFIER_BASE64,
                                qualifier))
                .selectedCellSourceClusterId(sourceClusterId)
                .selectedCellGarbageCollection(
                        config.get(
                                BigtableConnectorOptions
                                        .SCAN_CHANGE_STREAM_SELECTED_CELL_GARBAGE_COLLECTION))
                .trailingBytes(config.get(BigtableConnectorOptions.DECODE_TRAILING_BYTES));
    }

    /**
     * Refuses the options a Debezium input does not read. The envelope input decodes no cell, so
     * the selected-cell group, {@code value.format} and {@code decode.trailing-bytes} would
     * configure nothing, and it takes no key copy for a prefix to name. Both inputs carry the
     * commit coordinates in {@code source.ts_ns} and {@code source.tie_breaker} when the {@code
     * source} column declares them, so the coordinate columns are refused under either.
     */
    private static void checkDebeziumInputOptions(
            Context context, ChangeStreamDebeziumInputMode input) {
        List<String> coordinates =
                presentOptionKeys(
                        context,
                        Arrays.asList(
                                BigtableConnectorOptions.SCAN_CHANGE_STREAM_COMMIT_TIMESTAMP_COLUMN,
                                BigtableConnectorOptions.SCAN_CHANGE_STREAM_TIE_BREAKER_COLUMN));
        if (!coordinates.isEmpty()) {
            throw new ValidationException(
                    String.format(
                            "Options %s are not valid when '%s' = '%s'. Remove them, and"
                                    + " declare 'ts_ns' and 'tie_breaker' in the 'source' column"
                                    + " to read the commit timestamp and tie breaker as"
                                    + " 'source.ts_ns' and 'source.tie_breaker'.",
                            String.join(", ", coordinates),
                            BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE.key(),
                            ChangeStreamChangelogMode.DEBEZIUM));
        }
        if (input == ChangeStreamDebeziumInputMode.SELECTED_CELL) {
            return;
        }
        List<String> keyPrefix =
                presentOptionKeys(
                        context,
                        Collections.singletonList(
                                BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX));
        if (!keyPrefix.isEmpty()) {
            throw new ValidationException(
                    String.format(
                            "Option %s is not valid when '%s' = '%s': the envelope input takes no"
                                    + " key copy. Remove it.",
                            keyPrefix.get(0),
                            BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_INPUT_MODE.key(),
                            ChangeStreamDebeziumInputMode.ENVELOPE));
        }
        List<ConfigOption<?>> cellOptions = new ArrayList<>(selectedCellOptions());
        cellOptions.add(BigtableConnectorOptions.DECODE_TRAILING_BYTES);
        List<String> present = presentOptionKeys(context, cellOptions);
        if (!present.isEmpty()) {
            throw new ValidationException(
                    String.format(
                            "Options %s are not valid when '%s' = '%s': the envelope input"
                                    + " decodes no cell. Remove them.",
                            String.join(", ", present),
                            BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_INPUT_MODE.key(),
                            ChangeStreamDebeziumInputMode.ENVELOPE));
        }
    }

    /**
     * Rejects {@code decode.trailing-bytes} on an envelope Change Streams table. The envelope
     * carries the row key as raw bytes and decodes no cell through the fixed-width codec, so the
     * option would configure nothing — unlike a bounded or selected-cell table, where it governs
     * every decode. Rejected rather than ignored, as every option of a mode this DDL did not select
     * is.
     */
    private static void checkEnvelopeDecodesNoCell(Context context) {
        List<String> present =
                presentOptionKeys(
                        context,
                        Collections.singletonList(BigtableConnectorOptions.DECODE_TRAILING_BYTES));
        if (!present.isEmpty()) {
            throw new ValidationException(
                    String.format(
                            "Option %s is not valid when '%s' = '%s': the envelope emits the row"
                                    + " key as raw bytes and decodes no cell. Remove it.",
                            present.get(0),
                            BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE.key(),
                            ChangeStreamChangelogMode.ENVELOPE));
        }
    }

    /**
     * Renders every changelog mode as a quoted, comma-separated list.
     *
     * <p>Derived from {@link ChangeStreamChangelogMode#values()} so a mode added later reaches the
     * message without it being edited. The quoted spellings are {@code toString()}'s, which is what
     * a DDL must carry — the constant names are not parseable.
     *
     * @return the modes, in declaration order
     */
    private static String changelogModeValues() {
        return Arrays.stream(ChangeStreamChangelogMode.values())
                .map(mode -> "'" + mode + "'")
                .collect(Collectors.joining(", "));
    }

    private static void validateChangeStreamChangelogOptions(
            Context context, ChangeStreamChangelogMode changelogMode) {
        if (changelogMode != ChangeStreamChangelogMode.DEBEZIUM) {
            List<String> debezium =
                    presentOptionKeys(
                            context,
                            Arrays.asList(
                                    BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_INPUT_MODE,
                                    BigtableConnectorOptions
                                            .SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX));
            if (!debezium.isEmpty()) {
                throw new ValidationException(
                        String.format(
                                "Option %s is valid only when '%s' = '%s'.",
                                debezium.get(0),
                                BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE.key(),
                                ChangeStreamChangelogMode.DEBEZIUM));
            }
        }
        // The Debezium inputs settle the selected-cell group themselves, once the input is known.
        if (changelogMode != ChangeStreamChangelogMode.ENVELOPE) {
            return;
        }
        List<String> coordinates =
                presentOptionKeys(
                        context,
                        Arrays.asList(
                                BigtableConnectorOptions.SCAN_CHANGE_STREAM_COMMIT_TIMESTAMP_COLUMN,
                                BigtableConnectorOptions.SCAN_CHANGE_STREAM_TIE_BREAKER_COLUMN));
        if (!coordinates.isEmpty()) {
            throw new ValidationException(
                    String.format(
                            "Options %s are valid only when '%s' = '%s'.",
                            String.join(", ", coordinates),
                            BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE.key(),
                            ChangeStreamChangelogMode.SELECTED_CELL));
        }
        List<String> present = presentOptionKeys(context, selectedCellOptions());
        if (!present.isEmpty()) {
            throw new ValidationException(
                    String.format(
                            "Options %s are valid only when '%s' = '%s', or when '%s' = '%s' and"
                                    + " '%s' = '%s'.",
                            String.join(", ", present),
                            BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE.key(),
                            ChangeStreamChangelogMode.SELECTED_CELL,
                            BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE.key(),
                            ChangeStreamChangelogMode.DEBEZIUM,
                            BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_INPUT_MODE.key(),
                            ChangeStreamDebeziumInputMode.SELECTED_CELL));
        }
    }

    /**
     * Returns the quoted keys of the given options that the {@code CREATE TABLE} statement set, in
     * the order the options are listed. Each caller keeps its own sentence: the two validators
     * reject a different set for a different reason, and only the scan they share lives here.
     */
    private static List<String> presentOptionKeys(Context context, List<ConfigOption<?>> options) {
        Set<String> configured = context.getCatalogTable().getOptions().keySet();
        List<String> present = new ArrayList<>();
        for (ConfigOption<?> option : options) {
            if (configured.contains(option.key())) {
                present.add("'" + option.key() + "'");
            }
        }
        return present;
    }

    private static List<ConfigOption<?>> selectedCellOptions() {
        return Arrays.asList(
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_SELECTED_CELL_FAMILY,
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_SELECTED_CELL_QUALIFIER_BASE64,
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_SELECTED_CELL_SOURCE_CLUSTER_ID,
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_SELECTED_CELL_GARBAGE_COLLECTION,
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_COMMIT_TIMESTAMP_COLUMN,
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_TIE_BREAKER_COLUMN,
                BigtableConnectorOptions.VALUE_FORMAT);
    }

    private static String requireConfigured(
            ReadableConfig config, ConfigOption<String> option, SelectedCellInput input) {
        return config.getOptional(option)
                .orElseThrow(
                        () ->
                                new ValidationException(
                                        String.format(
                                                "Option '%s' is required %s.",
                                                option.key(), input.configuration)));
    }

    /**
     * Returns an option that was not required, rejecting it when it was set but blank.
     *
     * <p>The counterpart to {@link #requireNonBlank} for an optional option; Cloud Tasks' {@code
     * HttpTargetSpec} arrived at the same shape and name independently. Without it the value
     * reaches the {@code @Internal} builder unchecked, and where it goes from there differs by
     * path: the scan and sink providers hand it to the DataStream builder, which refuses it with a
     * message naming a Java setter rather than the option the user wrote, while the lookup provider
     * never builds one — it passes the value to {@code BigtableDataClients}, whose only guard is a
     * null check, so a blank profile reached the service per lookup.
     */
    @Nullable
    private static String optionalNonBlank(ReadableConfig config, ConfigOption<String> option) {
        String value = config.getOptional(option).orElse(null);
        if (value != null) {
            checkNotBlank(value, option);
        }
        return value;
    }

    private static String requireNonBlank(
            ReadableConfig config, ConfigOption<String> option, SelectedCellInput input) {
        String value = requireConfigured(config, option, input);
        checkNotBlank(value, option);
        return value;
    }

    /**
     * Rejects a blank value for an option that was set. Separate from the presence check above
     * because the options this guards state their required-ness differently — some are required by
     * their own message, some by the selected-cell message, and some are optional altogether —
     * while the blankness rejection is the same sentence for all of them.
     */
    private static void checkNotBlank(String value, ConfigOption<String> option) {
        if (value.isBlank()) {
            throw new ValidationException(
                    String.format("Option '%s' must not be blank.", option.key()));
        }
    }

    /**
     * Rejects a Change Streams table used as an {@code INSERT INTO} target.
     *
     * <p>Without this the sink builds over the named table and discards the DDL's Change Streams
     * options. A schema check refuses the shapes both published modes use, but for the wrong
     * reason: {@link BigtableTableSchema#of(RowType)} names column shape and never the scan mode.
     * Any DDL it does admit — one atomic column and a {@code ROW<...>} family — builds a working
     * sink.
     */
    private static void checkNotAChangeStreamTable(ScanMode scanMode) {
        if (scanMode != ScanMode.CHANGE_STREAM) {
            return;
        }
        throw new ValidationException(
                String.format(
                        "A 'bigtable' table with '%s' = '%s' is source-only and cannot be written"
                                + " to, because Change Streams is a mutation log rather than a"
                                + " table. Remove the option, or write to a table declared without"
                                + " it.",
                        BigtableConnectorOptions.SCAN_MODE.key(), ScanMode.CHANGE_STREAM));
    }

    /**
     * Rejects the Change Streams options on a table being written to. Its own sentence rather than
     * {@link #validateSourceModeOptions}'s, whose remedy — select the matching scan mode — is a
     * dead end here, because selecting it is what {@link #checkNotAChangeStreamTable} refuses.
     */
    private static void checkSinkHasNoChangeStreamOptions(Context context) {
        List<String> present = presentOptionKeys(context, changeStreamSourceOptions());
        if (!present.isEmpty()) {
            throw new ValidationException(
                    String.format(
                            "Options %s are not valid on a 'bigtable' table that is written to:"
                                    + " they configure the Change Streams source, and a Change"
                                    + " Streams table is source-only. Remove them.",
                            String.join(", ", present)));
        }
    }

    private static void validateSourceModeOptions(Context context, ScanMode scanMode) {
        List<ConfigOption<?>> incompatible =
                scanMode == ScanMode.CHANGE_STREAM
                        ? boundedSourceOptions()
                        : changeStreamSourceOptions();
        List<String> present = presentOptionKeys(context, incompatible);
        if (!present.isEmpty()) {
            if (scanMode == ScanMode.BOUNDED
                    && context.getCatalogTable()
                            .getOptions()
                            .containsKey(
                                    BigtableConnectorOptions.SCAN_BOUNDED_TIMESTAMP_MILLIS.key())) {
                throw new ValidationException(
                        String.format(
                                "Options %s configure Change Streams and are not valid when '%s'"
                                        + " = '%s', which selects a finite scan of the current"
                                        + " table. The 'bounded' segment in '%s' names its Change"
                                        + " Streams stop position, not the scan mode. Remove the"
                                        + " options or set '%s' = '%s'.",
                                String.join(", ", present),
                                BigtableConnectorOptions.SCAN_MODE.key(),
                                scanMode,
                                BigtableConnectorOptions.SCAN_BOUNDED_TIMESTAMP_MILLIS.key(),
                                BigtableConnectorOptions.SCAN_MODE.key(),
                                ScanMode.CHANGE_STREAM));
            }
            throw new ValidationException(
                    String.format(
                            "Options %s are not valid when '%s' = '%s'. Remove them or select the"
                                    + " matching scan mode.",
                            String.join(", ", present),
                            BigtableConnectorOptions.SCAN_MODE.key(),
                            scanMode));
        }
    }

    private static List<ConfigOption<?>> changeStreamSourceOptions() {
        List<ConfigOption<?>> options = new ArrayList<>();
        options.add(BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE);
        options.add(BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_INPUT_MODE);
        options.add(BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX);
        options.addAll(selectedCellOptions());
        options.addAll(
                Arrays.asList(
                        BigtableConnectorOptions.SCAN_STARTUP_MODE,
                        BigtableConnectorOptions.SCAN_STARTUP_TIMESTAMP_MILLIS,
                        BigtableConnectorOptions.SCAN_RESUME_FALLBACK_MODE,
                        BigtableConnectorOptions.SCAN_RESUME_FALLBACK_TIMESTAMP_MILLIS,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_PARTITION_HANDOFF,
                        BigtableConnectorOptions.SCAN_FIRST_CHECKPOINT_TIMEOUT,
                        BigtableConnectorOptions.SCAN_BOUNDED_TIMESTAMP_MILLIS,
                        BigtableConnectorOptions.SCAN_MAX_CONCURRENT_STREAMS_PER_SUBTASK));
        return options;
    }

    private static List<ConfigOption<?>> boundedSourceOptions() {
        return Arrays.asList(
                // A change stream reads the table: neither of its requests can name a view.
                BigtableConnectorOptions.AUTHORIZED_VIEW_ID,
                BigtableConnectorOptions.MATERIALIZED_VIEW_ID,
                BigtableConnectorOptions.EMULATOR_ENDPOINT,
                BigtableConnectorOptions.NULL_STRING_LITERAL,
                BigtableConnectorOptions.SCAN_ROW_KEY_ENCODING,
                BigtableConnectorOptions.SCAN_MAX_ROWS_PER_FETCH,
                BigtableConnectorOptions.SCAN_MAX_BYTES_PER_FETCH,
                BigtableConnectorOptions.SCAN_ROW_PREFIX,
                BigtableConnectorOptions.SCAN_ROW_RANGE_START_CLOSED,
                BigtableConnectorOptions.SCAN_ROW_RANGE_END_OPEN,
                BigtableConnectorOptions.SCAN_ROW_RANGES,
                BigtableConnectorOptions.LOOKUP_ASYNC,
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
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        BigtableConditionalDynamicSink.rejectRead(context.getCatalogTable().getOptions());
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        // helper.getOptions() returns the same object throughout, so these two reads are the
        // configuration every line below sees. They happen before validate() because a value
        // format has to be discovered first: discoverDecodingFormat registers that format's own
        // option keys, and without them validate() would reject the keys as unrecognized.
        ReadableConfig config = helper.getOptions();
        ScanMode scanMode = config.get(BigtableConnectorOptions.SCAN_MODE);
        ChangeStreamChangelogMode changelogMode =
                config.getOptional(BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE)
                        .orElse(null);
        DecodingFormat<DeserializationSchema<RowData>> decodingFormat = null;
        if (scanMode == ScanMode.CHANGE_STREAM
                && (changelogMode == ChangeStreamChangelogMode.SELECTED_CELL
                        || (changelogMode == ChangeStreamChangelogMode.DEBEZIUM
                                && config.getOptional(
                                                        BigtableConnectorOptions
                                                                .SCAN_CHANGE_STREAM_DEBEZIUM_INPUT_MODE)
                                                .orElse(null)
                                        == ChangeStreamDebeziumInputMode.SELECTED_CELL))) {
            decodingFormat =
                    helper.discoverDecodingFormat(
                            DeserializationFormatFactory.class,
                            BigtableConnectorOptions.VALUE_FORMAT);
        }
        helper.validate();

        if (config.get(BigtableConnectorOptions.SINK_WRITE_MODE) == WriteMode.AGGREGATE
                || config.getOptional(BigtableConnectorOptions.SINK_AGGREGATE_COLUMN_FAMILY_TYPES)
                        .isPresent()) {
            throw new ValidationException(
                    "Aggregate input tables are sink-only. Declare a separate read table with BIGINT numeric state and BYTES HLL state.");
        }

        validateCredentialsMode(config);
        DataType physicalDataType = context.getPhysicalRowDataType();
        validateSourceModeOptions(context, scanMode);
        // After the checks that refuse an option outright; see validateEndpoints.
        boolean openTelemetryTracing = openTelemetryTracing(config);
        validateEndpoints(
                config,
                scanMode == ScanMode.CHANGE_STREAM,
                "a Change Streams source, which checks its application profile and reads the"
                        + " stream's retention through the Admin API");
        String materializedViewId = checkReadTarget(config);
        if (scanMode == ScanMode.CHANGE_STREAM) {
            return createChangeStreamSource(
                    context, config, physicalDataType, decodingFormat, openTelemetryTracing);
        }
        BigtableTableSchema schema =
                BigtableTableSchema.of((RowType) physicalDataType.getLogicalType());
        checkPrimaryKeyIsTheRowKey(context, schema);
        if (materializedViewId != null) {
            MaterializedViewSchemaChecks.validate(schema);
        }
        // checkSinkHasSomewhereToWrite is deliberately not applied: a row-key-only table is a
        // legitimate thing to read, served by a keys-only filter chain.
        RowKeyEncoding rowKeyEncoding = config.get(BigtableConnectorOptions.SCAN_ROW_KEY_ENCODING);
        List<ByteString> prefixes = decodePrefixes(context, config, rowKeyEncoding);
        ByteString rangeStartClosed =
                config.getOptional(BigtableConnectorOptions.SCAN_ROW_RANGE_START_CLOSED)
                        .map(
                                value ->
                                        RowKeyDecoder.decode(
                                                BigtableConnectorOptions
                                                        .SCAN_ROW_RANGE_START_CLOSED,
                                                rowKeyEncoding,
                                                value))
                        .orElse(null);
        ByteString rangeEndOpen =
                config.getOptional(BigtableConnectorOptions.SCAN_ROW_RANGE_END_OPEN)
                        .map(
                                value ->
                                        RowKeyDecoder.decode(
                                                BigtableConnectorOptions.SCAN_ROW_RANGE_END_OPEN,
                                                rowKeyEncoding,
                                                value))
                        .orElse(null);
        List<ByteStringRange> rowRanges =
                config.getOptional(BigtableConnectorOptions.SCAN_ROW_RANGES)
                        .map(value -> RowRangeParser.parse(rowKeyEncoding, value))
                        .orElse(Collections.emptyList());

        String project = config.get(BigtableConnectorOptions.PROJECT);
        String instance = config.get(BigtableConnectorOptions.INSTANCE);
        BigtableReadTarget target =
                materializedViewId == null
                        ? BigtableReadTarget.table(
                                TableDestination.of(
                                        project,
                                        instance,
                                        config.get(BigtableConnectorOptions.TABLE)),
                                authorizedViewId(config))
                        : BigtableReadTarget.materializedView(
                                project, instance, materializedViewId);
        return BigtableDynamicSource.builder()
                .lineageTableName(context.getObjectIdentifier().asSummaryString())
                .schema(schema)
                .target(target)
                .nullStringLiteral(config.get(BigtableConnectorOptions.NULL_STRING_LITERAL))
                .trailingBytes(config.get(BigtableConnectorOptions.DECODE_TRAILING_BYTES))
                .appProfileId(
                        optionalNonBlank(config, BigtableConnectorOptions.SCAN_APP_PROFILE_ID))
                .maxRowsPerFetch(
                        config.getOptional(BigtableConnectorOptions.SCAN_MAX_ROWS_PER_FETCH)
                                .orElse(null))
                .maxBytesPerFetch(
                        config.getOptional(BigtableConnectorOptions.SCAN_MAX_BYTES_PER_FETCH)
                                .map(MemorySize::getBytes)
                                .orElse(null))
                .serviceAccountKeyFile(
                        config.getOptional(BigtableConnectorOptions.SERVICE_ACCOUNT_KEY_FILE)
                                .orElse(null))
                .prefixes(prefixes)
                .rangeStartClosed(rangeStartClosed)
                .rangeEndOpen(rangeEndOpen)
                .rowRanges(rowRanges)
                .endpoint(config.getOptional(BigtableConnectorOptions.ENDPOINT).orElse(null))
                .emulatorEndpoint(
                        config.getOptional(BigtableConnectorOptions.EMULATOR_ENDPOINT).orElse(null))
                .exportClientMetricsToFlink(
                        config.getOptional(BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_FLINK)
                                .orElse(null))
                .exportClientMetricsToCloudMonitoring(
                        config.getOptional(
                                        BigtableConnectorOptions
                                                .CLIENT_METRICS_EXPORT_TO_CLOUD_MONITORING)
                                .orElse(null))
                .openTelemetryTracing(openTelemetryTracing)
                .parallelism(config.getOptional(FactoryUtil.SOURCE_PARALLELISM).orElse(null))
                .lookupOptions(BigtableLookupConfig.from(config))
                .producedDataType(physicalDataType)
                .build();
    }

    /**
     * Reads whether the client's OpenTelemetry tracing is on, refusing it in the SQL connector jar,
     * where nothing outside the jar can supply the instance the client would record into
     * (ADR-0214). The builders refuse it too, but under their method's name, and only at
     * plan-to-runtime translation.
     */
    private static boolean openTelemetryTracing(ReadableConfig config) {
        boolean enabled =
                config.getOptional(BigtableConnectorOptions.OPENTELEMETRY_TRACING_ENABLED)
                        .orElse(false);
        String refusal =
                BigtableTracing.TRACING.optionRefusal(
                        enabled, BigtableConnectorOptions.OPENTELEMETRY_TRACING_ENABLED);
        if (refusal != null) {
            throw new ValidationException(refusal);
        }
        return enabled;
    }

    /**
     * Requires 'table' where a table is the only thing the statement can address: a sink, a Change
     * Streams source, and a bounded source that names no materialized view. Flink's own wording,
     * since 'table' was a required option before a source could read a materialized view instead.
     */
    private static void requireTable(ReadableConfig config) {
        if (!config.getOptional(BigtableConnectorOptions.TABLE).isPresent()) {
            throw new ValidationException(
                    "One or more required options are missing.\n\nMissing required options are:"
                            + "\n\n"
                            + BigtableConnectorOptions.TABLE.key());
        }
    }

    /**
     * Refuses a materialized view on a table that is written to: a view is maintained by Bigtable
     * from its defining query, and the data API accepts no write to one.
     */
    private static void checkNotWrittenToAMaterializedView(ReadableConfig config) {
        if (config.getOptional(BigtableConnectorOptions.MATERIALIZED_VIEW_ID).isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' cannot be used on a table that is written to: a"
                                    + " materialized view is read-only. Write to its source table"
                                    + " through '%s'.",
                            BigtableConnectorOptions.MATERIALIZED_VIEW_ID.key(),
                            BigtableConnectorOptions.TABLE.key()));
        }
    }

    /**
     * Returns the materialized view a source reads, checked as the resource-path component it
     * becomes, or {@code null} when the source reads 'table'. A view belongs to its instance, not
     * to a table, so it replaces 'table' rather than sitting beside it as 'authorized-view-id'
     * does.
     */
    @Nullable
    private static String checkReadTarget(ReadableConfig config) {
        String materializedView = BigtableConnectorOptions.MATERIALIZED_VIEW_ID.key();
        if (!config.getOptional(BigtableConnectorOptions.MATERIALIZED_VIEW_ID).isPresent()) {
            requireTable(config);
            return null;
        }
        if (config.getOptional(BigtableConnectorOptions.TABLE).isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' cannot be used with '%s': a materialized view belongs to"
                                    + " its instance and is read instead of a table. Remove one of"
                                    + " the two options. A catalog table names its table already,"
                                    + " so a materialized view is read through a table declared"
                                    + " with CREATE TABLE.",
                            materializedView, BigtableConnectorOptions.TABLE.key()));
        }
        if (config.getOptional(BigtableConnectorOptions.AUTHORIZED_VIEW_ID).isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' cannot be used with '%s': an authorized view is a view"
                                    + " of a table, and a materialized view is read directly.",
                            materializedView, BigtableConnectorOptions.AUTHORIZED_VIEW_ID.key()));
        }
        return OptionSetters.convert(
                materializedView,
                config.get(BigtableConnectorOptions.MATERIALIZED_VIEW_ID),
                BigtableReadTarget::checkMaterializedViewId);
    }

    /**
     * Refuses the write configurations an authorized view cannot serve. A view is written through,
     * never provisioned or inspected: creating a missing table cannot bring a view into being, and
     * the aggregate and staged writes rest on checks of the table's own metadata, which a view does
     * not expose. The DataStream builders refuse the first and the third too, in their own
     * vocabulary; these name the options a {@code WITH} clause carries.
     */
    private static void checkAuthorizedViewWrite(
            ReadableConfig config, WriteMode writeMode, boolean staged) {
        if (!config.getOptional(BigtableConnectorOptions.AUTHORIZED_VIEW_ID).isPresent()) {
            return;
        }
        String view = BigtableConnectorOptions.AUTHORIZED_VIEW_ID.key();
        if (writeMode == WriteMode.AGGREGATE) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' cannot be used with '%s' = '%s': an aggregate write checks"
                                    + " the column families' aggregate types in the table's"
                                    + " metadata, which an authorized view does not expose.",
                            view, BigtableConnectorOptions.SINK_WRITE_MODE.key(), writeMode));
        }
        if (staged) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' cannot be used with '%s' = '%s': the staged sink checks"
                                    + " the app profile and the table's marker family in metadata"
                                    + " that an authorized view does not expose.",
                            view,
                            BigtableConnectorOptions.SINK_DELIVERY_GUARANTEE.key(),
                            BigtableDeliveryGuarantee.EXACTLY_ONCE));
        }
        if (config.getOptional(BigtableConnectorOptions.SINK_CREATE_DISPOSITION).orElse(null)
                == CreateDisposition.CREATE_IF_NEEDED) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' cannot be used with '%s' = '%s': the sink writes through"
                                    + " a view but cannot create a table or a view.",
                            view,
                            BigtableConnectorOptions.SINK_CREATE_DISPOSITION.key(),
                            CreateDisposition.CREATE_IF_NEEDED));
        }
    }

    /**
     * Returns the configured authorized view, checked as the resource-path component it becomes and
     * named by its option key when refused, or {@code null} when none is configured.
     */
    @Nullable
    private static String authorizedViewId(ReadableConfig config) {
        return config.getOptional(BigtableConnectorOptions.AUTHORIZED_VIEW_ID)
                .map(
                        value ->
                                OptionSetters.convert(
                                        BigtableConnectorOptions.AUTHORIZED_VIEW_ID.key(),
                                        value,
                                        BigtableTargets::checkAuthorizedViewId))
                .orElse(null);
    }

    /**
     * Refuses a blank {@code service-account-key-file} and one beside {@code emulator-endpoint}.
     * The catalog factory applies it to its own options, which share these keys.
     *
     * @param config the options
     * @throws ValidationException if either rule is broken
     */
    public static void validateCredentialsMode(ReadableConfig config) {
        config.getOptional(BigtableConnectorOptions.SERVICE_ACCOUNT_KEY_FILE)
                .ifPresent(
                        path ->
                                checkNotBlank(
                                        path, BigtableConnectorOptions.SERVICE_ACCOUNT_KEY_FILE));
        if (config.getOptional(BigtableConnectorOptions.SERVICE_ACCOUNT_KEY_FILE).isPresent()
                && config.getOptional(BigtableConnectorOptions.EMULATOR_ENDPOINT).isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Options '%s' and '%s' cannot be combined: an emulator uses a"
                                    + " plaintext channel with no credentials. Remove one of the"
                                    + " two options.",
                            BigtableConnectorOptions.SERVICE_ACCOUNT_KEY_FILE.key(),
                            BigtableConnectorOptions.EMULATOR_ENDPOINT.key()));
        }
    }

    /**
     * Refuses an endpoint configuration the table's clients cannot follow whole, then parses each
     * endpoint (ADR-0213).
     *
     * <p>A production endpoint is refused beside {@code emulator-endpoint}, before either value is
     * parsed: a DDL told to remove one of them is not helped by an answer about a value's shape.
     * The Data API and the Admin API have separate hosts. A component that opens clients of both
     * takes {@code endpoint} and {@code admin-endpoint} together, since an unset one would send
     * that API's traffic to its default endpoint. A component that opens data clients only needs
     * {@code endpoint} and accepts {@code admin-endpoint} beside it unused, as a catalog carries
     * both into every table; {@code admin-endpoint} alone would leave every client it opens on the
     * default endpoint, and is refused.
     *
     * <p>The parse reaches the lookup path, which {@link BigtableDynamicSource}'s runtimes left
     * until they opened on a TaskManager (issue #1009, {@code docs/adr/0127}). Call this after
     * every check that refuses an option outright, never before one. A parse failure is left as the
     * {@code IllegalArgumentException} the parse throws, which {@code FactoryUtil} wraps, matching
     * {@code TableDestination.of} rather than the {@code ValidationException} the option-shape
     * checks in this class raise directly.
     *
     * @param config the options
     * @param usesAdminApi whether the component opens Admin API clients
     * @param adminComponent the component that does, named in the refusal of half the pair
     */
    public static void validateEndpoints(
            ReadableConfig config, boolean usesAdminApi, String adminComponent) {
        boolean endpoint = config.getOptional(BigtableConnectorOptions.ENDPOINT).isPresent();
        boolean adminEndpoint =
                config.getOptional(BigtableConnectorOptions.ADMIN_ENDPOINT).isPresent();
        if ((endpoint || adminEndpoint)
                && config.getOptional(BigtableConnectorOptions.EMULATOR_ENDPOINT).isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Options '%s' and '%s' cannot be combined with '%s': a production"
                                    + " endpoint is reached over TLS with credentials, an emulator"
                                    + " over plaintext without them. Remove one of the two kinds.",
                            BigtableConnectorOptions.ENDPOINT.key(),
                            BigtableConnectorOptions.ADMIN_ENDPOINT.key(),
                            BigtableConnectorOptions.EMULATOR_ENDPOINT.key()));
        }
        if (usesAdminApi && endpoint != adminEndpoint) {
            throw new ValidationException(
                    String.format(
                            "Options '%s' and '%s' go together for %s: the Data API and the"
                                    + " Admin API are separate hosts, and an unset one would send"
                                    + " that API's traffic to its default endpoint. Set '%s'."
                                    + " Bigtable has no regional Admin API endpoint, so beside a"
                                    + " regional '%s' set '%s' = '%s'.",
                            BigtableConnectorOptions.ENDPOINT.key(),
                            BigtableConnectorOptions.ADMIN_ENDPOINT.key(),
                            adminComponent,
                            (endpoint
                                            ? BigtableConnectorOptions.ADMIN_ENDPOINT
                                            : BigtableConnectorOptions.ENDPOINT)
                                    .key(),
                            BigtableConnectorOptions.ENDPOINT.key(),
                            BigtableConnectorOptions.ADMIN_ENDPOINT.key(),
                            BigtableEndpoints.GLOBAL_ADMIN_HOST));
        }
        if (!usesAdminApi && adminEndpoint && !endpoint) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' is set but '%s' is not: this table's reads and its"
                                    + " writes in this mode open Data API clients only, which '%s'"
                                    + " points at, so they would reach the default endpoint.",
                            BigtableConnectorOptions.ADMIN_ENDPOINT.key(),
                            BigtableConnectorOptions.ENDPOINT.key(),
                            BigtableConnectorOptions.ENDPOINT.key()));
        }
        config.getOptional(BigtableConnectorOptions.ENDPOINT)
                .ifPresent(
                        value ->
                                ServiceEndpoint.parse(
                                        value, BigtableConnectorOptions.ENDPOINT.key()));
        config.getOptional(BigtableConnectorOptions.ADMIN_ENDPOINT)
                .ifPresent(
                        value ->
                                ServiceEndpoint.parse(
                                        value, BigtableConnectorOptions.ADMIN_ENDPOINT.key()));
        config.getOptional(BigtableConnectorOptions.EMULATOR_ENDPOINT)
                .ifPresent(
                        value ->
                                EmulatorEndpoint.parse(
                                        value, BigtableConnectorOptions.EMULATOR_ENDPOINT.key()));
    }

    private static List<ByteString> decodePrefixes(
            Context context, ReadableConfig config, RowKeyEncoding rowKeyEncoding) {
        String raw =
                context.getCatalogTable()
                        .getOptions()
                        .get(BigtableConnectorOptions.SCAN_ROW_PREFIX.key());
        if (raw != null) {
            String trimmed = raw.trim();
            // Flink's list parser retains an empty middle element but discards an empty element at
            // either edge. Reject those edges before parsing so ';', ';a', and 'a;' cannot silently
            // become an absent or narrower bound.
            if (trimmed.isEmpty()
                    || trimmed.charAt(0) == ';'
                    || trimmed.charAt(trimmed.length() - 1) == ';') {
                throw RowKeyDecoder.emptyRowKey(BigtableConnectorOptions.SCAN_ROW_PREFIX);
            }
        }
        List<String> configured =
                config.getOptional(BigtableConnectorOptions.SCAN_ROW_PREFIX)
                        .orElse(Collections.emptyList());
        List<ByteString> decoded = new ArrayList<>(configured.size());
        for (String value : configured) {
            decoded.add(
                    RowKeyDecoder.decode(
                            BigtableConnectorOptions.SCAN_ROW_PREFIX, rowKeyEncoding, value));
        }
        return decoded;
    }

    /**
     * Rejects a primary key that is anything other than the row-key column.
     *
     * <p>Declaring none is allowed, exactly as it is in Flink's HBase connector, so a DDL moves
     * between the two unchanged: a Bigtable write is keyed on the row key whether or not the DDL
     * says so. What cannot be allowed is a primary key naming something else, because the planner
     * would then key its upserts on a column this sink does not write rows by.
     */
    private static void checkPrimaryKeyIsTheRowKey(Context context, BigtableTableSchema schema) {
        int[] primaryKeyIndexes = context.getPrimaryKeyIndexes();
        if (primaryKeyIndexes.length == 0) {
            return;
        }
        if (primaryKeyIndexes.length > 1 || primaryKeyIndexes[0] != schema.getRowKeyIndex()) {
            throw new ValidationException(
                    String.format(
                            "The primary key of a 'bigtable' table must be its row-key column"
                                    + " alone, which here is '%s'. A Bigtable row is addressed by"
                                    + " its key and by nothing else.",
                            schema.getRowKeyName()));
        }
    }

    private static void checkSinkHasSomewhereToWrite(BigtableTableSchema schema) {
        // Qualifiers, not families: ROW<> parses, so a table can declare a family that holds
        // nothing, and every one of its records would then produce a mutation with no cell in it.
        // A row-key-only table is a legitimate thing to read; it is not a thing to write, because
        // Bigtable refuses an entry that mutates nothing. A MAP family declares its qualifiers per
        // row, so it is somewhere to write; an empty map is refused per record instead.
        for (BigtableTableSchema.Family family : schema.getFamilies()) {
            if (family.isMap() || !family.getQualifiers().isEmpty()) {
                return;
            }
        }
        throw new ValidationException(
                String.format(
                        "A 'bigtable' table written to needs at least one column family with a"
                                + " qualifier in it, and this one declares none besides its row key"
                                + " '%s'. A family is a ROW<...> column whose fields are its"
                                + " qualifiers, or a MAP<...> column whose keys are.",
                        schema.getRowKeyName()));
    }

    /**
     * Rejects an explicit {@code sink.map-family.update-mode} on a table with no {@code MAP}
     * family, where it could change nothing: an option set to no effect is a misunderstanding the
     * user should hear about rather than a write that silently merges or replaces nothing.
     */
    private static void checkMapFamilyUpdateModeHasAMapFamily(
            Context context, BigtableTableSchema schema) {
        String key = BigtableConnectorOptions.SINK_MAP_FAMILY_UPDATE_MODE.key();
        if (!context.getCatalogTable().getOptions().containsKey(key)) {
            return;
        }
        for (BigtableTableSchema.Family family : schema.getFamilies()) {
            if (family.isMap()) {
                return;
            }
        }
        throw new ValidationException(
                String.format(
                        "Option '%s' applies to MAP column families, and this table declares"
                                + " none.",
                        key));
    }
}
