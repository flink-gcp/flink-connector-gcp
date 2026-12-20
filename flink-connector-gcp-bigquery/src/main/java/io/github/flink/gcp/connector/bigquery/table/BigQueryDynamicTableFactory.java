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

package io.github.flink.gcp.connector.bigquery.table;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;

import io.github.flink.gcp.connector.base.options.ResourceNames;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.table.OptionSetters;
import io.github.flink.gcp.connector.bigquery.BigQueryTracing;
import io.github.flink.gcp.connector.bigquery.sink.CreateDisposition;
import io.github.flink.gcp.connector.bigquery.sink.SchemaUpdateOptions;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.WriteDisposition;
import io.github.flink.gcp.connector.bigquery.sink.WriteMethod;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsOptions;
import io.github.flink.gcp.connector.bigquery.sink.serializer.RowDescriptors;
import io.github.flink.gcp.connector.bigquery.sink.storage.BufferedStreamOptions;
import io.github.flink.gcp.connector.bigquery.table.sink.BigQueryDynamicSink;
import io.github.flink.gcp.connector.bigquery.table.sink.BufferedStreamOptionsMapper;
import io.github.flink.gcp.connector.bigquery.table.sink.CdcTableOptionsMapper;
import io.github.flink.gcp.connector.bigquery.table.sink.DefaultStreamOptionsMapper;
import io.github.flink.gcp.connector.bigquery.table.sink.FileLoadsOptionsMapper;
import io.github.flink.gcp.connector.bigquery.table.sink.RowDataSchemaOptions;
import io.github.flink.gcp.connector.bigquery.table.sink.TableCreateOptionsMapper;
import io.github.flink.gcp.connector.bigquery.table.source.BigQueryDynamicSource;

import javax.annotation.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Creates the {@code bigquery} table source or sink from a {@code CREATE TABLE} statement's
 * options.
 *
 * <p>This is the only place a DDL option becomes a value. Value bounds stay in the connector's own
 * builders, and a value they reject is renamed to its option key ({@code OptionSetters}, issue
 * #1030); what this class owns are the checks whose message has to name <em>option keys</em>
 * outright, which a builder's cannot. Most are cross-checks against the selected write method,
 * decided from the {@code WITH} clause alone: a tuning family belonging to another one, an emulator
 * endpoint under {@code file-loads}, and — in {@code FileLoadsOptionsMapper} — a missing staging
 * path.
 *
 * <p>{@code checkFileLoadsStreamingRules} is the exception, and the only place this class reads the
 * <em>session</em> configuration rather than the table's own options: a non-append write
 * disposition and a checkpoint interval below the connector's floor both depend on {@code
 * execution.runtime-mode}.
 *
 * <p>Every one of them restates a rule {@code BigQuerySinkBuilder} or {@code BigQueryFileLoadsSink}
 * also has, and each of those stays exactly where it is: it is the DataStream API's backstop, not a
 * duplicate of this.
 *
 * <p>The identifier {@code bigquery} is also the Dataproc connector's. A classpath carrying both
 * fails factory discovery loudly, which is the acceptable outcome: the natural name wins.
 */
@Internal
public class BigQueryDynamicTableFactory
        implements DynamicTableSinkFactory, DynamicTableSourceFactory {

    /** The value of {@code 'connector'} that selects this factory. */
    public static final String IDENTIFIER = "bigquery";

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        // Every destination component is conditional: a sink and direct source require all three,
        // while a query source may name only scan.parent-project. The creation methods report
        // the missing direction-specific keys before constructing a connector builder.
        return Collections.emptySet();
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return new HashSet<>(
                Arrays.asList(
                        BigQueryConnectorOptions.PROJECT,
                        BigQueryConnectorOptions.DATASET,
                        BigQueryConnectorOptions.TABLE,
                        BigQueryConnectorOptions.ENDPOINT,
                        BigQueryConnectorOptions.REST_ENDPOINT,
                        BigQueryConnectorOptions.EMULATOR_ENDPOINT,
                        BigQueryConnectorOptions.EMULATOR_REST_ENDPOINT,
                        BigQueryConnectorOptions.SERVICE_ACCOUNT_KEY_FILE,
                        BigQueryConnectorOptions.SCAN_PARENT_PROJECT,
                        BigQueryConnectorOptions.SCAN_QUERY,
                        BigQueryConnectorOptions.SCAN_MATERIALIZE_VIEWS,
                        BigQueryConnectorOptions.SCAN_QUERY_LOCATION,
                        BigQueryConnectorOptions.SCAN_QUERY_RESULT_DATASET,
                        BigQueryConnectorOptions.SCAN_QUERY_RESULT_KMS_KEY_NAME,
                        BigQueryConnectorOptions.SCAN_QUERY_PRIORITY,
                        BigQueryConnectorOptions.SCAN_REUSE_QUERY_RESULT_WITHIN,
                        BigQueryConnectorOptions.SCAN_QUERY_OPENTELEMETRY_TRACING_ENABLED,
                        BigQueryConnectorOptions.SCAN_ROW_RESTRICTION,
                        BigQueryConnectorOptions.SCAN_SNAPSHOT_TIME,
                        BigQueryConnectorOptions.SCAN_MAX_STREAM_COUNT,
                        BigQueryConnectorOptions.SCAN_PREFERRED_MIN_STREAM_COUNT,
                        BigQueryConnectorOptions.SCAN_MAX_RECORDS_PER_FETCH,
                        BigQueryConnectorOptions.SCAN_MAX_BYTES_PER_FETCH,
                        BigQueryConnectorOptions.SCAN_RETRY_MAX_ATTEMPTS,
                        LookupOptions.CACHE_TYPE,
                        LookupOptions.FULL_CACHE_RELOAD_STRATEGY,
                        LookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL,
                        LookupOptions.FULL_CACHE_PERIODIC_RELOAD_SCHEDULE_MODE,
                        LookupOptions.FULL_CACHE_TIMED_RELOAD_ISO_TIME,
                        LookupOptions.FULL_CACHE_TIMED_RELOAD_INTERVAL_IN_DAYS,
                        BigQueryConnectorOptions.SINK_WRITE_METHOD,
                        BigQueryConnectorOptions.SINK_CREATE_DISPOSITION,
                        BigQueryConnectorOptions.SINK_LOCATION,
                        BigQueryConnectorOptions.SINK_PARENT_PROJECT,
                        BigQueryConnectorOptions.SINK_OPENTELEMETRY_TRACING_ENABLED,
                        BigQueryConnectorOptions.SINK_CDC_ENABLED,
                        BigQueryConnectorOptions.SINK_CDC_DEBEZIUM_MYSQL_SOURCE_UUIDS,
                        BigQueryConnectorOptions.SINK_CDC_TICDC_CLUSTER_ID,
                        BigQueryConnectorOptions.SINK_CDC_MAX_STALENESS,
                        BigQueryConnectorOptions.SINK_CDC_CLEAR_MAX_STALENESS,
                        BigQueryConnectorOptions.SINK_CDC_TABLE_RECONCILIATION,
                        BigQueryConnectorOptions.SINK_SCHEMA_UPDATE_ALLOW_NEW_FIELDS,
                        BigQueryConnectorOptions.SINK_SCHEMA_UPDATE_ALLOW_FIELD_RELAXATION,
                        BigQueryConnectorOptions.SINK_TABLE_CREATE_TIME_PARTITIONING_TYPE,
                        BigQueryConnectorOptions.SINK_TABLE_CREATE_TIME_PARTITIONING_FIELD,
                        BigQueryConnectorOptions.SINK_TABLE_CREATE_TIME_PARTITIONING_EXPIRATION,
                        BigQueryConnectorOptions.SINK_TABLE_CREATE_REQUIRE_PARTITION_FILTER,
                        BigQueryConnectorOptions.SINK_TABLE_CREATE_CLUSTERED_FIELDS,
                        BigQueryConnectorOptions.SINK_TABLE_CREATE_DESCRIPTION,
                        BigQueryConnectorOptions.SINK_TABLE_CREATE_LABELS,
                        BigQueryConnectorOptions.SINK_TABLE_CREATE_KMS_KEY_NAME,
                        BigQueryConnectorOptions.SINK_DERIVE_REQUIRED_COLUMNS,
                        BigQueryConnectorOptions.SINK_JSON_FIELD_PATHS,
                        BigQueryConnectorOptions.SINK_GEOGRAPHY_FIELD_PATHS,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_MAX_APPEND_REQUEST_BYTES,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_RECOVERY_INITIAL_BACKOFF,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_RECOVERY_MAX_BACKOFF,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_RECOVERY_MAX_ATTEMPTS,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_RETRY_INITIAL_DELAY,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_RETRY_DELAY_MULTIPLIER,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_RETRY_MAX_DELAY,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_RETRY_MAX_ATTEMPTS,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_RETRY_MAX_DURATION,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_MAX_INFLIGHT_REQUESTS,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_MAX_INFLIGHT_BYTES,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_MIN_CONNECTIONS_PER_REGION,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_MAX_CONNECTIONS_PER_REGION,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_DESTINATION_IDLE_TIMEOUT,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_FLUSH_INTERVAL,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_METRICS_PER_DESTINATION,
                        BigQueryConnectorOptions.SINK_ORDERING_MODE,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_MISSING_VALUE_INTERPRETATION,
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_MISSING_VALUE_INTERPRETATIONS,
                        BigQueryConnectorOptions.SINK_BUFFERED_STREAM_MAX_APPEND_REQUEST_BYTES,
                        BigQueryConnectorOptions.SINK_BUFFERED_STREAM_DESTINATION_IDLE_TIMEOUT,
                        BigQueryConnectorOptions.SINK_BUFFERED_STREAM_RECOVERY_INITIAL_BACKOFF,
                        BigQueryConnectorOptions.SINK_BUFFERED_STREAM_RECOVERY_MAX_BACKOFF,
                        BigQueryConnectorOptions.SINK_BUFFERED_STREAM_RECOVERY_MAX_ATTEMPTS,
                        BigQueryConnectorOptions.SINK_BUFFERED_STREAM_RETRY_INITIAL_DELAY,
                        BigQueryConnectorOptions.SINK_BUFFERED_STREAM_RETRY_DELAY_MULTIPLIER,
                        BigQueryConnectorOptions.SINK_BUFFERED_STREAM_RETRY_MAX_DELAY,
                        BigQueryConnectorOptions.SINK_BUFFERED_STREAM_RETRY_MAX_ATTEMPTS,
                        BigQueryConnectorOptions.SINK_BUFFERED_STREAM_RETRY_MAX_DURATION,
                        BigQueryConnectorOptions.SINK_BUFFERED_STREAM_MISSING_VALUE_INTERPRETATION,
                        BigQueryConnectorOptions.SINK_BUFFERED_STREAM_MISSING_VALUE_INTERPRETATIONS,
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
                        BigQueryConnectorOptions
                                .SINK_FILE_LOADS_MAX_CONCURRENT_STAGING_DELETE_BATCHES,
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
                        BigQueryConnectorOptions.SINK_FILE_LOADS_METRICS_PER_DESTINATION,
                        FactoryUtil.SINK_PARALLELISM,
                        FactoryUtil.SOURCE_PARALLELISM));
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        helper.validate();

        ReadableConfig config = helper.getOptions();
        // Read once and defaulted once: the checks below need values, while the sink must not carry
        // copies of the builder's defaults, because an unset option has to leave its setter
        // uncalled.
        Optional<WriteMethod> configuredWriteMethod =
                config.getOptional(BigQueryConnectorOptions.SINK_WRITE_METHOD);
        WriteMethod writeMethod =
                configuredWriteMethod.orElse(WriteMethod.STORAGE_API_AT_LEAST_ONCE);
        Optional<CreateDisposition> configuredCreateDisposition =
                config.getOptional(BigQueryConnectorOptions.SINK_CREATE_DISPOSITION);
        boolean cdcEnabled =
                config.getOptional(BigQueryConnectorOptions.SINK_CDC_ENABLED).orElse(false);

        // Every rejection this class owns runs before the first mapper, so that the write method
        // being unusable is reported ahead of anything configured under it. The mappers throw too
        // — a table-creation column BigQuery cannot use, a staging path that is not a gs:// URI —
        // and evaluating them inside the builder chain would let those messages arrive first.
        SchemaUpdateOptions schemaUpdateOptions = schemaUpdateOptions(config);
        checkCdcConfiguration(context, config, writeMethod, cdcEnabled);
        checkFamiliesMatchTheWriteMethod(config, writeMethod);
        checkMissingValueOverridesNameColumns(
                config, (RowType) context.getPhysicalRowDataType().getLogicalType());
        checkEmulatorEndpointsAreSupported(config, writeMethod);
        checkCredentials(config);
        TableDestination destination = destination(config, "sink");
        // After the destination, as on the source side, so a table that has not said where it
        // points hears that before anything about its endpoints.
        checkEndpointsAreExclusive(config);
        checkSinkEndpointsAreComplete(config, writeMethod);
        boolean openTelemetryTracing =
                openTelemetryTracing(
                        config, BigQueryConnectorOptions.SINK_OPENTELEMETRY_TRACING_ENABLED);
        // After the checks that refuse an option outright, and after the one that reports a
        // required option missing; see validateEndpoints.
        validateEndpoints(config);

        // Built from the write method rather than from key presence, unlike the default-stream
        // family: the builder requires each of these for its write method, so a DDL that selects
        // one and tunes nothing still needs the object — and every knob of it is defaulted, which
        // is exactly what "tunes nothing" means. FileLoadsOptionsMapper is also where the missing
        // staging path is reported, which is why it is called here rather than further down.
        BufferedStreamOptions bufferedStreamOptions =
                writeMethod == WriteMethod.STORAGE_API_EXACTLY_ONCE
                        ? BufferedStreamOptionsMapper.map(config)
                        : null;
        FileLoadsOptions fileLoadsOptions =
                writeMethod == WriteMethod.FILE_LOADS ? FileLoadsOptionsMapper.map(config) : null;
        // Below the mapper rather than above it, and it has to be: both rules compare against a
        // FileLoadsOptions knob whose default lives on that builder, so reading the options
        // directly would put a second copy of two defaults in this class. The ordering the
        // rejections above rely on survives — a missing staging path is still reported before
        // this, and TableCreateOptionsMapper still after it.
        checkFileLoadsStreamingRules(context.getConfiguration(), fileLoadsOptions);

        DataType physicalDataType = context.getPhysicalRowDataType();
        return BigQueryDynamicSink.builder()
                .physicalDataType(physicalDataType)
                .lineageTableName(context.getObjectIdentifier().asSummaryString())
                .destination(destination)
                .schemaOptions(schemaOptions(config))
                .cdcEnabled(cdcEnabled)
                .debeziumMySqlSourceUuids(
                        config.getOptional(
                                        BigQueryConnectorOptions
                                                .SINK_CDC_DEBEZIUM_MYSQL_SOURCE_UUIDS)
                                .orElse(Collections.emptyList()))
                .tiCdcClusterId(
                        config.getOptional(BigQueryConnectorOptions.SINK_CDC_TICDC_CLUSTER_ID)
                                .orElse(null))
                .primaryKeyIndexes(context.getPrimaryKeyIndexes())
                .writeMethod(configuredWriteMethod.orElse(null))
                .createDisposition(configuredCreateDisposition.orElse(null))
                .tableCreateOptions(
                        TableCreateOptionsMapper.map(
                                config, (RowType) physicalDataType.getLogicalType()))
                .cdcTableOptions(
                        cdcEnabled
                                ? CdcTableOptionsMapper.map(
                                        config,
                                        primaryKeyColumns(
                                                (RowType) physicalDataType.getLogicalType(),
                                                context.getPrimaryKeyIndexes()))
                                : null)
                .cdcTableReconciliationPolicy(
                        cdcEnabled ? CdcTableOptionsMapper.policy(config) : null)
                .location(config.getOptional(BigQueryConnectorOptions.SINK_LOCATION).orElse(null))
                .parentProject(
                        config.getOptional(BigQueryConnectorOptions.SINK_PARENT_PROJECT)
                                .orElse(null))
                .openTelemetryTracing(openTelemetryTracing)
                .schemaUpdateOptions(schemaUpdateOptions)
                .defaultStreamOptions(DefaultStreamOptionsMapper.map(config))
                .bufferedStreamOptions(bufferedStreamOptions)
                .fileLoadsOptions(fileLoadsOptions)
                .serviceAccountKeyFile(
                        config.getOptional(BigQueryConnectorOptions.SERVICE_ACCOUNT_KEY_FILE)
                                .orElse(null))
                .endpoint(config.getOptional(BigQueryConnectorOptions.ENDPOINT).orElse(null))
                .restEndpoint(
                        config.getOptional(BigQueryConnectorOptions.REST_ENDPOINT).orElse(null))
                .emulatorEndpoint(
                        config.getOptional(BigQueryConnectorOptions.EMULATOR_ENDPOINT).orElse(null))
                .emulatorRestEndpoint(
                        config.getOptional(BigQueryConnectorOptions.EMULATOR_REST_ENDPOINT)
                                .orElse(null))
                .parallelism(config.getOptional(FactoryUtil.SINK_PARALLELISM).orElse(null))
                .sequenceColumn(
                        BigQueryDynamicSink.sequenceColumn(
                                        context.getCatalogTable().getResolvedSchema())
                                .orElse(null))
                .build();
    }

    private static void checkCdcConfiguration(
            Context context, ReadableConfig config, WriteMethod writeMethod, boolean cdcEnabled) {
        if (!cdcEnabled) {
            requireCdcEnabled(
                    config, BigQueryConnectorOptions.SINK_CDC_DEBEZIUM_MYSQL_SOURCE_UUIDS);
            requireCdcEnabled(config, BigQueryConnectorOptions.SINK_CDC_TICDC_CLUSTER_ID);
        }
        if (config.getOptional(BigQueryConnectorOptions.SINK_CDC_TICDC_CLUSTER_ID)
                .filter(String::isEmpty)
                .isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' must name the cluster the changefeed reports in"
                                    + " 'cluster_id'.",
                            BigQueryConnectorOptions.SINK_CDC_TICDC_CLUSTER_ID.key()));
        }
        if (!cdcEnabled
                && (config.getOptional(BigQueryConnectorOptions.SINK_CDC_MAX_STALENESS).isPresent()
                        || config.getOptional(BigQueryConnectorOptions.SINK_CDC_CLEAR_MAX_STALENESS)
                                .isPresent()
                        || config.getOptional(
                                        BigQueryConnectorOptions.SINK_CDC_TABLE_RECONCILIATION)
                                .isPresent())) {
            throw new ValidationException(
                    String.format(
                            "CDC table options require '%s' = 'true'.",
                            BigQueryConnectorOptions.SINK_CDC_ENABLED.key()));
        }
        if (!cdcEnabled) {
            return;
        }
        if (writeMethod != WriteMethod.STORAGE_API_AT_LEAST_ONCE) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' = 'true' requires '%s' = '%s': BigQuery CDC"
                                    + " pseudocolumns are accepted only on the Storage Write API"
                                    + " default stream.",
                            BigQueryConnectorOptions.SINK_CDC_ENABLED.key(),
                            BigQueryConnectorOptions.SINK_WRITE_METHOD.key(),
                            WriteMethod.STORAGE_API_AT_LEAST_ONCE));
        }
        if (context.getPrimaryKeyIndexes().length == 0) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' = 'true' requires the sink table to declare a PRIMARY"
                                    + " KEY NOT ENFORCED. BigQuery applies each CDC mutation by"
                                    + " that key.",
                            BigQueryConnectorOptions.SINK_CDC_ENABLED.key()));
        }
        // Checked here rather than only when the planner applies the metadata, so the failure
        // names the table and arrives before the planner's own changelog checks (ADR-0193).
        if (!BigQueryDynamicSink.sequenceColumn(context.getCatalogTable().getResolvedSchema())
                .isPresent()) {
            throw new ValidationException(BigQueryDynamicSink.missingSequenceMessage());
        }
    }

    /** Rejects a sequence-profile option that only means something with CDC writes enabled. */
    private static void requireCdcEnabled(ReadableConfig config, ConfigOption<?> option) {
        if (config.getOptional(option).isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' requires '%s' = 'true'.",
                            option.key(), BigQueryConnectorOptions.SINK_CDC_ENABLED.key()));
        }
    }

    private static List<String> primaryKeyColumns(RowType rowType, int[] primaryKeyIndexes) {
        List<String> columns = new ArrayList<>(primaryKeyIndexes.length);
        for (int index : primaryKeyIndexes) {
            columns.add(rowType.getFieldNames().get(index));
        }
        return columns;
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        helper.validate();

        ReadableConfig config = helper.getOptions();
        checkCredentials(config);
        Optional<String> query = config.getOptional(BigQueryConnectorOptions.SCAN_QUERY);
        if (query.isPresent() && query.get().isBlank()) {
            throw new ValidationException(
                    "Option '"
                            + BigQueryConnectorOptions.SCAN_QUERY.key()
                            + "' must not be blank.");
        }
        boolean materializeViews =
                config.getOptional(BigQueryConnectorOptions.SCAN_MATERIALIZE_VIEWS).orElse(false);
        if (query.isPresent() && materializeViews) {
            throw new ValidationException(
                    "Options '"
                            + BigQueryConnectorOptions.SCAN_QUERY.key()
                            + "' and '"
                            + BigQueryConnectorOptions.SCAN_MATERIALIZE_VIEWS.key()
                            + "' cannot be combined: a query is already materialized.");
        }

        DataType physicalDataType = context.getPhysicalRowDataType();
        RowType physicalRowType = (RowType) physicalDataType.getLogicalType();
        if (physicalRowType.getFieldCount() == 0) {
            throw new ValidationException(
                    "A 'bigquery' source table must declare at least one physical column.");
        }
        TableDestination table = query.isPresent() ? null : destination(config, "source");
        String parentProject = parentProject(config);
        boolean runsQuery = query.isPresent() || materializeViews;
        checkEndpointsAreExclusive(config);
        checkSourceEndpointsAreComplete(config, runsQuery);
        boolean queryOpenTelemetryTracing =
                openTelemetryTracing(
                        config, BigQueryConnectorOptions.SCAN_QUERY_OPENTELEMETRY_TRACING_ENABLED);
        Optional<String> queryLocation =
                config.getOptional(BigQueryConnectorOptions.SCAN_QUERY_LOCATION);
        if (runsQuery && !queryLocation.isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' is required for a source with '%s' or '%s': it is the"
                                    + " location the query job runs in, such as 'US' or"
                                    + " 'us-central1'. BigQuery scopes a job to (project, location,"
                                    + " id), and a look-up that names no location finds a job only"
                                    + " in the US or EU multi-region, so a submission whose job has to be"
                                    + " looked up would fail anywhere else.",
                            BigQueryConnectorOptions.SCAN_QUERY_LOCATION.key(),
                            BigQueryConnectorOptions.SCAN_QUERY.key(),
                            BigQueryConnectorOptions.SCAN_MATERIALIZE_VIEWS.key()));
        }
        // After the checks that refuse an option outright, and after the ones that report a
        // required option missing; see validateEndpoints.
        validateEndpoints(config);

        return BigQueryDynamicSource.builder()
                .physicalDataType(physicalDataType)
                .lineageTableName(context.getObjectIdentifier().asSummaryString())
                .table(table)
                .query(query.orElse(null))
                .parentProject(parentProject)
                .materializeViews(materializeViews)
                .queryLocation(queryLocation.orElse(null))
                .queryResultDataset(
                        config.getOptional(BigQueryConnectorOptions.SCAN_QUERY_RESULT_DATASET)
                                .orElse(null))
                .queryResultKmsKeyName(
                        config.getOptional(BigQueryConnectorOptions.SCAN_QUERY_RESULT_KMS_KEY_NAME)
                                .orElse(null))
                .queryPriority(
                        config.getOptional(BigQueryConnectorOptions.SCAN_QUERY_PRIORITY)
                                .orElse(null))
                .reuseQueryResultWithin(
                        config.getOptional(BigQueryConnectorOptions.SCAN_REUSE_QUERY_RESULT_WITHIN)
                                .orElse(null))
                .queryOpenTelemetryTracing(queryOpenTelemetryTracing)
                .rowRestriction(
                        config.getOptional(BigQueryConnectorOptions.SCAN_ROW_RESTRICTION)
                                .orElse(null))
                .snapshotTime(snapshotTime(config))
                .maxStreamCount(
                        config.getOptional(BigQueryConnectorOptions.SCAN_MAX_STREAM_COUNT)
                                .orElse(null))
                .preferredMinStreamCount(
                        config.getOptional(BigQueryConnectorOptions.SCAN_PREFERRED_MIN_STREAM_COUNT)
                                .orElse(null))
                .maxRecordsPerFetch(
                        config.getOptional(BigQueryConnectorOptions.SCAN_MAX_RECORDS_PER_FETCH)
                                .orElse(null))
                .maxBytesPerFetch(
                        config.getOptional(BigQueryConnectorOptions.SCAN_MAX_BYTES_PER_FETCH)
                                .map(MemorySize::getBytes)
                                .orElse(null))
                .retryMaxAttempts(
                        config.getOptional(BigQueryConnectorOptions.SCAN_RETRY_MAX_ATTEMPTS)
                                .orElse(null))
                .serviceAccountKeyFile(
                        config.getOptional(BigQueryConnectorOptions.SERVICE_ACCOUNT_KEY_FILE)
                                .orElse(null))
                .endpoint(config.getOptional(BigQueryConnectorOptions.ENDPOINT).orElse(null))
                // A direct table scan makes no REST call, and its builder refuses a REST endpoint
                // it would never use; the value was validated above with the rest of the table's.
                .restEndpoint(
                        runsQuery
                                ? config.getOptional(BigQueryConnectorOptions.REST_ENDPOINT)
                                        .orElse(null)
                                : null)
                .emulatorEndpoint(
                        config.getOptional(BigQueryConnectorOptions.EMULATOR_ENDPOINT).orElse(null))
                .emulatorRestEndpoint(
                        runsQuery
                                ? config.getOptional(
                                                BigQueryConnectorOptions.EMULATOR_REST_ENDPOINT)
                                        .orElse(null)
                                : null)
                .parallelism(config.getOptional(FactoryUtil.SOURCE_PARALLELISM).orElse(null))
                .lookupConfig(BigQueryLookupConfig.from(config))
                .build();
    }

    private static TableDestination destination(ReadableConfig config, String direction) {
        List<String> missing = new ArrayList<>();
        Optional<String> project = config.getOptional(BigQueryConnectorOptions.PROJECT);
        Optional<String> dataset = config.getOptional(BigQueryConnectorOptions.DATASET);
        Optional<String> table = config.getOptional(BigQueryConnectorOptions.TABLE);
        if (!project.isPresent()) {
            missing.add(BigQueryConnectorOptions.PROJECT.key());
        }
        if (!dataset.isPresent()) {
            missing.add(BigQueryConnectorOptions.DATASET.key());
        }
        if (!table.isPresent()) {
            missing.add(BigQueryConnectorOptions.TABLE.key());
        }
        if (!missing.isEmpty()) {
            throw new ValidationException(
                    "A 'bigquery' " + direction + " requires options " + missing + ".");
        }
        return TableDestination.of(project.get(), dataset.get(), table.get());
    }

    @Nullable
    private static Instant snapshotTime(ReadableConfig config) {
        Optional<String> value = config.getOptional(BigQueryConnectorOptions.SCAN_SNAPSHOT_TIME);
        if (!value.isPresent()) {
            return null;
        }
        try {
            return Instant.parse(value.get());
        } catch (DateTimeParseException e) {
            throw new ValidationException(
                    "Option '"
                            + BigQueryConnectorOptions.SCAN_SNAPSHOT_TIME.key()
                            + "' must be an ISO-8601 instant: "
                            + value.get(),
                    e);
        }
    }

    /**
     * Rejects a blank key file, and a key file beside either emulator endpoint.
     *
     * <p>Public because the catalog factory applies the same rule to the same keys, and one message
     * is one thing to keep true.
     *
     * @param config the table or catalog options
     */
    public static void checkCredentials(ReadableConfig config) {
        Optional<String> keyFile =
                config.getOptional(BigQueryConnectorOptions.SERVICE_ACCOUNT_KEY_FILE);
        if (keyFile.isPresent() && keyFile.get().isBlank()) {
            throw new ValidationException(
                    "Option '"
                            + BigQueryConnectorOptions.SERVICE_ACCOUNT_KEY_FILE.key()
                            + "' must not be blank.");
        }
        if (keyFile.isPresent()
                && (config.getOptional(BigQueryConnectorOptions.EMULATOR_ENDPOINT).isPresent()
                        || config.getOptional(BigQueryConnectorOptions.EMULATOR_REST_ENDPOINT)
                                .isPresent())) {
            throw new ValidationException(
                    "Option '"
                            + BigQueryConnectorOptions.SERVICE_ACCOUNT_KEY_FILE.key()
                            + "' cannot be combined with '"
                            + BigQueryConnectorOptions.EMULATOR_ENDPOINT.key()
                            + "' or '"
                            + BigQueryConnectorOptions.EMULATOR_REST_ENDPOINT.key()
                            + "': emulator connections are credential-free.");
        }
    }

    /**
     * Names the option keys rather than the builder setters a SQL caller never wrote (issue #1019,
     * {@code docs/adr/0127}).
     *
     * <p>Both values reached {@code EmulatorEndpoint.parse} before this, through {@code
     * emulatorEndpoint(String)} and {@code emulatorRestEndpoint(String)} on {@code
     * BigQuerySinkBuilder} or {@code BigQuerySourceBuilder} during plan-to-runtime translation, so
     * the failure already landed on the client — but named the setter. Those setters keep their
     * parse: it is the check a DataStream caller meets, where those names are the right ones.
     *
     * <p>Two keys and two calls rather than one shared call: {@code emulator-endpoint} and {@code
     * emulator-rest-endpoint} are separate options on separate transports, and naming the one the
     * DDL carried is the whole point.
     *
     * <p>{@code emulator-rest-endpoint} is checked in both directions even where nothing reads it.
     * A direct-table source leaves it unused — one {@code WITH} clause serves both directions, and
     * a table read as a source must tolerate the endpoint its sink half needs — but a value that
     * cannot be an endpoint at all is a typo wherever it sits, and a well-formed one is still
     * accepted and still unused.
     *
     * <p>Call it after every check that refuses an option outright, never before one: {@code
     * checkEmulatorEndpointsAreSupported} refuses both keys under {@code file-loads}, {@code
     * checkCredentials} refuses them beside {@code service-account-key-file} and the SQL connector
     * jar refuses {@code sink.opentelemetry-tracing.enabled} and {@code
     * scan.query-opentelemetry-tracing.enabled}; a DDL told to remove an option is not helped by an
     * answer about an endpoint's shape. {@code TableCreateOptionsMapper} runs later and refuses
     * options too, so a DDL that trips it and carries a malformed endpoint reads this message
     * first.
     *
     * <p>It also follows {@code destination(...)} and {@code parentProject(...)}, which report a
     * required option missing. On the other four connectors those options are declared in {@code
     * requiredOptions()} and {@code helper.validate()} reports them before any check here runs;
     * this factory declares none, because one factory serves a sink, a direct table source and a
     * query source, which need different ones. Calling it here keeps the answer the same: a table
     * that has not said where it points hears that first.
     *
     * <p>The production endpoints, {@code endpoint}, {@code rest-endpoint} and {@code
     * sink.file-loads.staging-endpoint}, are parsed here too, under the same rule and in the same
     * place (ADR-0213): {@code rest-endpoint} also where a direct table scan leaves it unused,
     * since a catalog carries it into every table it resolves. {@code checkEndpointsAreExclusive}
     * and the two {@code check*EndpointsAreComplete} checks, which refuse a combination, run before
     * this.
     *
     * <p>Public because the catalog factory parses the same keys under the same rule.
     *
     * @param config the table or catalog options
     */
    public static void validateEndpoints(ReadableConfig config) {
        for (ConfigOption<String> option :
                Arrays.asList(
                        BigQueryConnectorOptions.ENDPOINT,
                        BigQueryConnectorOptions.REST_ENDPOINT,
                        BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_ENDPOINT)) {
            config.getOptional(option)
                    .ifPresent(value -> ServiceEndpoint.parse(value, option.key()));
        }
        for (ConfigOption<String> option :
                Arrays.asList(
                        BigQueryConnectorOptions.EMULATOR_ENDPOINT,
                        BigQueryConnectorOptions.EMULATOR_REST_ENDPOINT)) {
            config.getOptional(option)
                    .ifPresent(value -> EmulatorEndpoint.parse(value, option.key()));
        }
    }

    /**
     * Refuses a production endpoint beside an emulator endpoint: the first is reached over TLS with
     * credentials, the second over plaintext without them, and a table pointing its clients at both
     * would split them across the two. The builders refuse it too, in their setters' names.
     *
     * <p>Public because the catalog factory applies the same rule to the same keys.
     *
     * @param config the table or catalog options
     */
    public static void checkEndpointsAreExclusive(ReadableConfig config) {
        List<String> production =
                presentKeys(
                        config,
                        BigQueryConnectorOptions.ENDPOINT,
                        BigQueryConnectorOptions.REST_ENDPOINT,
                        BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_ENDPOINT);
        List<String> emulator =
                presentKeys(
                        config,
                        BigQueryConnectorOptions.EMULATOR_ENDPOINT,
                        BigQueryConnectorOptions.EMULATOR_REST_ENDPOINT);
        if (!production.isEmpty() && !emulator.isEmpty()) {
            throw new ValidationException(
                    String.format(
                            "Options %s cannot be combined with %s: a production endpoint is"
                                    + " reached over TLS with credentials, an emulator over"
                                    + " plaintext without them.",
                            quoted(production), quoted(emulator)));
        }
    }

    /**
     * Refuses a sink configuration that moves only some of the clients its write method opens
     * (ADR-0213). A Storage Write API write method reaches the Storage API and the REST API, so
     * {@code endpoint} and {@code rest-endpoint} go together. {@code file-loads} reaches the REST
     * API and Cloud Storage, so {@code rest-endpoint} and {@code sink.file-loads.staging-endpoint}
     * go together, and {@code endpoint}, which moves none of its clients, is accepted beside them,
     * as a catalog carries it, and refused alone. A staging endpoint under another write method is
     * refused earlier, with the rest of its family.
     */
    private static void checkSinkEndpointsAreComplete(
            ReadableConfig config, WriteMethod writeMethod) {
        boolean endpoint = config.getOptional(BigQueryConnectorOptions.ENDPOINT).isPresent();
        boolean restEndpoint =
                config.getOptional(BigQueryConnectorOptions.REST_ENDPOINT).isPresent();
        boolean stagingEndpoint =
                config.getOptional(BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_ENDPOINT)
                        .isPresent();
        if (!endpoint && !restEndpoint && !stagingEndpoint) {
            return;
        }
        if (writeMethod == WriteMethod.FILE_LOADS) {
            if (!restEndpoint || !stagingEndpoint) {
                throw new ValidationException(
                        String.format(
                                        "Options '%s' and '%s' go together when '%s' = '%s' and a"
                                                + " production endpoint is set: its load jobs and table"
                                                + " metadata go to the BigQuery API and its staged files"
                                                + " to Cloud Storage, which are separate hosts, and an"
                                                + " unset one would send that traffic to its default"
                                                + " endpoint. '%s' moves no client of this write method.",
                                        BigQueryConnectorOptions.REST_ENDPOINT.key(),
                                        BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_ENDPOINT
                                                .key(),
                                        BigQueryConnectorOptions.SINK_WRITE_METHOD.key(),
                                        WriteMethod.FILE_LOADS,
                                        BigQueryConnectorOptions.ENDPOINT.key())
                                + whichIsMissing(
                                        restEndpoint,
                                        BigQueryConnectorOptions.REST_ENDPOINT,
                                        stagingEndpoint,
                                        BigQueryConnectorOptions.SINK_FILE_LOADS_STAGING_ENDPOINT));
            }
            return;
        }
        if (!endpoint || !restEndpoint) {
            throw new ValidationException(
                    String.format(
                                    "Options '%s' and '%s' go together when '%s' = '%s': its Storage Write"
                                            + " API connections go to '%s' and its table creation, schema"
                                            + " and CDC calls to '%s', which are separate hosts, and an"
                                            + " unset one would send that traffic to its default"
                                            + " endpoint.",
                                    BigQueryConnectorOptions.ENDPOINT.key(),
                                    BigQueryConnectorOptions.REST_ENDPOINT.key(),
                                    BigQueryConnectorOptions.SINK_WRITE_METHOD.key(),
                                    writeMethod,
                                    BigQueryConnectorOptions.ENDPOINT.key(),
                                    BigQueryConnectorOptions.REST_ENDPOINT.key())
                            + whichIsMissing(
                                    endpoint,
                                    BigQueryConnectorOptions.ENDPOINT,
                                    restEndpoint,
                                    BigQueryConnectorOptions.REST_ENDPOINT));
        }
    }

    /**
     * Refuses a source configuration that moves only some of the clients it opens (ADR-0213). A
     * query or view materialization reaches the REST API and the Storage Read API, so {@code
     * endpoint} and {@code rest-endpoint} go together. A direct table scan reaches the Storage Read
     * API alone, so it needs {@code endpoint}, and accepts {@code rest-endpoint} beside it unused,
     * as a catalog carries both; {@code rest-endpoint} alone would leave its one client on the
     * default endpoint, and is refused.
     */
    private static void checkSourceEndpointsAreComplete(ReadableConfig config, boolean runsQuery) {
        boolean endpoint = config.getOptional(BigQueryConnectorOptions.ENDPOINT).isPresent();
        boolean restEndpoint =
                config.getOptional(BigQueryConnectorOptions.REST_ENDPOINT).isPresent();
        if (runsQuery && endpoint != restEndpoint) {
            throw new ValidationException(
                    String.format(
                                    "Options '%s' and '%s' go together for a source with '%s' or '%s': the"
                                            + " query job and the view look-up go to the BigQuery API and"
                                            + " the rows are read through the Storage Read API, which are"
                                            + " separate hosts, and an unset one would send that traffic"
                                            + " to its default endpoint.",
                                    BigQueryConnectorOptions.ENDPOINT.key(),
                                    BigQueryConnectorOptions.REST_ENDPOINT.key(),
                                    BigQueryConnectorOptions.SCAN_QUERY.key(),
                                    BigQueryConnectorOptions.SCAN_MATERIALIZE_VIEWS.key())
                            + whichIsMissing(
                                    endpoint,
                                    BigQueryConnectorOptions.ENDPOINT,
                                    restEndpoint,
                                    BigQueryConnectorOptions.REST_ENDPOINT));
        }
        if (!runsQuery && restEndpoint && !endpoint) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' is set but '%s' is not: a direct table scan reads its"
                                    + " rows through the Storage Read API, which '%s' points at,"
                                    + " and makes no REST call, so the scan would read from the"
                                    + " default endpoint.",
                            BigQueryConnectorOptions.REST_ENDPOINT.key(),
                            BigQueryConnectorOptions.ENDPOINT.key(),
                            BigQueryConnectorOptions.ENDPOINT.key()));
        }
    }

    /** Renders keys as the module's messages quote them: {@code 'a', 'b'}. */
    private static String quoted(List<String> keys) {
        return keys.stream().map(key -> "'" + key + "'").collect(Collectors.joining(", "));
    }

    /**
     * Names which of a pair of options the table sets and which it does not, for a refusal that may
     * reach a table whose set half came from a catalog rather than from its own {@code WITH}
     * clause.
     */
    private static String whichIsMissing(
            boolean firstSet, ConfigOption<?> first, boolean secondSet, ConfigOption<?> second) {
        if (firstSet == secondSet) {
            return String.format(" Neither '%s' nor '%s' is set.", first.key(), second.key());
        }
        ConfigOption<?> set = firstSet ? first : second;
        ConfigOption<?> unset = firstSet ? second : first;
        return String.format(
                " '%s' is set, by the table's own options or by its catalog, and '%s' is not.",
                set.key(), unset.key());
    }

    private static List<String> presentKeys(ReadableConfig config, ConfigOption<?>... options) {
        List<String> present = new ArrayList<>();
        for (ConfigOption<?> option : options) {
            if (config.getOptional(option).isPresent()) {
                present.add(option.key());
            }
        }
        return present;
    }

    /**
     * Rejects keys of a tuning family belonging to a write method other than the selected one.
     *
     * <p>The builder rejects the mismatched options object too, but its message names builder
     * methods, which a SQL user cannot act on — so the keys are named here.
     */
    private static void checkFamiliesMatchTheWriteMethod(
            ReadableConfig config, WriteMethod writeMethod) {
        rejectForeignFamily(
                writeMethod,
                WriteMethod.STORAGE_API_AT_LEAST_ONCE,
                DefaultStreamOptionsMapper.presentKeys(config));
        rejectForeignFamily(
                writeMethod,
                WriteMethod.STORAGE_API_EXACTLY_ONCE,
                BufferedStreamOptionsMapper.presentKeys(config));
        rejectForeignFamily(
                writeMethod, WriteMethod.FILE_LOADS, FileLoadsOptionsMapper.presentKeys(config));
    }

    /**
     * Rejects a {@code *.missing-value-interpretations} entry naming no physical column.
     *
     * <p>The stream writer refuses it too, when it is built, naming {@code
     * missingValueInterpretations}; this names the key, and fails at {@code CREATE TABLE} rather
     * than on a TaskManager. The physical columns are the row schema the sink writes, and a column
     * name matches ignoring case, as BigQuery matches it. Only the family of the selected write
     * method can be present here, {@link #checkFamiliesMatchTheWriteMethod} having refused the
     * other.
     */
    private static void checkMissingValueOverridesNameColumns(
            ReadableConfig config, RowType physicalRowType) {
        List<String> columns = physicalRowType.getFieldNames();
        for (ConfigOption<Map<String, String>> option :
                Arrays.asList(
                        BigQueryConnectorOptions.SINK_DEFAULT_STREAM_MISSING_VALUE_INTERPRETATIONS,
                        BigQueryConnectorOptions
                                .SINK_BUFFERED_STREAM_MISSING_VALUE_INTERPRETATIONS)) {
            Map<String, String> overrides = config.getOptional(option).orElse(null);
            if (overrides == null) {
                continue;
            }
            List<String> unknown = new ArrayList<>();
            for (String name : overrides.keySet()) {
                if (columns.stream().noneMatch(column -> RowDescriptors.sameColumn(name, column))) {
                    unknown.add(name);
                }
            }
            if (!unknown.isEmpty()) {
                throw new ValidationException(
                        String.format(
                                "Option '%s' names %s, which this table has no physical column"
                                        + " for. Its physical columns are %s.",
                                option.key(), unknown, columns));
            }
        }
    }

    private static void rejectForeignFamily(
            WriteMethod selected, WriteMethod owner, List<String> present) {
        if (selected == owner || present.isEmpty()) {
            return;
        }
        // "this table's write method is" rather than naming the key as the thing that selected it:
        // the key may be absent, in which case the connector's default is what selected the write
        // method and a message blaming a key the DDL never wrote would send the reader looking for
        // it. The key still appears, in the remedy, which is where it can be acted on.
        throw new ValidationException(
                String.format(
                        "Options %s tune the '%s' write method, but this table's write method is"
                                + " '%s'. Remove them, or set '%s' = '%s'.",
                        present,
                        owner,
                        selected,
                        BigQueryConnectorOptions.SINK_WRITE_METHOD.key(),
                        owner));
    }

    /**
     * Rejects an emulator endpoint under the write method no emulator stands in for.
     *
     * <p>FILE_LOADS stages files to Cloud Storage, which the BigQuery emulator does not provide, so
     * an endpoint would be honored by the metadata half and silently ignored by the half that moves
     * the rows. The builder refuses it naming {@code emulatorEndpoint(...)}; this names the keys.
     */
    private static void checkEmulatorEndpointsAreSupported(
            ReadableConfig config, WriteMethod writeMethod) {
        if (writeMethod != WriteMethod.FILE_LOADS) {
            return;
        }
        List<String> present = new ArrayList<>();
        for (ConfigOption<String> option :
                Arrays.asList(
                        BigQueryConnectorOptions.EMULATOR_ENDPOINT,
                        BigQueryConnectorOptions.EMULATOR_REST_ENDPOINT)) {
            if (config.getOptional(option).isPresent()) {
                present.add(option.key());
            }
        }
        if (present.isEmpty()) {
            return;
        }
        throw new ValidationException(
                String.format(
                        "Options %s point at a BigQuery emulator, which '%s' = '%s' cannot use:"
                                + " that write method stages rows as files on Cloud Storage, which"
                                + " the emulator does not provide.",
                        present,
                        BigQueryConnectorOptions.SINK_WRITE_METHOD.key(),
                        WriteMethod.FILE_LOADS));
    }

    /**
     * Rejects the two {@code file-loads} rules that only apply in streaming execution.
     *
     * <p>{@code BigQueryFileLoadsSink.validateStreaming(...)} holds both, and keeps them: it is the
     * DataStream API's backstop. Its messages name {@code WriteDisposition.WRITE_APPEND} and {@code
     * FileLoadsOptions.minCheckpointInterval(...)}, and mixing the DDL spellings into them was
     * declined — the two vocabularies must not meet inside one message. So the rules are restated
     * here in keys, and this message stays in DDL vocabulary throughout, which is why the runtime
     * mode appears as the literal {@code streaming}/{@code batch} a user writes rather than as
     * {@link RuntimeExecutionMode}'s own spelling.
     *
     * <p>The session configuration is safe to decide from, and by two mechanisms rather than one.
     * The {@code TableConfig} the planner hands this factory falls back to the {@code
     * StreamExecutionEnvironment}'s own {@code Configuration}, the very object its {@code
     * CheckpointConfig} is a view over; and {@code PlannerBase.translate} pushes {@code
     * TableConfig}'s own layer onto that environment with {@code configure(...)}, which is what
     * covers the {@code attachAsDataStream} bridge path where nothing else would. Measured
     * 2026-08-09 on Flink 2.2.1: with the environment at five minutes and {@code TableConfig} at
     * thirty seconds, removing this check makes the sink reject the same plan with the same
     * verdict. What neither mechanism can cover is a value changed <em>after</em> the plan is
     * built, which no plan-time check could; the sink still catches it, in its own vocabulary.
     */
    private static void checkFileLoadsStreamingRules(
            ReadableConfig sessionConfig, @Nullable FileLoadsOptions options) {
        if (options == null) {
            return;
        }
        // What this excludes is BATCH, which takes any disposition and triggers on end of input
        // rather than on checkpoints, so neither rule applies there. AUTOMATIC is refused by
        // Flink's own DefaultPlannerFactory when the TableEnvironment is created, or on Flink 2.4
        // replaced with STREAMING by StreamTableEnvironment.create(env) (measured 2026-12-23 on
        // Flink 2.4.0), so it arrives only if set on the session
        // afterwards — and the comparison is written against STREAMING rather than against BATCH
        // so that such a mode takes the silent path instead of falling through into rules it was
        // never checked against.
        if (sessionConfig.get(ExecutionOptions.RUNTIME_MODE) != RuntimeExecutionMode.STREAMING) {
            return;
        }
        String runtimeModeKey = ExecutionOptions.RUNTIME_MODE.key();
        if (options.getWriteDisposition() != WriteDisposition.WRITE_APPEND) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' = '%s' cannot be used in streaming execution ('%s' ="
                                    + " 'streaming'), where '%s' = '%s' appends each checkpoint's"
                                    + " rows with a load job of its own: replacing or rejecting the"
                                    + " table on every checkpoint is not a meaningful write. Use"
                                    + " '%s', or run in batch execution ('%s' = 'batch').",
                            BigQueryConnectorOptions.SINK_FILE_LOADS_WRITE_DISPOSITION.key(),
                            options.getWriteDisposition(),
                            runtimeModeKey,
                            BigQueryConnectorOptions.SINK_WRITE_METHOD.key(),
                            WriteMethod.FILE_LOADS,
                            WriteDisposition.WRITE_APPEND,
                            runtimeModeKey));
        }
        // CheckpointConfig.isCheckpointingEnabled() reproduced: the option has no default, and an
        // absent or non-positive interval means checkpointing is off. This rule alone stays silent
        // then, and not out of deference to BigQueryFileLoadsSink's "requires checkpointing"
        // message — it is that an interval that does not exist cannot be compared with a floor.
        // The disposition above has a true answer with or without checkpointing, so it speaks.
        long intervalMs =
                sessionConfig
                        .getOptional(CheckpointingOptions.CHECKPOINTING_INTERVAL)
                        .map(Duration::toMillis)
                        .orElse(-1L);
        long minIntervalMs = options.getMinCheckpointInterval().toMillis();
        if (intervalMs > 0 && intervalMs < minIntervalMs) {
            String intervalKey = CheckpointingOptions.CHECKPOINTING_INTERVAL.key();
            throw new ValidationException(
                    String.format(
                            "'%s' (%d ms) is shorter than the smallest checkpoint interval '%s' ="
                                    + " '%s' accepts in streaming execution (%d ms): BigQuery allows"
                                    + " 1,500 modifications per standard destination table per day"
                                    + " and each checkpoint issues a direct load or an overflow copy"
                                    + " (1 min ="
                                    + " 1,440/day, 2 min = 720/day, 5 min = 288/day). Increase '%s',"
                                    + " or set '%s' lower explicitly for a short-lived job whose"
                                    + " daily modification count stays safe.",
                            intervalKey,
                            intervalMs,
                            BigQueryConnectorOptions.SINK_WRITE_METHOD.key(),
                            WriteMethod.FILE_LOADS,
                            minIntervalMs,
                            intervalKey,
                            BigQueryConnectorOptions.SINK_FILE_LOADS_MIN_CHECKPOINT_INTERVAL
                                    .key()));
        }
    }

    private static RowDataSchemaOptions schemaOptions(ReadableConfig config) {
        RowDataSchemaOptions.Builder builder = RowDataSchemaOptions.builder();
        config.getOptional(BigQueryConnectorOptions.SINK_DERIVE_REQUIRED_COLUMNS)
                .ifPresent(builder::deriveRequiredColumns);
        builder.jsonFieldPaths(
                config.getOptional(BigQueryConnectorOptions.SINK_JSON_FIELD_PATHS)
                        .orElse(Collections.emptyList()));
        builder.geographyFieldPaths(
                config.getOptional(BigQueryConnectorOptions.SINK_GEOGRAPHY_FIELD_PATHS)
                        .orElse(Collections.emptyList()));
        return builder.build();
    }

    /**
     * Builds the schema update options, or returns {@code null} when neither key is set — the
     * connector's own default then applies, rather than a copy of it made here.
     */
    private static SchemaUpdateOptions schemaUpdateOptions(ReadableConfig config) {
        Optional<Boolean> newFields =
                config.getOptional(BigQueryConnectorOptions.SINK_SCHEMA_UPDATE_ALLOW_NEW_FIELDS);
        Optional<Boolean> relaxation =
                config.getOptional(
                        BigQueryConnectorOptions.SINK_SCHEMA_UPDATE_ALLOW_FIELD_RELAXATION);
        if (!newFields.isPresent() && !relaxation.isPresent()) {
            return null;
        }
        SchemaUpdateOptions.Builder builder = SchemaUpdateOptions.builder();
        if (newFields.orElse(false)) {
            builder.allowNewFields();
        }
        if (relaxation.orElse(false)) {
            builder.allowFieldRelaxation();
        }
        return builder.build();
    }

    /**
     * Resolves the Storage Read and query billing project.
     *
     * <p>{@code scan.parent-project} when set, else {@code project}. A direct-table source that did
     * not name {@code project} has already been rejected by {@code destination(config, "source")},
     * so only a query source can reach the failure below.
     *
     * <p>This is the one value fed by either of two options, so its rejection cannot be renamed at
     * the setter seam the way ADR-0133 renames everything else: by the time the dynamic source
     * applies the value, which key supplied it is gone. It is known here, so the rename happens
     * here, under the supplying key — the fallback arm otherwise answered a caller who wrote only
     * {@code project} under the name of an option their DDL does not contain (issue #1027). The
     * check is the builder's own {@code ResourceNames.checkComponent} with the builder's noun, so
     * the detail sentence is byte-identical wherever it lands, and the builder keeps its check as
     * the one behind the DataStream API.
     *
     * @param config the table options
     * @return the billing project
     */
    private static String parentProject(ReadableConfig config) {
        Optional<String> project = config.getOptional(BigQueryConnectorOptions.PROJECT);
        Optional<String> parent = config.getOptional(BigQueryConnectorOptions.SCAN_PARENT_PROJECT);
        if (parent.isPresent()) {
            OptionSetters.accept(
                    BigQueryConnectorOptions.SCAN_PARENT_PROJECT.key(),
                    parent.get(),
                    value -> ResourceNames.checkComponent(value, "parentProject"));
            return parent.get();
        }
        if (project.isPresent()) {
            OptionSetters.accept(
                    BigQueryConnectorOptions.PROJECT.key(),
                    project.get(),
                    value -> ResourceNames.checkComponent(value, "parentProject"));
            return project.get();
        }
        throw new ValidationException(
                "A 'bigquery' query source requires option '"
                        + BigQueryConnectorOptions.PROJECT.key()
                        + "' or '"
                        + BigQueryConnectorOptions.SCAN_PARENT_PROJECT.key()
                        + "'.");
    }

    /**
     * Reads whether the client library's OpenTelemetry tracing is on under one of the module's two
     * tracing options, refusing it in the SQL connector jar, where nothing outside the jar can
     * supply the instance the client would record into (ADR-0214). The builders refuse it too, but
     * under their methods' names, and only at plan-to-runtime translation. On a direct table read
     * the source builder refuses the source's option, under its own sentence, since that check
     * spans two options (ADR-0133).
     */
    private static boolean openTelemetryTracing(
            ReadableConfig config, ConfigOption<Boolean> option) {
        boolean enabled = config.getOptional(option).orElse(false);
        String refusal = BigQueryTracing.TRACING.optionRefusal(enabled, option);
        if (refusal != null) {
            throw new ValidationException(refusal);
        }
        return enabled;
    }
}
