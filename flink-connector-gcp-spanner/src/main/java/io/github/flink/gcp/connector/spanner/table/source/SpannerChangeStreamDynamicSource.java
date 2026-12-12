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

package io.github.flink.gcp.connector.spanner.table.source;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.abilities.SupportsReadingMetadata;
import org.apache.flink.table.connector.source.abilities.SupportsSourceWatermark;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.DataType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Preconditions;

import com.google.spanner.v1.DirectedReadOptions;
import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.base.table.OptionSetters;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerRpcPriority;
import io.github.flink.gcp.connector.spanner.SpannerTableName;
import io.github.flink.gcp.connector.spanner.source.PartitionHandoff;
import io.github.flink.gcp.connector.spanner.source.SpannerChangeStreamSource;
import io.github.flink.gcp.connector.spanner.source.SpannerChangeStreamSourceBuilder;
import io.github.flink.gcp.connector.spanner.table.ChangeStreamChangelogMode;
import io.github.flink.gcp.connector.spanner.table.ChangeStreamStartPositionMapper;
import io.github.flink.gcp.connector.spanner.table.DirectedReadOptionMapper;
import io.github.flink.gcp.connector.spanner.table.SpannerClientMetricsConfig;
import io.github.flink.gcp.connector.spanner.table.SpannerConnectorOptions;
import io.github.flink.gcp.connector.spanner.table.SpannerTableLineage;
import io.github.flink.gcp.connector.spanner.table.SpannerTableSchemaConverter;

import javax.annotation.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A Table API source for one table observed through a Spanner change stream, unbounded unless
 * {@code scan.bounded.timestamp-millis} bounds it.
 */
@Internal
public final class SpannerChangeStreamDynamicSource
        implements ScanTableSource, SupportsReadingMetadata, SupportsSourceWatermark {
    private final SpannerTableSchemaConverter schema;
    @Nullable private final ChangeStreamCoordinateColumns coordinateColumns;
    private final DatabaseDestination database;
    private final SpannerTableName table;
    @Nullable private final SpannerTableLineage lineage;
    private final String changeStreamName;
    private final ChangeStreamChangelogMode changelogMode;
    private final StartPosition startPosition;
    @Nullable private final StartPosition resumeFallback;
    @Nullable private final Instant boundedTimestamp;
    private final Duration absentRetentionFallback;
    private final Duration heartbeatInterval;
    @Nullable private final SpannerRpcPriority rpcPriority;
    @Nullable private final DirectedReadOptions directedReadOptions;
    private final int maxConcurrentQueriesPerSubtask;
    @Nullable private final PartitionHandoff partitionHandoff;
    @Nullable private final Duration firstCheckpointTimeout;
    @Nullable private final String endpoint;
    @Nullable private final String emulatorEndpoint;
    @Nullable private final String serviceAccountKeyFile;
    private final SpannerClientMetricsConfig clientMetrics;
    @Nullable private final Integer parallelism;

    private DataType producedDataType;
    private List<String> metadataKeys;

    public static SpannerChangeStreamDynamicSource from(
            SpannerTableSchemaConverter schema,
            DataType producedDataType,
            ReadableConfig config,
            SpannerTableName table) {
        return from(schema, null, producedDataType, config, table, null);
    }

    /**
     * @param schema the watched columns, over which each record is validated and converted
     * @param coordinateColumns the coordinate columns that widen each converted row to {@code
     *     producedDataType}, or {@code null} when the table declares none
     */
    public static SpannerChangeStreamDynamicSource from(
            SpannerTableSchemaConverter schema,
            @Nullable ChangeStreamCoordinateColumns coordinateColumns,
            DataType producedDataType,
            ReadableConfig config,
            SpannerTableName table,
            @Nullable SpannerTableLineage lineage) {
        return new SpannerChangeStreamDynamicSource(
                schema,
                coordinateColumns,
                DatabaseDestination.of(
                        config.get(SpannerConnectorOptions.PROJECT),
                        config.get(SpannerConnectorOptions.INSTANCE),
                        config.get(SpannerConnectorOptions.DATABASE)),
                table,
                producedDataType,
                Collections.emptyList(),
                config.get(SpannerConnectorOptions.SCAN_CHANGE_STREAM_NAME),
                config.get(SpannerConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE),
                ChangeStreamStartPositionMapper.startup(config),
                ChangeStreamStartPositionMapper.resumeFallback(config),
                config.getOptional(SpannerConnectorOptions.SCAN_BOUNDED_TIMESTAMP_MILLIS)
                        .map(Instant::ofEpochMilli)
                        .orElse(null),
                config.get(SpannerConnectorOptions.SCAN_CHANGE_STREAM_ABSENT_RETENTION_FALLBACK),
                config.get(SpannerConnectorOptions.SCAN_CHANGE_STREAM_HEARTBEAT_INTERVAL),
                config.getOptional(SpannerConnectorOptions.SCAN_RPC_PRIORITY).orElse(null),
                DirectedReadOptionMapper.map(config),
                config.get(SpannerConnectorOptions.SCAN_MAX_CONCURRENT_QUERIES_PER_SUBTASK),
                config.getOptional(SpannerConnectorOptions.SCAN_CHANGE_STREAM_PARTITION_HANDOFF)
                        .orElse(null),
                config.getOptional(SpannerConnectorOptions.SCAN_FIRST_CHECKPOINT_TIMEOUT)
                        .orElse(null),
                config.getOptional(SpannerConnectorOptions.ENDPOINT).orElse(null),
                config.getOptional(SpannerConnectorOptions.EMULATOR_ENDPOINT).orElse(null),
                config.getOptional(SpannerConnectorOptions.SERVICE_ACCOUNT_KEY_FILE).orElse(null),
                config.getOptional(FactoryUtil.SOURCE_PARALLELISM).orElse(null),
                SpannerClientMetricsConfig.from(config),
                lineage);
    }

    private SpannerChangeStreamDynamicSource(
            SpannerTableSchemaConverter schema,
            @Nullable ChangeStreamCoordinateColumns coordinateColumns,
            DatabaseDestination database,
            SpannerTableName table,
            DataType producedDataType,
            List<String> metadataKeys,
            String changeStreamName,
            ChangeStreamChangelogMode changelogMode,
            StartPosition startPosition,
            @Nullable StartPosition resumeFallback,
            @Nullable Instant boundedTimestamp,
            Duration absentRetentionFallback,
            Duration heartbeatInterval,
            @Nullable SpannerRpcPriority rpcPriority,
            @Nullable DirectedReadOptions directedReadOptions,
            int maxConcurrentQueriesPerSubtask,
            @Nullable PartitionHandoff partitionHandoff,
            @Nullable Duration firstCheckpointTimeout,
            @Nullable String endpoint,
            @Nullable String emulatorEndpoint,
            @Nullable String serviceAccountKeyFile,
            @Nullable Integer parallelism,
            SpannerClientMetricsConfig clientMetrics,
            @Nullable SpannerTableLineage lineage) {
        this.schema = schema;
        this.coordinateColumns = coordinateColumns;
        this.database = database;
        this.table = table;
        this.producedDataType = producedDataType;
        this.metadataKeys =
                Collections.unmodifiableList(
                        new ArrayList<>(
                                Preconditions.checkNotNull(
                                        metadataKeys, "metadataKeys must not be null")));
        this.changeStreamName = changeStreamName;
        this.changelogMode = changelogMode;
        this.startPosition = startPosition;
        this.resumeFallback = resumeFallback;
        this.boundedTimestamp = boundedTimestamp;
        this.absentRetentionFallback = absentRetentionFallback;
        this.heartbeatInterval = heartbeatInterval;
        this.rpcPriority = rpcPriority;
        this.directedReadOptions = directedReadOptions;
        this.maxConcurrentQueriesPerSubtask = maxConcurrentQueriesPerSubtask;
        this.partitionHandoff = partitionHandoff;
        this.firstCheckpointTimeout = firstCheckpointTimeout;
        this.endpoint = endpoint;
        this.emulatorEndpoint = emulatorEndpoint;
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.parallelism = parallelism;
        this.clientMetrics = clientMetrics;
        this.lineage = lineage;
    }

    @Override
    public Map<String, DataType> listReadableMetadata() {
        return ReadableMetadata.listAll();
    }

    @Override
    public void applyReadableMetadata(List<String> metadataKeys, DataType producedDataType) {
        List<String> selected =
                new ArrayList<>(
                        Preconditions.checkNotNull(metadataKeys, "metadataKeys must not be null"));
        DataType selectedProducedType =
                Preconditions.checkNotNull(producedDataType, "producedDataType must not be null");
        for (String key : selected) {
            ReadableMetadata.of(key);
        }
        this.metadataKeys = Collections.unmodifiableList(selected);
        this.producedDataType = selectedProducedType;
    }

    @Override
    public void applySourceWatermark() {
        // The FLIP-27 source already emits commit timestamps and heartbeat watermarks.
    }

    @Override
    public ChangelogMode getChangelogMode() {
        if (changelogMode == ChangeStreamChangelogMode.UPSERT) {
            return CrossVersionChangelogMode.upsert();
        }
        return ChangelogMode.newBuilder()
                .addContainedKind(RowKind.INSERT)
                .addContainedKind(RowKind.UPDATE_BEFORE)
                .addContainedKind(RowKind.UPDATE_AFTER)
                .addContainedKind(RowKind.DELETE)
                .build();
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) {
        TypeInformation<RowData> producedType = context.createTypeInformation(producedDataType);
        ReadableMetadata[] selectedMetadata =
                metadataKeys.stream().map(ReadableMetadata::of).toArray(ReadableMetadata[]::new);
        SpannerChangeStreamSourceBuilder<RowData> builder =
                SpannerChangeStreamSource.<RowData>builder()
                        .database(database)
                        .changeStreamName(changeStreamName)
                        .deserializer(
                                new SpannerChangeStreamRowDataDeserializationSchema(
                                        schema,
                                        table,
                                        changelogMode,
                                        coordinateColumns,
                                        selectedMetadata,
                                        producedType))
                        .startPosition(startPosition);
        OptionSetters.accept(
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_ABSENT_RETENTION_FALLBACK.key(),
                absentRetentionFallback,
                builder::absentRetentionFallback);
        OptionSetters.accept(
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_HEARTBEAT_INTERVAL.key(),
                heartbeatInterval,
                builder::heartbeatInterval);
        OptionSetters.accept(
                SpannerConnectorOptions.SCAN_MAX_CONCURRENT_QUERIES_PER_SUBTASK.key(),
                maxConcurrentQueriesPerSubtask,
                builder::maxConcurrentQueriesPerSubtask);
        OptionSetters.accept(
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_PARTITION_HANDOFF.key(),
                partitionHandoff,
                builder::partitionHandoff);
        OptionSetters.accept(
                SpannerConnectorOptions.SCAN_FIRST_CHECKPOINT_TIMEOUT.key(),
                firstCheckpointTimeout,
                builder::firstCheckpointTimeout);
        if (resumeFallback != null) {
            builder.resumeFallback(resumeFallback);
        }
        OptionSetters.accept(
                SpannerConnectorOptions.SCAN_BOUNDED_TIMESTAMP_MILLIS.key(),
                boundedTimestamp,
                builder::boundedTimestamp);
        if (rpcPriority != null) {
            builder.rpcPriority(rpcPriority);
        }
        if (directedReadOptions != null) {
            builder.directedReadOptions(directedReadOptions);
        }
        if (endpoint != null) {
            builder.endpoint(endpoint);
        }
        if (emulatorEndpoint != null) {
            builder.emulatorEndpoint(emulatorEndpoint);
        }
        if (serviceAccountKeyFile != null) {
            builder.serviceAccountKeyFile(serviceAccountKeyFile);
        }
        clientMetrics.applyTo(
                builder::exportClientMetricsToFlink, builder::exportClientMetricsToCloudMonitoring);
        Source<RowData, ?, ?> source = builder.build();
        return SourceProvider.of(
                lineage == null ? source : lineage.source(source, producedType), parallelism);
    }

    @Override
    public DynamicTableSource copy() {
        return new SpannerChangeStreamDynamicSource(
                schema,
                coordinateColumns,
                database,
                table,
                producedDataType,
                metadataKeys,
                changeStreamName,
                changelogMode,
                startPosition,
                resumeFallback,
                boundedTimestamp,
                absentRetentionFallback,
                heartbeatInterval,
                rpcPriority,
                directedReadOptions,
                maxConcurrentQueriesPerSubtask,
                partitionHandoff,
                firstCheckpointTimeout,
                endpoint,
                emulatorEndpoint,
                serviceAccountKeyFile,
                parallelism,
                clientMetrics,
                lineage);
    }

    @Override
    public String asSummaryString() {
        return "Spanner change-stream table source";
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof SpannerChangeStreamDynamicSource)) {
            return false;
        }
        SpannerChangeStreamDynamicSource that = (SpannerChangeStreamDynamicSource) other;
        return maxConcurrentQueriesPerSubtask == that.maxConcurrentQueriesPerSubtask
                && Objects.equals(lineage, that.lineage)
                && schema.equals(that.schema)
                && Objects.equals(coordinateColumns, that.coordinateColumns)
                && database.equals(that.database)
                && table.equals(that.table)
                && producedDataType.equals(that.producedDataType)
                && metadataKeys.equals(that.metadataKeys)
                && changeStreamName.equals(that.changeStreamName)
                && changelogMode == that.changelogMode
                && startPosition.equals(that.startPosition)
                && Objects.equals(resumeFallback, that.resumeFallback)
                && Objects.equals(boundedTimestamp, that.boundedTimestamp)
                && absentRetentionFallback.equals(that.absentRetentionFallback)
                && heartbeatInterval.equals(that.heartbeatInterval)
                && rpcPriority == that.rpcPriority
                && Objects.equals(directedReadOptions, that.directedReadOptions)
                && partitionHandoff == that.partitionHandoff
                && Objects.equals(firstCheckpointTimeout, that.firstCheckpointTimeout)
                && Objects.equals(endpoint, that.endpoint)
                && Objects.equals(emulatorEndpoint, that.emulatorEndpoint)
                && Objects.equals(serviceAccountKeyFile, that.serviceAccountKeyFile)
                && Objects.equals(parallelism, that.parallelism)
                && clientMetrics.equals(that.clientMetrics);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                schema,
                coordinateColumns,
                database,
                table,
                producedDataType,
                metadataKeys,
                changeStreamName,
                changelogMode,
                startPosition,
                resumeFallback,
                boundedTimestamp,
                absentRetentionFallback,
                heartbeatInterval,
                rpcPriority,
                directedReadOptions,
                maxConcurrentQueriesPerSubtask,
                partitionHandoff,
                firstCheckpointTimeout,
                endpoint,
                emulatorEndpoint,
                serviceAccountKeyFile,
                parallelism,
                clientMetrics,
                lineage);
    }
}
