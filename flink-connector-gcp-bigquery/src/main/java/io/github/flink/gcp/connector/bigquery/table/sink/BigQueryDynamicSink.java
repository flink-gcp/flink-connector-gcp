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
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.connector.sink.abilities.SupportsWritingMetadata;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.table.OptionSetters;
import io.github.flink.gcp.connector.bigquery.sink.BigQueryLineageSink;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySink;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySinkBuilder;
import io.github.flink.gcp.connector.bigquery.sink.CdcTableOptions;
import io.github.flink.gcp.connector.bigquery.sink.CdcTableReconciliationPolicy;
import io.github.flink.gcp.connector.bigquery.sink.CreateDisposition;
import io.github.flink.gcp.connector.bigquery.sink.SchemaUpdateOptions;
import io.github.flink.gcp.connector.bigquery.sink.TableCreateOptions;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.WriteMethod;
import io.github.flink.gcp.connector.bigquery.sink.cdc.CdcOptions;
import io.github.flink.gcp.connector.bigquery.sink.cdc.CdcSequenceNumberProvider;
import io.github.flink.gcp.connector.bigquery.sink.cdc.DebeziumMySqlCdcSequenceNumberEncoder;
import io.github.flink.gcp.connector.bigquery.sink.cdc.TiCdcSequenceNumberEncoder;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsOptions;
import io.github.flink.gcp.connector.bigquery.sink.storage.BufferedStreamOptions;
import io.github.flink.gcp.connector.bigquery.sink.storage.DefaultStreamOptions;
import io.github.flink.gcp.connector.bigquery.table.BigQueryConnectorOptions;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * The {@code bigquery} table sink.
 *
 * <p>Deliberately takes no {@code ReadableConfig}: turning a DDL option into a value happens in one
 * place, {@link io.github.flink.gcp.connector.bigquery.table.BigQueryDynamicTableFactory the
 * factory}, so this class has no configuration vocabulary at all.
 *
 * <p>Two abilities are <b>not</b> implemented, each for its own reason. {@code
 * SupportsPartitioning}: Flink's {@code PARTITIONED BY} models Hive-style value partitioning, which
 * BigQuery time partitioning is not, and ingestion-time partitioning has no column to name — so a
 * partition spec fails at plan time rather than being silently ignored, and everything goes through
 * {@code sink.table-create.*}. {@code SupportsOverwrite}: {@code INSERT OVERWRITE} has no meaning
 * for the Storage Write API, while {@code WRITE_TRUNCATE} stays reachable as {@code
 * sink.file-loads.write-disposition}.
 *
 * <p>{@code SupportsWritingMetadata} <b>is</b> implemented, and selecting a metadata column without
 * CDC is rejected rather than ignored. With CDC enabled the planner appends one selected sequence
 * source after the physical row, while the physical DDL row remains the BigQuery table schema.
 *
 * <p>Built through {@link #builder()} rather than a constructor: the resolved option families,
 * physical-key model and planner-selected metadata would otherwise form a positional list repeated
 * by construction, {@link #copy()} and {@link #equals(Object)}.
 */
@Internal
public final class BigQueryDynamicSink implements DynamicTableSink, SupportsWritingMetadata {

    private final DataType physicalDataType;
    @Nullable private final String lineageTableName;
    private final TableDestination destination;
    private final RowDataSchemaOptions schemaOptions;
    private final boolean cdcEnabled;
    private final List<String> debeziumMySqlSourceUuids;
    private final int[] primaryKeyIndexes;
    @Nullable private final String tiCdcClusterId;
    @Nullable private final WriteMethod writeMethod;
    @Nullable private final CreateDisposition createDisposition;
    @Nullable private final TableCreateOptions tableCreateOptions;
    @Nullable private final CdcTableOptions cdcTableOptions;
    @Nullable private final CdcTableReconciliationPolicy cdcTableReconciliationPolicy;
    @Nullable private final String location;
    @Nullable private final String parentProject;
    private final boolean openTelemetryTracing;
    @Nullable private final SchemaUpdateOptions schemaUpdateOptions;
    @Nullable private final DefaultStreamOptions defaultStreamOptions;
    @Nullable private final BufferedStreamOptions bufferedStreamOptions;
    @Nullable private final FileLoadsOptions fileLoadsOptions;
    @Nullable private final String serviceAccountKeyFile;
    @Nullable private final String endpoint;
    @Nullable private final String restEndpoint;
    @Nullable private final String emulatorEndpoint;
    @Nullable private final String emulatorRestEndpoint;
    @Nullable private final Integer parallelism;

    /** The persisted sequence metadata column; required with CDC, which is all it is used for. */
    @Nullable private final SequenceColumn sequenceColumn;

    /** Metadata keys selected by the planner, in {@link WritableMetadata#listAll()} order. */
    private List<String> metadataKeys;

    private BigQueryDynamicSink(Builder builder) {
        this.physicalDataType = builder.physicalDataType;
        this.lineageTableName = builder.lineageTableName;
        this.destination = builder.destination;
        this.schemaOptions = builder.schemaOptions;
        this.cdcEnabled = builder.cdcEnabled;
        this.debeziumMySqlSourceUuids =
                Collections.unmodifiableList(new ArrayList<>(builder.debeziumMySqlSourceUuids));
        this.tiCdcClusterId = builder.tiCdcClusterId;
        // Constructed and discarded for the IllegalArgumentException their constructors throw on a
        // malformed uuid list or an empty cluster id, so the table is rejected as it is built. The
        // encoders that do the work are built in getSinkRuntimeProvider; without these two, a
        // malformed value would go unreported until then.
        if (!debeziumMySqlSourceUuids.isEmpty()) {
            new DebeziumMySqlCdcSequenceNumberEncoder(debeziumMySqlSourceUuids);
        }
        if (tiCdcClusterId != null) {
            new TiCdcSequenceNumberEncoder(tiCdcClusterId);
        }
        this.primaryKeyIndexes = builder.primaryKeyIndexes.clone();
        this.writeMethod = builder.writeMethod;
        this.createDisposition = builder.createDisposition;
        this.tableCreateOptions = builder.tableCreateOptions;
        this.cdcTableOptions = builder.cdcTableOptions;
        this.cdcTableReconciliationPolicy = builder.cdcTableReconciliationPolicy;
        this.location = builder.location;
        this.parentProject = builder.parentProject;
        this.openTelemetryTracing = builder.openTelemetryTracing;
        this.schemaUpdateOptions = builder.schemaUpdateOptions;
        this.defaultStreamOptions = builder.defaultStreamOptions;
        this.bufferedStreamOptions = builder.bufferedStreamOptions;
        this.fileLoadsOptions = builder.fileLoadsOptions;
        this.serviceAccountKeyFile = builder.serviceAccountKeyFile;
        this.endpoint = builder.endpoint;
        this.restEndpoint = builder.restEndpoint;
        this.emulatorEndpoint = builder.emulatorEndpoint;
        this.emulatorRestEndpoint = builder.emulatorRestEndpoint;
        this.parallelism = builder.parallelism;
        this.sequenceColumn = builder.sequenceColumn;
        this.metadataKeys = immutableMetadataKeys(builder.metadataKeys, cdcEnabled);
    }

    /**
     * Returns a builder for a sink made of fully resolved values.
     *
     * @return the builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Returns the persisted column a sink schema declares for one of the CDC sequence metadata
     * keys, which a CDC sink requires (ADR-0193). Flink rejects two columns of one table that read
     * the same metadata key, and {@link #applyWritableMetadata(List, DataType)} rejects a write
     * that selects two sequence keys, so a table that plans has at most one.
     *
     * @param schema the sink table's schema
     * @return the first such column that is not {@code VIRTUAL}, or empty
     */
    public static Optional<SequenceColumn> sequenceColumn(ResolvedSchema schema) {
        Map<String, DataType> keys = WritableMetadata.listAll();
        List<Column> columns = schema.getColumns();
        for (int i = 0; i < columns.size(); i++) {
            Column column = columns.get(i);
            if (column instanceof Column.MetadataColumn) {
                Column.MetadataColumn metadata = (Column.MetadataColumn) column;
                String key = metadata.getMetadataKey().orElse(column.getName());
                if (!metadata.isVirtual() && keys.containsKey(key)) {
                    return Optional.of(new SequenceColumn(i, column.getName(), key));
                }
            }
        }
        return Optional.empty();
    }

    /**
     * Rejects an {@code INSERT} whose column list leaves out the sequence column. The planner fills
     * an omitted column with {@code NULL}, and a CDC row without a sequence enters the row-failure
     * path, so the statement would plan and then send every row there (#1959). Without a column
     * list the planner reports no target columns, and every column is written.
     */
    private void checkSequenceColumnIsWritten(Context context) {
        Optional<int[][]> targetColumns = context.getTargetColumns();
        if (!targetColumns.isPresent()) {
            return;
        }
        for (int[] path : targetColumns.get()) {
            // A path starts at a top-level column; only a nested field would make it longer.
            if (path.length > 0 && path[0] == sequenceColumn.index) {
                return;
            }
        }
        throw new ValidationException(
                String.format(
                        "An INSERT INTO %s lists its target columns but leaves out the change"
                                + " sequence column '%s' (metadata '%s'). Flink writes NULL into an"
                                + " omitted column, and every BigQuery CDC row requires a sequence:"
                                + " add the column to the list, or list no columns.",
                        lineageTableName != null ? lineageTableName : "the sink table",
                        sequenceColumn.name,
                        sequenceColumn.metadataKey));
    }

    /**
     * Returns the message that rejects a CDC sink without a sequence: what to declare, why, and
     * what a source without a change-log position supplies.
     *
     * @return the rejection message
     */
    public static String missingSequenceMessage() {
        // Without a sequence BigQuery orders one key's changes by ingestion time, and measured
        // changes sent close together kept the older value (ADR-0193).
        return "A BigQuery CDC sink ('"
                + BigQueryConnectorOptions.SINK_CDC_ENABLED.key()
                + "' = 'true') requires a change sequence: declare one of the writable metadata"
                + " columns "
                + WritableMetadata.listAll().keySet()
                + " in the sink table, not VIRTUAL; a catalog table takes one through a table"
                + " created LIKE it. Without one, BigQuery orders a key's changes by ingestion"
                + " time, which the default ordering mode does not keep in arrival order. A source"
                + " without a change-log position can supply, as 'change-sequence-number', a"
                + " value taken where each change is made that never repeats for one primary key"
                + " and grows with each of its changes, such as the source's commit time in"
                + " nanoseconds or an increasing ID, never a clock read in the pipeline, written"
                + " as one to four '/'-separated hexadecimal sections of at most 16 digits.";
    }

    @Override
    public Map<String, DataType> listWritableMetadata() {
        return WritableMetadata.listAll();
    }

    @Override
    public void applyWritableMetadata(List<String> metadataKeys, DataType consumedDataType) {
        this.metadataKeys = immutableMetadataKeys(metadataKeys, cdcEnabled);
    }

    private static List<String> immutableMetadataKeys(
            List<String> metadataKeys, boolean cdcEnabled) {
        List<String> selected = new ArrayList<>(metadataKeys);
        selected.forEach(WritableMetadata::of);
        if (!selected.isEmpty() && !cdcEnabled) {
            throw new ValidationException(
                    "BigQuery writable metadata is available only when 'sink.cdc.enabled' ="
                            + " 'true'.");
        }
        if (selected.size() > 1) {
            throw new ValidationException(
                    "Select exactly one BigQuery CDC sequence source among "
                            + WritableMetadata.listAll().keySet()
                            + " but found "
                            + selected
                            + ".");
        }
        return Collections.unmodifiableList(selected);
    }

    @Override
    public ChangelogMode getChangelogMode(ChangelogMode requestedMode) {
        if (cdcEnabled && !requestedMode.containsOnly(RowKind.INSERT)) {
            return CrossVersionChangelogMode.upsert();
        }
        return ChangelogMode.insertOnly();
    }

    @Override
    public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
        RowType rowType = (RowType) physicalDataType.getLogicalType();
        RowDataSerializationSchema serializer =
                new RowDataSerializationSchema(
                        rowType, schemaOptions, cdcEnabled ? primaryKeyIndexes : new int[0]);
        BigQuerySinkBuilder<RowData> builder =
                BigQuerySink.<RowData>builder().table(destination).serializer(serializer);
        if (cdcEnabled) {
            if (metadataKeys.isEmpty()) {
                // The factory rejects such a table first, naming it; this holds the same rule for
                // a sink built without the factory.
                throw new ValidationException(missingSequenceMessage());
            }
            checkSequenceColumnIsWritten(context);
            WritableMetadata source = WritableMetadata.of(metadataKeys.get(0));
            int position = DataType.getFieldCount(physicalDataType);
            CdcSequenceNumberProvider<RowData> sequenceProvider =
                    new RowDataCdcSequenceNumberProvider(
                            source,
                            position,
                            new DebeziumCdcSequenceNumberResolver(
                                    debeziumMySqlSourceUuids, tiCdcClusterId));
            builder.cdcOptions(
                    CdcOptions.<RowData>builder(RowDataCdcChangeTypeProvider.INSTANCE)
                            .sequenceNumberProvider(sequenceProvider)
                            .build());
        }
        if (writeMethod != null) {
            builder.writeMethod(writeMethod);
        }
        if (createDisposition != null) {
            builder.createDisposition(createDisposition);
        }
        if (tableCreateOptions != null) {
            // The single-options form, never the provider: a SQL INSERT INTO names one table, so
            // there is no second destination for a provider to answer differently for.
            builder.tableCreateOptions(tableCreateOptions);
        }
        if (cdcTableOptions != null) {
            builder.cdcTableOptions(cdcTableOptions);
        }
        if (cdcTableReconciliationPolicy != null) {
            builder.cdcTableReconciliationPolicy(cdcTableReconciliationPolicy);
        }
        OptionSetters.accept(
                BigQueryConnectorOptions.SINK_LOCATION.key(), location, builder::location);
        OptionSetters.accept(
                BigQueryConnectorOptions.SINK_PARENT_PROJECT.key(),
                parentProject,
                builder::parentProject);
        if (openTelemetryTracing) {
            builder.enableOpenTelemetryTracing();
        }
        if (schemaUpdateOptions != null) {
            builder.schemaUpdateOptions(schemaUpdateOptions);
        }
        if (defaultStreamOptions != null) {
            builder.defaultStreamOptions(defaultStreamOptions);
        }
        if (bufferedStreamOptions != null) {
            builder.bufferedStreamOptions(bufferedStreamOptions);
        }
        if (fileLoadsOptions != null) {
            builder.fileLoadsOptions(fileLoadsOptions);
        }
        if (serviceAccountKeyFile != null) {
            builder.serviceAccountKeyFile(serviceAccountKeyFile);
        }
        if (endpoint != null) {
            builder.endpoint(endpoint);
        }
        if (restEndpoint != null) {
            builder.restEndpoint(restEndpoint);
        }
        if (emulatorEndpoint != null) {
            builder.emulatorEndpoint(emulatorEndpoint);
        }
        if (emulatorRestEndpoint != null) {
            builder.emulatorRestEndpoint(emulatorRestEndpoint);
        }
        Sink<RowData> sink = builder.build();
        if (lineageTableName != null) {
            sink = ((BigQueryLineageSink<RowData>) sink).withTableLineage(lineageTableName);
        }
        return SinkV2Provider.of(sink, parallelism);
    }

    @Override
    public DynamicTableSink copy() {
        return builder()
                .physicalDataType(physicalDataType)
                .lineageTableName(lineageTableName)
                .destination(destination)
                .schemaOptions(schemaOptions)
                .cdcEnabled(cdcEnabled)
                .debeziumMySqlSourceUuids(debeziumMySqlSourceUuids)
                .tiCdcClusterId(tiCdcClusterId)
                .primaryKeyIndexes(primaryKeyIndexes)
                .writeMethod(writeMethod)
                .createDisposition(createDisposition)
                .tableCreateOptions(tableCreateOptions)
                .cdcTableOptions(cdcTableOptions)
                .cdcTableReconciliationPolicy(cdcTableReconciliationPolicy)
                .location(location)
                .parentProject(parentProject)
                .openTelemetryTracing(openTelemetryTracing)
                .schemaUpdateOptions(schemaUpdateOptions)
                .defaultStreamOptions(defaultStreamOptions)
                .bufferedStreamOptions(bufferedStreamOptions)
                .fileLoadsOptions(fileLoadsOptions)
                .serviceAccountKeyFile(serviceAccountKeyFile)
                .endpoint(endpoint)
                .restEndpoint(restEndpoint)
                .emulatorEndpoint(emulatorEndpoint)
                .emulatorRestEndpoint(emulatorRestEndpoint)
                .parallelism(parallelism)
                .sequenceColumn(sequenceColumn)
                .metadataKeys(metadataKeys)
                .build();
    }

    @Override
    public String asSummaryString() {
        return "BigQuery table sink";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        BigQueryDynamicSink that = (BigQueryDynamicSink) o;
        return physicalDataType.equals(that.physicalDataType)
                && Objects.equals(lineageTableName, that.lineageTableName)
                && destination.equals(that.destination)
                && schemaOptions.equals(that.schemaOptions)
                && cdcEnabled == that.cdcEnabled
                && debeziumMySqlSourceUuids.equals(that.debeziumMySqlSourceUuids)
                && Objects.equals(tiCdcClusterId, that.tiCdcClusterId)
                && Arrays.equals(primaryKeyIndexes, that.primaryKeyIndexes)
                && writeMethod == that.writeMethod
                && createDisposition == that.createDisposition
                && Objects.equals(tableCreateOptions, that.tableCreateOptions)
                && Objects.equals(cdcTableOptions, that.cdcTableOptions)
                && cdcTableReconciliationPolicy == that.cdcTableReconciliationPolicy
                && Objects.equals(location, that.location)
                && Objects.equals(parentProject, that.parentProject)
                && openTelemetryTracing == that.openTelemetryTracing
                && Objects.equals(schemaUpdateOptions, that.schemaUpdateOptions)
                && Objects.equals(defaultStreamOptions, that.defaultStreamOptions)
                && Objects.equals(bufferedStreamOptions, that.bufferedStreamOptions)
                && Objects.equals(fileLoadsOptions, that.fileLoadsOptions)
                && Objects.equals(serviceAccountKeyFile, that.serviceAccountKeyFile)
                && Objects.equals(endpoint, that.endpoint)
                && Objects.equals(restEndpoint, that.restEndpoint)
                && Objects.equals(emulatorEndpoint, that.emulatorEndpoint)
                && Objects.equals(emulatorRestEndpoint, that.emulatorRestEndpoint)
                && Objects.equals(parallelism, that.parallelism)
                && Objects.equals(sequenceColumn, that.sequenceColumn)
                && metadataKeys.equals(that.metadataKeys);
    }

    @Override
    public int hashCode() {
        int result =
                Objects.hash(
                        physicalDataType,
                        lineageTableName,
                        destination,
                        schemaOptions,
                        cdcEnabled,
                        debeziumMySqlSourceUuids,
                        tiCdcClusterId,
                        writeMethod,
                        createDisposition,
                        tableCreateOptions,
                        cdcTableOptions,
                        cdcTableReconciliationPolicy,
                        location,
                        parentProject,
                        openTelemetryTracing,
                        schemaUpdateOptions,
                        defaultStreamOptions,
                        bufferedStreamOptions,
                        fileLoadsOptions,
                        serviceAccountKeyFile,
                        endpoint,
                        restEndpoint,
                        emulatorEndpoint,
                        emulatorRestEndpoint,
                        parallelism,
                        sequenceColumn,
                        metadataKeys);
        result = 31 * result + Arrays.hashCode(primaryKeyIndexes);
        return result;
    }

    /**
     * Collects the sink's fully resolved values.
     *
     * <p>Every setter takes {@code null} to mean "leave the connector's own default alone", which
     * is exactly what {@code config.getOptional(...).orElse(null)} hands the factory, so an absent
     * DDL option needs no branch on the way here. The three values that have no default are checked
     * in {@link #build()}.
     */
    @Internal
    public static final class Builder {

        private DataType physicalDataType;
        @Nullable private String lineageTableName;
        private TableDestination destination;
        private RowDataSchemaOptions schemaOptions;
        private boolean cdcEnabled;
        private List<String> debeziumMySqlSourceUuids = Collections.emptyList();
        private int[] primaryKeyIndexes = new int[0];
        @Nullable private String tiCdcClusterId;
        @Nullable private WriteMethod writeMethod;
        @Nullable private CreateDisposition createDisposition;
        @Nullable private TableCreateOptions tableCreateOptions;
        @Nullable private CdcTableOptions cdcTableOptions;
        @Nullable private CdcTableReconciliationPolicy cdcTableReconciliationPolicy;
        @Nullable private String location;
        @Nullable private String parentProject;
        private boolean openTelemetryTracing;
        @Nullable private SchemaUpdateOptions schemaUpdateOptions;
        @Nullable private DefaultStreamOptions defaultStreamOptions;
        @Nullable private BufferedStreamOptions bufferedStreamOptions;
        @Nullable private FileLoadsOptions fileLoadsOptions;
        @Nullable private String serviceAccountKeyFile;
        @Nullable private String endpoint;
        @Nullable private String restEndpoint;
        @Nullable private String emulatorEndpoint;
        @Nullable private String emulatorRestEndpoint;
        @Nullable private Integer parallelism;
        @Nullable private SequenceColumn sequenceColumn;
        private List<String> metadataKeys = Collections.emptyList();

        private Builder() {}

        /** Supplies the factory's SQL catalog identity, or null outside a catalog. */
        public Builder lineageTableName(@Nullable String logicalName) {
            this.lineageTableName = logicalName;
            return this;
        }

        /**
         * Sets the physical columns of the table. Required.
         *
         * @param physicalDataType the physical row type
         * @return this builder
         */
        public Builder physicalDataType(DataType physicalDataType) {
            this.physicalDataType = physicalDataType;
            return this;
        }

        /**
         * Sets the destination table. Required.
         *
         * @param destination the destination table
         * @return this builder
         */
        public Builder destination(TableDestination destination) {
            this.destination = destination;
            return this;
        }

        /**
         * Sets how the columns derive a BigQuery schema. Required.
         *
         * @param schemaOptions the schema derivation options
         * @return this builder
         */
        public Builder schemaOptions(RowDataSchemaOptions schemaOptions) {
            this.schemaOptions = schemaOptions;
            return this;
        }

        /** Sets whether rows are written as BigQuery CDC mutations. */
        public Builder cdcEnabled(boolean cdcEnabled) {
            this.cdcEnabled = cdcEnabled;
            return this;
        }

        /** Sets the Debezium MySQL source UUIDs in causal epoch order. */
        public Builder debeziumMySqlSourceUuids(List<String> sourceUuids) {
            this.debeziumMySqlSourceUuids = new ArrayList<>(sourceUuids);
            return this;
        }

        /** Sets the TiDB cluster ID whose TiCDC commit TSOs this sink orders. */
        public Builder tiCdcClusterId(@Nullable String tiCdcClusterId) {
            this.tiCdcClusterId = tiCdcClusterId;
            return this;
        }

        /** Sets the physical column indexes of the declared primary key. */
        public Builder primaryKeyIndexes(int[] primaryKeyIndexes) {
            this.primaryKeyIndexes = primaryKeyIndexes.clone();
            return this;
        }

        /**
         * Sets the write method, or {@code null} to leave it at the connector's default.
         *
         * @param writeMethod the write method, or {@code null}
         * @return this builder
         */
        public Builder writeMethod(@Nullable WriteMethod writeMethod) {
            this.writeMethod = writeMethod;
            return this;
        }

        /**
         * Sets the create disposition, or {@code null} to leave it at the connector's default.
         *
         * @param createDisposition the create disposition, or {@code null}
         * @return this builder
         */
        public Builder createDisposition(@Nullable CreateDisposition createDisposition) {
            this.createDisposition = createDisposition;
            return this;
        }

        /**
         * Sets the settings a created table takes, or {@code null} to leave it unpartitioned and
         * unclustered.
         *
         * @param tableCreateOptions the creation settings, or {@code null}
         * @return this builder
         */
        public Builder tableCreateOptions(@Nullable TableCreateOptions tableCreateOptions) {
            this.tableCreateOptions = tableCreateOptions;
            return this;
        }

        /** Sets the desired CDC table contract, or {@code null} when CDC is disabled. */
        public Builder cdcTableOptions(@Nullable CdcTableOptions cdcTableOptions) {
            this.cdcTableOptions = cdcTableOptions;
            return this;
        }

        /** Sets the existing CDC table policy, or {@code null} when CDC is disabled. */
        public Builder cdcTableReconciliationPolicy(
                @Nullable CdcTableReconciliationPolicy cdcTableReconciliationPolicy) {
            this.cdcTableReconciliationPolicy = cdcTableReconciliationPolicy;
            return this;
        }

        /**
         * Sets the BigQuery location, or {@code null} to let the service resolve it.
         *
         * @param location the location, or {@code null}
         * @return this builder
         */
        public Builder location(@Nullable String location) {
            this.location = location;
            return this;
        }

        /**
         * Sets the project the sink's BigQuery jobs run in, or {@code null} to leave it to the
         * write method's default.
         *
         * @param parentProject the project, or {@code null}
         * @return this builder
         */
        public Builder parentProject(@Nullable String parentProject) {
            this.parentProject = parentProject;
            return this;
        }

        /**
         * Sets whether the client library records OpenTelemetry spans for the sink's REST calls
         * into each TaskManager's global instance. Off when not set.
         *
         * @param openTelemetryTracing whether tracing is on
         * @return this builder
         */
        public Builder openTelemetryTracing(boolean openTelemetryTracing) {
            this.openTelemetryTracing = openTelemetryTracing;
            return this;
        }

        /**
         * Sets the schema update options, or {@code null} to leave them at the connector's default.
         *
         * @param schemaUpdateOptions the schema update options, or {@code null}
         * @return this builder
         */
        public Builder schemaUpdateOptions(@Nullable SchemaUpdateOptions schemaUpdateOptions) {
            this.schemaUpdateOptions = schemaUpdateOptions;
            return this;
        }

        /**
         * Sets the default-stream tuning, or {@code null} to leave every knob at its default.
         *
         * @param defaultStreamOptions the tuning, or {@code null}
         * @return this builder
         */
        public Builder defaultStreamOptions(@Nullable DefaultStreamOptions defaultStreamOptions) {
            this.defaultStreamOptions = defaultStreamOptions;
            return this;
        }

        /**
         * Sets the buffered-stream tuning, which the connector requires under {@code
         * STORAGE_API_EXACTLY_ONCE} and rejects under the other write methods.
         *
         * @param bufferedStreamOptions the tuning, or {@code null}
         * @return this builder
         */
        public Builder bufferedStreamOptions(
                @Nullable BufferedStreamOptions bufferedStreamOptions) {
            this.bufferedStreamOptions = bufferedStreamOptions;
            return this;
        }

        /**
         * Sets the FILE_LOADS options, which the connector requires under {@code FILE_LOADS} and
         * rejects under the other write methods.
         *
         * @param fileLoadsOptions the options, or {@code null}
         * @return this builder
         */
        public Builder fileLoadsOptions(@Nullable FileLoadsOptions fileLoadsOptions) {
            this.fileLoadsOptions = fileLoadsOptions;
            return this;
        }

        /** Sets the runtime service-account key-file path, or {@code null} for ADC. */
        public Builder serviceAccountKeyFile(@Nullable String serviceAccountKeyFile) {
            this.serviceAccountKeyFile = serviceAccountKeyFile;
            return this;
        }

        /**
         * Sets the production Storage API endpoint, or {@code null} for the default endpoint.
         *
         * @param endpoint the endpoint, or {@code null}
         * @return this builder
         */
        public Builder endpoint(@Nullable String endpoint) {
            this.endpoint = endpoint;
            return this;
        }

        /**
         * Sets the production BigQuery API (REST) endpoint, or {@code null} for the default
         * endpoint.
         *
         * @param restEndpoint the endpoint, or {@code null}
         * @return this builder
         */
        public Builder restEndpoint(@Nullable String restEndpoint) {
            this.restEndpoint = restEndpoint;
            return this;
        }

        /**
         * Sets the emulator's gRPC endpoint, or {@code null} for the real service.
         *
         * @param emulatorEndpoint the endpoint, or {@code null}
         * @return this builder
         */
        public Builder emulatorEndpoint(@Nullable String emulatorEndpoint) {
            this.emulatorEndpoint = emulatorEndpoint;
            return this;
        }

        /**
         * Sets the emulator's REST endpoint, or {@code null} for the real service.
         *
         * @param emulatorRestEndpoint the endpoint, or {@code null}
         * @return this builder
         */
        public Builder emulatorRestEndpoint(@Nullable String emulatorRestEndpoint) {
            this.emulatorRestEndpoint = emulatorRestEndpoint;
            return this;
        }

        /**
         * Sets the sink parallelism, or {@code null} for the planner's own.
         *
         * @param parallelism the parallelism, or {@code null}
         * @return this builder
         */
        public Builder parallelism(@Nullable Integer parallelism) {
            this.parallelism = parallelism;
            return this;
        }

        /**
         * Sets the table's persisted sequence metadata column, as {@link
         * BigQueryDynamicSink#sequenceColumn(ResolvedSchema)} finds it. Required with CDC.
         *
         * @param sequenceColumn the sequence column, or {@code null}
         * @return this builder
         */
        public Builder sequenceColumn(@Nullable SequenceColumn sequenceColumn) {
            this.sequenceColumn = sequenceColumn;
            return this;
        }

        /** Restores the writable metadata selection when a sink is copied. */
        Builder metadataKeys(List<String> metadataKeys) {
            this.metadataKeys = new ArrayList<>(metadataKeys);
            return this;
        }

        /**
         * Builds the sink.
         *
         * @return the sink
         */
        public BigQueryDynamicSink build() {
            Preconditions.checkNotNull(physicalDataType, "physicalDataType must not be null");
            Preconditions.checkNotNull(destination, "destination must not be null");
            Preconditions.checkNotNull(schemaOptions, "schemaOptions must not be null");
            Preconditions.checkNotNull(primaryKeyIndexes, "primaryKeyIndexes must not be null");
            Preconditions.checkState(
                    !cdcEnabled || primaryKeyIndexes.length > 0,
                    "cdcEnabled requires at least one primaryKeyIndexes entry");
            Preconditions.checkState(
                    !cdcEnabled || sequenceColumn != null, "cdcEnabled requires a sequenceColumn");
            return new BigQueryDynamicSink(this);
        }
    }

    /**
     * A table's persisted sequence metadata column, located the way the planner's target-column
     * indexes count: among every column of the resolved schema, computed and metadata columns
     * included (measured on Flink 1.20.4 and 2.2.1).
     */
    @Internal
    public static final class SequenceColumn {

        private final int index;
        private final String name;
        private final String metadataKey;

        /**
         * Creates the column.
         *
         * @param index the position among all of the table's columns
         * @param name the column name
         * @param metadataKey the sequence metadata key the column writes
         */
        public SequenceColumn(int index, String name, String metadataKey) {
            Preconditions.checkArgument(index >= 0, "index must not be negative");
            this.index = index;
            this.name = Preconditions.checkNotNull(name, "name must not be null");
            this.metadataKey =
                    Preconditions.checkNotNull(metadataKey, "metadataKey must not be null");
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            SequenceColumn that = (SequenceColumn) o;
            return index == that.index
                    && name.equals(that.name)
                    && metadataKey.equals(that.metadataKey);
        }

        @Override
        public int hashCode() {
            return Objects.hash(index, name, metadataKey);
        }

        @Override
        public String toString() {
            return "SequenceColumn{index="
                    + index
                    + ", name="
                    + name
                    + ", key="
                    + metadataKey
                    + "}";
        }
    }
}
