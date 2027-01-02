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

package io.github.flink.gcp.connector.spanner.table.sink;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.RowLevelModificationScanContext;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.connector.sink.abilities.SupportsDeletePushDown;
import org.apache.flink.table.connector.sink.abilities.SupportsRowLevelDelete;
import org.apache.flink.table.connector.sink.abilities.SupportsRowLevelUpdate;
import org.apache.flink.table.connector.sink.abilities.SupportsTruncate;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.types.logical.BinaryType;
import org.apache.flink.table.types.logical.CharType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Preconditions;

import com.google.cloud.spanner.Dialect;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.sink.SpannerSink;
import io.github.flink.gcp.connector.spanner.sink.SpannerSinkBuilder;
import io.github.flink.gcp.connector.spanner.sink.SpannerWriterOptions;
import io.github.flink.gcp.connector.spanner.sink.serializer.SpannerMutationSerializationSchema;
import io.github.flink.gcp.connector.spanner.table.CurrentDeleteScan;
import io.github.flink.gcp.connector.spanner.table.ScannedTables;
import io.github.flink.gcp.connector.spanner.table.SpannerClientMetricsConfig;
import io.github.flink.gcp.connector.spanner.table.SpannerTableLineage;
import io.github.flink.gcp.connector.spanner.table.SpannerTableSchemaConverter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/** The {@code spanner} table sink, backed by the DataStream {@link SpannerSink}. */
@Internal
public final class SpannerDynamicSink
        implements DynamicTableSink,
                SupportsDeletePushDown,
                SupportsRowLevelDelete,
                SupportsRowLevelUpdate,
                SupportsTruncate {

    private static final Logger LOG = LoggerFactory.getLogger(SpannerDynamicSink.class);

    private final SpannerTableSchemaConverter schema;
    private final DatabaseDestination database;
    private final String table;
    private final Dialect dialect;
    private final boolean lengthsEnforced;
    @Nullable private final SpannerTableLineage lineage;
    private final SpannerWriterOptions writerOptions;
    @Nullable private final String endpoint;
    @Nullable private final String emulatorEndpoint;
    @Nullable private final String serviceAccountKeyFile;
    @Nullable private final Integer parallelism;
    private final SpannerClientMetricsConfig clientMetrics;
    private final boolean openTelemetryTracing;

    /**
     * The columns a row-level statement assigns: {@code null} for an ordinary write, empty for a
     * {@code DELETE}.
     */
    @Nullable private List<SpannerTableSchemaConverter.Column> rowLevelUpdatedColumns;

    /** The condition of a {@code DELETE} this sink runs itself, or {@code null}. */
    @Nullable private SpannerDeleteCondition deleteCondition;

    private SpannerDynamicSink(Builder builder, @Nullable SpannerTableLineage lineage) {
        this.lineage = lineage;
        this.schema = Preconditions.checkNotNull(builder.schema, "schema must not be null");
        this.database = Preconditions.checkNotNull(builder.database, "database must not be null");
        this.table = Preconditions.checkNotNull(builder.table, "table must not be null");
        this.dialect = Preconditions.checkNotNull(builder.dialect, "dialect must not be null");
        this.lengthsEnforced = builder.lengthsEnforced;
        this.writerOptions =
                Preconditions.checkNotNull(builder.writerOptions, "writerOptions must not be null");
        this.endpoint = builder.endpoint;
        this.emulatorEndpoint = builder.emulatorEndpoint;
        this.serviceAccountKeyFile = builder.serviceAccountKeyFile;
        this.parallelism = builder.parallelism;
        this.clientMetrics =
                Preconditions.checkNotNull(builder.clientMetrics, "clientMetrics must not be null");
        this.openTelemetryTracing = builder.openTelemetryTracing;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public ChangelogMode getChangelogMode(ChangelogMode requestedMode) {
        if (!schema.hasPrimaryKey() || requestedMode.containsOnly(RowKind.INSERT)) {
            return ChangelogMode.insertOnly();
        }
        return CrossVersionChangelogMode.upsert();
    }

    @Override
    public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
        SpannerSinkBuilder<RowData> builder =
                SpannerSink.<RowData>builder()
                        .database(database)
                        .serializer(serializer())
                        .writerOptions(writerOptions);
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
        if (openTelemetryTracing) {
            builder.enableOpenTelemetryTracing();
        }
        Sink<RowData> sink = builder.build();
        return SinkV2Provider.of(lineage == null ? sink : lineage.sink(sink), parallelism);
    }

    private SpannerMutationSerializationSchema<RowData> serializer() {
        return rowLevelUpdatedColumns == null
                ? new RowDataSerializationSchema(schema, table)
                : new RowLevelSerializationSchema(
                        table, primaryKeyColumns(), rowLevelUpdatedColumns);
    }

    /**
     * Takes a {@code DELETE} over if one partitioned DML statement deletes the same rows as a scan
     * would, and otherwise leaves it to the scan.
     */
    @Override
    public boolean applyDeleteFilters(List<ResolvedExpression> filters) {
        boolean readsCurrentRows = CurrentDeleteScan.consume(database, table, emulatorEndpoint);
        Optional<SpannerDeleteCondition> condition =
                SpannerDeleteCondition.of(schema, dialect, filters);
        String reason = null;
        if (!readsCurrentRows) {
            reason = "the scan has a timestamp bound or reads another table";
        } else if (condition.isEmpty()) {
            reason = "the condition has a part that is not translated";
        } else {
            SpannerStatementClient.Columns columns = checkNotNullDeclarations("DELETE");
            if (!condition.get().evaluatedColumns().stream().allMatch(columns::hasDeclaredType)) {
                reason = "a column of the condition has another type in Spanner than in Flink";
            }
        }
        if (reason != null) {
            LOG.info(
                    "A DELETE from the Spanner table {} scans the rows and deletes them by key: {}.",
                    table,
                    reason);
            return false;
        }
        LOG.info("A DELETE from the Spanner table {} runs as partitioned DML.", table);
        deleteCondition = condition.get();
        return true;
    }

    /**
     * Refuses a row-level statement unless Spanner keeps {@code NULL} out of every column that is
     * {@code NOT NULL} in the Flink table. Flink relies on that declaration: it removes a condition
     * such as {@code IS NOT NULL}, and its generated code turns a {@code NULL} into a default value
     * that can be the key of another row. Either would change a row the statement does not select.
     *
     * @return the table's columns as Spanner declares them
     */
    private SpannerStatementClient.Columns checkNotNullDeclarations(String statement) {
        SpannerStatementClient.Columns columns;
        try {
            columns = statementClient().columns();
        } catch (Exception e) {
            throw new ValidationException(
                    statement
                            + " on a Spanner table has to compare which columns allow NULL, but the"
                            + " columns of '"
                            + table
                            + "' could not be read from Spanner. The process that submits the"
                            + " statement needs access to Spanner with the table's credentials.",
                    e);
        }
        if (columns.isEmpty()) {
            throw new ValidationException(
                    statement
                            + " needs the Spanner table '"
                            + table
                            + "', but "
                            + database
                            + " has no table of that name.");
        }
        List<String> nullable =
                schema.getColumns().stream()
                        .filter(column -> !column.getLogicalType().isNullable())
                        .map(SpannerTableSchemaConverter.Column::getName)
                        .filter(column -> !columns.isNotNull(column))
                        .collect(Collectors.toList());
        if (!nullable.isEmpty()) {
            throw new ValidationException(
                    statement
                            + " is not supported on the Spanner table '"
                            + table
                            + "', because the columns "
                            + nullable
                            + " are NOT NULL in the Flink table, as every PRIMARY KEY column is, but"
                            + " Spanner has no such column or allows NULL in it. Flink could then"
                            + " change a row that the statement does not select. Declare a column"
                            + " outside the key as nullable in the Flink table, or run the statement"
                            + " in Spanner.");
        }
        return columns;
    }

    @Override
    public Optional<Long> executeDeletion() {
        SpannerPartitionedDelete.execute(statementClient(), deleteCondition, writerOptions);
        // Spanner reports a lower bound only.
        return Optional.empty();
    }

    @Override
    public RowLevelDeleteInfo applyRowLevelDelete(
            @Nullable RowLevelModificationScanContext context) {
        checkTheChangedTableIsScanned("DELETE", context);
        checkRowsCanBeNamedByKey("DELETE");
        rowLevelUpdatedColumns = Collections.emptyList();
        checkPrimaryKeyDeclaration("DELETE", checkNotNullDeclarations("DELETE"));
        Optional<List<Column>> required = Optional.of(requiredColumns());
        return new RowLevelDeleteInfo() {
            @Override
            public Optional<List<Column>> requiredColumns() {
                return required;
            }
        };
    }

    @Override
    public RowLevelUpdateInfo applyRowLevelUpdate(
            List<Column> updatedColumns, @Nullable RowLevelModificationScanContext context) {
        checkTheChangedTableIsScanned("UPDATE", context);
        checkRowsCanBeNamedByKey("UPDATE");
        List<SpannerTableSchemaConverter.Column> keys = primaryKeyColumns();
        for (SpannerTableSchemaConverter.Column key : keys) {
            if (key.isGenerated()) {
                throw new ValidationException(
                        "UPDATE is not supported on a Spanner table whose PRIMARY KEY column '"
                                + key.getName()
                                + "' is generated: an update names a row by its key, and Spanner"
                                + " refuses a written value for a generated column.");
            }
        }
        List<SpannerTableSchemaConverter.Column> assigned = new ArrayList<>();
        for (Column updated : updatedColumns) {
            SpannerTableSchemaConverter.Column column =
                    schema.getColumns().stream()
                            .filter(candidate -> candidate.getName().equals(updated.getName()))
                            .findFirst()
                            // Flink offers a computed column too, and would drop the assignment.
                            .orElseThrow(
                                    () ->
                                            new ValidationException(
                                                    "UPDATE cannot assign the column '"
                                                            + updated.getName()
                                                            + "', which is not a physical column"
                                                            + " of the Spanner table."));
            if (keys.contains(column)) {
                throw new ValidationException(
                        "UPDATE cannot assign the PRIMARY KEY column '"
                                + column.getName()
                                + "': Spanner does not change a row's key. Insert the row under"
                                + " its new key and delete the old one.");
            }
            if (column.isGenerated()) {
                throw new ValidationException(
                        "UPDATE cannot assign the column '"
                                + column.getName()
                                + "', which Spanner generates.");
            }
            assigned.add(column);
        }
        rowLevelUpdatedColumns = assigned;
        checkPrimaryKeyDeclaration("UPDATE", checkNotNullDeclarations("UPDATE"));
        Optional<List<Column>> required = Optional.of(requiredColumns());
        return new RowLevelUpdateInfo() {
            @Override
            public Optional<List<Column>> requiredColumns() {
                return required;
            }
        };
    }

    @Override
    public void executeTruncation() {
        SpannerPartitionedDelete.execute(
                statementClient(), SpannerDeleteCondition.everyRow(), writerOptions);
    }

    private SpannerStatementClient statementClient() {
        return new SpannerStatementClient(
                database,
                table,
                dialect,
                endpoint,
                emulatorEndpoint,
                serviceAccountKeyFile,
                clientMetrics.exportToCloudMonitoring());
    }

    /**
     * Refuses a hint that reads another table, whose keys would change unrelated rows here, and a
     * statement that does not tell what the scan of the changed table reads.
     */
    private void checkTheChangedTableIsScanned(
            String statement, @Nullable RowLevelModificationScanContext context) {
        if (lineage == null) {
            return;
        }
        if (!(context instanceof ScannedTables scanned) || !scanned.include(lineage)) {
            throw new ValidationException(
                    statement
                            + " cannot tell which table it reads for the Spanner table '"
                            + table
                            + "', because the source of another connector in the statement"
                            + " holds or replaced that information. Write the rows that the subquery"
                            + " selects to a table without such a source first.");
        }
        if (scanned.readAnotherTableThan(lineage, emulatorEndpoint)) {
            throw new ValidationException(
                    statement
                            + " would read another table than the Spanner table '"
                            + table
                            + "' that it changes, because Flink applies an OPTIONS hint only to"
                            + " a scan. Remove the hint that names a project, instance, database,"
                            + " schema, table or emulator, and declare a Flink table for the other table.");
        }
    }

    /**
     * Refuses a row-level statement whose rows could not be written back to the row they were read
     * from. A Spanner delete of an absent key succeeds, so a key that reads back changed would
     * leave the row in place, or delete another one, without an error.
     */
    private void checkRowsCanBeNamedByKey(String statement) {
        if (!schema.hasPrimaryKey()) {
            throw new ValidationException(
                    statement
                            + " on a Spanner table needs the table's primary key declared as"
                            + " PRIMARY KEY (...) NOT ENFORCED, because this statement runs as a job"
                            + " that writes each row by its key.");
        }
        for (SpannerTableSchemaConverter.Column key : primaryKeyColumns()) {
            if (lengthsEnforced && hasLimitedLength(key.getLogicalType())) {
                throw new ValidationException(
                        statement
                                + " on a Spanner table cannot run with '"
                                + ExecutionConfigOptions.TABLE_EXEC_SINK_TYPE_LENGTH_ENFORCER.key()
                                + "' = '"
                                + ExecutionConfigOptions.TypeLengthEnforcer.TRIM_PAD
                                + "' while the PRIMARY KEY column '"
                                + key.getName()
                                + "' is "
                                + key.getLogicalType().asSummaryString()
                                + ": Flink would trim or pad the key, so the statement could change"
                                + " a different row. Declare the column as STRING or BYTES.");
            }
            if (key.getLogicalType() instanceof LocalZonedTimestampType timestamp
                    && timestamp.getPrecision() < LocalZonedTimestampType.MAX_PRECISION) {
                throw new ValidationException(
                        statement
                                + " on a Spanner table needs the PRIMARY KEY column '"
                                + key.getName()
                                + "' declared as TIMESTAMP_LTZ("
                                + LocalZonedTimestampType.MAX_PRECISION
                                + "), but it is "
                                + timestamp.asSummaryString()
                                + ": a read truncates the stored value to the declared precision,"
                                + " so the statement could change a different row.");
            }
        }
    }

    /** Refuses a key that lists other columns or another order, and so names another row. */
    private void checkPrimaryKeyDeclaration(
            String statement, SpannerStatementClient.Columns columns) {
        List<String> declared =
                primaryKeyColumns().stream()
                        .map(SpannerTableSchemaConverter.Column::getName)
                        .collect(Collectors.toList());
        if (!columns.isPrimaryKey(declared)) {
            throw new ValidationException(
                    statement
                            + " on the Spanner table '"
                            + table
                            + "' needs its primary key "
                            + columns.primaryKey()
                            + " declared with the same columns in the same order, but the Flink"
                            + " table declares "
                            + declared
                            + ".");
        }
    }

    private static boolean hasLimitedLength(LogicalType type) {
        return type instanceof CharType
                || type instanceof BinaryType
                || type instanceof VarCharType varchar
                        && varchar.getLength() < VarCharType.MAX_LENGTH
                || type instanceof VarBinaryType varbinary
                        && varbinary.getLength() < VarBinaryType.MAX_LENGTH;
    }

    /** The columns a row-level statement's rows carry, in the order the serializer reads them. */
    private List<Column> requiredColumns() {
        List<SpannerTableSchemaConverter.Column> columns = new ArrayList<>(primaryKeyColumns());
        columns.addAll(rowLevelUpdatedColumns);
        return columns.stream()
                .map(
                        column ->
                                Column.physical(
                                        column.getName(), DataTypes.of(column.getLogicalType())))
                .collect(Collectors.toList());
    }

    private List<SpannerTableSchemaConverter.Column> primaryKeyColumns() {
        List<SpannerTableSchemaConverter.Column> columns = new ArrayList<>();
        for (int index : schema.getPrimaryKeyIndexes()) {
            columns.add(schema.getColumns().get(index));
        }
        return columns;
    }

    @Override
    public DynamicTableSink copy() {
        SpannerDynamicSink copy =
                builder()
                        .schema(schema)
                        .database(database)
                        .table(table)
                        .dialect(dialect)
                        .lengthsEnforced(lengthsEnforced)
                        .writerOptions(writerOptions)
                        .endpoint(endpoint)
                        .emulatorEndpoint(emulatorEndpoint)
                        .serviceAccountKeyFile(serviceAccountKeyFile)
                        .parallelism(parallelism)
                        .clientMetrics(clientMetrics)
                        .openTelemetryTracing(openTelemetryTracing)
                        .build(lineage);
        copy.rowLevelUpdatedColumns = rowLevelUpdatedColumns;
        copy.deleteCondition = deleteCondition;
        return copy;
    }

    @Override
    public String asSummaryString() {
        return "Spanner table sink";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        SpannerDynamicSink that = (SpannerDynamicSink) o;
        return Objects.equals(lineage, that.lineage)
                && schema.equals(that.schema)
                && database.equals(that.database)
                && table.equals(that.table)
                && dialect == that.dialect
                && lengthsEnforced == that.lengthsEnforced
                && writerOptions.equals(that.writerOptions)
                && Objects.equals(endpoint, that.endpoint)
                && Objects.equals(emulatorEndpoint, that.emulatorEndpoint)
                && Objects.equals(serviceAccountKeyFile, that.serviceAccountKeyFile)
                && Objects.equals(parallelism, that.parallelism)
                && clientMetrics.equals(that.clientMetrics)
                && openTelemetryTracing == that.openTelemetryTracing
                && Objects.equals(rowLevelUpdatedColumns, that.rowLevelUpdatedColumns)
                && Objects.equals(deleteCondition, that.deleteCondition);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                schema,
                database,
                table,
                dialect,
                lengthsEnforced,
                writerOptions,
                endpoint,
                emulatorEndpoint,
                serviceAccountKeyFile,
                parallelism,
                clientMetrics,
                openTelemetryTracing,
                rowLevelUpdatedColumns,
                deleteCondition,
                lineage);
    }

    /** Collects values for the immutable sink. */
    public static final class Builder {
        private SpannerTableSchemaConverter schema;
        private DatabaseDestination database;
        private String table;
        private Dialect dialect;
        private boolean lengthsEnforced;
        private SpannerWriterOptions writerOptions;
        @Nullable private String endpoint;
        @Nullable private String emulatorEndpoint;
        @Nullable private String serviceAccountKeyFile;
        @Nullable private Integer parallelism;
        private SpannerClientMetricsConfig clientMetrics = SpannerClientMetricsConfig.unset();
        private boolean openTelemetryTracing;

        private Builder() {}

        public Builder schema(SpannerTableSchemaConverter schema) {
            this.schema = schema;
            return this;
        }

        public Builder database(DatabaseDestination database) {
            this.database = database;
            return this;
        }

        public Builder table(String table) {
            this.table = table;
            return this;
        }

        public Builder dialect(Dialect dialect) {
            this.dialect = dialect;
            return this;
        }

        /** Sets whether Flink trims or pads values to their declared length before the sink. */
        public Builder lengthsEnforced(boolean lengthsEnforced) {
            this.lengthsEnforced = lengthsEnforced;
            return this;
        }

        public Builder writerOptions(SpannerWriterOptions writerOptions) {
            this.writerOptions = writerOptions;
            return this;
        }

        public Builder endpoint(@Nullable String endpoint) {
            this.endpoint = endpoint;
            return this;
        }

        public Builder emulatorEndpoint(@Nullable String emulatorEndpoint) {
            this.emulatorEndpoint = emulatorEndpoint;
            return this;
        }

        public Builder serviceAccountKeyFile(@Nullable String serviceAccountKeyFile) {
            this.serviceAccountKeyFile = serviceAccountKeyFile;
            return this;
        }

        public Builder parallelism(@Nullable Integer parallelism) {
            this.parallelism = parallelism;
            return this;
        }

        public Builder clientMetrics(SpannerClientMetricsConfig clientMetrics) {
            this.clientMetrics = clientMetrics;
            return this;
        }

        public Builder openTelemetryTracing(boolean openTelemetryTracing) {
            this.openTelemetryTracing = openTelemetryTracing;
            return this;
        }

        public SpannerDynamicSink build() {
            return build(null);
        }

        public SpannerDynamicSink build(@Nullable SpannerTableLineage lineage) {
            return new SpannerDynamicSink(this, lineage);
        }
    }
}
