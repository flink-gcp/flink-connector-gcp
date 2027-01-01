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

package io.github.flink.gcp.connector.bigquery.table.source;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.InputFormatProvider;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsLimitPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsProjectionPushDown;
import org.apache.flink.table.connector.source.lookup.FullCachingLookupProvider;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.connector.source.lookup.LookupOptions.LookupCacheType;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.table.FullCacheLookupKeys;
import io.github.flink.gcp.connector.base.table.OptionSetters;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.source.BigQuerySource;
import io.github.flink.gcp.connector.bigquery.source.BigQuerySourceBuilder;
import io.github.flink.gcp.connector.bigquery.source.BigQueryStorageReadSource;
import io.github.flink.gcp.connector.bigquery.source.QueryPriority;
import io.github.flink.gcp.connector.bigquery.table.BigQueryConnectorOptions;
import io.github.flink.gcp.connector.bigquery.table.BigQueryLookupConfig;

import javax.annotation.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * A bounded Table API source mapped onto {@link BigQuerySource}, and a lookup source served only by
 * Flink's full cache, which loads the table through the same read ({@link
 * BigQueryFullCacheInputFormat}).
 *
 * <p>A limit the planner pushes stops each of the scan's read streams at that many rows ({@code
 * docs/adr/0229}), and Flink keeps its own limit above the scan. The planner pushes a limit only
 * onto a scan with no residual predicate above it, and every predicate stays a residual, so a
 * limited scan carries no pushed filter; a scan that has both drops the limit.
 *
 * <p>Built through {@link #builder()} rather than a constructor, for the reason its sibling {@link
 * io.github.flink.gcp.connector.bigquery.table.sink.BigQueryDynamicSink the sink} states: the
 * resolved option families and the planner-applied projection would otherwise form a long
 * positional list of mostly nullable values, repeated by construction, {@link #copy()} and the
 * factory's call site — and a transposition among the adjacent same-typed values compiles.
 */
@Internal
public final class BigQueryDynamicSource
        implements ScanTableSource,
                LookupTableSource,
                SupportsProjectionPushDown,
                SupportsFilterPushDown,
                SupportsLimitPushDown {

    /**
     * The largest pushed limit that is read from one stream. Above it the scan keeps the streams it
     * would otherwise ask for and the limit bounds each: one stream reads serially and must finish
     * within the session's six hours, which a large limit may not.
     */
    private static final long MAX_SINGLE_STREAM_LIMIT = 100_000L;

    private final RowType physicalRowType;
    private final DataType physicalDataType;
    @Nullable private final String lineageTableName;
    @Nullable private final TableDestination table;
    @Nullable private final String query;
    private final String parentProject;
    private final boolean materializeViews;
    @Nullable private final String queryLocation;
    @Nullable private final String queryResultDataset;
    @Nullable private final String queryResultKmsKeyName;
    @Nullable private final QueryPriority queryPriority;
    @Nullable private final Duration reuseQueryResultWithin;
    private final boolean queryOpenTelemetryTracing;
    @Nullable private final String rowRestriction;
    @Nullable private final Instant snapshotTime;
    @Nullable private final Integer maxStreamCount;
    @Nullable private final Integer preferredMinStreamCount;
    @Nullable private final Integer maxRecordsPerFetch;
    @Nullable private final Long maxBytesPerFetch;
    @Nullable private final Integer retryMaxAttempts;
    @Nullable private final String serviceAccountKeyFile;
    @Nullable private final String endpoint;
    @Nullable private final String restEndpoint;
    @Nullable private final String emulatorEndpoint;
    @Nullable private final String emulatorRestEndpoint;
    @Nullable private final Integer parallelism;
    private final BigQueryLookupConfig lookupConfig;

    private DataType producedDataType;
    @Nullable private int[][] projectedFields;
    private BigQueryFilterPushDown.State filterState;
    @Nullable private Long limit;

    private BigQueryDynamicSource(Builder builder) {
        this.physicalDataType = builder.physicalDataType;
        this.lineageTableName = builder.lineageTableName;
        this.producedDataType =
                builder.producedDataType == null ? physicalDataType : builder.producedDataType;
        this.physicalRowType = (RowType) physicalDataType.getLogicalType();
        this.table = builder.table;
        this.query = builder.query;
        this.parentProject = builder.parentProject;
        this.materializeViews = builder.materializeViews;
        this.queryLocation = builder.queryLocation;
        this.queryResultDataset = builder.queryResultDataset;
        this.queryResultKmsKeyName = builder.queryResultKmsKeyName;
        this.queryPriority = builder.queryPriority;
        this.reuseQueryResultWithin = builder.reuseQueryResultWithin;
        this.queryOpenTelemetryTracing = builder.queryOpenTelemetryTracing;
        this.rowRestriction = builder.rowRestriction;
        this.snapshotTime = builder.snapshotTime;
        this.maxStreamCount = builder.maxStreamCount;
        this.preferredMinStreamCount = builder.preferredMinStreamCount;
        this.maxRecordsPerFetch = builder.maxRecordsPerFetch;
        this.maxBytesPerFetch = builder.maxBytesPerFetch;
        this.retryMaxAttempts = builder.retryMaxAttempts;
        this.serviceAccountKeyFile = builder.serviceAccountKeyFile;
        this.endpoint = builder.endpoint;
        this.restEndpoint = builder.restEndpoint;
        this.emulatorEndpoint = builder.emulatorEndpoint;
        this.emulatorRestEndpoint = builder.emulatorRestEndpoint;
        this.parallelism = builder.parallelism;
        this.lookupConfig = builder.lookupConfig;
        this.projectedFields = builder.projectedFields;
        this.filterState = builder.filterState;
        this.limit = builder.limit;
    }

    /**
     * Returns a builder for a source made of fully resolved values.
     *
     * @return the builder
     */
    public static Builder builder() {
        return new Builder();
    }

    @Override
    public ChangelogMode getChangelogMode() {
        return ChangelogMode.insertOnly();
    }

    @Override
    public boolean supportsNestedProjection() {
        // Before Flink 2.4 (FLINK-41766), the planner types a projected nested field as the field
        // is declared, so a NOT NULL field of a nullable ROW would be produced NOT NULL although
        // its ROW may be NULL, and a NULL there fails Flink's NOT NULL enforcer, e.g. for
        // COALESCE(r.a, -1). Such a table reads whole columns until every supported Flink line has
        // the fix (#2050).
        for (LogicalType field : physicalRowType.getChildren()) {
            if (NestedFieldPaths.hasNotNullFieldUnderNullableRow(field)) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void applyProjection(int[][] projectedFields, DataType producedDataType) {
        // The planner's paths are its own plan state; keep a copy.
        int[][] projected = new int[projectedFields.length][];
        for (int i = 0; i < projected.length; i++) {
            projected[i] = projectedFields[i].clone();
        }
        this.projectedFields = projected;
        this.producedDataType = producedDataType;
    }

    @Override
    public SupportsFilterPushDown.Result applyFilters(List<ResolvedExpression> filters) {
        filterState = BigQueryFilterPushDown.translate(physicalRowType, filters, rowRestriction);
        return filterState.result();
    }

    /** Bounds the scan by the limit, which includes any offset the statement skips. */
    @Override
    public void applyLimit(long limit) {
        this.limit = limit;
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) {
        BigQueryStorageReadSource<RowData> source =
                storageReadSource(context.createTypeInformation(producedDataType), false);
        if (lineageTableName != null) {
            source = source.withTableLineage(lineageTableName);
        }
        Long scanLimit = scanLimit();
        if (scanLimit != null) {
            source = source.withStreamRowLimit(scanLimit);
        }
        return SourceProvider.of(source, parallelism);
    }

    /**
     * Flink's full cache, loaded by the scan's own read of the produced columns and indexed by the
     * planner's lookup keys, which may be any top-level field of the produced row of a type whose
     * Java equality is SQL's. No other cache type is served: a lookup without a cache would read
     * BigQuery once per probe row, which neither a read session nor a query is made for.
     */
    @Override
    public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
        if (lookupConfig.getCacheType() != LookupCacheType.FULL) {
            throw new ValidationException(
                    String.format(
                            "A 'bigquery' table is looked up only through Flink's full cache, but"
                                    + " '%s' is %s. Set '%s' = 'FULL' and a reload schedule"
                                    + " through the '%s' options: a lookup per probe row would"
                                    + " create a read session or run a query for every row.",
                            LookupOptions.CACHE_TYPE.key(),
                            lookupConfig.getCacheType(),
                            LookupOptions.CACHE_TYPE.key(),
                            "lookup.full-cache.*"));
        }
        if (table == null) {
            throw new ValidationException(
                    String.format(
                            "A 'bigquery' lookup reads a table, so '%s' cannot be set on a table"
                                    + " used in a lookup join: every load would run the query"
                                    + " again. Write the query's result to a table and look that"
                                    + " up.",
                            BigQueryConnectorOptions.SCAN_QUERY.key()));
        }
        if (materializeViews) {
            throw new ValidationException(
                    String.format(
                            "A 'bigquery' lookup reads a table's storage directly, so '%s' cannot"
                                    + " be true on a table used in a lookup join: a load neither"
                                    + " checks for a view nor materializes one, which every reload"
                                    + " would otherwise repeat. Set it to false for a table, and"
                                    + " write a view's result to a table to look that up.",
                            BigQueryConnectorOptions.SCAN_MATERIALIZE_VIEWS.key()));
        }
        if (snapshotTime != null) {
            throw new ValidationException(
                    String.format(
                            "'%s' cannot be set when '%s' is FULL: every full-cache load reads a"
                                    + " fresh snapshot, and a fixed snapshot time would reload the"
                                    + " same rows until the time leaves the table's time travel"
                                    + " window and the load fails.",
                            BigQueryConnectorOptions.SCAN_SNAPSHOT_TIME.key(),
                            LookupOptions.CACHE_TYPE.key()));
        }
        // The planner passes no key when every equality compares a cast column.
        FullCacheLookupKeys.check(
                (RowType) producedDataType.getLogicalType(),
                context.getKeys(),
                FULL_CACHE_KEY_REQUIREMENT,
                "No equality reached the source as a key; a column compared through a cast, such"
                        + " as one cast to another precision, is not a key.");
        BigQueryStorageReadSource<RowData> load =
                storageReadSource(context.createTypeInformation(producedDataType), true);
        return FullCachingLookupProvider.of(
                InputFormatProvider.of(new BigQueryFullCacheInputFormat(load.getConfig())),
                lookupConfig.createFullReloadTrigger());
    }

    private static final String FULL_CACHE_KEY_REQUIREMENT =
            "A BigQuery lookup with '"
                    + LookupOptions.CACHE_TYPE.key()
                    + "' = 'FULL' requires equality predicates on top-level columns of a type other"
                    + " than FLOAT, DOUBLE, ARRAY, MAP, MULTISET and ROW, whose Flink equality"
                    + " differs from SQL's.";

    /**
     * Returns the read both the scan and a full-cache load run, without the scan's stream row
     * limit.
     *
     * <p>A load differs in three ways. It reads the table as it is, so a snapshot time never
     * reaches it ({@link #getLookupRuntimeProvider} refuses one). It ignores a pushed limit. And it
     * always asks for one stream, because a load is one split that reads its streams one after
     * another ({@link BigQueryFullCacheInputFormat}), where the scan asks for one only under a
     * small limit and otherwise follows {@code scan.max-stream-count} and {@code
     * scan.preferred-min-stream-count}.
     *
     * @param producedType the type of the rows the read produces
     * @param fullCacheLoad whether the read is a {@code FULL} cache's load rather than the scan
     */
    private BigQueryStorageReadSource<RowData> storageReadSource(
            TypeInformation<RowData> producedType, boolean fullCacheLoad) {
        BigQuerySourceBuilder<RowData> builder =
                BigQuerySource.<RowData>builder()
                        .deserializer(
                                new RowDataDeserializationSchema(
                                        physicalRowType, projectedFields, producedType))
                        .selectedFields(selectedFields());
        if (table != null) {
            builder.table(table);
        } else {
            OptionSetters.accept(BigQueryConnectorOptions.SCAN_QUERY.key(), query, builder::query);
        }
        builder.parentProject(parentProject);
        if (materializeViews) {
            builder.materializeViews();
        }
        OptionSetters.accept(
                BigQueryConnectorOptions.SCAN_QUERY_LOCATION.key(),
                queryLocation,
                builder::queryLocation);
        OptionSetters.accept(
                BigQueryConnectorOptions.SCAN_QUERY_RESULT_DATASET.key(),
                queryResultDataset,
                builder::queryResultDataset);
        OptionSetters.accept(
                BigQueryConnectorOptions.SCAN_QUERY_RESULT_KMS_KEY_NAME.key(),
                queryResultKmsKeyName,
                builder::queryResultKmsKeyName);
        OptionSetters.accept(
                BigQueryConnectorOptions.SCAN_QUERY_PRIORITY.key(),
                queryPriority,
                builder::queryPriority);
        OptionSetters.accept(
                BigQueryConnectorOptions.SCAN_REUSE_QUERY_RESULT_WITHIN.key(),
                reuseQueryResultWithin,
                builder::reuseQueryResultWithin);
        if (queryOpenTelemetryTracing) {
            builder.enableQueryOpenTelemetryTracing();
        }
        OptionSetters.accept(
                BigQueryConnectorOptions.SCAN_ROW_RESTRICTION.key(),
                rowRestriction,
                builder::rowRestriction);
        if (filterState.rowRestriction() != null) {
            builder.rowRestriction(combinedRowRestriction(filterState.rowRestriction()));
        }
        if (fullCacheLoad) {
            builder.maxStreamCount(1);
        } else {
            if (snapshotTime != null) {
                builder.snapshotTime(snapshotTime);
            }
            OptionSetters.accept(
                    BigQueryConnectorOptions.SCAN_MAX_STREAM_COUNT.key(),
                    maxStreamCount,
                    builder::maxStreamCount);
            OptionSetters.accept(
                    BigQueryConnectorOptions.SCAN_PREFERRED_MIN_STREAM_COUNT.key(),
                    preferredMinStreamCount,
                    builder::preferredMinStreamCount);
        }
        OptionSetters.accept(
                BigQueryConnectorOptions.SCAN_MAX_RECORDS_PER_FETCH.key(),
                maxRecordsPerFetch,
                builder::maxRecordsPerFetch);
        OptionSetters.accept(
                BigQueryConnectorOptions.SCAN_MAX_BYTES_PER_FETCH.key(),
                maxBytesPerFetch,
                builder::maxBytesPerFetch);
        OptionSetters.accept(
                BigQueryConnectorOptions.SCAN_RETRY_MAX_ATTEMPTS.key(),
                retryMaxAttempts,
                builder::retryMaxAttempts);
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
        Long scanLimit = scanLimit();
        if (!fullCacheLoad && scanLimit != null && scanLimit <= MAX_SINGLE_STREAM_LIMIT) {
            // Refuses the stream counts an unlimited scan would refuse, before they are replaced.
            builder.build();
            // The limit bounds each stream, so every further stream would read it again.
            builder.maxStreamCount(1).preferredMinStreamCount(0);
        }
        return (BigQueryStorageReadSource<RowData>) builder.build();
    }

    /**
     * Returns the limit the scan's streams stop at, or {@code null} for none. A limit beside a
     * pushed filter would stop before a row Flink's residual keeps; the planner never pushes both,
     * and the limit is dropped if it ever did.
     */
    @Nullable
    private Long scanLimit() {
        return filterState.rowRestriction() == null ? limit : null;
    }

    private String combinedRowRestriction(String generated) {
        return BigQueryFilterPushDown.combinedRowRestriction(rowRestriction, generated);
    }

    private List<String> selectedFields() {
        List<String> names = physicalRowType.getFieldNames();
        if (projectedFields == null) {
            return names;
        }
        List<String> selected = NestedFieldPaths.selectedFields(physicalRowType, projectedFields);
        // An empty selected-fields list means "all fields" to BigQuery. Retain one carrier column
        // if a caller supplies an empty projection directly; Flink's planner normally performs
        // this rewrite itself and discards the carrier above the source.
        if (selected.isEmpty()) {
            selected.add(names.get(0));
        }
        return selected;
    }

    @Override
    public DynamicTableSource copy() {
        return builder()
                .physicalDataType(physicalDataType)
                .lineageTableName(lineageTableName)
                .table(table)
                .query(query)
                .parentProject(parentProject)
                .materializeViews(materializeViews)
                .queryLocation(queryLocation)
                .queryResultDataset(queryResultDataset)
                .queryResultKmsKeyName(queryResultKmsKeyName)
                .queryPriority(queryPriority)
                .reuseQueryResultWithin(reuseQueryResultWithin)
                .queryOpenTelemetryTracing(queryOpenTelemetryTracing)
                .rowRestriction(rowRestriction)
                .snapshotTime(snapshotTime)
                .maxStreamCount(maxStreamCount)
                .preferredMinStreamCount(preferredMinStreamCount)
                .maxRecordsPerFetch(maxRecordsPerFetch)
                .maxBytesPerFetch(maxBytesPerFetch)
                .retryMaxAttempts(retryMaxAttempts)
                .serviceAccountKeyFile(serviceAccountKeyFile)
                .endpoint(endpoint)
                .restEndpoint(restEndpoint)
                .emulatorEndpoint(emulatorEndpoint)
                .emulatorRestEndpoint(emulatorRestEndpoint)
                .parallelism(parallelism)
                .lookupConfig(lookupConfig)
                .producedDataType(producedDataType)
                .projectedFields(projectedFields)
                .filterState(filterState)
                .limit(limit)
                .build();
    }

    @Override
    public String asSummaryString() {
        return "BigQuery table source";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        BigQueryDynamicSource that = (BigQueryDynamicSource) o;
        return materializeViews == that.materializeViews
                && Objects.equals(lineageTableName, that.lineageTableName)
                && physicalRowType.equals(that.physicalRowType)
                && Objects.equals(table, that.table)
                && Objects.equals(query, that.query)
                && parentProject.equals(that.parentProject)
                && Objects.equals(queryLocation, that.queryLocation)
                && Objects.equals(queryResultDataset, that.queryResultDataset)
                && Objects.equals(queryResultKmsKeyName, that.queryResultKmsKeyName)
                && queryPriority == that.queryPriority
                && Objects.equals(reuseQueryResultWithin, that.reuseQueryResultWithin)
                && queryOpenTelemetryTracing == that.queryOpenTelemetryTracing
                && Objects.equals(rowRestriction, that.rowRestriction)
                && Objects.equals(snapshotTime, that.snapshotTime)
                && Objects.equals(maxStreamCount, that.maxStreamCount)
                && Objects.equals(preferredMinStreamCount, that.preferredMinStreamCount)
                && Objects.equals(maxRecordsPerFetch, that.maxRecordsPerFetch)
                && Objects.equals(maxBytesPerFetch, that.maxBytesPerFetch)
                && Objects.equals(retryMaxAttempts, that.retryMaxAttempts)
                && Objects.equals(serviceAccountKeyFile, that.serviceAccountKeyFile)
                && Objects.equals(endpoint, that.endpoint)
                && Objects.equals(restEndpoint, that.restEndpoint)
                && Objects.equals(emulatorEndpoint, that.emulatorEndpoint)
                && Objects.equals(emulatorRestEndpoint, that.emulatorRestEndpoint)
                && Objects.equals(parallelism, that.parallelism)
                && lookupConfig.equals(that.lookupConfig)
                && producedDataType.equals(that.producedDataType)
                && Arrays.deepEquals(projectedFields, that.projectedFields)
                && filterState.equals(that.filterState)
                && Objects.equals(limit, that.limit);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                physicalRowType,
                lineageTableName,
                table,
                query,
                parentProject,
                materializeViews,
                queryLocation,
                queryResultDataset,
                queryResultKmsKeyName,
                queryPriority,
                reuseQueryResultWithin,
                queryOpenTelemetryTracing,
                rowRestriction,
                snapshotTime,
                maxStreamCount,
                preferredMinStreamCount,
                maxRecordsPerFetch,
                maxBytesPerFetch,
                retryMaxAttempts,
                serviceAccountKeyFile,
                endpoint,
                restEndpoint,
                emulatorEndpoint,
                emulatorRestEndpoint,
                parallelism,
                lookupConfig,
                producedDataType,
                Arrays.deepHashCode(projectedFields),
                filterState,
                limit);
    }

    /**
     * Collects the source's fully resolved values.
     *
     * <p>Every <em>optional</em> setter takes {@code null} to mean "leave the connector's own
     * default alone", which is exactly what {@code config.getOptional(...).orElse(null)} hands the
     * factory, so an absent DDL option needs no branch on the way here.
     *
     * <p>Three values are not of that kind, and {@link #build()} is where each is checked rather
     * than the setter, so a caller may set them in any order. {@link #physicalDataType(DataType)}
     * and {@link #parentProject(String)} are required. {@link #table(TableDestination)} and {@link
     * #query(String)} are <b>alternatives</b>, not optional values: {@code null} there does not
     * select a default, it says the other one decides what is read, and exactly one of them must.
     */
    @Internal
    public static final class Builder {

        private DataType physicalDataType;
        @Nullable private String lineageTableName;
        @Nullable private TableDestination table;
        @Nullable private String query;
        private String parentProject;
        private boolean materializeViews;
        @Nullable private String queryLocation;
        @Nullable private String queryResultDataset;
        @Nullable private String queryResultKmsKeyName;
        @Nullable private QueryPriority queryPriority;
        @Nullable private Duration reuseQueryResultWithin;
        private boolean queryOpenTelemetryTracing;
        @Nullable private String rowRestriction;
        @Nullable private Instant snapshotTime;
        @Nullable private Integer maxStreamCount;
        @Nullable private Integer preferredMinStreamCount;
        @Nullable private Integer maxRecordsPerFetch;
        @Nullable private Long maxBytesPerFetch;
        @Nullable private Integer retryMaxAttempts;
        @Nullable private String serviceAccountKeyFile;
        @Nullable private String endpoint;
        @Nullable private String restEndpoint;
        @Nullable private String emulatorEndpoint;
        @Nullable private String emulatorRestEndpoint;
        @Nullable private Integer parallelism;
        @Nullable private BigQueryLookupConfig lookupConfig;
        @Nullable private DataType producedDataType;
        @Nullable private int[][] projectedFields;
        private BigQueryFilterPushDown.State filterState = BigQueryFilterPushDown.State.empty();
        @Nullable private Long limit;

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
         * Sets the table being read, or {@code null} when a query decides it.
         *
         * @param table the table, or {@code null}
         * @return this builder
         */
        public Builder table(@Nullable TableDestination table) {
            this.table = table;
            return this;
        }

        /**
         * Sets the query whose result is read, or {@code null} when a table is named directly.
         *
         * @param query the query, or {@code null}
         * @return this builder
         */
        public Builder query(@Nullable String query) {
            this.query = query;
            return this;
        }

        /**
         * Sets the project the query job and the read session are billed to. Required.
         *
         * @param parentProject the project
         * @return this builder
         */
        public Builder parentProject(String parentProject) {
            this.parentProject = parentProject;
            return this;
        }

        /** Sets whether a name that turns out to be a view is read by materializing it. */
        public Builder materializeViews(boolean materializeViews) {
            this.materializeViews = materializeViews;
            return this;
        }

        /**
         * Sets the location the query job runs in, or {@code null} for a source that runs none.
         *
         * @param queryLocation the location, or {@code null}
         * @return this builder
         */
        public Builder queryLocation(@Nullable String queryLocation) {
            this.queryLocation = queryLocation;
            return this;
        }

        /**
         * Sets the dataset the query's result is written to, or {@code null} for BigQuery's own
         * anonymous dataset.
         *
         * @param queryResultDataset the dataset, or {@code null}
         * @return this builder
         */
        public Builder queryResultDataset(@Nullable String queryResultDataset) {
            this.queryResultDataset = queryResultDataset;
            return this;
        }

        /**
         * Sets the Cloud KMS key that encrypts the query's result, or {@code null} for the default
         * encryption.
         *
         * @param queryResultKmsKeyName the key's resource name, or {@code null}
         * @return this builder
         */
        public Builder queryResultKmsKeyName(@Nullable String queryResultKmsKeyName) {
            this.queryResultKmsKeyName = queryResultKmsKeyName;
            return this;
        }

        /**
         * Sets the priority the query job runs at, or {@code null} for the default.
         *
         * @param queryPriority the priority, or {@code null}
         * @return this builder
         */
        public Builder queryPriority(@Nullable QueryPriority queryPriority) {
            this.queryPriority = queryPriority;
            return this;
        }

        /**
         * Sets how long a re-planned job may reuse a previous attempt's query job, or {@code null}
         * to reuse nothing.
         *
         * @param reuseQueryResultWithin the window, or {@code null}
         * @return this builder
         */
        public Builder reuseQueryResultWithin(@Nullable Duration reuseQueryResultWithin) {
            this.reuseQueryResultWithin = reuseQueryResultWithin;
            return this;
        }

        /**
         * Sets whether the client library records OpenTelemetry spans for the REST calls that run
         * the source's query into the JobManager's global instance. Off when not set.
         *
         * @param queryOpenTelemetryTracing whether tracing is on
         * @return this builder
         */
        public Builder queryOpenTelemetryTracing(boolean queryOpenTelemetryTracing) {
            this.queryOpenTelemetryTracing = queryOpenTelemetryTracing;
            return this;
        }

        /**
         * Sets the server-side row filter, or {@code null} for no filter.
         *
         * @param rowRestriction the filter, or {@code null}
         * @return this builder
         */
        public Builder rowRestriction(@Nullable String rowRestriction) {
            this.rowRestriction = rowRestriction;
            return this;
        }

        /**
         * Sets the instant the table is read as of, or {@code null} for its current contents.
         *
         * @param snapshotTime the instant, or {@code null}
         * @return this builder
         */
        public Builder snapshotTime(@Nullable Instant snapshotTime) {
            this.snapshotTime = snapshotTime;
            return this;
        }

        /**
         * Sets the upper bound on read streams, or {@code null} to leave it at the connector's
         * default.
         *
         * @param maxStreamCount the bound, or {@code null}
         * @return this builder
         */
        public Builder maxStreamCount(@Nullable Integer maxStreamCount) {
            this.maxStreamCount = maxStreamCount;
            return this;
        }

        /**
         * Sets the preferred lower bound on read streams, or {@code null} to leave it at the
         * connector's default.
         *
         * @param preferredMinStreamCount the bound, or {@code null}
         * @return this builder
         */
        public Builder preferredMinStreamCount(@Nullable Integer preferredMinStreamCount) {
            this.preferredMinStreamCount = preferredMinStreamCount;
            return this;
        }

        /**
         * Sets the most rows one fetch hands to the task thread, or {@code null} to leave it at the
         * connector's default.
         *
         * @param maxRecordsPerFetch the bound, or {@code null}
         * @return this builder
         */
        public Builder maxRecordsPerFetch(@Nullable Integer maxRecordsPerFetch) {
            this.maxRecordsPerFetch = maxRecordsPerFetch;
            return this;
        }

        /**
         * Sets the target serialized Avro bytes one fetch hands to the task thread, or {@code null}
         * to leave it at the connector's default.
         *
         * @param maxBytesPerFetch the target, or {@code null}
         * @return this builder
         */
        public Builder maxBytesPerFetch(@Nullable Long maxBytesPerFetch) {
            this.maxBytesPerFetch = maxBytesPerFetch;
            return this;
        }

        /**
         * Sets how many attempts a read stream makes, or {@code null} to leave it at the
         * connector's default.
         *
         * @param retryMaxAttempts the attempts, or {@code null}
         * @return this builder
         */
        public Builder retryMaxAttempts(@Nullable Integer retryMaxAttempts) {
            this.retryMaxAttempts = retryMaxAttempts;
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
         * Sets the source parallelism, or {@code null} for the planner's own.
         *
         * @param parallelism the parallelism, or {@code null}
         * @return this builder
         */
        public Builder parallelism(@Nullable Integer parallelism) {
            this.parallelism = parallelism;
            return this;
        }

        /**
         * Sets the lookup options, or {@code null} for Flink's defaults, under which a lookup join
         * is refused.
         *
         * @param lookupConfig the lookup options, or {@code null}
         * @return this builder
         */
        public Builder lookupConfig(@Nullable BigQueryLookupConfig lookupConfig) {
            this.lookupConfig = lookupConfig;
            return this;
        }

        /**
         * Restores the produced type when a source is copied, or {@code null} to derive it from the
         * physical one as an uncopied source does.
         */
        Builder producedDataType(@Nullable DataType producedDataType) {
            this.producedDataType = producedDataType;
            return this;
        }

        /** Restores the applied projection when a source is copied. */
        Builder projectedFields(@Nullable int[][] projectedFields) {
            // Copies share the immutable path arrays, which applyProjection never mutates.
            this.projectedFields = projectedFields == null ? null : projectedFields.clone();
            return this;
        }

        /** Restores the applied filters when a source is copied. */
        Builder filterState(BigQueryFilterPushDown.State filterState) {
            this.filterState = filterState;
            return this;
        }

        /** Restores the applied limit when a source is copied. */
        Builder limit(@Nullable Long limit) {
            this.limit = limit;
            return this;
        }

        /**
         * Builds the source.
         *
         * @return the source
         */
        public BigQueryDynamicSource build() {
            Preconditions.checkNotNull(physicalDataType, "physicalDataType must not be null");
            Preconditions.checkArgument(
                    (table == null) != (query == null),
                    "exactly one of table and query must be set");
            Preconditions.checkNotNull(parentProject, "parentProject must not be null");
            if (lookupConfig == null) {
                lookupConfig = BigQueryLookupConfig.from(new Configuration());
            }
            return new BigQueryDynamicSource(this);
        }
    }
}
