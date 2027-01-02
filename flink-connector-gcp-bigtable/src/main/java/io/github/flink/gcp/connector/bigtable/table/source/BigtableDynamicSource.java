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

package io.github.flink.gcp.connector.bigtable.table.source;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.InputFormatProvider;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsProjectionPushDown;
import org.apache.flink.table.connector.source.lookup.AsyncLookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.FullCachingLookupProvider;
import org.apache.flink.table.connector.source.lookup.LookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.LookupOptions.LookupCacheType;
import org.apache.flink.table.connector.source.lookup.PartialCachingAsyncLookupProvider;
import org.apache.flink.table.connector.source.lookup.PartialCachingLookupProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.functions.AsyncLookupFunction;
import org.apache.flink.table.functions.LookupFunction;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Preconditions;

import com.google.cloud.bigtable.data.v2.models.Filters;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.table.LookupKeyFilter;
import io.github.flink.gcp.connector.base.table.OptionSetters;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigtable.BigtableDataClients;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;
import io.github.flink.gcp.connector.bigtable.RowRanges;
import io.github.flink.gcp.connector.bigtable.source.BigtableSource;
import io.github.flink.gcp.connector.bigtable.source.BigtableSourceBuilder;
import io.github.flink.gcp.connector.bigtable.source.readrows.BigtableScanSource;
import io.github.flink.gcp.connector.bigtable.table.BigtableConnectorOptions;
import io.github.flink.gcp.connector.bigtable.table.BigtableLookupConfig;
import io.github.flink.gcp.connector.bigtable.table.BigtableTableSchema;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * The {@code bigtable} table source: a bounded scan over the DataStream {@link BigtableSource} and
 * row-key point lookups through Bigtable's data client.
 *
 * <p>Deliberately takes no {@code ReadableConfig}, for the reason {@code BigtableDynamicSink}
 * records: a DDL option becomes a value in the factory and nowhere else.
 *
 * <p><b>Projection pushdown is top-level family pruning, served server-side.</b> Nested projection
 * is not supported, so a projection retains whole columns: the row key or whole column families.
 * The retained families become a family filter — unread families never leave the server — and a
 * projection retaining <em>no</em> family becomes the keys-only chain {@link
 * FamilyProjectionFilter} builds, because Bigtable has no row without a cell. The filter is applied
 * whether or not a projection was pushed: an unprojected scan retains every declared family, which
 * keeps families the physical table has but the DDL does not declare off the wire, and makes the
 * documented failure mode — a filter naming a column family the table lacks fails the read with
 * {@code NOT_FOUND} — the same in both cases. A read that retains a family starts the filter with
 * {@code cellsPerColumn(1)}: the converter decodes only the latest version of each cell, so the
 * server sends only that version.
 *
 * <p><b>Filter pushdown is exact for safe row-key predicates and best-effort for cells.</b> Exact
 * row-key ranges are intersected with the configured range union and need no residual operation. A
 * positive family or qualifier predicate can reject rows that lack the named cell server-side, but
 * the SQL expression remains for Flink to evaluate because the Bigtable filter does not compare the
 * decoded value.
 *
 * <p>The source reports the produced type it was handed, never {@code toPhysicalRowDataType()}:
 * after a projection the two differ, and the runtime rows are built to the projected shape.
 */
@Internal
public final class BigtableDynamicSource
        implements ScanTableSource,
                LookupTableSource,
                SupportsProjectionPushDown,
                SupportsFilterPushDown {

    private final BigtableTableSchema schema;
    private final BigtableReadTarget target;
    @Nullable private final String lineageTableName;
    private final String nullStringLiteral;
    private final TrailingBytes trailingBytes;
    @Nullable private final String appProfileId;
    @Nullable private final Integer maxRowsPerFetch;
    @Nullable private final Long maxBytesPerFetch;
    @Nullable private final String serviceAccountKeyFile;
    private final List<ByteString> prefixes;
    @Nullable private final ByteString rangeStartClosed;
    @Nullable private final ByteString rangeEndOpen;
    private final List<ByteStringRange> rowRanges;
    @Nullable private final String endpoint;
    @Nullable private final String emulatorEndpoint;

    /**
     * The two client-metrics options as the DDL set them, {@code null} where it did not: an unset
     * option calls no builder setter, so the builder's own default applies (ADR-0139).
     */
    @Nullable private final Boolean exportClientMetricsToFlink;

    @Nullable private final Boolean exportClientMetricsToCloudMonitoring;

    private final boolean openTelemetryTracing;
    @Nullable private final Integer parallelism;
    private final BigtableLookupConfig lookupOptions;

    // The projection state, mutated by applyProjection and carried by copy() through the builder.
    private DataType producedDataType;
    @Nullable private int[] projectedFields;
    private BigtableFilterPushDown.State filterState;

    private BigtableDynamicSource(Builder builder) {
        this.lineageTableName = builder.lineageTableName;
        this.schema = Preconditions.checkNotNull(builder.schema, "schema must not be null");
        this.target = Preconditions.checkNotNull(builder.target, "target must not be null");
        this.nullStringLiteral =
                Preconditions.checkNotNull(
                        builder.nullStringLiteral, "nullStringLiteral must not be null");
        this.trailingBytes =
                Preconditions.checkNotNull(builder.trailingBytes, "trailingBytes must not be null");
        this.appProfileId = builder.appProfileId;
        this.maxRowsPerFetch = builder.maxRowsPerFetch;
        this.maxBytesPerFetch = builder.maxBytesPerFetch;
        this.serviceAccountKeyFile = builder.serviceAccountKeyFile;
        this.prefixes = builder.prefixes;
        this.rangeStartClosed = builder.rangeStartClosed;
        this.rangeEndOpen = builder.rangeEndOpen;
        this.rowRanges = builder.rowRanges;
        this.endpoint = builder.endpoint;
        this.emulatorEndpoint = builder.emulatorEndpoint;
        this.exportClientMetricsToFlink = builder.exportClientMetricsToFlink;
        this.exportClientMetricsToCloudMonitoring = builder.exportClientMetricsToCloudMonitoring;
        this.openTelemetryTracing = builder.openTelemetryTracing;
        this.parallelism = builder.parallelism;
        this.lookupOptions =
                Preconditions.checkNotNull(builder.lookupOptions, "lookupOptions must not be null");
        this.producedDataType =
                Preconditions.checkNotNull(
                        builder.producedDataType, "producedDataType must not be null");
        this.projectedFields = builder.projectedFields;
        this.filterState =
                Preconditions.checkNotNull(builder.filterState, "filterState must not be null");
    }

    /**
     * Returns a builder for this source.
     *
     * @return a builder with nothing set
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
        // A retained family always reads as its full declared ROW. Qualifier-level pruning is a
        // filter Bigtable could serve, but a nested projection also reshapes the produced ROW
        // type, which the converter would then have to mirror; deferred until asked for.
        return false;
    }

    @Override
    public void applyProjection(int[][] projectedFields, DataType producedDataType) {
        // With nested projection unsupported, every inner array has length one and names a
        // top-level physical column.
        int[] fields = new int[projectedFields.length];
        for (int i = 0; i < projectedFields.length; i++) {
            fields[i] = projectedFields[i][0];
        }
        this.projectedFields = fields;
        this.producedDataType = producedDataType;
    }

    @Override
    public SupportsFilterPushDown.Result applyFilters(List<ResolvedExpression> filters) {
        filterState = BigtableFilterPushDown.translate(schema, filters, trailingBytes);
        return filterState.result();
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) {
        return scanRuntimeProvider(context);
    }

    private ScanRuntimeProvider scanRuntimeProvider(DynamicTableSource.Context context) {
        // The InternalTypeInfo the planner would have built, reached through a PublicEvolving
        // interface — what keeps flink-table-runtime off this module's dependencies.
        TypeInformation<RowData> producedTypeInfo = context.createTypeInformation(producedDataType);
        RowToRowDataConverter converter =
                new RowToRowDataConverter(
                        schema, projectedFields, cellNullLiteral(), trailingBytes);
        List<ByteStringRange> ranges = readRanges();
        BigtableSourceBuilder<RowData> builder =
                BigtableSource.<RowData>builder()
                        .deserializer(new RowDataDeserializationSchema(converter, producedTypeInfo))
                        .filter(readFilter(ranges.isEmpty()));
        if (target.isMaterializedView()) {
            builder.materializedView(
                    target.getProject(), target.getInstance(), target.getMaterializedViewId());
        } else {
            builder.table(target.getTable());
            OptionSetters.accept(
                    BigtableConnectorOptions.AUTHORIZED_VIEW_ID.key(),
                    target.getAuthorizedViewId(),
                    builder::authorizedViewId);
        }
        // No range means "the whole table" to the DataStream builder. An empty SQL
        // intersection instead scans the configured bounds through a block filter.
        List<ByteStringRange> runtimeRanges = ranges.isEmpty() ? configuredRanges() : ranges;
        for (ByteStringRange range : runtimeRanges) {
            builder.rowRange(range);
        }
        if (appProfileId != null) {
            builder.appProfileId(appProfileId);
        }
        OptionSetters.accept(
                BigtableConnectorOptions.SCAN_MAX_ROWS_PER_FETCH.key(),
                maxRowsPerFetch,
                builder::maxRowsPerFetch);
        OptionSetters.accept(
                BigtableConnectorOptions.SCAN_MAX_BYTES_PER_FETCH.key(),
                maxBytesPerFetch,
                builder::maxBytesPerFetch);
        if (serviceAccountKeyFile != null) {
            builder.serviceAccountKeyFile(serviceAccountKeyFile);
        }
        if (endpoint != null) {
            builder.endpoint(endpoint);
        }
        if (emulatorEndpoint != null) {
            builder.emulatorEndpoint(emulatorEndpoint);
        }
        OptionSetters.accept(
                BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_FLINK.key(),
                exportClientMetricsToFlink,
                builder::exportClientMetricsToFlink);
        OptionSetters.accept(
                BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_CLOUD_MONITORING.key(),
                exportClientMetricsToCloudMonitoring,
                builder::exportClientMetricsToCloudMonitoring);
        if (openTelemetryTracing) {
            builder.enableOpenTelemetryTracing();
        }
        BigtableScanSource<RowData> source = (BigtableScanSource<RowData>) builder.build();
        if (lineageTableName != null) {
            source = source.withTableLineage(lineageTableName);
        }
        return SourceProvider.of(source, parallelism);
    }

    @Override
    public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
        LookupKeyFilter equalityKeys = lookupKeys(context);
        List<ByteStringRange> ranges = readRanges();
        Filters.Filter filter = readFilter(ranges.isEmpty());
        if (lookupOptions.getCacheType() == LookupCacheType.FULL) {
            if (equalityKeys.hasAdditionalKeys()) {
                throw new ValidationException(
                        "Bigtable ROW lookup keys support NONE and PARTIAL caches; FULL requires only the row-key column.");
            }
            return FullCachingLookupProvider.of(
                    InputFormatProvider.of(
                            new BigtableFullCacheInputFormat(
                                    target,
                                    schema,
                                    projectedFields,
                                    cellNullLiteral(),
                                    trailingBytes,
                                    filter,
                                    ranges,
                                    appProfileId,
                                    serviceAccountKeyFile,
                                    endpoint,
                                    emulatorEndpoint,
                                    null,
                                    lookupExportsToCloudMonitoring(),
                                    lookupTracing()),
                            1),
                    lookupOptions.createFullReloadTrigger());
        }
        if (lookupOptions.isAsync()) {
            AsyncLookupFunction function =
                    equalityKeys.wrap(
                            new BigtableRowDataAsyncLookupFunction(
                                    target,
                                    schema,
                                    projectedFields,
                                    cellNullLiteral(),
                                    trailingBytes,
                                    filter,
                                    ranges,
                                    appProfileId,
                                    serviceAccountKeyFile,
                                    endpoint,
                                    emulatorEndpoint,
                                    lookupExportsToFlink(),
                                    lookupExportsToCloudMonitoring(),
                                    lookupTracing(),
                                    lookupOptions.getMaxRetries()));
            return lookupOptions.getCacheType() == LookupCacheType.PARTIAL
                    ? PartialCachingAsyncLookupProvider.of(
                            function, equalityKeys.wrap(lookupOptions.createPartialCache()))
                    : AsyncLookupFunctionProvider.of(function);
        }
        LookupFunction function =
                equalityKeys.wrap(
                        new BigtableRowDataLookupFunction(
                                target,
                                schema,
                                projectedFields,
                                cellNullLiteral(),
                                trailingBytes,
                                filter,
                                ranges,
                                appProfileId,
                                serviceAccountKeyFile,
                                endpoint,
                                emulatorEndpoint,
                                lookupExportsToFlink(),
                                lookupExportsToCloudMonitoring(),
                                lookupTracing(),
                                lookupOptions.getMaxRetries()));
        return lookupOptions.getCacheType() == LookupCacheType.PARTIAL
                ? PartialCachingLookupProvider.of(
                        function, equalityKeys.wrap(lookupOptions.createPartialCache()))
                : LookupFunctionProvider.of(function);
    }

    /**
     * The Flink choice for a lookup, which has no builder of its own to hold the default: an unset
     * option resolves to the one the builders start from.
     */
    private boolean lookupExportsToFlink() {
        return exportClientMetricsToFlink != null
                ? exportClientMetricsToFlink
                : BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK;
    }

    /** The tracing choice for a lookup, as its runtime takes it. */
    @Nullable
    private OpenTelemetrySupplier lookupTracing() {
        return openTelemetryTracing ? OpenTelemetrySupplier.global() : null;
    }

    /** The Cloud Monitoring choice for a lookup, resolved as {@link #lookupExportsToFlink()} is. */
    private boolean lookupExportsToCloudMonitoring() {
        return exportClientMetricsToCloudMonitoring != null
                ? exportClientMetricsToCloudMonitoring
                : BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_CLOUD_MONITORING;
    }

    private LookupKeyFilter lookupKeys(LookupContext context) {
        return LookupKeyFilter.of(
                (RowType) producedDataType.getLogicalType(),
                context.getKeys(),
                projectedFields,
                new int[] {schema.getRowKeyIndex()},
                true,
                lookupKeyException().getMessage());
    }

    private List<ByteStringRange> configuredRanges() {
        List<ByteStringRange> ranges = new ArrayList<>();
        ranges.addAll(rowRanges);
        for (ByteString prefix : prefixes) {
            ranges.add(ByteStringRange.prefix(prefix));
        }
        if (rangeStartClosed != null || rangeEndOpen != null) {
            ByteStringRange range = ByteStringRange.unbounded();
            if (rangeStartClosed != null) {
                range.startClosed(rangeStartClosed);
            }
            if (rangeEndOpen != null) {
                range.endOpen(rangeEndOpen);
            }
            ranges.add(range);
        }
        if (ranges.isEmpty()) {
            ranges.add(ByteStringRange.unbounded());
        }
        return RowRanges.coalesce(ranges);
    }

    /** Returns the configured range union intersected with every exact row-key predicate. */
    private List<ByteStringRange> readRanges() {
        List<ByteStringRange> configured = configuredRanges();
        List<ByteStringRange> pushed = filterState.rowKeyRanges();
        return pushed == null ? configured : RowRanges.intersect(configured, pushed);
    }

    /**
     * Preserves the projection while a best-effort predicate decides row membership, behind a
     * latest-version limit whenever a family is read.
     *
     * <p>The converter decodes only the latest version of each cell, so {@code cellsPerColumn(1)}
     * as the chain's first link spares the server sending the versions it would discard. As the
     * first link, it also makes the predicate test the same version SQL sees. The keys-only chain
     * already returns one stripped cell per row, so it takes no limit.
     */
    private Filters.Filter readFilter(boolean noRows) {
        if (noRows) {
            return Filters.FILTERS.block();
        }
        List<String> families = retainedFamilies();
        Filters.Filter projection = FamilyProjectionFilter.of(families);
        Filters.Filter predicate = filterState.cellPredicate();
        Filters.Filter read =
                predicate == null
                        ? projection
                        : Filters.FILTERS.condition(predicate).then(projection);
        return families.isEmpty()
                ? read
                : Filters.FILTERS
                        .chain()
                        .filter(Filters.FILTERS.limit().cellsPerColumn(1))
                        .filter(read);
    }

    private ValidationException lookupKeyException() {
        return new ValidationException(
                String.format(
                        "A 'bigtable' lookup must use equality on its row-key column '%s'. No"
                                + " other column identifies a Bigtable row.",
                        schema.getRowKeyName()));
    }

    /** The declared families the projection retains, in DDL order; all of them unprojected. */
    private List<String> retainedFamilies() {
        List<String> names = new ArrayList<>();
        for (BigtableTableSchema.Family family : schema.getFamilies()) {
            if (projectedFields == null || contains(projectedFields, family.getIndex())) {
                names.add(family.getName());
            }
        }
        return names;
    }

    private static boolean contains(int[] fields, int index) {
        for (int field : fields) {
            if (field == index) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns the literal a character-string cell reads as {@code NULL} by, or {@code null} for a
     * materialized view: a view's cells follow no null convention, so its empty cell and a cell
     * holding the literal are values, and only a qualifier with no cell is {@code NULL}. A {@code
     * null} also has {@link RowToRowDataConverter} skip each view row's marker cell, so this is the
     * one place a converter learns it reads a view, and every path (scan, both lookups, the {@code
     * FULL} load) takes its literal from here.
     */
    @Nullable
    private String cellNullLiteral() {
        return target.isMaterializedView() ? null : nullStringLiteral;
    }

    @Override
    public DynamicTableSource copy() {
        return builder()
                .schema(schema)
                .target(target)
                .lineageTableName(lineageTableName)
                .nullStringLiteral(nullStringLiteral)
                .trailingBytes(trailingBytes)
                .appProfileId(appProfileId)
                .maxRowsPerFetch(maxRowsPerFetch)
                .maxBytesPerFetch(maxBytesPerFetch)
                .serviceAccountKeyFile(serviceAccountKeyFile)
                .prefixes(prefixes)
                .rangeStartClosed(rangeStartClosed)
                .rangeEndOpen(rangeEndOpen)
                .rowRanges(rowRanges)
                .endpoint(endpoint)
                .emulatorEndpoint(emulatorEndpoint)
                .exportClientMetricsToFlink(exportClientMetricsToFlink)
                .exportClientMetricsToCloudMonitoring(exportClientMetricsToCloudMonitoring)
                .openTelemetryTracing(openTelemetryTracing)
                .parallelism(parallelism)
                .lookupOptions(lookupOptions)
                .producedDataType(producedDataType)
                .projectedFields(projectedFields)
                .filterState(filterState)
                .build();
    }

    @Override
    public String asSummaryString() {
        return "Bigtable table source";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        BigtableDynamicSource that = (BigtableDynamicSource) o;
        return schema.equals(that.schema)
                && target.equals(that.target)
                && Objects.equals(lineageTableName, that.lineageTableName)
                && nullStringLiteral.equals(that.nullStringLiteral)
                && trailingBytes == that.trailingBytes
                && Objects.equals(appProfileId, that.appProfileId)
                && Objects.equals(maxRowsPerFetch, that.maxRowsPerFetch)
                && Objects.equals(maxBytesPerFetch, that.maxBytesPerFetch)
                && Objects.equals(serviceAccountKeyFile, that.serviceAccountKeyFile)
                && prefixes.equals(that.prefixes)
                && Objects.equals(rangeStartClosed, that.rangeStartClosed)
                && Objects.equals(rangeEndOpen, that.rangeEndOpen)
                && rowRanges.equals(that.rowRanges)
                && Objects.equals(endpoint, that.endpoint)
                && Objects.equals(emulatorEndpoint, that.emulatorEndpoint)
                && Objects.equals(exportClientMetricsToFlink, that.exportClientMetricsToFlink)
                && Objects.equals(
                        exportClientMetricsToCloudMonitoring,
                        that.exportClientMetricsToCloudMonitoring)
                && openTelemetryTracing == that.openTelemetryTracing
                && Objects.equals(parallelism, that.parallelism)
                && lookupOptions.equals(that.lookupOptions)
                && producedDataType.equals(that.producedDataType)
                && Arrays.equals(projectedFields, that.projectedFields)
                && filterState.equals(that.filterState);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                schema,
                target,
                lineageTableName,
                nullStringLiteral,
                trailingBytes,
                appProfileId,
                maxRowsPerFetch,
                maxBytesPerFetch,
                serviceAccountKeyFile,
                prefixes,
                rangeStartClosed,
                rangeEndOpen,
                rowRanges,
                endpoint,
                emulatorEndpoint,
                exportClientMetricsToFlink,
                exportClientMetricsToCloudMonitoring,
                openTelemetryTracing,
                parallelism,
                lookupOptions,
                producedDataType,
                filterState,
                Arrays.hashCode(projectedFields));
    }

    /** Collects the source's values, so no caller has to keep a positional list in order. */
    public static final class Builder {

        private BigtableTableSchema schema;
        private BigtableReadTarget target;
        private String nullStringLiteral;
        private TrailingBytes trailingBytes;
        @Nullable private String appProfileId;
        @Nullable private Integer maxRowsPerFetch;
        @Nullable private Long maxBytesPerFetch;
        @Nullable private String serviceAccountKeyFile;
        private List<ByteString> prefixes = Collections.emptyList();
        @Nullable private ByteString rangeStartClosed;
        @Nullable private ByteString rangeEndOpen;
        private List<ByteStringRange> rowRanges = Collections.emptyList();
        @Nullable private String endpoint;
        @Nullable private String emulatorEndpoint;
        @Nullable private Boolean exportClientMetricsToFlink;
        @Nullable private Boolean exportClientMetricsToCloudMonitoring;
        private boolean openTelemetryTracing;
        @Nullable private Integer parallelism;
        private BigtableLookupConfig lookupOptions;
        private DataType producedDataType;
        @Nullable private int[] projectedFields;
        private BigtableFilterPushDown.State filterState = BigtableFilterPushDown.State.empty();

        @Nullable private String lineageTableName;

        private Builder() {}

        /**
         * Sets the catalog identifier supplied by the Table factory, or null for direct
         * construction.
         */
        public Builder lineageTableName(@Nullable String logicalName) {
            this.lineageTableName = logicalName;
            return this;
        }

        /**
         * @param schema the table's parsed DDL model
         * @return this builder
         */
        public Builder schema(BigtableTableSchema schema) {
            this.schema = schema;
            return this;
        }

        /**
         * @param target the table, the table through one of its authorized views, or the
         *     materialized view every scan and lookup reads
         * @return this builder
         */
        public Builder target(BigtableReadTarget target) {
            this.target = target;
            return this;
        }

        /**
         * @param nullStringLiteral the cell value standing for a null character string
         * @return this builder
         */
        public Builder nullStringLiteral(String nullStringLiteral) {
            this.nullStringLiteral = nullStringLiteral;
            return this;
        }

        /**
         * @param trailingBytes what a fixed-width decode does with bytes past the declared layout
         * @return this builder
         */
        public Builder trailingBytes(TrailingBytes trailingBytes) {
            this.trailingBytes = trailingBytes;
            return this;
        }

        /**
         * @param appProfileId the app profile the scan reads under, or {@code null}
         * @return this builder
         */
        public Builder appProfileId(@Nullable String appProfileId) {
            this.appProfileId = appProfileId;
            return this;
        }

        /**
         * @param maxRowsPerFetch the maximum input rows per fetch, or {@code null} for the source
         *     default
         * @return this builder
         */
        public Builder maxRowsPerFetch(@Nullable Integer maxRowsPerFetch) {
            this.maxRowsPerFetch = maxRowsPerFetch;
            return this;
        }

        /**
         * @param maxBytesPerFetch the target maximum estimated bytes per fetch, or {@code null} for
         *     the source default
         * @return this builder
         */
        public Builder maxBytesPerFetch(@Nullable Long maxBytesPerFetch) {
            this.maxBytesPerFetch = maxBytesPerFetch;
            return this;
        }

        /**
         * @param serviceAccountKeyFile the service-account key-file path, or {@code null} for ADC
         * @return this builder
         */
        public Builder serviceAccountKeyFile(@Nullable String serviceAccountKeyFile) {
            this.serviceAccountKeyFile = serviceAccountKeyFile;
            return this;
        }

        /**
         * @param prefixes the row-key prefixes to scan, possibly empty
         * @return this builder
         */
        public Builder prefixes(List<ByteString> prefixes) {
            this.prefixes = new ArrayList<>(prefixes);
            return this;
        }

        /**
         * @param rangeStartClosed the range's inclusive start key, or {@code null} for open
         * @return this builder
         */
        public Builder rangeStartClosed(@Nullable ByteString rangeStartClosed) {
            this.rangeStartClosed = rangeStartClosed;
            return this;
        }

        /**
         * @param rangeEndOpen the range's exclusive end key, or {@code null} for open
         * @return this builder
         */
        public Builder rangeEndOpen(@Nullable ByteString rangeEndOpen) {
            this.rangeEndOpen = rangeEndOpen;
            return this;
        }

        /**
         * @param rowRanges the additional configured row-key ranges, possibly empty
         * @return this builder
         */
        public Builder rowRanges(List<ByteStringRange> rowRanges) {
            this.rowRanges = RowRanges.copyAll(rowRanges);
            return this;
        }

        /**
         * @param endpoint the 'endpoint' option's value, or {@code null} for the default endpoint
         * @return this builder
         */
        public Builder endpoint(@Nullable String endpoint) {
            this.endpoint = endpoint;
            return this;
        }

        /**
         * @param emulatorEndpoint the emulator's endpoint, or {@code null} for the real service
         * @return this builder
         */
        public Builder emulatorEndpoint(@Nullable String emulatorEndpoint) {
            this.emulatorEndpoint = emulatorEndpoint;
            return this;
        }

        /**
         * @param exportClientMetricsToFlink whether the client's own metrics are exported through
         *     Flink's metric system, or {@code null} to leave the builder's default
         * @return this builder
         */
        public Builder exportClientMetricsToFlink(@Nullable Boolean exportClientMetricsToFlink) {
            this.exportClientMetricsToFlink = exportClientMetricsToFlink;
            return this;
        }

        /**
         * @param exportClientMetricsToCloudMonitoring whether the client keeps its built-in Cloud
         *     Monitoring export, or {@code null} to leave the builder's default
         * @return this builder
         */
        public Builder exportClientMetricsToCloudMonitoring(
                @Nullable Boolean exportClientMetricsToCloudMonitoring) {
            this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
            return this;
        }

        /**
         * Sets whether the Bigtable clients record OpenTelemetry spans.
         *
         * @param openTelemetryTracing whether tracing is on
         * @return this builder
         */
        public Builder openTelemetryTracing(boolean openTelemetryTracing) {
            this.openTelemetryTracing = openTelemetryTracing;
            return this;
        }

        /**
         * @param parallelism the source parallelism, or {@code null} for the planner's own
         * @return this builder
         */
        public Builder parallelism(@Nullable Integer parallelism) {
            this.parallelism = parallelism;
            return this;
        }

        /**
         * @param lookupOptions the table source's point-lookup and cache settings
         * @return this builder
         */
        public Builder lookupOptions(BigtableLookupConfig lookupOptions) {
            this.lookupOptions = lookupOptions;
            return this;
        }

        /**
         * @param producedDataType the row type the scan produces — the physical type from the
         *     factory, or the already-projected type when {@code copy()} rebuilds a source
         * @return this builder
         */
        public Builder producedDataType(DataType producedDataType) {
            this.producedDataType = producedDataType;
            return this;
        }

        /**
         * Carries the projection the planner already applied, for {@link #copy()}.
         *
         * <p>Package-private and undocumented as a knob, because nothing but {@code copy()} may set
         * it: {@code applyProjection} is how a projection arrives, and a source built with one
         * already applied but a {@code producedDataType} that does not match it would build rows of
         * the wrong shape.
         *
         * @param projectedFields the physical field indexes, or {@code null} for no projection
         * @return this builder
         */
        Builder projectedFields(@Nullable int[] projectedFields) {
            this.projectedFields = projectedFields;
            return this;
        }

        /**
         * Carries the filter push-down the planner already applied, for {@link #copy()}.
         *
         * <p>Package-private for the reason above: {@code applyFilters} is how a filter arrives.
         *
         * @param filterState the translated filter state
         * @return this builder
         */
        Builder filterState(BigtableFilterPushDown.State filterState) {
            this.filterState = filterState;
            return this;
        }

        /**
         * @return the source
         */
        public BigtableDynamicSource build() {
            return new BigtableDynamicSource(this);
        }
    }
}
