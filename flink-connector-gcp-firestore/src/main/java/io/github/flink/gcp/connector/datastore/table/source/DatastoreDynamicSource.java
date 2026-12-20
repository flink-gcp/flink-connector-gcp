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

package io.github.flink.gcp.connector.datastore.table.source;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.InputFormatProvider;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsLimitPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsProjectionPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsReadingMetadata;
import org.apache.flink.table.connector.source.lookup.AsyncLookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.FullCachingLookupProvider;
import org.apache.flink.table.connector.source.lookup.LookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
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

import com.google.datastore.v1.Filter;
import com.google.datastore.v1.Query;
import com.google.protobuf.Int32Value;
import io.github.flink.gcp.connector.base.table.FullCacheLookupKeys;
import io.github.flink.gcp.connector.base.table.LookupKeyFilter;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.datastore.DatabaseDestination;
import io.github.flink.gcp.connector.datastore.source.DatastoreSource;
import io.github.flink.gcp.connector.datastore.source.DatastoreSourceBuilder;
import io.github.flink.gcp.connector.datastore.source.batch.DatastoreBatchSource;
import io.github.flink.gcp.connector.datastore.source.batch.SplittableQueries;
import io.github.flink.gcp.connector.datastore.table.DatastoreLookupConfig;
import io.github.flink.gcp.connector.datastore.table.DatastoreScanConfig;
import io.github.flink.gcp.connector.datastore.table.DatastoreTableLineage;
import io.github.flink.gcp.connector.datastore.table.DatastoreTableSchema;
import io.github.flink.gcp.connector.datastore.table.TypeMismatchPolicy;
import io.github.flink.gcp.connector.firestore.common.table.PushedFilters;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The {@code datastore} table's bounded scan, backed by the DataStream {@code DatastoreSource}:
 * every entity of the table's kind in its namespace, read in key ranges at one read time; and its
 * lookup of one entity by key, except under a {@code FULL} cache, which Flink loads with the scan's
 * own read ({@link DatastoreFullCacheInputFormat}) and serves from memory by any top-level key.
 *
 * <p>The scan reads whole entities and converts only the columns it produces. A projection the
 * planner pushes down is not sent to the service: a Datastore projection query returns only the
 * entities that hold an indexed value of every projected property, and one result per value of an
 * array property, so it would drop or repeat rows. A lookup asks for the produced columns'
 * properties through the lookup's property mask instead, which keeps every entity whole in that
 * respect: it returns the entity whatever its indexes, and an array whole.
 *
 * <p>Predicates reach the service as the filters {@link DatastoreFilterPushDown} translates: an
 * equality on the key always, and the rest only when {@code scan.filter-push-down.enabled} is set,
 * because a filter never matches a value excluded from indexes and the option asserts that the
 * filtered properties are indexed. A filter other than an equality makes the query one split.
 *
 * <p>A limit the planner pushes bounds the query, which the source then reads as one split instead
 * of in key ranges, so a scan reads at most that many entities ({@code docs/adr/0201}). Flink keeps
 * its own limit above the scan. The planner pushes a limit only onto a scan with no residual
 * predicate above it, and every predicate stays a residual, so a limited scan carries no pushed
 * filter; a scan that has both drops the limit.
 */
@Internal
public final class DatastoreDynamicSource
        implements ScanTableSource,
                LookupTableSource,
                SupportsFilterPushDown,
                SupportsLimitPushDown,
                SupportsProjectionPushDown,
                SupportsReadingMetadata {

    private final DatastoreTableSchema schema;
    private final DatabaseDestination database;
    private final String namespace;
    private final String kind;
    private final DatastoreScanConfig scanConfig;
    private final DatastoreLookupConfig lookupConfig;
    private final TypeMismatchPolicy policy;
    @Nullable private final String endpoint;
    @Nullable private final String emulatorEndpoint;
    @Nullable private final String serviceAccountKeyFile;
    private final boolean openTelemetryTracing;
    @Nullable private final Integer parallelism;
    private final DatastoreTableLineage lineage;

    private int[] columns;
    private List<String> metadataKeys = List.of();
    private DataType producedDataType;
    private PushedFilters<Filter> filterState = PushedFilters.empty();
    @Nullable private Integer limit;

    /**
     * Creates the source over every physical column and no metadata.
     *
     * @param schema the checked table schema
     * @param database the database
     * @param namespace the namespace, empty for the default one
     * @param kind the kind
     * @param scanConfig the scan's options
     * @param lookupConfig the lookup's options
     * @param policy what a mismatched value does
     * @param physicalDataType the physical row type
     * @param endpoint the production endpoint, or {@code null} for the service's default one
     * @param emulatorEndpoint the emulator endpoint, or {@code null} for the service
     * @param serviceAccountKeyFile the key file, or {@code null} for application default ones
     * @param openTelemetryTracing whether the scan's readers, a lookup and a {@code FULL} cache's
     *     load trace their client calls into the TaskManager's global OpenTelemetry instance
     * @param parallelism the source parallelism, or {@code null} for the planner's
     * @param lineage the lineage to report
     */
    public DatastoreDynamicSource(
            DatastoreTableSchema schema,
            DatabaseDestination database,
            String namespace,
            String kind,
            DatastoreScanConfig scanConfig,
            DatastoreLookupConfig lookupConfig,
            TypeMismatchPolicy policy,
            DataType physicalDataType,
            @Nullable String endpoint,
            @Nullable String emulatorEndpoint,
            @Nullable String serviceAccountKeyFile,
            boolean openTelemetryTracing,
            @Nullable Integer parallelism,
            DatastoreTableLineage lineage) {
        this.schema = Preconditions.checkNotNull(schema, "schema must not be null");
        this.database = Preconditions.checkNotNull(database, "database must not be null");
        this.namespace = Preconditions.checkNotNull(namespace, "namespace must not be null");
        this.kind = Preconditions.checkNotNull(kind, "kind must not be null");
        this.scanConfig = Preconditions.checkNotNull(scanConfig, "scanConfig must not be null");
        this.lookupConfig =
                Preconditions.checkNotNull(lookupConfig, "lookupConfig must not be null");
        this.policy = Preconditions.checkNotNull(policy, "policy must not be null");
        this.endpoint = endpoint;
        this.emulatorEndpoint = emulatorEndpoint;
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.openTelemetryTracing = openTelemetryTracing;
        this.parallelism = parallelism;
        this.lineage = Preconditions.checkNotNull(lineage, "lineage must not be null");
        this.columns = new int[schema.getRowType().getFieldCount()];
        for (int i = 0; i < columns.length; i++) {
            columns[i] = i;
        }
        this.producedDataType = physicalDataType;
    }

    @Override
    public ChangelogMode getChangelogMode() {
        return ChangelogMode.insertOnly();
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) {
        TypeInformation<RowData> producedType = context.createTypeInformation(producedDataType);
        Source<RowData, ?, ?> source = scanBuilder(producedType, false).build();
        return SourceProvider.of(lineage.source(source, producedType), parallelism);
    }

    /**
     * The builder of the bounded read of the produced columns, which the scan and a {@code FULL}
     * cache's load both build.
     *
     * <p>A load reads at its own time, without {@code scan.read-time}, and without a limit, which
     * the planner never pushes into a lookup. It reads the kind as one key range, because a load is
     * one split read serially ({@link DatastoreFullCacheInputFormat}): cutting key ranges would
     * only add the statistics read and the {@code __scatter__} sample that planning them takes.
     *
     * @param producedType the produced row's type information
     * @param fullCacheLoad whether the read is a {@code FULL} cache's load rather than the scan
     * @return the configured builder
     */
    private DatastoreSourceBuilder<RowData> scanBuilder(
            TypeInformation<RowData> producedType, boolean fullCacheLoad) {
        DatastoreSourceBuilder<RowData> builder =
                DatastoreSource.<RowData>builder()
                        .database(database)
                        .deserializer(
                                new RowDataDeserializationSchema(
                                        schema,
                                        database,
                                        namespace,
                                        columns,
                                        metadataKeys,
                                        policy,
                                        producedType));
        Integer queryLimit = fullCacheLoad ? null : limit;
        Query filtered = DatastoreFilterPushDown.query(kind, filterState.filters());
        if (filtered != null) {
            // A limit beside a pushed filter would stop before an entity Flink's residual keeps.
            // The planner never pushes both; the limit is dropped if it ever did.
            builder.query(filtered);
        } else if (queryLimit != null) {
            builder.query(
                    SplittableQueries.ofKind(kind).toBuilder()
                            .setLimit(Int32Value.of(queryLimit))
                            .build());
        } else {
            builder.kind(kind);
        }
        if (!namespace.isEmpty()) {
            builder.namespace(namespace);
        }
        // A limited query, or one a pushed filter other than an equality filters, is read as
        // one split, which scan.partition.max-partitions then has nothing to divide.
        boolean splittable =
                filtered != null
                        ? SplittableQueries.whyNotSplittable(filtered) == null
                        : queryLimit == null;
        scanConfig.applyTo(builder, splittable && !fullCacheLoad, !fullCacheLoad);
        if (fullCacheLoad && splittable) {
            builder.splitCount(1);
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
        if (openTelemetryTracing) {
            builder.enableOpenTelemetryTracing();
        }
        return builder;
    }

    @Override
    public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
        if (lookupConfig.getCacheType() == LookupCacheType.FULL) {
            return fullCachingProvider(context);
        }
        LookupKeyFilter equalityKeys = lookupKeys(context.getKeys());
        RowDataDeserializationSchema deserializer =
                new RowDataDeserializationSchema(
                        schema,
                        database,
                        namespace,
                        columns,
                        metadataKeys,
                        policy,
                        context.createTypeInformation(producedDataType));
        DatastoreLookupKeys keys = keys();
        DatastoreEntityLookup lookup =
                new DatastoreKindEntityLookup(
                        database,
                        propertiesRead(),
                        endpoint,
                        emulatorEndpoint,
                        serviceAccountKeyFile,
                        openTelemetryTracing ? OpenTelemetrySupplier.global() : null);
        int maxRetries = lookupConfig.getMaxRetries();
        boolean partial = lookupConfig.getCacheType() == LookupCacheType.PARTIAL;
        if (lookupConfig.isAsync()) {
            AsyncLookupFunction function =
                    equalityKeys.wrap(
                            new DatastoreRowDataAsyncLookupFunction(
                                    deserializer, keys, maxRetries, lookup));
            return partial
                    ? PartialCachingAsyncLookupProvider.of(
                            function, equalityKeys.wrap(lookupConfig.createPartialCache()))
                    : AsyncLookupFunctionProvider.of(function);
        }
        LookupFunction function =
                equalityKeys.wrap(
                        new DatastoreRowDataLookupFunction(deserializer, keys, maxRetries, lookup));
        return partial
                ? PartialCachingLookupProvider.of(
                        function, equalityKeys.wrap(lookupConfig.createPartialCache()))
                : LookupFunctionProvider.of(function);
    }

    /**
     * Flink's full cache, loaded by the scan's own read of the produced columns and indexed by the
     * planner's lookup keys, which may be any top-level field of the produced row, metadata
     * included, of a type whose Java equality is SQL's.
     */
    private LookupRuntimeProvider fullCachingProvider(LookupContext context) {
        // The planner passes no key when every equality compares a cast column, such as a
        // metadata column declared at another precision than it is read in.
        FullCacheLookupKeys.check(
                (RowType) producedDataType.getLogicalType(),
                context.getKeys(),
                FULL_CACHE_KEY_REQUIREMENT,
                "No equality reached the source as a key; a metadata column declared in another"
                        + " type than the connector reads it in is cast, and a cast column is not"
                        + " a key.");
        DatastoreBatchSource<RowData> scan =
                (DatastoreBatchSource<RowData>)
                        scanBuilder(context.createTypeInformation(producedDataType), true).build();
        return FullCachingLookupProvider.of(
                InputFormatProvider.of(new DatastoreFullCacheInputFormat(scan.getConfig())),
                lookupConfig.createFullReloadTrigger());
    }

    private static final String FULL_CACHE_KEY_REQUIREMENT =
            "A Datastore lookup with '"
                    + LookupOptions.CACHE_TYPE.key()
                    + "' = 'FULL' requires equality predicates on top-level columns of a scalar"
                    + " type other than DOUBLE, whose Java equality differs from SQL's.";

    private LookupKeyFilter lookupKeys(int[][] keys) {
        String requirement =
                schema.hasPrimaryKey()
                        ? "A Datastore lookup requires an equality predicate on the PRIMARY KEY column '"
                                + schema.getRowType().getFieldNames().get(schema.getKeyIndex())
                                + "', the entity key's name or id. Additional lookup keys must name top-level physical scalar columns; metadata and nested key paths are unsupported."
                        : "A Datastore lookup requires an equality predicate on the PRIMARY KEY column, the entity key's name or id. A table without a PRIMARY KEY cannot be looked up.";
        return LookupKeyFilter.of(
                (RowType) producedDataType.getLogicalType(),
                keys,
                columns,
                schema.hasPrimaryKey() ? new int[] {schema.getKeyIndex()} : new int[0],
                false,
                requirement);
    }

    /**
     * The names of the properties the produced columns read: every column but the key. An entity's
     * undeclared properties are never read.
     */
    private String[] propertiesRead() {
        List<String> properties = new ArrayList<>();
        for (int column : columns) {
            if (column != schema.getKeyIndex()) {
                properties.add(schema.getRowType().getFieldNames().get(column));
            }
        }
        return properties.toArray(new String[0]);
    }

    @Override
    public boolean supportsNestedProjection() {
        return false;
    }

    /** Keeps the projected columns; the scan still reads whole entities, as the class says. */
    @Override
    public void applyProjection(int[][] projectedFields, DataType producedDataType) {
        int[] projected = new int[projectedFields.length];
        for (int i = 0; i < projected.length; i++) {
            projected[i] = projectedFields[i][0];
        }
        this.columns = projected;
        this.producedDataType = producedDataType;
    }

    /**
     * Pushes the filters {@link DatastoreFilterPushDown} translates: an equality on the key always,
     * and the rest when {@code scan.filter-push-down.enabled} is set; every predicate stays a
     * residual either way.
     */
    @Override
    public Result applyFilters(List<ResolvedExpression> filters) {
        // A filter never matches a value excluded from indexes, so pushing one on a property is
        // safe only on the user's assertion that the filtered properties are indexed; a key is
        // always indexed (docs/adr/0184).
        filterState =
                DatastoreFilterPushDown.translate(
                        schema, keys(), scanConfig.isFilterPushDown(), filters);
        return filterState.result();
    }

    /**
     * Bounds the scan's query by the limit, which includes any offset the statement skips. A limit
     * beyond what a query's 32-bit limit holds is not pushed: Flink's own limit still applies.
     */
    @Override
    public void applyLimit(long limit) {
        this.limit = limit <= Integer.MAX_VALUE ? (int) limit : null;
    }

    @Override
    public Map<String, DataType> listReadableMetadata() {
        return ReadableMetadata.listAll();
    }

    @Override
    public void applyReadableMetadata(List<String> metadataKeys, DataType producedDataType) {
        // The planner's list is its own plan state; keep a copy.
        this.metadataKeys = List.copyOf(metadataKeys);
        this.producedDataType = producedDataType;
    }

    @Override
    public DynamicTableSource copy() {
        DatastoreDynamicSource copy =
                new DatastoreDynamicSource(
                        schema,
                        database,
                        namespace,
                        kind,
                        scanConfig,
                        lookupConfig,
                        policy,
                        producedDataType,
                        endpoint,
                        emulatorEndpoint,
                        serviceAccountKeyFile,
                        openTelemetryTracing,
                        parallelism,
                        lineage);
        copy.columns = columns.clone();
        copy.metadataKeys = metadataKeys;
        copy.producedDataType = producedDataType;
        copy.filterState = filterState;
        copy.limit = limit;
        return copy;
    }

    @Override
    public String asSummaryString() {
        return "Datastore table source";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        DatastoreDynamicSource that = (DatastoreDynamicSource) o;
        return schema.equals(that.schema)
                && database.equals(that.database)
                && namespace.equals(that.namespace)
                && kind.equals(that.kind)
                && scanConfig.equals(that.scanConfig)
                && lookupConfig.equals(that.lookupConfig)
                && policy == that.policy
                && Objects.equals(endpoint, that.endpoint)
                && Objects.equals(emulatorEndpoint, that.emulatorEndpoint)
                && Objects.equals(serviceAccountKeyFile, that.serviceAccountKeyFile)
                && openTelemetryTracing == that.openTelemetryTracing
                && Objects.equals(parallelism, that.parallelism)
                && lineage.equals(that.lineage)
                && Arrays.equals(columns, that.columns)
                && metadataKeys.equals(that.metadataKeys)
                && producedDataType.equals(that.producedDataType)
                && filterState.equals(that.filterState)
                && Objects.equals(limit, that.limit);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                schema,
                database,
                namespace,
                kind,
                scanConfig,
                lookupConfig,
                policy,
                endpoint,
                emulatorEndpoint,
                serviceAccountKeyFile,
                openTelemetryTracing,
                parallelism,
                lineage,
                Arrays.hashCode(columns),
                metadataKeys,
                producedDataType,
                filterState,
                limit);
    }

    /** The root keys the table's PRIMARY KEY values name, for the lookup and the key filter. */
    private DatastoreLookupKeys keys() {
        return new DatastoreLookupKeys(database, namespace, kind, schema.isKeyId());
    }
}
