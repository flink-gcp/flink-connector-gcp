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

import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.io.GenericInputSplit;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.InputFormatProvider;
import org.apache.flink.table.connector.source.LookupTableSource.LookupContext;
import org.apache.flink.table.connector.source.LookupTableSource.LookupRuntimeProvider;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.connector.source.lookup.AsyncLookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.FullCachingLookupProvider;
import org.apache.flink.table.connector.source.lookup.LookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.PartialCachingAsyncLookupProvider;
import org.apache.flink.table.connector.source.lookup.PartialCachingLookupProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.NestedFieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.AsyncLookupFunction;
import org.apache.flink.table.functions.BuiltInFunctionDefinition;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.LookupFunction;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;

import com.google.bigtable.v2.ReadRowsRequest;
import com.google.bigtable.v2.RowFilter;
import com.google.cloud.bigtable.data.v2.models.Filters;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.cloud.bigtable.data.v2.models.Row;
import com.google.cloud.bigtable.data.v2.models.RowCell;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.bigtable.BigtableDataClients;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;
import io.github.flink.gcp.connector.bigtable.ClientMetricsSettings;
import io.github.flink.gcp.connector.bigtable.RecordingBigtableService;
import io.github.flink.gcp.connector.bigtable.RowRanges;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.BigtableSourceConfig;
import io.github.flink.gcp.connector.bigtable.source.readrows.BigtableScanSource;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.DataClientRowStreamOpener;
import io.github.flink.gcp.connector.bigtable.table.BigtableLookupConfig;
import io.github.flink.gcp.connector.bigtable.table.BigtableTableSchema;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;
import io.opentelemetry.api.GlobalOpenTelemetry;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.google.cloud.bigtable.data.v2.models.Filters.FILTERS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the source hands the DataStream builder, read back through {@code
 * BigtableScanSource.getConfig()}.
 */
class BigtableDynamicSourceTest {

    private static ByteString key(String value) {
        return ByteString.copyFromUtf8(value);
    }

    /** A row key {@code rowkey}, a family {@code cf1} of one string, a family {@code cf2}. */
    private static final DataType PHYSICAL =
            DataTypes.ROW(
                    DataTypes.FIELD("rowkey", DataTypes.STRING()),
                    DataTypes.FIELD("cf1", DataTypes.ROW(DataTypes.FIELD("a", DataTypes.STRING()))),
                    DataTypes.FIELD(
                            "cf2", DataTypes.ROW(DataTypes.FIELD("m", DataTypes.DOUBLE()))));

    private static final BigtableTableSchema SCHEMA =
            BigtableTableSchema.of((RowType) PHYSICAL.getLogicalType());

    private static final TableDestination TABLE = TableDestination.of("p", "i", "t");

    private static BigtableDynamicSource.Builder minimal() {
        return BigtableDynamicSource.builder()
                .schema(SCHEMA)
                .target(BigtableReadTarget.table(TABLE, null))
                .nullStringLiteral("null")
                .trailingBytes(TrailingBytes.IGNORE)
                // The provider builds the source's real clients, which would demand
                // application-default credentials on a machine that has them and fail in CI on one
                // that does not. The endpoint is never connected to.
                .emulatorEndpoint("localhost:1")
                .lookupOptions(BigtableLookupConfig.from(new Configuration()))
                .producedDataType(PHYSICAL);
    }

    private static BigtableLookupConfig lookupOptions(String... entries) {
        Configuration config = new Configuration();
        for (int i = 0; i < entries.length; i += 2) {
            config.setString(entries[i], entries[i + 1]);
        }
        return BigtableLookupConfig.from(config);
    }

    private static LookupRuntimeProvider lookupProvider(BigtableDynamicSource source, int key) {
        return source.getLookupRuntimeProvider(lookupContext(new int[][] {{key}}));
    }

    private static LookupContext lookupContext(int[][] keys) {
        return (LookupContext)
                Proxy.newProxyInstance(
                        LookupContext.class.getClassLoader(),
                        new Class<?>[] {LookupContext.class},
                        (proxy, method, arguments) -> {
                            switch (method.getName()) {
                                case "getKeys":
                                    return keys;
                                case "createTypeInformation":
                                    if (arguments[0] instanceof DataType) {
                                        return ScanRuntimeProviderContext.INSTANCE
                                                .createTypeInformation((DataType) arguments[0]);
                                    }
                                    return ScanRuntimeProviderContext.INSTANCE
                                            .createTypeInformation(
                                                    (org.apache.flink.table.types.logical
                                                                    .LogicalType)
                                                            arguments[0]);
                                case "createDataStructureConverter":
                                    return ScanRuntimeProviderContext.INSTANCE
                                            .createDataStructureConverter((DataType) arguments[0]);
                                case "preferCustomShuffle":
                                    return false;
                                default:
                                    throw new UnsupportedOperationException(method.toString());
                            }
                        });
    }

    @Test
    void rendersPushedRangesBoundedByTheStarRowKeyDistinctlyFromUnboundedOnes() {
        // A pushed-down predicate is how the row key "*" reaches a rendered range: "< '*'" makes a
        // bound at 0x2A, which is also the sentinel an absent bound prints. The two sources below
        // are the pair that would collide if it were not escaped, so this is the table layer's
        // guard on it — the pushdown state compares ranges rather than renderings either way.
        BigtableDynamicSource unboundedEnd = minimal().build();
        unboundedEnd.applyFilters(
                java.util.Collections.singletonList(
                        call(
                                BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
                                rowKey(),
                                literal("!"))));

        BigtableDynamicSource endsAtStar = minimal().build();
        endsAtStar.applyFilters(
                Arrays.asList(
                        call(
                                BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
                                rowKey(),
                                literal("!")),
                        call(BuiltInFunctionDefinitions.LESS_THAN, rowKey(), literal("*"))));

        // Deliberately not asserting that the two sources compare unequal. They do, but through
        // their accepted filter lists, which differ here — so that assertion would hold without the
        // ranges being compared at all, and would pass for the wrong reason.
        assertThat(rangesOf(configOf(unboundedEnd))).containsExactly("[!, *)");
        assertThat(rangesOf(configOf(endsAtStar))).containsExactly("[!, \\x2a)");
        assertThat(configOf(unboundedEnd).getRanges())
                .isNotEqualTo(configOf(endsAtStar).getRanges());
    }

    /**
     * The read filter's expected wire shape when a family is read: {@code cellsPerColumn(1)} as the
     * first link, ahead of the predicate and the projection.
     */
    private static RowFilter latestVersionOf(Filters.Filter read) {
        return FILTERS.chain().filter(FILTERS.limit().cellsPerColumn(1)).filter(read).toProto();
    }

    private static BigtableSourceConfig<?> configOf(BigtableDynamicSource source) {
        SourceProvider provider =
                (SourceProvider) source.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        return ((BigtableScanSource<?>) provider.createSource()).getConfig();
    }

    private static List<String> rangesOf(BigtableSourceConfig<?> config) {
        return config.getRanges().stream().map(RowRanges::format).collect(Collectors.toList());
    }

    private static DataType projectedType(String... fieldNames) {
        List<String> physicalNames = ((RowType) PHYSICAL.getLogicalType()).getFieldNames();
        DataTypes.Field[] fields =
                Arrays.stream(fieldNames)
                        .map(
                                name ->
                                        DataTypes.FIELD(
                                                name,
                                                PHYSICAL.getChildren()
                                                        .get(physicalNames.indexOf(name))))
                        .toArray(DataTypes.Field[]::new);
        return DataTypes.ROW(fields);
    }

    private static FieldReferenceExpression rowKey() {
        return new FieldReferenceExpression("rowkey", DataTypes.STRING(), 0, 0);
    }

    private static NestedFieldReferenceExpression qualifier() {
        return new NestedFieldReferenceExpression(
                new String[] {"cf1", "a"}, new int[] {1, 0}, DataTypes.STRING());
    }

    private static ResolvedExpression literal(String value) {
        return new ValueLiteralExpression(value);
    }

    private static CallExpression call(
            BuiltInFunctionDefinition function, ResolvedExpression... children) {
        return CallExpression.permanent(function, Arrays.asList(children), DataTypes.BOOLEAN());
    }

    @Test
    void anUnprojectedScanRetainsEveryDeclaredFamily() {
        // The filter is applied even with no projection: families the physical table has but the
        // DDL does not declare never leave the server.
        BigtableSourceConfig<?> config = configOf(minimal().build());

        assertThat(config.getFilter().toProto())
                .isEqualTo(
                        latestVersionOf(
                                FILTERS.interleave()
                                        .filter(FILTERS.family().exactMatch("cf1"))
                                        .filter(FILTERS.family().exactMatch("cf2"))));
    }

    @Test
    void aProjectionPrunesToItsFamilies() {
        BigtableDynamicSource source = minimal().build();
        source.applyProjection(new int[][] {{0}, {2}}, projectedType("rowkey", "cf2"));

        assertThat(configOf(source).getFilter().toProto())
                .isEqualTo(latestVersionOf(FILTERS.family().exactMatch("cf2")));
    }

    @Test
    void theLatestVersionLimitLeadsTheChainAheadOfThePredicate() {
        // The converter decodes only the latest version, so the server sends only that version,
        // and the existence predicate tests the version SQL sees rather than an older one.
        BigtableDynamicSource source = minimal().build();
        source.applyFilters(
                java.util.Collections.singletonList(
                        call(BuiltInFunctionDefinitions.EQUALS, qualifier(), literal("alice"))));

        RowFilter filter = configOf(source).getFilter().toProto();

        // The shape itself, so a refactor of the expectation cannot drift with the code.
        assertThat(filter.hasChain())
                .as("cellsPerColumn(1) must lead a top-level chain, ahead of the condition")
                .isTrue();
        assertThat(filter.getChain().getFiltersList()).hasSize(2);
        assertThat(filter.getChain().getFilters(0).getCellsPerColumnLimitFilter()).isEqualTo(1);
        assertThat(filter.getChain().getFilters(1).hasCondition()).isTrue();
    }

    @Test
    void aRowKeyOnlyProjectionScansKeysOnly() {
        BigtableDynamicSource source = minimal().build();
        source.applyProjection(new int[][] {{0}}, projectedType("rowkey"));

        assertThat(configOf(source).getFilter().toProto())
                .isEqualTo(
                        FILTERS.chain()
                                .filter(FILTERS.limit().cellsPerRow(1))
                                .filter(FILTERS.value().strip())
                                .toProto());
    }

    @Test
    void exactRowKeyPredicatesIntersectEachOtherAndConfiguredBounds() {
        BigtableDynamicSource source =
                minimal().rangeStartClosed(key("a")).rangeEndOpen(key("z")).build();
        ResolvedExpression lower =
                call(BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL, rowKey(), literal("b"));
        ResolvedExpression upper =
                call(BuiltInFunctionDefinitions.LESS_THAN, rowKey(), literal("m"));

        SupportsFilterPushDown.Result result = source.applyFilters(Arrays.asList(lower, upper));

        assertThat(result.getAcceptedFilters()).containsExactly(lower, upper);
        assertThat(result.getRemainingFilters()).isEmpty();
        assertThat(rangesOf(configOf(source))).containsExactly("[b, m)");
    }

    @Test
    void aRowKeyDisjunctionBecomesTwoDisjointRanges() {
        BigtableDynamicSource source = minimal().build();
        ResolvedExpression filter =
                call(
                        BuiltInFunctionDefinitions.OR,
                        call(BuiltInFunctionDefinitions.LESS_THAN, rowKey(), literal("b")),
                        call(
                                BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
                                rowKey(),
                                literal("y")));

        SupportsFilterPushDown.Result result =
                source.applyFilters(java.util.Collections.singletonList(filter));

        assertThat(result.getAcceptedFilters()).containsExactly(filter);
        assertThat(result.getRemainingFilters()).isEmpty();
        assertThat(rangesOf(configOf(source))).containsExactly("(*, b)", "[y, *)");
    }

    @Test
    void inAndNotEqualsBecomeAnExactRangeUnion() {
        BigtableDynamicSource source = minimal().build();
        ResolvedExpression in =
                call(
                        BuiltInFunctionDefinitions.IN,
                        rowKey(),
                        literal("a"),
                        literal("b"),
                        literal("c"));
        ResolvedExpression notB =
                call(BuiltInFunctionDefinitions.NOT_EQUALS, rowKey(), literal("b"));

        SupportsFilterPushDown.Result result = source.applyFilters(Arrays.asList(in, notB));

        assertThat(result.getAcceptedFilters()).containsExactly(in, notB);
        assertThat(result.getRemainingFilters()).isEmpty();
        assertThat(rangesOf(configOf(source))).containsExactly("[a, a]", "[c, c]");
    }

    @Test
    void aQualifierPredicatePrefiltersButRemainsForFlink() {
        BigtableDynamicSource source = minimal().build();
        source.applyProjection(new int[][] {{0}}, projectedType("rowkey"));
        ResolvedExpression filter =
                call(BuiltInFunctionDefinitions.EQUALS, qualifier(), literal("alice"));

        SupportsFilterPushDown.Result result =
                source.applyFilters(java.util.Collections.singletonList(filter));

        assertThat(result.getAcceptedFilters()).containsExactly(filter);
        assertThat(result.getRemainingFilters()).containsExactly(filter);
        assertThat(configOf(source).getFilter().toProto())
                .isEqualTo(
                        FILTERS.condition(
                                        FILTERS.chain()
                                                .filter(FILTERS.family().exactMatch("cf1"))
                                                .filter(FILTERS.qualifier().exactMatch("a")))
                                .then(
                                        FILTERS.chain()
                                                .filter(FILTERS.limit().cellsPerRow(1))
                                                .filter(FILTERS.value().strip()))
                                .toProto());
    }

    @Test
    void aNullableQualifierTestCannotPrefilterRows() {
        BigtableDynamicSource source = minimal().build();
        ResolvedExpression filter = call(BuiltInFunctionDefinitions.IS_NULL, qualifier());

        SupportsFilterPushDown.Result result =
                source.applyFilters(java.util.Collections.singletonList(filter));

        assertThat(result.getAcceptedFilters()).isEmpty();
        assertThat(result.getRemainingFilters()).containsExactly(filter);
        assertThat(configOf(source).getFilter().toProto())
                .isEqualTo(
                        latestVersionOf(
                                FILTERS.interleave()
                                        .filter(FILTERS.family().exactMatch("cf1"))
                                        .filter(FILTERS.family().exactMatch("cf2"))));
    }

    @Test
    void anUnsupportedOrBranchPreventsBestEffortPushdown() {
        BigtableDynamicSource source = minimal().build();
        ResolvedExpression filter =
                call(
                        BuiltInFunctionDefinitions.OR,
                        call(BuiltInFunctionDefinitions.EQUALS, qualifier(), literal("alice")),
                        call(BuiltInFunctionDefinitions.IS_NULL, qualifier()));

        SupportsFilterPushDown.Result result =
                source.applyFilters(java.util.Collections.singletonList(filter));

        assertThat(result.getAcceptedFilters()).isEmpty();
        assertThat(result.getRemainingFilters()).containsExactly(filter);
        assertThat(configOf(source).getFilter().toProto())
                .isEqualTo(
                        latestVersionOf(
                                FILTERS.interleave()
                                        .filter(FILTERS.family().exactMatch("cf1"))
                                        .filter(FILTERS.family().exactMatch("cf2"))));
    }

    @Test
    void anImpossibleRangeIntersectionUsesABlockFilter() {
        BigtableDynamicSource source = minimal().build();
        ResolvedExpression beforeA =
                call(BuiltInFunctionDefinitions.LESS_THAN, rowKey(), literal("a"));
        ResolvedExpression fromA =
                call(BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL, rowKey(), literal("a"));

        source.applyFilters(Arrays.asList(beforeA, fromA));

        assertThat(configOf(source).getFilter().toProto()).isEqualTo(FILTERS.block().toProto());
    }

    @Test
    void anEmptyRowKeyLiteralRemainsForFlinkBecauseTheSdkCannotBoundIt() {
        ResolvedExpression equality =
                call(BuiltInFunctionDefinitions.EQUALS, rowKey(), literal(""));
        ResolvedExpression in =
                call(BuiltInFunctionDefinitions.IN, rowKey(), literal(""), literal("a"));

        for (ResolvedExpression filter : Arrays.asList(equality, in)) {
            BigtableDynamicSource source = minimal().build();

            SupportsFilterPushDown.Result result =
                    source.applyFilters(java.util.Collections.singletonList(filter));

            assertThat(result.getAcceptedFilters()).isEmpty();
            assertThat(result.getRemainingFilters()).containsExactly(filter);
            assertThat(rangesOf(configOf(source))).containsExactly("(*, *)");
        }
    }

    @Test
    void prefixesAndTheRangeAreAdditive() {
        BigtableSourceConfig<?> config =
                configOf(
                        minimal()
                                .prefixes(Arrays.asList(key("user"), key("web")))
                                .rangeStartClosed(key("a"))
                                .rangeEndOpen(key("m"))
                                .build());

        assertThat(rangesOf(config)).containsExactly("[a, m)", "[user, uses)", "[web, wec)");
    }

    @Test
    void multipleRangesAreAdditiveAndCoalescedWithEveryConfiguredSelection() {
        BigtableSourceConfig<?> config =
                configOf(
                        minimal()
                                .prefixes(java.util.Collections.singletonList(key("user")))
                                .rangeStartClosed(key("a"))
                                .rangeEndOpen(key("m"))
                                .rowRanges(
                                        Arrays.asList(
                                                ByteStringRange.unbounded()
                                                        .startClosed("f")
                                                        .endOpen("q"),
                                                ByteStringRange.unbounded()
                                                        .startClosed("q")
                                                        .endOpen("s"),
                                                ByteStringRange.unbounded()
                                                        .startClosed("web")
                                                        .endOpen("wez")))
                                .build());

        assertThat(rangesOf(config)).containsExactly("[a, s)", "[user, uses)", "[web, wez)");
    }

    @Test
    void aOneSidedRangeLeavesTheOtherEndOpen() {
        assertThat(rangesOf(configOf(minimal().rangeStartClosed(key("b")).build())))
                .containsExactly("[b, *)");
        assertThat(rangesOf(configOf(minimal().rangeEndOpen(key("b")).build())))
                .containsExactly("(*, b)");
    }

    @Test
    void theAppProfileReachesTheSourceConfig() {
        assertThat(configOf(minimal().appProfileId("boost").build()).getAppProfileId())
                .isEqualTo("boost");
        assertThat(configOf(minimal().build()).getAppProfileId()).isNull();
    }

    @Test
    void theParallelismReachesTheProvider() {
        SourceProvider provider =
                (SourceProvider)
                        minimal()
                                .parallelism(5)
                                .build()
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);

        assertThat(provider.getParallelism()).contains(5);
        assertThat(provider.isBounded()).isTrue();
    }

    @Test
    void theProducedTypeFollowsTheProjection() {
        // The spec's own sentence: the source reports the producedDataType it was passed, never
        // toPhysicalRowDataType(). A source that kept the physical type here still answers every
        // in-JVM test — operators chain, so the mismatched serializer is never exercised — and
        // fails only at a real network exchange, which is why the reported type is pinned
        // directly.
        BigtableDynamicSource source = minimal().build();
        source.applyProjection(new int[][] {{0}}, projectedType("rowkey"));

        assertThat(configOf(source).getDeserializer().getProducedType())
                .isEqualTo(
                        ScanRuntimeProviderContext.INSTANCE.createTypeInformation(
                                projectedType("rowkey")));
    }

    @Test
    void copyCarriesTheProjectionState() {
        BigtableDynamicSource projected = minimal().build();
        projected.applyProjection(new int[][] {{2}}, projectedType("cf2"));
        projected.applyFilters(
                java.util.Collections.singletonList(
                        call(
                                BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
                                rowKey(),
                                literal("b"))));

        DynamicTableSource copy = projected.copy();

        assertThat(copy).isEqualTo(projected);
        assertThat(((BigtableDynamicSource) copy).copy()).isEqualTo(projected);
        assertThat(rangesOf(configOf((BigtableDynamicSource) copy))).containsExactly("[b, *)");
    }

    @Test
    void copyCarriesConfiguredBinaryRanges() {
        ByteString prefix = ByteString.copyFrom(new byte[] {0x00});
        ByteString start = ByteString.copyFrom(new byte[] {(byte) 0x80, 0x00});
        ByteString end = ByteString.copyFrom(new byte[] {(byte) 0x80, (byte) 0xff});
        BigtableDynamicSource source =
                minimal()
                        .prefixes(java.util.Collections.singletonList(prefix))
                        .rangeStartClosed(start)
                        .rangeEndOpen(end)
                        .build();

        BigtableDynamicSource copy = (BigtableDynamicSource) source.copy();

        assertThat(copy).isEqualTo(source);
        assertThat(configOf(copy).getRanges())
                .containsExactly(
                        ByteStringRange.prefix(prefix),
                        ByteStringRange.unbounded().startClosed(start).endOpen(end));
    }

    @Test
    void theProjectionStateDistinguishesSources() {
        BigtableDynamicSource plain = minimal().build();
        BigtableDynamicSource projected = minimal().build();
        projected.applyProjection(new int[][] {{2}}, projectedType("cf2"));

        assertThat(plain).isEqualTo(minimal().build());
        assertThat(plain.hashCode()).isEqualTo(minimal().build().hashCode());
        assertThat(projected).isNotEqualTo(plain);
    }

    @Test
    void configuredRowRangesDistinguishSources() {
        BigtableDynamicSource plain = minimal().build();
        BigtableDynamicSource bounded =
                minimal()
                        .rowRanges(
                                java.util.Collections.singletonList(
                                        ByteStringRange.unbounded()
                                                .startClosed(key("a"))
                                                .endOpen(key("z"))))
                        .build();

        assertThat(bounded).isNotEqualTo(plain);
    }

    @Test
    void anEmptyExactRangeDistinguishesSources() {
        BigtableDynamicSource plain = minimal().build();
        BigtableDynamicSource impossible = minimal().build();
        impossible.applyFilters(
                java.util.Collections.singletonList(
                        call(BuiltInFunctionDefinitions.IS_NULL, rowKey())));

        assertThat(impossible).isNotEqualTo(plain);
    }

    @Test
    void anUnrepresentableLiteralRemainsForFlink() {
        DataType physical = DataTypes.ROW(DataTypes.FIELD("rowkey", DataTypes.INT()));
        BigtableTableSchema schema = BigtableTableSchema.of((RowType) physical.getLogicalType());
        FieldReferenceExpression rowKey =
                new FieldReferenceExpression("rowkey", DataTypes.INT(), 0, 0);
        ResolvedExpression filter =
                call(
                        BuiltInFunctionDefinitions.EQUALS,
                        rowKey,
                        new ValueLiteralExpression(new BigDecimal("2147483648")));

        BigtableFilterPushDown.State state =
                BigtableFilterPushDown.translate(
                        schema, java.util.Collections.singletonList(filter), TrailingBytes.IGNORE);

        assertThat(state.result().getAcceptedFilters()).isEmpty();
        assertThat(state.result().getRemainingFilters()).containsExactly(filter);
    }

    @Test
    void fixedWidthEqualityIncludesEveryIgnoredSuffixByte() {
        DataType physical = DataTypes.ROW(DataTypes.FIELD("rowkey", DataTypes.INT()));
        BigtableTableSchema schema = BigtableTableSchema.of((RowType) physical.getLogicalType());
        FieldReferenceExpression rowKey =
                new FieldReferenceExpression("rowkey", DataTypes.INT(), 0, 0);
        ValueLiteralExpression seven = new ValueLiteralExpression(new BigDecimal("7"));
        ByteString canonical = ByteString.copyFrom(new byte[] {0, 0, 0, 7});
        ByteString suffixed = canonical.concat(ByteString.copyFrom(new byte[] {42}));
        ByteString next = ByteString.copyFrom(new byte[] {0, 0, 0, 8});

        BigtableFilterPushDown.State equal =
                BigtableFilterPushDown.translate(
                        schema,
                        java.util.Collections.singletonList(
                                call(BuiltInFunctionDefinitions.EQUALS, rowKey, seven)),
                        TrailingBytes.IGNORE);
        BigtableFilterPushDown.State notEqual =
                BigtableFilterPushDown.translate(
                        schema,
                        java.util.Collections.singletonList(
                                call(BuiltInFunctionDefinitions.NOT_EQUALS, rowKey, seven)),
                        TrailingBytes.IGNORE);

        assertThat(equal.rowKeyRanges())
                .singleElement()
                .satisfies(
                        range -> {
                            assertThat(RowRanges.contains(range, canonical)).isTrue();
                            assertThat(RowRanges.contains(range, suffixed)).isTrue();
                            assertThat(RowRanges.contains(range, next)).isFalse();
                        });
        assertThat(notEqual.rowKeyRanges())
                .allSatisfy(range -> assertThat(RowRanges.contains(range, suffixed)).isFalse())
                .anySatisfy(range -> assertThat(RowRanges.contains(range, next)).isTrue());
    }

    @Test
    void underRejectFixedWidthKeyPredicatesStayWithFlink() {
        // Under REJECT no range is exact for a fixed-width key: the prefix set admits a
        // suffix-bearing key as an = match, and its complement excludes that key from a <> scan
        // that must fail on it. Leaving the predicate residual keys the evaluation on the decoded
        // value — where the policy throws — while a variable-width key, whose decode has no width
        // to enforce, stays pushable (ADR-0136).
        DataType physical = DataTypes.ROW(DataTypes.FIELD("rowkey", DataTypes.INT()));
        BigtableTableSchema schema = BigtableTableSchema.of((RowType) physical.getLogicalType());
        FieldReferenceExpression rowKey =
                new FieldReferenceExpression("rowkey", DataTypes.INT(), 0, 0);
        ValueLiteralExpression seven = new ValueLiteralExpression(new BigDecimal("7"));

        for (BuiltInFunctionDefinition function :
                java.util.Arrays.asList(
                        BuiltInFunctionDefinitions.EQUALS, BuiltInFunctionDefinitions.NOT_EQUALS)) {
            ResolvedExpression filter = call(function, rowKey, seven);
            BigtableFilterPushDown.State state =
                    BigtableFilterPushDown.translate(
                            schema,
                            java.util.Collections.singletonList(filter),
                            TrailingBytes.REJECT);
            assertThat(state.result().getAcceptedFilters()).as("%s", function).isEmpty();
            assertThat(state.result().getRemainingFilters())
                    .as("%s", function)
                    .containsExactly(filter);
        }

        DataType varPhysical = DataTypes.ROW(DataTypes.FIELD("rowkey", DataTypes.STRING()));
        BigtableTableSchema varSchema =
                BigtableTableSchema.of((RowType) varPhysical.getLogicalType());
        FieldReferenceExpression varKey =
                new FieldReferenceExpression("rowkey", DataTypes.STRING(), 0, 0);
        BigtableFilterPushDown.State varState =
                BigtableFilterPushDown.translate(
                        varSchema,
                        java.util.Collections.singletonList(
                                call(
                                        BuiltInFunctionDefinitions.EQUALS,
                                        varKey,
                                        new ValueLiteralExpression("r1"))),
                        TrailingBytes.REJECT);
        assertThat(varState.result().getAcceptedFilters()).hasSize(1);
        assertThat(varState.result().getRemainingFilters()).isEmpty();
    }

    @Test
    void carriesBothClientMetricsChoicesToEveryRuntimePath() throws Exception {
        // Without the emulator, whose builder installs its own choices; only settings are built.
        BigtableDynamicSource.Builder chosen =
                minimal()
                        .emulatorEndpoint(null)
                        .exportClientMetricsToFlink(true)
                        .exportClientMetricsToCloudMonitoring(false);
        ClientMetrics metrics = ClientMetrics.create("method");

        BigtableSourceConfig<?> scan = configOf(chosen.build());
        assertThat(scan.isExportClientMetricsToFlink()).isTrue();
        ClientMetricsSettings.assertExportsNothing(
                ((DataClientRowStreamOpener) scan.getOpener())
                        .settings(BigtableReadTarget.table(TABLE, null)));

        LookupFunction sync =
                ((LookupFunctionProvider) lookupProvider(chosen.build(), 0)).createLookupFunction();
        ClientMetricsSettings.assertRecordsOnlyInto(
                pointLookupOf(((BigtableRowDataLookupFunction) sync).support()).settings(metrics),
                metrics);
        AsyncLookupFunction async =
                ((AsyncLookupFunctionProvider)
                                lookupProvider(
                                        chosen.lookupOptions(lookupOptions("lookup.async", "true"))
                                                .build(),
                                        0))
                        .createAsyncLookupFunction();
        ClientMetricsSettings.assertRecordsOnlyInto(
                pointLookupOf(((BigtableRowDataAsyncLookupFunction) async).support())
                        .settings(metrics),
                metrics);
        // The Flink choice reaches the point lookup too: it registers when the function opens.
        // Against an endpoint nothing listens on, as minimal() sets, so the open connects nowhere.
        MetricListener listener = new MetricListener();
        BigtableDataClientRowLookup opened =
                pointLookupOf(
                        ((BigtableRowDataLookupFunction)
                                        ((LookupFunctionProvider)
                                                        lookupProvider(
                                                                minimal()
                                                                        .exportClientMetricsToFlink(
                                                                                true)
                                                                        .build(),
                                                                0))
                                                .createLookupFunction())
                                .support());
        opened.open(listener.getMetricGroup());
        opened.close();
        assertThat(listener.getCounter("rpcMethod", "ReadRow", "operations")).isPresent();

        FullCachingLookupProvider full =
                (FullCachingLookupProvider)
                        lookupProvider(
                                chosen.lookupOptions(
                                                lookupOptions(
                                                        "lookup.cache",
                                                        "full",
                                                        "lookup.full-cache.periodic-reload.interval",
                                                        "1 min"))
                                        .build(),
                                0);
        ClientMetricsSettings.assertExportsNothing(
                ((BigtableFullCacheInputFormat)
                                ((InputFormatProvider) full.getScanRuntimeProvider())
                                        .createInputFormat())
                        .settings());
    }

    /**
     * The 'endpoint' option string reaches every lookup path's client, which makes the choice when
     * it opens (ADR-0213): the synchronous and asynchronous point lookups and the full cache.
     */
    @Test
    void everyLookupPathReachesTheConfiguredEndpoint() throws Exception {
        String endpoint = "bigtable.us-central1.rep.googleapis.com";
        BigtableDynamicSource.Builder configured =
                minimal().emulatorEndpoint(null).endpoint(endpoint);

        LookupFunction sync =
                ((LookupFunctionProvider) lookupProvider(configured.build(), 0))
                        .createLookupFunction();
        assertThat(
                        pointLookupOf(((BigtableRowDataLookupFunction) sync).support())
                                .settings(null)
                                .getStubSettings()
                                .getEndpoint())
                .isEqualTo(endpoint + ":443");
        AsyncLookupFunction async =
                ((AsyncLookupFunctionProvider)
                                lookupProvider(
                                        configured
                                                .lookupOptions(
                                                        lookupOptions("lookup.async", "true"))
                                                .build(),
                                        0))
                        .createAsyncLookupFunction();
        assertThat(
                        pointLookupOf(((BigtableRowDataAsyncLookupFunction) async).support())
                                .settings(null)
                                .getStubSettings()
                                .getEndpoint())
                .isEqualTo(endpoint + ":443");
        FullCachingLookupProvider full =
                (FullCachingLookupProvider)
                        lookupProvider(
                                configured
                                        .lookupOptions(
                                                lookupOptions(
                                                        "lookup.cache",
                                                        "full",
                                                        "lookup.full-cache.periodic-reload.interval",
                                                        "1 min"))
                                        .build(),
                                0);
        assertThat(
                        ((BigtableFullCacheInputFormat)
                                        ((InputFormatProvider) full.getScanRuntimeProvider())
                                                .createInputFormat())
                                .settings()
                                .getStubSettings()
                                .getEndpoint())
                .isEqualTo(endpoint + ":443");
    }

    @Test
    void everyLookupPathReadsThroughTheConfiguredAuthorizedView() throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            BigtableDynamicSource.Builder viewed =
                    minimal()
                            .emulatorEndpoint(service.endpointText())
                            .target(BigtableReadTarget.table(TABLE, "v"));

            BigtableDataClientRowLookup sync =
                    pointLookupOf(
                            ((BigtableRowDataLookupFunction)
                                            ((LookupFunctionProvider)
                                                            lookupProvider(viewed.build(), 0))
                                                    .createLookupFunction())
                                    .support());
            sync.open(new UnregisteredMetricsGroup());
            try {
                sync.read(ByteString.copyFromUtf8("k"));
            } finally {
                sync.close();
            }
            BigtableDataClientRowLookup async =
                    pointLookupOf(
                            ((BigtableRowDataAsyncLookupFunction)
                                            ((AsyncLookupFunctionProvider)
                                                            lookupProvider(
                                                                    viewed.lookupOptions(
                                                                                    lookupOptions(
                                                                                            "lookup.async",
                                                                                            "true"))
                                                                            .build(),
                                                                    0))
                                                    .createAsyncLookupFunction())
                                    .support());
            async.open(new UnregisteredMetricsGroup());
            try {
                async.readAsync(ByteString.copyFromUtf8("k")).get(30, TimeUnit.SECONDS);
            } finally {
                async.close();
            }
            BigtableFullCacheInputFormat full =
                    (BigtableFullCacheInputFormat)
                            ((InputFormatProvider)
                                            ((FullCachingLookupProvider)
                                                            lookupProvider(
                                                                    viewed.lookupOptions(
                                                                                    lookupOptions(
                                                                                            "lookup.cache",
                                                                                            "full",
                                                                                            "lookup.full-cache.periodic-reload.interval",
                                                                                            "1 min"))
                                                                            .build(),
                                                                    0))
                                                    .getScanRuntimeProvider())
                                    .createInputFormat();
            full.open(new GenericInputSplit(0, 1));
            try {
                full.reachedEnd();
            } finally {
                full.close();
            }

            assertThat(service.requests(ReadRowsRequest.class))
                    .hasSize(3)
                    .allSatisfy(
                            request ->
                                    assertThat(request.getAuthorizedViewName())
                                            .isEqualTo(
                                                    "projects/p/instances/i/tables/t/authorizedViews/v"));
        }
    }

    @Test
    void everyPathReadsTheConfiguredMaterializedView() throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            BigtableDynamicSource.Builder viewed = materializedView(service.endpointText());

            assertThat(configOf(viewed.build()).getTarget())
                    .isEqualTo(BigtableReadTarget.materializedView("p", "i", "mv"));
            assertThat(viewed.build().copy()).isEqualTo(viewed.build());
            // Only the target differs, so the comparison has to read it.
            assertThat(viewed.build())
                    .isNotEqualTo(minimal().emulatorEndpoint(service.endpointText()).build())
                    .isNotEqualTo(
                            materializedView(service.endpointText())
                                    .target(BigtableReadTarget.materializedView("p", "i", "other"))
                                    .build());

            BigtableDataClientRowLookup sync =
                    pointLookupOf(
                            ((BigtableRowDataLookupFunction)
                                            ((LookupFunctionProvider)
                                                            lookupProvider(viewed.build(), 0))
                                                    .createLookupFunction())
                                    .support());
            sync.open(new UnregisteredMetricsGroup());
            try {
                sync.read(ByteString.copyFromUtf8("k"));
            } finally {
                sync.close();
            }
            BigtableFullCacheInputFormat full =
                    (BigtableFullCacheInputFormat)
                            ((InputFormatProvider)
                                            ((FullCachingLookupProvider)
                                                            lookupProvider(
                                                                    viewed.lookupOptions(
                                                                                    lookupOptions(
                                                                                            "lookup.cache",
                                                                                            "full",
                                                                                            "lookup.full-cache.periodic-reload.interval",
                                                                                            "1 min"))
                                                                            .build(),
                                                                    0))
                                                    .getScanRuntimeProvider())
                                    .createInputFormat();
            full.open(new GenericInputSplit(0, 1));
            try {
                full.reachedEnd();
            } finally {
                full.close();
            }

            assertThat(service.requests(ReadRowsRequest.class))
                    .hasSize(2)
                    .allSatisfy(
                            request ->
                                    assertThat(
                                                    List.of(
                                                            request.getTableName(),
                                                            request.getMaterializedViewName()))
                                            .isEqualTo(
                                                    List.of(
                                                            "",
                                                            "projects/p/instances/i/materializedViews/mv")));
        }
    }

    @Test
    void aMaterializedViewReadsTheNullLiteralAsAValueOnEveryPath() throws Exception {
        Row literal =
                Row.create(
                        ByteString.copyFromUtf8("k"),
                        List.of(
                                RowCell.create(
                                        "cf1",
                                        ByteString.copyFromUtf8("a"),
                                        0,
                                        List.of(),
                                        ByteString.copyFromUtf8("null"))));
        BigtableDynamicSource view = materializedView("localhost:1").build();
        BigtableDynamicSource table = minimal().build();

        assertThat(scanned(view, literal).getRow(1, 1).getString(0))
                .isEqualTo(StringData.fromString("null"));
        assertThat(scanned(table, literal).getRow(1, 1).isNullAt(0)).isTrue();
        assertThat(lookedUp(view, literal).getRow(1, 1).getString(0))
                .isEqualTo(StringData.fromString("null"));
        assertThat(lookedUp(table, literal).getRow(1, 1).isNullAt(0)).isTrue();
        assertThat(
                        asyncLookedUp(materializedView("localhost:1"), literal)
                                .getRow(1, 1)
                                .getString(0))
                .isEqualTo(StringData.fromString("null"));
        assertThat(asyncLookedUp(minimal(), literal).getRow(1, 1).isNullAt(0)).isTrue();
        assertThat(fullLoaded(materializedView("localhost:1"), literal).getRow(1, 1).getString(0))
                .isEqualTo(StringData.fromString("null"));
        assertThat(fullLoaded(minimal(), literal).getRow(1, 1).isNullAt(0)).isTrue();
    }

    private static BigtableDynamicSource.Builder materializedView(String endpoint) {
        return BigtableDynamicSource.builder()
                .schema(SCHEMA)
                .target(BigtableReadTarget.materializedView("p", "i", "mv"))
                .nullStringLiteral("null")
                .trailingBytes(TrailingBytes.IGNORE)
                .emulatorEndpoint(endpoint)
                .lookupOptions(BigtableLookupConfig.from(new Configuration()))
                .producedDataType(PHYSICAL);
    }

    private static RowData scanned(BigtableDynamicSource source, Row row) throws Exception {
        List<RowData> out = new ArrayList<>();
        ((BigtableSourceConfig<RowData>) configOf(source))
                .getDeserializer()
                .deserialize(row, new ListCollector<>(out));
        return out.get(0);
    }

    private static RowData asyncLookedUp(BigtableDynamicSource.Builder source, Row row) {
        return ((BigtableRowDataAsyncLookupFunction)
                        ((AsyncLookupFunctionProvider)
                                        lookupProvider(
                                                source.lookupOptions(
                                                                lookupOptions(
                                                                        "lookup.async", "true"))
                                                        .build(),
                                                0))
                                .createAsyncLookupFunction())
                .support()
                .convert(row)
                .iterator()
                .next();
    }

    private static RowData fullLoaded(BigtableDynamicSource.Builder source, Row row) {
        return ((BigtableFullCacheInputFormat)
                        ((InputFormatProvider)
                                        ((FullCachingLookupProvider)
                                                        lookupProvider(
                                                                source.lookupOptions(
                                                                                lookupOptions(
                                                                                        "lookup.cache",
                                                                                        "full",
                                                                                        "lookup.full-cache.periodic-reload.interval",
                                                                                        "1 min"))
                                                                        .build(),
                                                                0))
                                                .getScanRuntimeProvider())
                                .createInputFormat())
                .convert(row);
    }

    private static RowData lookedUp(BigtableDynamicSource source, Row row) {
        return ((BigtableRowDataLookupFunction)
                        ((LookupFunctionProvider) lookupProvider(source, 0)).createLookupFunction())
                .support()
                .convert(row)
                .iterator()
                .next();
    }

    @Test
    void copiesAndComparesBothClientMetricsChoices() {
        BigtableDynamicSource chosen =
                minimal()
                        .exportClientMetricsToFlink(true)
                        .exportClientMetricsToCloudMonitoring(false)
                        .build();

        assertThat(chosen.copy()).isEqualTo(chosen).hasSameHashCodeAs(chosen);
        assertThat(configOf((BigtableDynamicSource) chosen.copy()).isExportClientMetricsToFlink())
                .isTrue();
        assertThat(chosen)
                .isNotEqualTo(minimal().exportClientMetricsToCloudMonitoring(false).build())
                .isNotEqualTo(minimal().exportClientMetricsToFlink(true).build());
    }

    @Test
    void carriesTheTracingChoiceToTheScanAndEveryLookup() throws Exception {
        BigtableDynamicSource traced = minimal().openTelemetryTracing(true).build();

        assertThat(traced.copy()).isEqualTo(traced).hasSameHashCodeAs(traced);
        assertThat(traced).isNotEqualTo(minimal().build());
        assertThat(configOf((BigtableDynamicSource) traced.copy()).getOpenTelemetrySupplier())
                .isNotNull();
        assertThat(configOf(minimal().build()).getOpenTelemetrySupplier()).isNull();

        // A lookup resolves the supplier when it opens, and the global instance of a process that
        // registered none is refused there, so the refusal shows the choice arrived.
        GlobalOpenTelemetry.resetForTest();
        for (String[] mode :
                new String[][] {
                    {},
                    {"lookup.async", "true"},
                    {"lookup.cache", "full", "lookup.full-cache.periodic-reload.interval", "1 min"}
                }) {
            assertThatThrownBy(() -> openLookup(true, mode))
                    .as(Arrays.toString(mode))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("no-op tracer provider");
            assertThatCode(() -> openLookup(false, mode))
                    .as(Arrays.toString(mode))
                    .doesNotThrowAnyException();
        }
    }

    private static void openLookup(boolean tracing, String... options) throws Exception {
        LookupRuntimeProvider provider =
                lookupProvider(
                        minimal()
                                .openTelemetryTracing(tracing)
                                .lookupOptions(lookupOptions(options))
                                .build(),
                        0);
        if (provider instanceof FullCachingLookupProvider) {
            ((BigtableFullCacheInputFormat)
                            ((InputFormatProvider)
                                            ((FullCachingLookupProvider) provider)
                                                    .getScanRuntimeProvider())
                                    .createInputFormat())
                    .configure(new Configuration());
            return;
        }
        BigtableRowDataLookup support =
                provider instanceof AsyncLookupFunctionProvider
                        ? ((BigtableRowDataAsyncLookupFunction)
                                        ((AsyncLookupFunctionProvider) provider)
                                                .createAsyncLookupFunction())
                                .support()
                        : ((BigtableRowDataLookupFunction)
                                        ((LookupFunctionProvider) provider).createLookupFunction())
                                .support();
        BigtableDataClientRowLookup lookup = pointLookupOf(support);
        try {
            lookup.open(new MetricListener().getMetricGroup());
        } finally {
            lookup.close();
        }
    }

    @Test
    void anUnsetChoiceIsLeftToTheBuilderAndResolvedForTheLookups() throws Exception {
        // ADR-0139: the scan's builder applies its own default; the lookups, which have no
        // builder, resolve an unset choice to the same shared default.
        BigtableDynamicSource unset = minimal().emulatorEndpoint(null).build();

        assertThat(configOf(unset).isExportClientMetricsToFlink())
                .isEqualTo(BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK);
        ClientMetricsSettings.assertAsShipped(
                ((DataClientRowStreamOpener) configOf(unset).getOpener())
                        .settings(BigtableReadTarget.table(TABLE, null)));
        ClientMetricsSettings.assertAsShipped(
                pointLookupOf(
                                ((BigtableRowDataLookupFunction)
                                                ((LookupFunctionProvider) lookupProvider(unset, 0))
                                                        .createLookupFunction())
                                        .support())
                        .settings(null));
        // Unset, the lookup registers only if the default exports to Flink. Against an endpoint
        // nothing listens on, as minimal() sets, so opening it connects nowhere.
        MetricListener listener = new MetricListener();
        BigtableDataClientRowLookup opened =
                pointLookupOf(
                        ((BigtableRowDataLookupFunction)
                                        ((LookupFunctionProvider)
                                                        lookupProvider(minimal().build(), 0))
                                                .createLookupFunction())
                                .support());
        opened.open(listener.getMetricGroup());
        opened.close();
        assertThat(listener.getCounter("rpcMethod", "ReadRow", "operations").isPresent())
                .isEqualTo(BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK);
        AsyncLookupFunction async =
                ((AsyncLookupFunctionProvider)
                                lookupProvider(
                                        minimal()
                                                .emulatorEndpoint(null)
                                                .lookupOptions(
                                                        lookupOptions("lookup.async", "true"))
                                                .build(),
                                        0))
                        .createAsyncLookupFunction();
        ClientMetricsSettings.assertAsShipped(
                pointLookupOf(((BigtableRowDataAsyncLookupFunction) async).support())
                        .settings(null));
        FullCachingLookupProvider full =
                (FullCachingLookupProvider)
                        lookupProvider(
                                minimal()
                                        .emulatorEndpoint(null)
                                        .lookupOptions(
                                                lookupOptions(
                                                        "lookup.cache",
                                                        "full",
                                                        "lookup.full-cache.periodic-reload.interval",
                                                        "1 min"))
                                        .build(),
                                0);
        ClientMetricsSettings.assertAsShipped(
                ((BigtableFullCacheInputFormat)
                                ((InputFormatProvider) full.getScanRuntimeProvider())
                                        .createInputFormat())
                        .settings());
        assertThat(unset)
                .isNotEqualTo(
                        minimal().emulatorEndpoint(null).exportClientMetricsToFlink(false).build())
                .isNotEqualTo(
                        minimal()
                                .emulatorEndpoint(null)
                                .exportClientMetricsToCloudMonitoring(true)
                                .build());
    }

    private static BigtableDataClientRowLookup pointLookupOf(BigtableRowDataLookup support) {
        return (BigtableDataClientRowLookup) support.seam();
    }

    @Test
    void selectsExactlyOneProviderShapeForEveryPointLookupMode() {
        assertThat(lookupProvider(minimal().build(), 0))
                .isInstanceOf(LookupFunctionProvider.class)
                .isNotInstanceOf(AsyncLookupFunctionProvider.class);

        assertThat(
                        lookupProvider(
                                minimal()
                                        .lookupOptions(lookupOptions("lookup.async", "true"))
                                        .build(),
                                0))
                .isInstanceOf(AsyncLookupFunctionProvider.class)
                .isNotInstanceOf(LookupFunctionProvider.class);

        assertThat(
                        lookupProvider(
                                minimal()
                                        .lookupOptions(
                                                lookupOptions(
                                                        "lookup.cache",
                                                        "partial",
                                                        "lookup.partial-cache.max-rows",
                                                        "10"))
                                        .build(),
                                0))
                .isInstanceOf(PartialCachingLookupProvider.class);

        assertThat(
                        lookupProvider(
                                minimal()
                                        .lookupOptions(
                                                lookupOptions(
                                                        "lookup.async",
                                                        "true",
                                                        "lookup.cache",
                                                        "partial",
                                                        "lookup.partial-cache.max-rows",
                                                        "10"))
                                        .build(),
                                0))
                .isInstanceOf(PartialCachingAsyncLookupProvider.class);

        assertThat(
                        lookupProvider(
                                minimal()
                                        .lookupOptions(
                                                lookupOptions(
                                                        "lookup.cache",
                                                        "full",
                                                        "lookup.full-cache.periodic-reload.interval",
                                                        "1 min"))
                                        .build(),
                                0))
                .isInstanceOf(FullCachingLookupProvider.class);
    }

    @Test
    void aFullCacheLoaderUsesTheFilteredScanPlan() {
        BigtableDynamicSource source =
                minimal()
                        .rangeStartClosed(key("a"))
                        .rangeEndOpen(key("z"))
                        .lookupOptions(
                                lookupOptions(
                                        "lookup.cache",
                                        "full",
                                        "lookup.full-cache.periodic-reload.interval",
                                        "1 min"))
                        .build();
        source.applyFilters(
                Arrays.asList(
                        call(
                                BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
                                rowKey(),
                                literal("b")),
                        call(BuiltInFunctionDefinitions.EQUALS, qualifier(), literal("alice"))));

        FullCachingLookupProvider provider = (FullCachingLookupProvider) lookupProvider(source, 0);
        BigtableFullCacheInputFormat inputFormat =
                (BigtableFullCacheInputFormat)
                        ((InputFormatProvider) provider.getScanRuntimeProvider())
                                .createInputFormat();

        assertThat(inputFormat.getRanges().stream().map(RowRanges::format))
                .containsExactly("[b, z)");
        assertThat(inputFormat.getFilter().toProto())
                .isEqualTo(
                        latestVersionOf(
                                FILTERS.condition(
                                                FILTERS.chain()
                                                        .filter(FILTERS.family().exactMatch("cf1"))
                                                        .filter(
                                                                FILTERS.qualifier()
                                                                        .exactMatch("a")))
                                        .then(
                                                FILTERS.interleave()
                                                        .filter(FILTERS.family().exactMatch("cf1"))
                                                        .filter(
                                                                FILTERS.family()
                                                                        .exactMatch("cf2")))));
    }

    @Test
    void anEmptyExactFilterMakesTheFullCacheLoaderFinishWithoutARead() throws Exception {
        BigtableDynamicSource source =
                minimal()
                        .lookupOptions(
                                lookupOptions(
                                        "lookup.cache",
                                        "full",
                                        "lookup.full-cache.periodic-reload.interval",
                                        "1 min"))
                        .build();
        source.applyFilters(
                java.util.Collections.singletonList(
                        call(BuiltInFunctionDefinitions.IS_NULL, rowKey())));
        FullCachingLookupProvider provider = (FullCachingLookupProvider) lookupProvider(source, 0);
        BigtableFullCacheInputFormat inputFormat =
                (BigtableFullCacheInputFormat)
                        ((InputFormatProvider) provider.getScanRuntimeProvider())
                                .createInputFormat();

        assertThat(inputFormat.getRanges()).isEmpty();
        try {
            inputFormat.open(new GenericInputSplit(0, 1));
            assertThat(inputFormat.reachedEnd()).isTrue();
        } finally {
            inputFormat.close();
        }
    }

    @Test
    void lookupKeysIndexThePostProjectionRow() {
        BigtableDynamicSource projected = minimal().build();
        projected.applyProjection(new int[][] {{2}, {0}}, projectedType("cf2", "rowkey"));

        assertThat(lookupProvider(projected, 1)).isInstanceOf(LookupFunctionProvider.class);
        assertThatThrownBy(() -> lookupProvider(projected, 0))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("row-key column 'rowkey'");
    }

    @Test
    void acceptsRowEqualityKeysButRefusesThemWithFullCache() {
        BigtableDynamicSource source = minimal().build();
        assertThat(source.getLookupRuntimeProvider(lookupContext(new int[][] {{1}, {0}})))
                .isInstanceOf(LookupFunctionProvider.class);
        BigtableDynamicSource full =
                minimal()
                        .lookupOptions(
                                lookupOptions(
                                        "lookup.cache",
                                        "FULL",
                                        "lookup.full-cache.periodic-reload.interval",
                                        "1 min"))
                        .build();
        assertThatThrownBy(
                        () -> full.getLookupRuntimeProvider(lookupContext(new int[][] {{0}, {1}})))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("FULL requires only the row-key column");
    }

    @Test
    void rejectsAKeyWithoutTheRowKeyOrANestedLookupKey() {
        BigtableDynamicSource source = minimal().build();

        assertThatThrownBy(
                        () ->
                                source.getLookupRuntimeProvider(
                                        lookupContext(new int[][] {{1}, {2}})))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("row-key column 'rowkey'");
        assertThatThrownBy(
                        () -> source.getLookupRuntimeProvider(lookupContext(new int[][] {{1, 0}})))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("row-key column 'rowkey'");
    }

    @Test
    void aConjunctionCallIntersectsItsRowKeyRanges() {
        BigtableDynamicSource source = minimal().build();
        ResolvedExpression filter =
                call(
                        BuiltInFunctionDefinitions.AND,
                        call(
                                BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
                                rowKey(),
                                literal("b")),
                        call(BuiltInFunctionDefinitions.LESS_THAN, rowKey(), literal("m")));

        SupportsFilterPushDown.Result result =
                source.applyFilters(java.util.Collections.singletonList(filter));

        assertThat(result.getAcceptedFilters()).containsExactly(filter);
        assertThat(result.getRemainingFilters()).isEmpty();
        assertThat(rangesOf(configOf(source))).containsExactly("[b, m)");
    }

    @Test
    void aConjunctionCallChainsEveryQualifierItCanPrefilterOn() {
        NestedFieldReferenceExpression other =
                new NestedFieldReferenceExpression(
                        new String[] {"cf2", "m"}, new int[] {2, 0}, DataTypes.DOUBLE());
        ResolvedExpression filter =
                call(
                        BuiltInFunctionDefinitions.AND,
                        call(BuiltInFunctionDefinitions.EQUALS, qualifier(), literal("alice")),
                        call(BuiltInFunctionDefinitions.IS_NOT_NULL, other));

        BigtableFilterPushDown.State state =
                BigtableFilterPushDown.translate(
                        SCHEMA, java.util.Collections.singletonList(filter), TrailingBytes.IGNORE);

        assertThat(state.cellPredicate().toProto())
                .isEqualTo(
                        FILTERS.condition(
                                        FILTERS.chain()
                                                .filter(FILTERS.family().exactMatch("cf1"))
                                                .filter(FILTERS.qualifier().exactMatch("a")))
                                .then(
                                        FILTERS.chain()
                                                .filter(FILTERS.family().exactMatch("cf2"))
                                                .filter(FILTERS.qualifier().exactMatch("m")))
                                .toProto());
    }

    @Test
    void aRowKeyIsNotNullTestKeepsEveryRow() {
        BigtableDynamicSource source = minimal().build();

        source.applyFilters(
                java.util.Collections.singletonList(
                        call(BuiltInFunctionDefinitions.IS_NOT_NULL, rowKey())));

        // Not the same as no row-key pushdown: the sibling IS NULL test blocks every row, and this
        // one has to keep them, so the scan is the whole table rather than the block filter.
        assertThat(rangesOf(configOf(source))).containsExactly("(*, *)");
        assertThat(configOf(source).getFilter().toProto()).isNotEqualTo(FILTERS.block().toProto());
    }

    @Test
    void anInclusiveUpperBoundKeepsItsOwnRowKey() {
        BigtableDynamicSource source = minimal().build();

        source.applyFilters(
                java.util.Collections.singletonList(
                        call(
                                BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL,
                                rowKey(),
                                literal("m"))));

        assertThat(rangesOf(configOf(source))).containsExactly("(*, m]");
    }

    @Test
    void aLiteralOnTheLeftReversesEveryOrderedComparison() {
        BigtableDynamicSource below = minimal().build();
        BigtableDynamicSource atMost = minimal().build();
        BigtableDynamicSource above = minimal().build();
        BigtableDynamicSource atLeast = minimal().build();

        below.applyFilters(
                java.util.Collections.singletonList(
                        call(BuiltInFunctionDefinitions.LESS_THAN, literal("b"), rowKey())));
        atMost.applyFilters(
                java.util.Collections.singletonList(
                        call(
                                BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL,
                                literal("b"),
                                rowKey())));
        above.applyFilters(
                java.util.Collections.singletonList(
                        call(BuiltInFunctionDefinitions.GREATER_THAN, literal("b"), rowKey())));
        atLeast.applyFilters(
                java.util.Collections.singletonList(
                        call(
                                BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
                                literal("b"),
                                rowKey())));

        assertThat(rangesOf(configOf(below))).containsExactly("(b, *)");
        assertThat(rangesOf(configOf(atMost))).containsExactly("[b, *)");
        assertThat(rangesOf(configOf(above))).containsExactly("(*, b)");
        assertThat(rangesOf(configOf(atLeast))).containsExactly("(*, b]");
    }

    @Test
    void aPredicateOnAFamilyColumnIsNeverARowKeyRange() {
        ResolvedExpression filter =
                call(
                        BuiltInFunctionDefinitions.EQUALS,
                        new FieldReferenceExpression("cf1", PHYSICAL.getChildren().get(1), 0, 1),
                        literal("alice"));

        BigtableFilterPushDown.State state =
                BigtableFilterPushDown.translate(
                        SCHEMA, java.util.Collections.singletonList(filter), TrailingBytes.IGNORE);

        assertThat(state.rowKeyRanges()).isNull();
        assertThat(state.result().getAcceptedFilters()).isEmpty();
        assertThat(state.result().getRemainingFilters()).containsExactly(filter);
    }

    @Test
    void fixedWidthTemporalEqualityIncludesEveryIgnoredSuffixByte() {
        DataType physical = DataTypes.ROW(DataTypes.FIELD("rowkey", DataTypes.DATE()));
        BigtableTableSchema schema = BigtableTableSchema.of((RowType) physical.getLogicalType());
        FieldReferenceExpression rowKey =
                new FieldReferenceExpression("rowkey", DataTypes.DATE(), 0, 0);
        ValueLiteralExpression day =
                new ValueLiteralExpression(LocalDate.ofEpochDay(7), DataTypes.DATE().notNull());
        ByteString canonical = ByteString.copyFrom(new byte[] {0, 0, 0, 7});
        ByteString suffixed = canonical.concat(ByteString.copyFrom(new byte[] {42}));

        BigtableFilterPushDown.State state =
                BigtableFilterPushDown.translate(
                        schema,
                        java.util.Collections.singletonList(
                                call(BuiltInFunctionDefinitions.EQUALS, rowKey, day)),
                        TrailingBytes.IGNORE);

        assertThat(state.rowKeyRanges())
                .singleElement()
                .satisfies(
                        range -> {
                            assertThat(RowRanges.contains(range, canonical)).isTrue();
                            assertThat(RowRanges.contains(range, suffixed)).isTrue();
                        });
    }
}
