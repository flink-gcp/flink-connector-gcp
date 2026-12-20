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

package io.github.flink.gcp.connector.firestore.table;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.streaming.api.lineage.LineageVertexProvider;
import org.apache.flink.streaming.api.lineage.SourceLineageVertex;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.factories.utils.FactoryMocks;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;
import org.apache.flink.table.types.DataType;
import org.apache.flink.util.ExceptionUtils;

import com.google.cloud.firestore.FieldPath;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.Query;
import io.github.flink.gcp.connector.base.lineage.PhysicalResourceFacet;
import io.github.flink.gcp.connector.base.lineage.ResourceIdentifier;
import io.github.flink.gcp.connector.base.lineage.internal.TableLineageSource;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.firestore.DatabaseDestination;
import io.github.flink.gcp.connector.firestore.TestDocuments;
import io.github.flink.gcp.connector.firestore.source.FirestoreSourceConfig;
import io.github.flink.gcp.connector.firestore.source.batch.FirestoreBatchSource;
import io.github.flink.gcp.connector.firestore.source.batch.enumerator.DefaultQueryPlannerFactory;
import io.github.flink.gcp.connector.firestore.source.batch.reader.ClientQueryPageReader;
import io.github.flink.gcp.connector.firestore.table.source.FirestoreDynamicSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Drives the factory's scan path without a planner. Refusals are asserted on phrases only the
 * connector's sentence carries: {@code FactoryUtil} echoes every option into its own message.
 */
class FirestoreDynamicTableSourceFactoryTest {

    private static final ResolvedSchema KEYED =
            new ResolvedSchema(
                    List.of(
                            Column.physical("id", DataTypes.STRING().notNull()),
                            Column.physical("name", DataTypes.STRING()),
                            Column.physical("a.b", DataTypes.STRING())),
                    List.of(),
                    UniqueConstraint.primaryKey("pk", List.of("id")));

    private static final ResolvedSchema UNKEYED =
            ResolvedSchema.of(
                    Column.physical("name", DataTypes.STRING()),
                    Column.physical("a.b", DataTypes.STRING()));

    private static Map<String, String> options(String... pairs) {
        Map<String, String> options = new HashMap<>();
        options.put("connector", FirestoreDynamicTableFactory.IDENTIFIER);
        options.put("project", "my-project");
        options.put("collection", "users/alice/orders");
        for (int i = 0; i < pairs.length; i += 2) {
            options.put(pairs[i], pairs[i + 1]);
        }
        return options;
    }

    private static Source<?, ?, ?> runtimeSource(DynamicTableSource source) {
        return ((SourceProvider)
                        ((ScanTableSource) source)
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE))
                .createSource();
    }

    @SuppressWarnings("unchecked")
    private static FirestoreSourceConfig<?> config(Source<?, ?, ?> source) {
        Object delegate = ((TableLineageSource<?, ?, ?>) source).delegate();
        return ((FirestoreBatchSource<?>) delegate).getConfig();
    }

    @Test
    void aCollectionIsReadAsOneQueryWithTheScanConfig() throws Exception {
        DynamicTableSource dynamic =
                FactoryMocks.createTableSource(
                        KEYED,
                        options(
                                "database", "db",
                                "scan.read-time", "2026-10-04T00:00:00Z",
                                "scan.max-rows-per-fetch", "50"));
        FirestoreSourceConfig<?> config = config(runtimeSource(dynamic));

        assertThat(((ScanTableSource) dynamic).getChangelogMode())
                .isEqualTo(ChangelogMode.insertOnly());
        assertThat(config.getDatabase()).isEqualTo(DatabaseDestination.of("my-project", "db"));
        assertThat(config.getCollectionGroup()).isNull();
        assertThat(config.getReadTime()).isEqualTo(Instant.parse("2026-10-04T00:00:00Z"));
        assertThat(config.getPageSize()).isEqualTo(50);
        try (Firestore client = TestDocuments.offlineClient("my-project")) {
            // Only the declared fields are read, each a literal name; the key is the id.
            assertThat(config.getQueryFactory().create(client))
                    .isEqualTo(
                            client.collection("users/alice/orders")
                                    .select(FieldPath.of("name"), FieldPath.of("a.b")));
        }
    }

    @Test
    void aProjectionSelectsLiteralFieldNamesAndTheKeyIsNeverAField() throws Exception {
        FirestoreDynamicSource dynamic =
                (FirestoreDynamicSource) FactoryMocks.createTableSource(KEYED, options());
        dynamic.applyProjection(
                new int[][] {{0}, {2}},
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.STRING().notNull()),
                        DataTypes.FIELD("a.b", DataTypes.STRING())));

        try (Firestore client = TestDocuments.offlineClient("my-project")) {
            assertThat(config(runtimeSource(dynamic)).getQueryFactory().create(client))
                    .isEqualTo(client.collection("users/alice/orders").select(FieldPath.of("a.b")));
        }
    }

    @Test
    void anAcceptedEqualityReachesTheQueryAndEveryPredicateStaysResidual() throws Exception {
        FirestoreDynamicSource dynamic =
                (FirestoreDynamicSource) FactoryMocks.createTableSource(KEYED, options());
        ResolvedExpression pushed = equals("a.b", 2, "x");
        // An id holding '/' would address another collection, so it names no document here.
        ResolvedExpression declined = equals("id", 0, "k/x");

        SupportsFilterPushDown.Result result = dynamic.applyFilters(List.of(pushed, declined));

        assertThat(result.getAcceptedFilters()).containsExactly(pushed);
        assertThat(result.getRemainingFilters()).containsExactly(pushed, declined);
        try (Firestore client = TestDocuments.offlineClient("my-project")) {
            assertThat(config(runtimeSource(dynamic)).getQueryFactory().create(client))
                    .isEqualTo(
                            client.collection("users/alice/orders")
                                    .whereEqualTo(FieldPath.of("a.b"), "x")
                                    .select(FieldPath.of("name"), FieldPath.of("a.b")));
            assertThat(config(runtimeSource(dynamic.copy())).getQueryFactory().create(client))
                    .isEqualTo(config(runtimeSource(dynamic)).getQueryFactory().create(client));
        }
        assertThat(dynamic.copy()).isEqualTo(dynamic);
        assertThat(dynamic).isNotEqualTo(FactoryMocks.createTableSource(KEYED, options()));
    }

    @Test
    void aPushedLimitBoundsTheCollectionQueryAndComparesByIt() throws Exception {
        FirestoreDynamicSource dynamic =
                (FirestoreDynamicSource) FactoryMocks.createTableSource(KEYED, options());
        dynamic.applyLimit(5);

        try (Firestore client = TestDocuments.offlineClient("my-project")) {
            assertThat(config(runtimeSource(dynamic)).getQueryFactory().create(client))
                    .isEqualTo(
                            client.collection("users/alice/orders")
                                    .select(FieldPath.of("name"), FieldPath.of("a.b"))
                                    .limit(5));
        }
        assertThat(dynamic.copy()).isEqualTo(dynamic).hasSameHashCodeAs(dynamic);
        assertThat(dynamic).isNotEqualTo(FactoryMocks.createTableSource(KEYED, options()));
    }

    @Test
    void aLimitedCollectionGroupScanIsOneQueryWithoutPartitions() throws Exception {
        FirestoreDynamicSource dynamic =
                (FirestoreDynamicSource)
                        FactoryMocks.createTableSource(
                                UNKEYED,
                                options(
                                        "scan.collection-group", "true",
                                        "scan.partition.max-partitions", "16"));
        dynamic.applyLimit(5);
        FirestoreSourceConfig<?> config = config(runtimeSource(dynamic));

        assertThat(config.getCollectionGroup()).isNull();
        assertThat(config.getPartitionCount()).isNull();
        assertThat(dynamic.copy()).isEqualTo(dynamic).hasSameHashCodeAs(dynamic);

        // A limit past an int is not pushed, so the scan stays partitioned.
        FirestoreDynamicSource tooLarge =
                (FirestoreDynamicSource)
                        FactoryMocks.createTableSource(
                                UNKEYED,
                                options(
                                        "scan.collection-group", "true",
                                        "scan.partition.max-partitions", "16"));
        tooLarge.applyLimit(Integer.MAX_VALUE + 1L);
        FirestoreSourceConfig<?> partitioned = config(runtimeSource(tooLarge));
        assertThat(partitioned.getCollectionGroup()).isEqualTo("orders");
        assertThat(partitioned.getPartitionCount()).isEqualTo(16);
        try (Firestore client = TestDocuments.offlineClient("my-project")) {
            assertThat(config.getQueryFactory().create(client))
                    .isEqualTo(
                            client.collectionGroup("orders")
                                    .select(FieldPath.of("name"), FieldPath.of("a.b"))
                                    .limit(5));
        }
    }

    @Test
    void aLimitPastAnIntOrBesideAPushedFilterIsNotSent() throws Exception {
        FirestoreDynamicSource tooLarge =
                (FirestoreDynamicSource) FactoryMocks.createTableSource(KEYED, options());
        tooLarge.applyLimit(Integer.MAX_VALUE + 1L);
        FirestoreDynamicSource filtered =
                (FirestoreDynamicSource) FactoryMocks.createTableSource(KEYED, options());
        filtered.applyFilters(List.of(equals("a.b", 2, "x")));
        filtered.applyLimit(5);

        try (Firestore client = TestDocuments.offlineClient("my-project")) {
            Query all =
                    client.collection("users/alice/orders")
                            .select(FieldPath.of("name"), FieldPath.of("a.b"));
            assertThat(config(runtimeSource(tooLarge)).getQueryFactory().create(client))
                    .isEqualTo(all);
            // The planner never pushes both; a scan that had both would stop early.
            assertThat(config(runtimeSource(filtered)).getQueryFactory().create(client))
                    .isEqualTo(
                            client.collection("users/alice/orders")
                                    .whereEqualTo(FieldPath.of("a.b"), "x")
                                    .select(FieldPath.of("name"), FieldPath.of("a.b")));
        }
        FirestoreDynamicSource maxInt =
                (FirestoreDynamicSource) FactoryMocks.createTableSource(KEYED, options());
        maxInt.applyLimit(Integer.MAX_VALUE);
        try (Firestore client = TestDocuments.offlineClient("my-project")) {
            assertThat(config(runtimeSource(maxInt)).getQueryFactory().create(client))
                    .isEqualTo(
                            client.collection("users/alice/orders")
                                    .select(FieldPath.of("name"), FieldPath.of("a.b"))
                                    .limit(Integer.MAX_VALUE));
        }
    }

    @Test
    void aNestedProjectionReadsItsPathAndComparesByIt() throws Exception {
        ResolvedSchema nested =
                new ResolvedSchema(
                        List.of(
                                Column.physical("id", DataTypes.STRING().notNull()),
                                Column.physical(
                                        "r",
                                        DataTypes.ROW(
                                                DataTypes.FIELD("a", DataTypes.STRING()),
                                                DataTypes.FIELD("b", DataTypes.STRING())))),
                        List.of(),
                        UniqueConstraint.primaryKey("pk", List.of("id")));
        DataType produced = DataTypes.ROW(DataTypes.FIELD("r_a", DataTypes.STRING()));
        FirestoreDynamicSource ra =
                (FirestoreDynamicSource) FactoryMocks.createTableSource(nested, options());
        FirestoreDynamicSource same =
                (FirestoreDynamicSource) FactoryMocks.createTableSource(nested, options());
        FirestoreDynamicSource rb =
                (FirestoreDynamicSource) FactoryMocks.createTableSource(nested, options());
        ra.applyProjection(new int[][] {{1, 0}}, produced);
        same.applyProjection(new int[][] {{1, 0}}, produced);
        rb.applyProjection(new int[][] {{1, 1}}, produced);

        assertThat(ra.supportsNestedProjection()).isTrue();
        assertThat(same).isEqualTo(ra).hasSameHashCodeAs(ra);
        assertThat(rb).isNotEqualTo(ra);
        try (Firestore client = TestDocuments.offlineClient("my-project")) {
            assertThat(config(runtimeSource(ra)).getQueryFactory().create(client))
                    .isEqualTo(
                            client.collection("users/alice/orders").select(FieldPath.of("r", "a")));
        }
    }

    @Test
    void aCollectionGroupScanAcceptsNoFilter() {
        FirestoreDynamicSource dynamic =
                (FirestoreDynamicSource)
                        FactoryMocks.createTableSource(
                                UNKEYED, options("scan.collection-group", "true"));
        ResolvedExpression filter = equals("name", 0, "x");

        SupportsFilterPushDown.Result result = dynamic.applyFilters(List.of(filter));

        assertThat(result.getAcceptedFilters()).isEmpty();
        assertThat(result.getRemainingFilters()).containsExactly(filter);
    }

    private static ResolvedExpression equals(String column, int index, String value) {
        return CallExpression.permanent(
                BuiltInFunctionDefinitions.EQUALS,
                List.of(
                        new FieldReferenceExpression(column, DataTypes.STRING(), 0, index),
                        new ValueLiteralExpression(value)),
                DataTypes.BOOLEAN());
    }

    @Test
    void aCollectionGroupScanPartitionsAndSelectsLiteralNames() {
        FirestoreDynamicSource dynamic =
                (FirestoreDynamicSource)
                        FactoryMocks.createTableSource(
                                UNKEYED,
                                options(
                                        "scan.collection-group", "true",
                                        "scan.partition.max-partitions", "8"));
        FirestoreSourceConfig<?> all = config(runtimeSource(dynamic));

        assertThat(all.getCollectionGroup()).isEqualTo("orders");
        assertThat(all.getPartitionCount()).isEqualTo(8);
        // The encoded field paths: a dotted name is one field, in backticks.
        assertThat(all.getFieldMask()).containsExactly("name", "`a.b`");

        dynamic.applyProjection(
                new int[][] {{1}}, DataTypes.ROW(DataTypes.FIELD("a.b", DataTypes.STRING())));
        assertThat(config(runtimeSource(dynamic)).getFieldMask()).containsExactly("`a.b`");

        dynamic.applyProjection(new int[0][], DataTypes.ROW());
        assertThat(config(runtimeSource(dynamic)).getFieldMask()).containsExactly("__name__");
    }

    @Test
    void aCollectionGroupTableCannotDeclareAPrimaryKey() {
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSource(
                                        KEYED, options("scan.collection-group", "true")))
                .hasStackTraceContaining("whose ids repeat across them");
    }

    @Test
    void theScanReportsTheCollectionOrTheGroupUnderTheTablesName() {
        ResourceIdentifier collection = resource(KEYED, options("database", "db"));
        assertThat(collection.kind()).isEqualTo("firestore-collection");
        assertThat(collection.namespace()).isEqualTo("firestore://my-project/db");
        assertThat(collection.name()).isEqualTo("users/alice/orders");
        assertThat(collection.identity())
                .isEqualTo(
                        Map.of(
                                "project", "my-project",
                                "database", "db",
                                "collection", "users/alice/orders"));

        Source<?, ?, ?> group =
                runtimeSource(
                        FactoryMocks.createTableSource(
                                UNKEYED,
                                options("database", "db", "scan.collection-group", "true")));
        ResourceIdentifier groupResource = resource(group);
        assertThat(groupResource.kind()).isEqualTo("firestore-collection-group");
        assertThat(groupResource.namespace()).isEqualTo("firestore://my-project/db");
        assertThat(groupResource.name()).isEqualTo("orders");
        // The DataStream source names the same group itself.
        assertThat(groupResource)
                .isEqualTo(
                        ((PhysicalResourceFacet)
                                        ((LineageVertexProvider)
                                                        ((TableLineageSource<?, ?, ?>) group)
                                                                .delegate())
                                                .getLineageVertex()
                                                .datasets()
                                                .get(0)
                                                .facets()
                                                .get("gcp"))
                                .resources()
                                .get(0));

        SourceLineageVertex vertex =
                (SourceLineageVertex)
                        ((LineageVertexProvider)
                                        runtimeSource(
                                                FactoryMocks.createTableSource(KEYED, options())))
                                .getLineageVertex();
        assertThat(vertex.boundedness()).isEqualTo(Boundedness.BOUNDED);
        assertThat(vertex.datasets())
                .singleElement()
                .satisfies(d -> assertThat(d.name()).isEqualTo("default.default.t1"));
    }

    private static ResourceIdentifier resource(ResolvedSchema schema, Map<String, String> options) {
        return resource(runtimeSource(FactoryMocks.createTableSource(schema, options)));
    }

    private static ResourceIdentifier resource(Source<?, ?, ?> source) {
        return ((PhysicalResourceFacet)
                        ((LineageVertexProvider) source)
                                .getLineageVertex()
                                .datasets()
                                .get(0)
                                .facets()
                                .get("gcp"))
                .resources()
                .get(0);
    }

    @Test
    void theKeyFileAndTheParallelismReachTheRuntimeSource() {
        DynamicTableSource dynamic =
                FactoryMocks.createTableSource(
                        KEYED,
                        options(
                                "service-account-key-file", "/secrets/key.json",
                                "scan.parallelism", "3"));
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) dynamic)
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);

        assertThat(provider.getParallelism()).contains(3);
        assertThat(config(provider.createSource()).getServiceAccountKeyFile())
                .isEqualTo("/secrets/key.json");
    }

    @Test
    void theEndpointReachesTheScanAndIsCheckedAndKeptByACopy() {
        assertThatThrownBy(
                        () -> FactoryMocks.createTableSource(KEYED, options("endpoint", "host:0")))
                .hasStackTraceContaining(
                        "endpoint must be host, host:port, https://host or https://host:port");
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSource(
                                        KEYED,
                                        options(
                                                "endpoint", "firestore.us-east1.rep.googleapis.com",
                                                "emulator-endpoint", "localhost:8085")))
                .hasStackTraceContaining("endpoint cannot be combined with emulator-endpoint");

        DynamicTableSource withEndpoint =
                FactoryMocks.createTableSource(
                        KEYED, options("endpoint", "firestore.us-east1.rep.googleapis.com"));
        assertThat(withEndpoint.copy())
                .isEqualTo(withEndpoint)
                .hasSameHashCodeAs(withEndpoint)
                .isNotEqualTo(FactoryMocks.createTableSource(KEYED, options()));

        // The scan's planner and readers take it through the runtime source's builder.
        ClientEndpoint expected =
                ClientEndpoint.service(
                        ServiceEndpoint.parse("firestore.us-east1.rep.googleapis.com", "endpoint"));
        FirestoreSourceConfig<?> config = config(runtimeSource(withEndpoint));
        assertThat(((DefaultQueryPlannerFactory) config.getPlannerFactory()).getEndpoint())
                .isEqualTo(expected);
        assertThat(((ClientQueryPageReader) config.getPageReader()).getEndpoint())
                .isEqualTo(expected);
    }

    @Test
    void theSharedChecksRefuseOnTheScanPathToo() {
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSource(
                                        KEYED,
                                        options(
                                                "emulator-endpoint", "localhost:8085",
                                                "service-account-key-file", "/k.json")))
                .hasStackTraceContaining("an emulator connects without credentials");
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSource(
                                        KEYED, options("emulator-endpoint", "no-port")))
                .hasStackTraceContaining("emulator-endpoint must be host:port");
        // An HTTP scheme with no host after it, which a client would otherwise meet only at run
        // time, when it removes the scheme: the enumerator's on the JobManager, or a reader's.
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSource(
                                        KEYED, options("emulator-endpoint", "http://:8085")))
                .hasStackTraceContaining("emulator-endpoint must be host:port, was 'http://:8085'");
    }

    @Test
    void theSourceReadsTheFourMetadataKeysInOrder() {
        FirestoreDynamicSource dynamic =
                (FirestoreDynamicSource) FactoryMocks.createTableSource(KEYED, options());

        assertThat(dynamic.listReadableMetadata().keySet())
                .containsExactly("document-path", "create-time", "update-time", "read-time");
    }

    @Test
    void copyIsEqualToTheOriginalAndKeepsTheProjectionAndMetadata() {
        FirestoreDynamicSource dynamic =
                (FirestoreDynamicSource)
                        FactoryMocks.createTableSource(
                                KEYED,
                                options(
                                        "type-mismatch-policy",
                                        "null",
                                        "scan.max-rows-per-fetch",
                                        "9"));
        dynamic.applyProjection(
                new int[][] {{1}}, DataTypes.ROW(DataTypes.FIELD("name", DataTypes.STRING())));
        dynamic.applyReadableMetadata(
                List.of("read-time"),
                DataTypes.ROW(
                        DataTypes.FIELD("name", DataTypes.STRING()),
                        DataTypes.FIELD("read-time", DataTypes.TIMESTAMP_LTZ(6).notNull())));

        assertThat(dynamic.copy()).isEqualTo(dynamic);
        assertThat(dynamic.copy()).isNotEqualTo(FactoryMocks.createTableSource(KEYED, options()));
        // One field apart: the policy alone.
        assertThat(FactoryMocks.createTableSource(KEYED, options("type-mismatch-policy", "null")))
                .isNotEqualTo(FactoryMocks.createTableSource(KEYED, options()));
        // And the scan configuration alone.
        assertThat(FactoryMocks.createTableSource(KEYED, options("scan.max-rows-per-fetch", "9")))
                .isNotEqualTo(FactoryMocks.createTableSource(KEYED, options()));
    }

    @Test
    void partitionsWithoutACollectionGroupAreRefused() {
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSource(
                                        KEYED, options("scan.partition.max-partitions", "4")))
                .hasStackTraceContaining("partitions a collection-group scan");
    }

    @Test
    void aReadTimeFinerThanAMicrosecondReachesTheSourceTruncated() {
        FirestoreSourceConfig<?> config =
                config(
                        runtimeSource(
                                FactoryMocks.createTableSource(
                                        KEYED,
                                        options(
                                                "scan.read-time",
                                                "2026-10-10T00:00:00.123456789Z"))));

        assertThat(config.getReadTime()).isEqualTo(Instant.parse("2026-10-10T00:00:00.123456Z"));
    }

    @Test
    void aReadTimeThatIsNotAnInstantIsRefusedUnderItsKey() {
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSource(
                                        KEYED, options("scan.read-time", "yesterday")))
                .hasStackTraceContaining(
                        "Option 'scan.read-time' is invalid: 'yesterday' is not an ISO-8601"
                                + " instant");
    }

    @ParameterizedTest
    @ValueSource(strings = {"scan.max-rows-per-fetch", "scan.partition.max-partitions"})
    void aValueTheBuilderRefusesIsRenamedToItsKey(String key) {
        Map<String, String> options = options(key, "0");
        options.put("scan.collection-group", "true");

        assertThatThrownBy(() -> FactoryMocks.createTableSource(UNKEYED, options))
                .hasStackTraceContaining("Option '" + key + "' is invalid:");
    }

    /**
     * Each endpoint's grammar is checked behind the refusals this direction makes outright, so a
     * statement told to remove an option is not first told about an endpoint's shape.
     */
    @ParameterizedTest
    @CsvSource({"endpoint, host:0", "emulator-endpoint, no-port"})
    void aScanRefusalComesBeforeTheEndpointsGrammar(String key, String malformed) {
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSource(
                                        KEYED,
                                        options("scan.collection-group", "true", key, malformed)))
                .hasStackTraceContaining("so the table cannot declare a PRIMARY KEY")
                .satisfies(
                        e ->
                                assertThat(ExceptionUtils.stringifyException(e))
                                        .doesNotContain(key + " must be"));
    }

    /** A lookup option the source refuses is reported before either endpoint's grammar too. */
    @ParameterizedTest
    @CsvSource({"endpoint, host:0", "emulator-endpoint, no-port"})
    void aLookupRefusalComesBeforeTheEndpointsGrammar(String key, String malformed) {
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSource(
                                        KEYED,
                                        options(
                                                "lookup.async",
                                                "true",
                                                "lookup.cache",
                                                "FULL",
                                                key,
                                                malformed)))
                .hasStackTraceContaining(
                        "'lookup.async' cannot be true when 'lookup.cache' is FULL")
                .satisfies(
                        e ->
                                assertThat(ExceptionUtils.stringifyException(e))
                                        .doesNotContain(key + " must be"));
    }

    @Test
    void theTracingOptionReachesTheScanAndIsKeptByACopy() {
        DynamicTableSource traced =
                FactoryMocks.createTableSource(
                        KEYED, options("opentelemetry-tracing.enabled", "true"));

        assertThat(config(runtimeSource(traced)).getOpenTelemetrySupplier())
                .isSameAs(OpenTelemetrySupplier.global());
        assertThat(traced.copy())
                .isEqualTo(traced)
                .hasSameHashCodeAs(traced)
                .isNotEqualTo(FactoryMocks.createTableSource(KEYED, options()));
        for (Map<String, String> off :
                List.of(options(), options("opentelemetry-tracing.enabled", "false"))) {
            assertThat(
                            config(runtimeSource(FactoryMocks.createTableSource(KEYED, off)))
                                    .getOpenTelemetrySupplier())
                    .isNull();
        }
    }
}
