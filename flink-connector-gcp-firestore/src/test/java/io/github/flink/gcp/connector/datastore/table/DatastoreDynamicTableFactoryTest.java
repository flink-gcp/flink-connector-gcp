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

package io.github.flink.gcp.connector.datastore.table;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.streaming.api.lineage.LineageVertexProvider;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.factories.utils.FactoryMocks;
import org.apache.flink.table.runtime.connector.sink.SinkRuntimeProviderContext;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.ExceptionUtils;

import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.lineage.PhysicalResourceFacet;
import io.github.flink.gcp.connector.base.lineage.internal.TableLineageSink;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.datastore.DatabaseDestination;
import io.github.flink.gcp.connector.datastore.sink.DatastoreCommitSink;
import io.github.flink.gcp.connector.datastore.sink.DatastoreSinkConfig;
import io.github.flink.gcp.connector.datastore.sink.DatastoreWriterOptions;
import io.github.flink.gcp.connector.datastore.table.sink.RowDataSerializationSchema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Drives the factory without a planner. A refusal is asserted with {@code hasStackTraceContaining}
 * on a phrase only the connector's sentence carries: {@code FactoryUtil} wraps it in a generic
 * message that echoes every {@code WITH} option.
 */
class DatastoreDynamicTableFactoryTest {

    private static final ResolvedSchema KEYED =
            new ResolvedSchema(
                    List.of(
                            Column.physical("id", DataTypes.STRING().notNull()),
                            Column.physical("name", DataTypes.STRING())),
                    List.of(),
                    UniqueConstraint.primaryKey("pk", List.of("id")));

    private static final ResolvedSchema UNKEYED =
            ResolvedSchema.of(
                    Column.physical("id", DataTypes.STRING()),
                    Column.physical("name", DataTypes.STRING()));

    private static Map<String, String> options() {
        Map<String, String> options = new HashMap<>();
        options.put("connector", DatastoreDynamicTableFactory.IDENTIFIER);
        options.put("project", "my-project");
        options.put("kind", "Order");
        return options;
    }

    private static Map<String, String> options(String key, String value) {
        Map<String, String> options = options();
        options.put(key, value);
        return options;
    }

    private static Sink<?> runtimeSink(ResolvedSchema schema, Map<String, String> options) {
        return ((SinkV2Provider)
                        FactoryMocks.createTableSink(schema, options)
                                .getSinkRuntimeProvider(new SinkRuntimeProviderContext(false)))
                .createSink();
    }

    private static DatastoreSinkConfig<?> config(
            ResolvedSchema schema, Map<String, String> options) {
        Sink<?> sink = runtimeSink(schema, options);
        return ((DatastoreCommitSink<?>) ((TableLineageSink<?>) sink).delegate()).getConfig();
    }

    private static DatastoreTableSchema schema(ResolvedSchema schema, int... keyIndexes) {
        return DatastoreTableSchema.of(
                (RowType) schema.toPhysicalRowDataType().getLogicalType(),
                keyIndexes,
                List.of(),
                List.of(),
                List.of());
    }

    @Test
    void buildsTheConnectorsOwnSinkWithItsDefaultsForWhatADdlCannotSay() {
        DatastoreSinkConfig<?> config = config(KEYED, options());

        assertThat(config.getDatabase()).isEqualTo(DatabaseDestination.of("my-project"));
        assertThat(config.getWriterOptions()).isEqualTo(DatastoreWriterOptions.builder().build());
        assertThat(config.getFailedMutationHandler()).isEqualTo(FailureHandler.failJob());
        assertThat(config.getSerializer())
                .isInstanceOf(RowDataSerializationSchema.class)
                .isEqualTo(
                        new RowDataSerializationSchema(
                                schema(KEYED, 0),
                                DatabaseDestination.of("my-project"),
                                "",
                                "Order",
                                WriteMode.MERGE));
        assertThat(config.getEndpoint().getEmulatorEndpoint()).isNull();
        assertThat(config.getServiceAccountKeyFile()).isNull();
    }

    @Test
    void theNamedDatabaseTheNamespaceAndTheEmulatorReachTheSink() {
        Map<String, String> options = options();
        options.put("database", "orders-db");
        options.put("namespace", "tenant-a");
        options.put("emulator-endpoint", "localhost:8080");
        options.put("sink.write-mode", "replace");
        DatastoreSinkConfig<?> config = config(KEYED, options);

        assertThat(config.getDatabase())
                .isEqualTo(DatabaseDestination.of("my-project", "orders-db"));
        assertThat(config.getEndpoint().getEmulatorEndpoint()).isNotNull();
        assertThat(config.getSerializer())
                .isEqualTo(
                        new RowDataSerializationSchema(
                                schema(KEYED, 0),
                                DatabaseDestination.of("my-project", "orders-db"),
                                "tenant-a",
                                "Order",
                                WriteMode.REPLACE));
    }

    @Test
    void theWriterOptionsReachTheSink() {
        Map<String, String> options = options("sink.buffer-flush.max-mutations", "50");
        options.put("sink.request-timeout", "5 s");

        assertThat(config(KEYED, options).getWriterOptions())
                .isEqualTo(
                        DatastoreWriterOptions.builder()
                                .maxBatchMutations(50)
                                .requestTimeout(Duration.ofSeconds(5))
                                .build());
    }

    @Test
    void aKeyedTableTakesUpsertsAndAnUnkeyedOneInsertsOnly() {
        DynamicTableSink keyed = FactoryMocks.createTableSink(KEYED, options());
        DynamicTableSink unkeyed = FactoryMocks.createTableSink(UNKEYED, options());

        assertThat(keyed.getChangelogMode(ChangelogMode.all()).contains(RowKind.DELETE)).isTrue();
        assertThat(keyed.getChangelogMode(ChangelogMode.all()).contains(RowKind.UPDATE_AFTER))
                .isTrue();
        assertThat(keyed.getChangelogMode(ChangelogMode.all()).contains(RowKind.UPDATE_BEFORE))
                .isFalse();
        assertThat(keyed.getChangelogMode(ChangelogMode.insertOnly()))
                .isEqualTo(ChangelogMode.insertOnly());
        assertThat(unkeyed.getChangelogMode(ChangelogMode.all()))
                .isEqualTo(ChangelogMode.insertOnly());
    }

    @Test
    void anUpdateTableTakesNoDeletes() {
        DynamicTableSink update =
                FactoryMocks.createTableSink(KEYED, options("sink.write-mode", "update"));

        ChangelogMode mode = update.getChangelogMode(ChangelogMode.all());
        assertThat(mode.contains(RowKind.INSERT)).isTrue();
        assertThat(mode.contains(RowKind.UPDATE_AFTER)).isTrue();
        assertThat(mode.contains(RowKind.DELETE)).isFalse();
        assertThat(mode.contains(RowKind.UPDATE_BEFORE)).isFalse();
        assertThat(update.getChangelogMode(ChangelogMode.insertOnly()))
                .isEqualTo(ChangelogMode.insertOnly());
    }

    @Test
    void anUpdateOfATableWithNoPropertyIsRefused() {
        ResolvedSchema keyOnly =
                new ResolvedSchema(
                        List.of(Column.physical("id", DataTypes.STRING().notNull())),
                        List.of(),
                        UniqueConstraint.primaryKey("pk", List.of("id")));

        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSink(
                                        keyOnly, options("sink.write-mode", "update")))
                .hasStackTraceContaining("there is no property to replace");
        assertThat(FactoryMocks.createTableSink(keyOnly, options("sink.write-mode", "merge")))
                .isNotNull();
    }

    @Test
    void theSinkReportsTheKindUnderTheTablesName() {
        Map<String, String> options = options("database", "db");
        options.put("namespace", "tenant-a");
        Sink<?> sink = runtimeSink(KEYED, options);

        assertThat(((LineageVertexProvider) sink).getLineageVertex().datasets())
                .singleElement()
                .satisfies(
                        dataset -> {
                            assertThat(dataset.name()).isEqualTo("default.default.t1");
                            assertThat(dataset.namespace())
                                    .isEqualTo("datastore://my-project/db/tenant-a");
                            assertThat(dataset.facets()).containsOnlyKeys("gcp");
                            assertThat(
                                            ((PhysicalResourceFacet) dataset.facets().get("gcp"))
                                                    .resources())
                                    .singleElement()
                                    .satisfies(
                                            resource -> {
                                                assertThat(resource.kind())
                                                        .isEqualTo("datastore-kind");
                                                assertThat(resource.name()).isEqualTo("Order");
                                                assertThat(resource.identity())
                                                        .isEqualTo(
                                                                Map.of(
                                                                        "project",
                                                                        "my-project",
                                                                        "database",
                                                                        "db",
                                                                        "namespace",
                                                                        "tenant-a",
                                                                        "kind",
                                                                        "Order"));
                                            });
                        });
    }

    @Test
    void theDefaultDatabaseAndNamespaceAreReportedAsTheSourceReportsThem() {
        Sink<?> sink = runtimeSink(KEYED, options());

        assertThat(((LineageVertexProvider) sink).getLineageVertex().datasets())
                .singleElement()
                .satisfies(
                        dataset ->
                                assertThat(dataset.namespace())
                                        .isEqualTo("datastore://my-project/(default)"));
    }

    @Test
    void theKeyFileTheEndpointAndTheParallelismReachTheRuntimeSink() {
        Map<String, String> withKeyFile = options("service-account-key-file", "/secrets/key.json");
        withKeyFile.put("sink.parallelism", "3");
        assertThat(config(KEYED, withKeyFile).getServiceAccountKeyFile())
                .isEqualTo("/secrets/key.json");
        assertThat(
                        ((SinkV2Provider)
                                        FactoryMocks.createTableSink(KEYED, withKeyFile)
                                                .getSinkRuntimeProvider(
                                                        new SinkRuntimeProviderContext(false)))
                                .getParallelism())
                .contains(3);

        assertThat(
                        config(KEYED, options("emulator-endpoint", "localhost:8085"))
                                .getEndpoint()
                                .getEmulatorEndpoint())
                .isEqualTo(EmulatorEndpoint.parse("localhost:8085", "emulator-endpoint"));
    }

    @Test
    void aMalformedEmulatorEndpointIsRefusedWhenPlannedUnderItsKey() {
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSink(
                                        KEYED, options("emulator-endpoint", "no-port")))
                .hasStackTraceContaining("emulator-endpoint must be host:port");
        // An HTTP scheme with no host after it, which the sink would otherwise meet only at run
        // time, when its writer removes the scheme as it opens its client on a TaskManager.
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSink(
                                        KEYED, options("emulator-endpoint", "http://:8085")))
                .hasStackTraceContaining("emulator-endpoint must be host:port, was 'http://:8085'");
    }

    @Test
    void copyIsEqualToTheOriginalAndKeepsEveryField() {
        Map<String, String> everything = options("emulator-endpoint", "localhost:8085");
        everything.put("database", "db");
        everything.put("namespace", "ns");
        everything.put("sink.unindexed-columns", "name");
        everything.put("sink.parallelism", "2");
        everything.put("sink.buffer-flush.max-mutations", "17");
        DynamicTableSink sink = FactoryMocks.createTableSink(KEYED, everything);

        assertThat(sink.copy())
                .isEqualTo(sink)
                .isNotEqualTo(FactoryMocks.createTableSink(KEYED, options()));
        for (String[] differing :
                new String[][] {
                    {"namespace", "other"},
                    {"kind", "Other"},
                    {"sink.unindexed-columns", null},
                    {"database", "other"},
                    {"sink.buffer-flush.max-mutations", "18"},
                    {"sink.write-mode", "replace"},
                    {"sink.write-mode", "update"}
                }) {
            Map<String, String> changed = new HashMap<>(everything);
            if (differing[1] == null) {
                changed.remove(differing[0]);
            } else {
                changed.put(differing[0], differing[1]);
            }
            assertThat(FactoryMocks.createTableSink(KEYED, changed))
                    .as(differing[0])
                    .isNotEqualTo(sink);
        }
        Map<String, String> withKeyFile = options("service-account-key-file", "/k.json");
        DynamicTableSink keyed = FactoryMocks.createTableSink(KEYED, withKeyFile);
        assertThat(keyed.copy())
                .isEqualTo(keyed)
                .isNotEqualTo(FactoryMocks.createTableSink(KEYED, options()));
    }

    @Test
    void theTracingOptionReachesTheRuntimeSinkAndIsKeptByACopy() {
        Map<String, String> traced = options("opentelemetry-tracing.enabled", "true");
        DynamicTableSink sink = FactoryMocks.createTableSink(KEYED, traced);

        assertThat(config(KEYED, traced).getOpenTelemetrySupplier())
                .isSameAs(OpenTelemetrySupplier.global());
        assertThat(sink.copy())
                .isEqualTo(sink)
                .hasSameHashCodeAs(sink)
                .isNotEqualTo(FactoryMocks.createTableSink(KEYED, options()));
        assertThat(config(KEYED, options()).getOpenTelemetrySupplier()).isNull();
        assertThat(
                        config(KEYED, options("opentelemetry-tracing.enabled", "false"))
                                .getOpenTelemetrySupplier())
                .isNull();
    }

    @Test
    void aWriteModeIsRefusedOnATableWithoutAKey() {
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSink(
                                        UNKEYED, options("sink.write-mode", "merge")))
                .hasStackTraceContaining("sink.write-mode needs a PRIMARY KEY");
        assertThat(FactoryMocks.createTableSink(UNKEYED, options())).isNotNull();
    }

    @Test
    void theProductionEndpointReachesTheSink() {
        assertThat(
                        config(
                                        KEYED,
                                        options(
                                                "endpoint",
                                                "https://datastore.us-east1.rep.googleapis.com"))
                                .getEndpoint())
                .isEqualTo(
                        ClientEndpoint.service(
                                ServiceEndpoint.parse(
                                        "datastore.us-east1.rep.googleapis.com:443", "endpoint")));

        DynamicTableSink withEndpoint =
                FactoryMocks.createTableSink(
                        KEYED, options("endpoint", "datastore.us-east1.rep.googleapis.com"));
        assertThat(withEndpoint.copy())
                .isEqualTo(withEndpoint)
                .hasSameHashCodeAs(withEndpoint)
                .isNotEqualTo(FactoryMocks.createTableSink(KEYED, options()));
    }

    @Test
    void aMalformedEndpointIsRefusedWhenPlannedUnderItsKey() {
        assertThatThrownBy(() -> FactoryMocks.createTableSink(KEYED, options("endpoint", "host:0")))
                .hasStackTraceContaining(
                        "endpoint must be host, host:port, https://host or https://host:port,"
                                + " with an IPv6 address in brackets and a port in 1..65535, was"
                                + " 'host:0'");
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSink(
                                        KEYED, options("endpoint", "http://host")))
                .hasStackTraceContaining(
                        "endpoint must not be an http:// endpoint, was 'http://host'");
    }

    /**
     * The pair is refused before either value is parsed: a DDL told to remove one of them is not
     * helped by an answer about the other's shape.
     */
    @Test
    void theEndpointAndTheEmulatorAreRefusedTogetherBeforeEitherIsParsed() {
        Map<String, String> both = options("endpoint", "host:0");
        both.put("emulator-endpoint", "no-port");

        assertThatThrownBy(() -> FactoryMocks.createTableSink(KEYED, both))
                .hasStackTraceContaining(
                        "endpoint cannot be combined with emulator-endpoint: the first reaches"
                                + " the service over TLS with credentials")
                .satisfies(
                        e ->
                                assertThat(ExceptionUtils.stringifyException(e))
                                        .doesNotContain("must be host"));
    }

    @Test
    void credentialsAndTheEmulatorAreRefusedTogether() {
        Map<String, String> both = options("emulator-endpoint", "localhost:8080");
        both.put("service-account-key-file", "/key.json");

        assertThatThrownBy(() -> FactoryMocks.createTableSink(KEYED, both))
                .hasStackTraceContaining("an emulator connects without credentials");
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSink(
                                        KEYED, options("service-account-key-file", " ")))
                .hasStackTraceContaining("service-account-key-file must not be blank.");
    }

    @Test
    void aProjectOrDatabaseThatIsNotAPathComponentIsRefusedUnderItsKey() {
        assertThatThrownBy(() -> FactoryMocks.createTableSink(KEYED, options("project", "a/b")))
                .hasStackTraceContaining(
                        "Option 'project' is invalid: project must not contain '/'");
        assertThatThrownBy(() -> FactoryMocks.createTableSink(KEYED, options("database", "a/b")))
                .hasStackTraceContaining(
                        "Option 'database' is invalid: database must not contain '/'");
    }

    @Test
    void aProjectTheClientLibraryRefusesForEveryKeyIsRefusedUnderItsKey() {
        assertThatThrownBy(
                        () -> FactoryMocks.createTableSink(KEYED, options("project", "My_Project")))
                .hasStackTraceContaining("Option 'project' is invalid: projectId My_Project");
    }

    @ParameterizedTest
    @ValueSource(strings = {" ", "__Stat_Kind__"})
    void aKindDatastoreRefusesForEveryEntityIsRefusedUnderItsKey(String kind) {
        assertThatThrownBy(() -> FactoryMocks.createTableSink(KEYED, options("kind", kind)))
                .hasStackTraceContaining("Option 'kind' is invalid:");
    }

    @ParameterizedTest
    @ValueSource(strings = {"__Stat_Kind__", "__kind__", "__reserved__"})
    void theSinkRefusesEveryReservedKindAStatisticsOneIncluded(String kind) {
        // A scan reads a statistics kind (DatastoreDynamicTableSourceFactoryTest); a write to any
        // reserved kind fails, so the sink refuses them all.
        assertThatThrownBy(() -> FactoryMocks.createTableSink(KEYED, options("kind", kind)))
                .hasStackTraceContaining("Option 'kind' is invalid:")
                .hasStackTraceContaining(
                        "reserves for a kind of its own; the table connector writes none");
    }

    @Test
    void aKindLongerThanDatastoreStoresIsRefused() {
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSink(
                                        KEYED, options("kind", "k".repeat(1501))))
                .hasStackTraceContaining("longer than 1500 bytes");
        assertThat(FactoryMocks.createTableSink(KEYED, options("kind", "k".repeat(1500))))
                .isNotNull();
        // Bytes, not characters: 501 three-byte characters are 1,503 bytes.
        assertThatThrownBy(
                        () -> FactoryMocks.createTableSink(KEYED, options("kind", "あ".repeat(501))))
                .hasStackTraceContaining("longer than 1500 bytes");
        assertThat(FactoryMocks.createTableSink(KEYED, options("kind", "____"))).isNotNull();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "a/b", "__reserved__"})
    void aNamespaceDatastoreRefusesForEveryEntityIsRefusedUnderItsKey(String namespace) {
        assertThatThrownBy(
                        () -> FactoryMocks.createTableSink(KEYED, options("namespace", namespace)))
                .hasStackTraceContaining("Option 'namespace' is invalid:");
    }

    @Test
    void aSchemaTheConnectorCannotStoreIsRefusedWhenPlanned() {
        ResolvedSchema intColumn = ResolvedSchema.of(Column.physical("n", DataTypes.INT()));

        assertThatThrownBy(() -> FactoryMocks.createTableSink(intColumn, options()))
                .hasStackTraceContaining("write an INT as a BIGINT");
    }

    @Test
    void anInvertedBackoffIsRefusedInOptionKeys() {
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSink(
                                        KEYED, options("sink.recovery.initial-backoff", "20 s")))
                .hasStackTraceContaining(
                        "'sink.recovery.max-backoff' (PT10S) must be at least"
                                + " 'sink.recovery.initial-backoff' (PT20S)");
    }

    /**
     * Each endpoint's grammar is checked behind the refusals this direction makes outright, so a
     * statement told to remove an option is not first told about an endpoint's shape.
     */
    @ParameterizedTest
    @CsvSource({"endpoint, host:0", "emulator-endpoint, no-port"})
    void theWriteModeRefusalComesBeforeTheEndpointsGrammar(String key, String malformed) {
        Map<String, String> options = options("sink.write-mode", "merge");
        options.put(key, malformed);

        assertThatThrownBy(() -> FactoryMocks.createTableSink(UNKEYED, options))
                .hasStackTraceContaining("sink.write-mode needs a PRIMARY KEY")
                .satisfies(
                        e ->
                                assertThat(ExceptionUtils.stringifyException(e))
                                        .doesNotContain(key + " must be"));
    }

    /** A writer option the sink refuses is reported before either endpoint's grammar too. */
    @ParameterizedTest
    @CsvSource({"endpoint, host:0", "emulator-endpoint, no-port"})
    void aWriterOptionRefusalComesBeforeTheEndpointsGrammar(String key, String malformed) {
        Map<String, String> options = options("sink.buffer-flush.max-size", "11 mb");
        options.put(key, malformed);

        assertThatThrownBy(() -> FactoryMocks.createTableSink(KEYED, options))
                .hasStackTraceContaining("Option 'sink.buffer-flush.max-size' is invalid")
                .satisfies(
                        e ->
                                assertThat(ExceptionUtils.stringifyException(e))
                                        .doesNotContain(key + " must be"));
    }
}
