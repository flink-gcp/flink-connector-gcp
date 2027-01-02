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

package io.github.flink.gcp.connector.bigtable.sql;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.ExceptionUtils;

import com.google.bigtable.admin.v2.ColumnFamily;
import com.google.bigtable.admin.v2.CreateTableRequest;
import com.google.bigtable.admin.v2.InstanceName;
import com.google.bigtable.admin.v2.Table;
import com.google.cloud.bigtable.admin.v2.BigtableTableAdminClientV2;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.models.Query;
import com.google.cloud.bigtable.data.v2.models.Row;
import com.google.cloud.bigtable.data.v2.models.TableId;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.sink.BigtableSink;
import io.github.flink.gcp.connector.bigtable.sink.conditional.BigtableConditionalAsync;
import io.github.flink.gcp.connector.bigtable.sink.conditional.BigtableConditionalSink;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.BigtableReadModifyWriteAsync;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.BigtableReadModifyWriteSink;
import io.github.flink.gcp.connector.bigtable.sink.serializer.BigtableSerializationSchema;
import io.github.flink.gcp.connector.bigtable.source.BigtableChangeStreamSource;
import io.github.flink.gcp.connector.bigtable.source.BigtableSource;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableRowDeserializationSchema;
import io.github.flink.gcp.connector.testutils.bigtable.BigtableEmulatorContainers;
import io.github.flink.gcp.connector.testutils.bigtable.BigtableTestClients;
import io.github.flink.gcp.connector.testutils.sql.AbstractSqlConnectorSmokeITCase;
import io.github.flink.gcp.connector.testutils.sql.ShadedJar;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.BigtableEmulatorContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs a SQL job through the shaded classes, against the Bigtable emulator.
 *
 * <p>The only test here that exercises relocation at <em>runtime</em>. {@link
 * BigtableSqlConnectorPackagingITCase} proves the jar has the right shape; this proves the shape
 * works — creating a Bigtable channel is what puts relocated gRPC and the deliberately unrelocated
 * {@code grpc-netty-shaded} transport together, and a mistake there is invisible to any jar-content
 * assertion.
 *
 * <p>The connector under test comes from the uber-jar, not from the reactor's classes: the module's
 * surefire configuration drops {@code flink-connector-gcp-bigtable} from the test classpath and
 * adds the shaded jar. {@link #theConnectorUnderTestComesFromTheShadedJar()} asserts that rather
 * than trusting it, because a regression there would leave this whole class passing against
 * unshaded code and proving nothing.
 *
 * <p>The harness drives the emulator with the <em>stock</em> Bigtable clients while the connector
 * uses its relocated copies. That the two coexist on one classpath is not incidental — it is the
 * property an uber-jar exists to provide. The stock data client is also how the written rows come
 * back at all: the {@code bigtable} factory is sink-only, so there is no second SQL table to read
 * through.
 *
 * <p>The container image and the stock clients come from the shared test-utils module ({@link
 * BigtableEmulatorContainers}, {@link BigtableTestClients}), which deals only in stock {@code
 * com.google.*} types — the connector module's harnesses cannot be reused here, because their
 * helpers touch production classes whose relocated and unrelocated forms would not type-check
 * against each other across this boundary (issue #27).
 */
@Testcontainers
@Timeout(180)
class BigtableSqlConnectorSmokeITCase extends AbstractSqlConnectorSmokeITCase {

    private static final String PROJECT = "it-project";

    /** Emulator instances are opaque path segments; no instance has to exist. */
    private static final String INSTANCE = "it-instance";

    /** Comfortably inside the class timeout, so a shortfall fails the assertion instead. */
    private static final Duration JOB_TIMEOUT = Duration.ofSeconds(60);

    @Container
    private static final BigtableEmulatorContainer EMULATOR =
            BigtableEmulatorContainers.newContainer();

    private static BigtableTableAdminClientV2 adminClient;
    private static BigtableDataClient dataClient;

    @BeforeAll
    static void createClients() throws IOException {
        adminClient = BigtableTestClients.adminClient(EMULATOR);
        dataClient = BigtableTestClients.dataClient(EMULATOR, PROJECT, INSTANCE);
    }

    @AfterAll
    static void closeClients() {
        if (dataClient != null) {
            dataClient.close();
        }
        if (adminClient != null) {
            adminClient.close();
        }
    }

    /** Creates a table with one raw family through the stock admin client's protobuf surface. */
    private static void createTable(String table, String family) {
        adminClient.createTable(
                CreateTableRequest.newBuilder()
                        .setParent(InstanceName.of(PROJECT, INSTANCE).toString())
                        .setTableId(table)
                        .setTable(
                                Table.newBuilder()
                                        .putColumnFamilies(
                                                family, ColumnFamily.getDefaultInstance()))
                        .build());
    }

    @Override
    protected ShadedJar shadedJar() {
        return UberJar.SHADED;
    }

    @Override
    protected String factoryClass() {
        return UberJar.FACTORY_CLASS;
    }

    @Test
    void asyncFunctionsExecuteFromTheShadedJarOrRejectRegistrationOnFlink1() throws Exception {
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        String prefix = "io.github.flink.gcp.connector.bigtable.table.function.";
        for (String name :
                List.of("BigtableCheckAndMutateFunction", "BigtableReadModifyWriteFunction")) {
            String registration =
                    "CREATE TEMPORARY SYSTEM FUNCTION " + name + " AS '" + prefix + name + "'";
            if ("flink1".equals(System.getProperty("flink.compat"))) {
                assertThatThrownBy(() -> env.executeSql(registration))
                        .hasStackTraceContaining("ClassNotFoundException")
                        .hasStackTraceContaining(name);
            } else {
                Class<?> function = Class.forName(prefix + name);
                assertThat(
                                Path.of(
                                        function.getProtectionDomain()
                                                .getCodeSource()
                                                .getLocation()
                                                .toURI()))
                        .isEqualTo(shadedJar().path().toAbsolutePath());
                env.executeSql(registration);
            }
        }
        if ("flink1".equals(System.getProperty("flink.compat"))) {
            return;
        }
        String table = "sql-async-smoke";
        createTable(table, "cf");
        env.getConfig().set("parallelism.default", "1");
        env.getConfig().set("table.exec.async-scalar.max-attempts", "1");
        String base = "bigtable.functions.smoke.";
        env.getConfig().set(base + "project", PROJECT);
        env.getConfig().set(base + "instance", INSTANCE);
        env.getConfig().set(base + "table", table);
        env.getConfig()
                .set(
                        base + "emulator-endpoint",
                        EMULATOR.getHost() + ":" + EMULATOR.getEmulatorPort());
        env.getConfig().set(base + "rules.0.operation", "increment");
        env.getConfig().set(base + "rules.0.family", "cf");
        env.getConfig().set(base + "rules.0.qualifier", "count");
        env.getConfig().set(base + "rules.0.value-argument", "0");
        try (CloseableIterator<org.apache.flink.types.Row> rows =
                env.executeSql(
                                "SELECT BigtableReadModifyWriteFunction('smoke', 'key', CAST(1 AS BIGINT))")
                        .collect()) {
            org.apache.flink.types.Row changed =
                    (org.apache.flink.types.Row) rows.next().getField(0);
            org.apache.flink.types.Row[] cells = (org.apache.flink.types.Row[]) changed.getField(1);
            assertThat(cells).hasSize(1);
            assertThat(cells[0].getField(4)).isEqualTo(1L);
            assertThat(rows.hasNext()).isFalse();
        }
        env.getConfig().set(base + "opentelemetry-tracing.enabled", "true");
        // As for a table, the refusal comes before the endpoint's grammar.
        String endpoint =
                env.getConfig().getConfiguration().getString(base + "emulator-endpoint", "");
        env.getConfig().set(base + "emulator-endpoint", "no-port");
        assertThatThrownBy(
                        () ->
                                env.executeSql(
                                                "SELECT BigtableReadModifyWriteFunction('smoke', 'key', CAST(1 AS BIGINT))")
                                        .collect())
                .hasStackTraceContaining(
                        "cannot be used with the flink-sql-connector-gcp-bigtable jar.");
        env.getConfig().set(base + "emulator-endpoint", endpoint);
        // A separate profile makes each function's settings independently applicable.
        for (String property : List.of("project", "instance", "table", "emulator-endpoint")) {
            env.getConfig()
                    .set(
                            "bigtable.functions.check." + property,
                            env.getConfig().getConfiguration().getString(base + property, ""));
        }
        env.getConfig().set("bigtable.functions.check.predicate.type", "row-exists");
        env.getConfig().set("bigtable.functions.check.then.0.operation", "delete-row");
        try (CloseableIterator<org.apache.flink.types.Row> rows =
                env.executeSql("SELECT BigtableCheckAndMutateFunction('check', 'key')").collect()) {
            assertThat(rows.next().getField(0)).isEqualTo(true);
            assertThat(rows.hasNext()).isFalse();
        }
        assertThat(dataClient.readRow(TableId.of(table), "key")).isNull();
    }

    /**
     * The jar relocates the OpenTelemetry API, so nothing outside it can supply the instance the
     * client would record into, and the option is refused when the job is planned, in either
     * direction, rather than accepted and left producing nothing. Only this jar can show it: the
     * check reads the relocated class name, which the connector module's own tests never see.
     */
    @Test
    void openTelemetryTracingIsRefusedWhenTheJobIsPlanned() {
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        String refusal =
                "Option 'opentelemetry-tracing.enabled' = 'true' cannot be used with the"
                        + " flink-sql-connector-gcp-bigtable jar.";
        // The refusal removes an option outright, so it comes before the endpoint's grammar.
        for (String endpoint : List.of("localhost:1", "no-port")) {
            String table = endpoint.equals("no-port") ? "malformed" : "traced";
            tEnv.executeSql(
                    "CREATE TABLE "
                            + table
                            + " (rowkey STRING, cf1 ROW<name STRING>,"
                            + " PRIMARY KEY (rowkey) NOT ENFORCED) WITH (\n"
                            + "  'connector' = 'bigtable',\n"
                            + ("  'project' = '" + PROJECT + "',\n")
                            + ("  'instance' = '" + INSTANCE + "',\n")
                            + "  'table' = 'traced',\n"
                            + ("  'emulator-endpoint' = '" + endpoint + "',\n")
                            + "  'opentelemetry-tracing.enabled' = 'true'\n"
                            + ")");
            for (String statement :
                    List.of(
                            "INSERT INTO " + table + " VALUES ('a', ROW('b'))",
                            "SELECT rowkey FROM " + table)) {
                assertThatThrownBy(() -> tEnv.executeSql(statement).collect())
                        .as(statement)
                        .hasStackTraceContaining(refusal)
                        .satisfies(
                                e ->
                                        assertThat(ExceptionUtils.stringifyException(e))
                                                .doesNotContain("emulator-endpoint must be"));
            }
        }
    }

    /**
     * A DataStream job built against this jar meets the same refusal from each builder. The
     * connector's own packages are not relocated, so the builders are reachable here without naming
     * an OpenTelemetry type. A schema names relocated client-library types, so a proxy stands in
     * for it.
     */
    @Test
    void openTelemetryTracingIsRefusedByEveryBuilder() {
        TableDestination table = TableDestination.of(PROJECT, INSTANCE, "traced");
        Map<String, ThrowingCallable> builds = new LinkedHashMap<>();
        builds.put(
                "sink",
                () ->
                        BigtableSink.<String>builder()
                                .table(table)
                                .serializer(unused(BigtableSerializationSchema.class))
                                .enableOpenTelemetryTracing()
                                .build());
        builds.put(
                "scan",
                () ->
                        BigtableSource.<String>builder()
                                .table(table)
                                .deserializer(unused(BigtableRowDeserializationSchema.class))
                                .enableOpenTelemetryTracing()
                                .build());
        builds.put(
                "change stream",
                () ->
                        BigtableChangeStreamSource.<String>builder()
                                .table(table)
                                .appProfileId("profile")
                                .deserializer(
                                        unused(BigtableChangeStreamDeserializationSchema.class))
                                .enableOpenTelemetryTracing()
                                .build());
        builds.put(
                "conditional sink",
                () ->
                        BigtableConditionalSink.<String>builder()
                                .enableOpenTelemetryTracing()
                                .build());
        builds.put(
                "conditional async",
                () ->
                        BigtableConditionalAsync.<String>builder()
                                .enableOpenTelemetryTracing()
                                .build());
        builds.put(
                "read-modify-write sink",
                () ->
                        BigtableReadModifyWriteSink.<String>builder()
                                .enableOpenTelemetryTracing()
                                .build());
        builds.put(
                "read-modify-write async",
                () ->
                        BigtableReadModifyWriteAsync.<String>builder()
                                .enableOpenTelemetryTracing()
                                .build());

        builds.forEach(
                (name, build) ->
                        assertThatThrownBy(build)
                                .as(name)
                                .isInstanceOf(IllegalStateException.class)
                                .hasMessageStartingWith(
                                        "enableOpenTelemetryTracing(...) cannot be used with the"
                                                + " flink-sql-connector-gcp-bigtable jar."));
    }

    /** A schema no record reaches; asked to adapt itself to a source, it returns itself. */
    @SuppressWarnings("unchecked")
    private static <S> S unused(Class<?> schema) {
        return (S)
                Proxy.newProxyInstance(
                        schema.getClassLoader(),
                        new Class<?>[] {schema},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("forSource")) {
                                return proxy;
                            }
                            throw new AssertionError(method.getName());
                        });
    }

    @Test
    void whatSqlWritesThroughTheShadedClassesIsWhatTheStockClientReadsBack() throws Exception {
        String table = "sql-smoke";
        createTable(table, "cf1");

        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        // The write below deliberately uses a clause-less bounded INSERT. This table-local mode
        // keeps that statement portable across the supported Flink versions without changing the
        // connector's upsert default.
        tEnv.executeSql(
                "CREATE TABLE bt (\n"
                        + "  rowkey STRING,\n"
                        + "  cf1 ROW<name STRING, amount BIGINT>,\n"
                        + "  PRIMARY KEY (rowkey) NOT ENFORCED\n"
                        + ") WITH (\n"
                        + "  'connector' = 'bigtable',\n"
                        + ("  'project' = '" + PROJECT + "',\n")
                        + ("  'instance' = '" + INSTANCE + "',\n")
                        + ("  'table' = '" + table + "',\n")
                        + ("  'emulator-endpoint' = '"
                                + EMULATOR.getHost()
                                + ":"
                                + EMULATOR.getEmulatorPort()
                                + "',\n")
                        + "  'sink.insert-only-input-mode' = 'insert-only'\n"
                        + ")");

        // Bounded on purpose: the no-argument await() has no timeout, so an INSERT job that never
        // finishes would hang to the class timeout and report an interrupt instead of a shortfall.
        tEnv.executeSql(
                        "INSERT INTO bt VALUES"
                                + " ('r1', ROW('alice', CAST(7 AS BIGINT))),"
                                + " ('r2', ROW('bob', CAST(9 AS BIGINT)))")
                .await(JOB_TIMEOUT.toSeconds(), TimeUnit.SECONDS);

        List<Row> rows = new ArrayList<>();
        dataClient.readRows(Query.create(TableId.of(table))).forEach(rows::add);
        assertThat(rows).extracting(row -> row.getKey().toStringUtf8()).containsExactly("r1", "r2");
        assertThat(cellValue(rows.get(0), "name"))
                .isEqualTo("alice".getBytes(StandardCharsets.UTF_8));
        // The connector's own big-endian encoding, decoded by nothing under test: the bytes the
        // stock client hands back are the bytes the relocated cell codec wrote.
        assertThat(cellValue(rows.get(0), "amount")).isEqualTo(new byte[] {0, 0, 0, 0, 0, 0, 0, 7});
        assertThat(cellValue(rows.get(1), "name"))
                .isEqualTo("bob".getBytes(StandardCharsets.UTF_8));
    }

    /**
     * The catalog's read-only skeleton lives in the base module, which this jar relocates, so a
     * catalog the planner opens through the shaded factory proves the relocated skeleton is still a
     * Flink {@code Catalog}, and its listing proves the relocated admin client reaches the
     * emulator.
     */
    @Test
    void aCatalogListsAndResolvesTablesThroughTheShadedClasses() throws Exception {
        createTable("catalog-smoke", "cf");
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        tEnv.executeSql(
                "CREATE CATALOG bt WITH ('type' = 'bigtable', 'project' = '"
                        + PROJECT
                        + "', 'instance' = '"
                        + INSTANCE
                        + "', 'emulator-endpoint' = '"
                        + EMULATOR.getHost()
                        + ":"
                        + EMULATOR.getEmulatorPort()
                        + "')");
        tEnv.executeSql("USE CATALOG bt");
        try {
            assertCatalogResolvesThroughTheShadedClasses(tEnv);
        } finally {
            tEnv.getCatalog("bt").orElseThrow().close();
        }
    }

    private static void assertCatalogResolvesThroughTheShadedClasses(TableEnvironment tEnv)
            throws Exception {
        assertThat(tEnv.getCatalog("bt").orElseThrow().getClass().getSuperclass().getName())
                .as("the skeleton the planner's catalog extends")
                .isEqualTo(
                        "io.github.flink.gcp.connector.bigtable.shaded."
                                + "io.github.flink.gcp.connector.base.catalog.AbstractReadOnlyCatalog");
        List<String> tables = new ArrayList<>();
        try (CloseableIterator<org.apache.flink.types.Row> rows =
                tEnv.executeSql("SHOW TABLES").collect()) {
            rows.forEachRemaining(row -> tables.add(row.getFieldAs(0).toString()));
        }
        assertThat(tables).contains("catalog-smoke");
        assertThat(tEnv.from("`catalog-smoke`").getResolvedSchema().getColumnNames())
                .containsExactly("_key", "cf");
    }

    private static byte[] cellValue(Row row, String qualifier) {
        assertThat(row.getCells("cf1", qualifier))
                .as("cell cf1:%s of row %s", qualifier, row.getKey().toStringUtf8())
                .hasSize(1);
        return row.getCells("cf1", qualifier).get(0).getValue().toByteArray();
    }
}
