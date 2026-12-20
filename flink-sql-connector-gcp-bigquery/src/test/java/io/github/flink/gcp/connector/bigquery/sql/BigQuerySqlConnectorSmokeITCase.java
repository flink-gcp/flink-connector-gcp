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

package io.github.flink.gcp.connector.bigquery.sql;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.ExceptionUtils;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.TableId;
import io.github.flink.gcp.connector.bigquery.source.BigQuerySource;
import io.github.flink.gcp.connector.bigquery.source.serializer.BigQueryRowDeserializationSchema;
import io.github.flink.gcp.connector.testutils.ContainerExitCheck;
import io.github.flink.gcp.connector.testutils.bigquery.BigQueryEmulatorContainers;
import io.github.flink.gcp.connector.testutils.sql.AbstractSqlConnectorSmokeITCase;
import io.github.flink.gcp.connector.testutils.sql.ShadedJar;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs a SQL job through the shaded classes, against the BigQuery emulator.
 *
 * <p>The only test here that exercises relocation at <em>runtime</em>. {@link
 * BigQuerySqlConnectorPackagingITCase} proves the jar has the right shape; this proves the shape
 * works — opening Storage Read and Write API streams is what puts relocated gRPC, relocated Avro,
 * and relocated netty together, and a mistake there is invisible to any jar-content assertion.
 *
 * <p>Both halves of the sink are exercised on purpose. The table is auto-created, so the run goes
 * through the relocated REST client as well as the relocated gRPC one — and those are two
 * transports on two ports, which is why the DDL below carries two emulator options rather than the
 * one every sibling connector needs.
 *
 * <p>The connector under test comes from the uber-jar, not from the reactor's classes: the module's
 * surefire configuration drops {@code flink-connector-gcp-bigquery} from the test classpath and
 * adds the shaded jar. {@link #theConnectorUnderTestComesFromTheShadedJar()} asserts that rather
 * than trusting it, because a regression there would leave this whole class passing against
 * unshaded code and proving nothing.
 *
 * <p>The harness drives the emulator with the <em>stock</em> BigQuery REST client while the
 * connector uses its relocated copy. That the two coexist on one classpath is not incidental — it
 * is the property an uber-jar exists to provide.
 */
@Testcontainers
@Timeout(180)
class BigQuerySqlConnectorSmokeITCase extends AbstractSqlConnectorSmokeITCase {

    // The emulator uses the project as an Avro namespace on reads; a hyphen is not legal there.
    private static final String PROJECT = "itproject";

    private static final String DATASET = "it_dataset";

    @Container
    private static final GenericContainer<?> EMULATOR =
            BigQueryEmulatorContainers.newContainer(PROJECT, DATASET);

    @RegisterExtension
    static final ContainerExitCheck EMULATOR_EXIT = ContainerExitCheck.of(EMULATOR);

    private static BigQuery restClient;

    @BeforeAll
    static void createRestClient() {
        restClient = BigQueryEmulatorContainers.restClient(EMULATOR, PROJECT);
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
    void whatSqlWritesThroughTheShadedClassesLandsInATableItCreated() throws Exception {
        String table = "sql_smoke";
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());

        // Nothing creates it but the sink, which is what makes the REST half of this run real
        // rather than incidental: without it, a regressed auto-create path would still pass here
        // if the emulator happened to materialise the table on first append.
        assertThat(restClient.getTable(TableId.of(DATASET, table)))
                .as("the table this test claims the sink creates")
                .isNull();

        tEnv.executeSql(
                "CREATE TABLE events (\n"
                        + "  name STRING,\n"
                        + "  amount BIGINT\n"
                        + ") "
                        + withOptions(table));

        // Bounded: the no-argument await() has no timeout, so a job that never finishes would hang
        // to the class timeout and report an interrupt instead of a diagnosable assertion.
        tEnv.executeSql("INSERT INTO events VALUES ('alice', 1), ('bob', 2)")
                .await(60, TimeUnit.SECONDS);

        assertThat(query("SELECT name FROM `" + qualified(table) + "` ORDER BY name"))
                .containsExactly("alice", "bob");
        assertThat(query("SELECT amount FROM `" + qualified(table) + "` ORDER BY amount"))
                .containsExactly("1", "2");

        List<String> sourceRows = new ArrayList<>();
        try (CloseableIterator<Row> rows = tEnv.executeSql("SELECT name FROM events").collect()) {
            rows.forEachRemaining(row -> sourceRows.add(row.getFieldAs(0).toString()));
        }
        assertThat(sourceRows).containsExactlyInAnyOrder("alice", "bob");
    }

    /**
     * The catalog's read-only skeleton lives in the base module, which this jar relocates, so a
     * catalog the planner opens through the shaded factory proves the relocated skeleton is still a
     * Flink {@code Catalog} rather than a class only the jar's own code can see.
     */
    @Test
    void aCatalogListsTheEmulatorsDatasetsThroughTheShadedClasses() throws Exception {
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        tEnv.executeSql(
                "CREATE CATALOG bq WITH (\n"
                        + "  'type' = 'bigquery',\n"
                        + "  'project' = '"
                        + PROJECT
                        + "',\n"
                        + "  'default-database' = '"
                        + DATASET
                        + "',\n"
                        + "  'emulator-endpoint' = '"
                        + BigQueryEmulatorContainers.grpcEndpoint(EMULATOR)
                        + "',\n"
                        + "  'emulator-rest-endpoint' = '"
                        + BigQueryEmulatorContainers.restEndpoint(EMULATOR)
                        + "'\n"
                        + ")");
        tEnv.executeSql("USE CATALOG bq");
        assertThat(tEnv.getCatalog("bq").orElseThrow().getClass().getSuperclass().getName())
                .as("the skeleton the planner's catalog extends")
                .isEqualTo(
                        "io.github.flink.gcp.connector.bigquery.shaded."
                                + "io.github.flink.gcp.connector.base.catalog.AbstractReadOnlyCatalog");

        List<String> databases = new ArrayList<>();
        try (CloseableIterator<Row> rows = tEnv.executeSql("SHOW DATABASES").collect()) {
            rows.forEachRemaining(row -> databases.add(row.getFieldAs(0).toString()));
        }
        assertThat(databases).contains(DATASET);
    }

    /**
     * The jar relocates the OpenTelemetry API, so nothing outside it can supply the instance the
     * client would record into; the factory refuses the option when the statement is planned.
     */
    @Test
    void openTelemetryTracingIsRefusedWhenTheStatementIsPlanned() {
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        tEnv.executeSql(
                "CREATE TABLE traced (name STRING) "
                        + withOptions(
                                "sql_tracing",
                                Map.of("sink.opentelemetry-tracing.enabled", "true")));

        String refusal =
                "Option 'sink.opentelemetry-tracing.enabled' = 'true' cannot be used with"
                        + " the flink-sql-connector-gcp-bigquery jar.";
        assertThatThrownBy(() -> tEnv.executeSql("INSERT INTO traced VALUES ('a')"))
                .hasStackTraceContaining(refusal);

        // The refusal removes an option outright, so it comes before the endpoint's grammar.
        tEnv.executeSql(
                "CREATE TABLE malformed (name STRING) "
                        + withOptions(
                                "sql_tracing",
                                Map.of(
                                        "emulator-endpoint",
                                        "no-port",
                                        "sink.opentelemetry-tracing.enabled",
                                        "true")));
        assertThatThrownBy(() -> tEnv.executeSql("INSERT INTO malformed VALUES ('a')"))
                .hasStackTraceContaining(refusal)
                .satisfies(
                        e ->
                                assertThat(ExceptionUtils.stringifyException(e))
                                        .doesNotContain("emulator-endpoint must be"));
    }

    /** The source's option is refused the same way, when a query reading the table is planned. */
    @Test
    void queryOpenTelemetryTracingIsRefusedWhenTheStatementIsPlanned() {
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        tEnv.executeSql(
                "CREATE TABLE traced (name STRING) "
                        + withOptions(
                                "sql_tracing",
                                Map.of(
                                        "scan.materialize-views",
                                        "true",
                                        "scan.query-location",
                                        "US",
                                        "scan.query-opentelemetry-tracing.enabled",
                                        "true")));

        String refusal =
                "Option 'scan.query-opentelemetry-tracing.enabled' = 'true' cannot be used"
                        + " with the flink-sql-connector-gcp-bigquery jar.";
        assertThatThrownBy(() -> tEnv.executeSql("SELECT * FROM traced"))
                .hasStackTraceContaining(refusal);

        // As for the sink, the refusal comes before the endpoint's grammar.
        tEnv.executeSql(
                "CREATE TABLE malformed (name STRING) "
                        + withOptions(
                                "sql_tracing",
                                Map.of(
                                        "emulator-endpoint",
                                        "no-port",
                                        "scan.materialize-views",
                                        "true",
                                        "scan.query-opentelemetry-tracing.enabled",
                                        "true")));
        assertThatThrownBy(() -> tEnv.executeSql("SELECT * FROM malformed"))
                .hasStackTraceContaining(refusal)
                .satisfies(
                        e ->
                                assertThat(ExceptionUtils.stringifyException(e))
                                        .doesNotContain("emulator-endpoint must be"));
    }

    /**
     * A DataStream job built against this jar meets the same refusal from the source builder,
     * naming its own method. The connector's own packages are not relocated, so the builder is
     * reachable here without naming an OpenTelemetry type; the deserializer is a proxy because the
     * jar relocates Avro, whose types a real one would name.
     */
    @Test
    @SuppressWarnings("unchecked")
    void queryOpenTelemetryTracingIsRefusedByTheBuilder() {
        BigQueryRowDeserializationSchema<Object> deserializer =
                (BigQueryRowDeserializationSchema<Object>)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {BigQueryRowDeserializationSchema.class},
                                (proxy, method, args) -> {
                                    throw new UnsupportedOperationException(method.getName());
                                });

        assertThatThrownBy(
                        () ->
                                BigQuerySource.builder()
                                        .query("SELECT 1")
                                        .parentProject(PROJECT)
                                        .deserializer(deserializer)
                                        .enableQueryOpenTelemetryTracing()
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith(
                        "enableQueryOpenTelemetryTracing(...) cannot be used with the"
                                + " flink-sql-connector-gcp-bigquery jar.");
    }

    private static String qualified(String table) {
        return PROJECT + "." + DATASET + "." + table;
    }

    /** The first column of every row the query returns, as a string. */
    private static List<String> query(String sql) throws InterruptedException {
        List<String> values = new ArrayList<>();
        restClient
                .query(QueryJobConfiguration.newBuilder(sql).build())
                .iterateAll()
                .forEach((FieldValueList row) -> values.add(row.get(0).getStringValue()));
        return values;
    }

    /**
     * Renders a {@code WITH} clause carrying the connector, the destination and both emulator
     * endpoints.
     */
    private static String withOptions(String table) {
        return withOptions(table, Map.of());
    }

    /** As {@link #withOptions(String)}, with the given options after the shared ones. */
    private static String withOptions(String table, Map<String, String> extra) {
        Map<String, String> options = new LinkedHashMap<>();
        options.put("connector", "bigquery");
        options.put("project", PROJECT);
        options.put("dataset", DATASET);
        options.put("table", table);
        options.put("emulator-endpoint", BigQueryEmulatorContainers.grpcEndpoint(EMULATOR));
        options.put("emulator-rest-endpoint", BigQueryEmulatorContainers.restEndpoint(EMULATOR));
        options.putAll(extra);
        return options.entrySet().stream()
                .map(e -> String.format("'%s' = '%s'", e.getKey(), e.getValue()))
                .collect(Collectors.joining(",\n  ", "WITH (\n  ", "\n)"));
    }
}
