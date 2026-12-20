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

package io.github.flink.gcp.connector.firestore.sql;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.ExceptionUtils;

import com.google.cloud.NoCredentials;
import com.google.cloud.Timestamp;
import com.google.cloud.datastore.Datastore;
import com.google.cloud.datastore.DatastoreOptions;
import com.google.cloud.datastore.Entity;
import com.google.cloud.datastore.Key;
import io.github.flink.gcp.connector.datastore.DatabaseDestination;
import io.github.flink.gcp.connector.datastore.sink.DatastoreSink;
import io.github.flink.gcp.connector.testutils.firestore.FirestoreEmulatorContainers;
import io.github.flink.gcp.connector.testutils.sql.AbstractSqlConnectorSmokeITCase;
import io.github.flink.gcp.connector.testutils.sql.ShadedJar;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.FirestoreEmulatorContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs a SQL insert and a SQL lookup join through the shaded Datastore-mode classes against the
 * Firestore emulator in Datastore mode.
 *
 * <p>The connector writes through its relocated Datastore client while this harness reads the
 * entity back with the stock client that arrives transitively from the connector. The row carries
 * the values the connector builds from relocated client-library classes: a blob, a timestamp, an
 * embedded entity, and a value excluded from indexes.
 */
@Testcontainers
@Timeout(180)
class DatastoreSqlConnectorSmokeITCase extends AbstractSqlConnectorSmokeITCase {

    private static final String PROJECT = "it-project";

    @Container
    private static final FirestoreEmulatorContainer EMULATOR =
            FirestoreEmulatorContainers.newContainer().withFlags("--database-mode=datastore-mode");

    private static Datastore client;

    @BeforeAll
    static void openClient() {
        client =
                DatastoreOptions.newBuilder()
                        .setProjectId(PROJECT)
                        .setHost(EMULATOR.getEmulatorEndpoint())
                        .setCredentials(NoCredentials.getInstance())
                        .build()
                        .getService();
    }

    @AfterAll
    static void closeClient() throws Exception {
        if (client != null) {
            client.close();
        }
    }

    @Override
    protected ShadedJar shadedJar() {
        return UberJar.SHADED;
    }

    @Override
    protected String factoryClass() {
        return UberJar.DATASTORE_FACTORY_CLASS;
    }

    @Test
    void sqlWritesTheEntityThroughTheShadedFactory() throws Exception {
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        tEnv.executeSql(
                "CREATE TABLE stores (\n"
                        + "  id STRING NOT NULL,\n"
                        + "  name STRING,\n"
                        + "  address ROW<city STRING>,\n"
                        + "  logo BYTES,\n"
                        + "  opened TIMESTAMP_LTZ(3),\n"
                        + "  PRIMARY KEY (id) NOT ENFORCED\n"
                        + ") WITH (\n"
                        + "  'connector' = 'datastore',\n"
                        + "  'project' = '"
                        + PROJECT
                        + "',\n"
                        + "  'kind' = 'Store',\n"
                        + "  'sink.unindexed-columns' = 'logo',\n"
                        + "  'emulator-endpoint' = '"
                        + EMULATOR.getEmulatorEndpoint()
                        + "'\n"
                        + ")");

        tEnv.executeSql(
                        "INSERT INTO stores VALUES ('tokyo', '東京', ROW('Chiyoda'), X'CAFE',"
                                + " TO_TIMESTAMP_LTZ(1700000000123, 3))")
                .await(60, TimeUnit.SECONDS);

        Entity stored = client.get(Key.newBuilder(PROJECT, "Store", "tokyo").build());
        assertThat(stored).isNotNull();
        assertThat(stored.getString("name")).isEqualTo("東京");
        assertThat(stored.getEntity("address").getString("city")).isEqualTo("Chiyoda");
        assertThat(stored.getBlob("logo").toByteArray()).containsExactly(0xCA, 0xFE);
        assertThat(stored.getValue("logo").excludeFromIndexes()).isTrue();
        assertThat(stored.getTimestamp("opened"))
                .isEqualTo(Timestamp.ofTimeSecondsAndNanos(1_700_000_000L, 123_000_000));
    }

    @Test
    void sqlLooksUpTheEntityThroughTheShadedFactory() throws Exception {
        client.put(
                Entity.newBuilder(Key.newBuilder(PROJECT, "Customer", "c-1").build())
                        .set("name", "Ada")
                        .set("ignored", "not asked for")
                        .build());
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        tEnv.executeSql(
                "CREATE TABLE customers (\n"
                        + "  id STRING NOT NULL,\n"
                        + "  name STRING,\n"
                        + "  PRIMARY KEY (id) NOT ENFORCED\n"
                        + ") WITH (\n"
                        + "  'connector' = 'datastore',\n"
                        + "  'project' = '"
                        + PROJECT
                        + "',\n"
                        + "  'kind' = 'Customer',\n"
                        + "  'lookup.async' = 'true',\n"
                        + "  'emulator-endpoint' = '"
                        + EMULATOR.getEmulatorEndpoint()
                        + "'\n"
                        + ")");
        tEnv.executeSql(
                "CREATE TEMPORARY VIEW probe AS SELECT k, PROCTIME() AS t"
                        + " FROM (VALUES ('c-1'), ('c-2')) AS v(k)");

        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> iterator =
                tEnv.executeSql(
                                "SELECT p.k, c.name FROM probe AS p LEFT JOIN customers"
                                        + " FOR SYSTEM_TIME AS OF p.t AS c ON p.k = c.id")
                        .collect()) {
            iterator.forEachRemaining(rows::add);
        }

        // The lookup reads through the relocated generated client and its gRPC channel.
        assertThat(rows).containsExactlyInAnyOrder(Row.of("c-1", "Ada"), Row.of("c-2", null));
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
        tEnv.executeSql(
                "CREATE TABLE traced (id STRING NOT NULL, PRIMARY KEY (id) NOT ENFORCED) WITH (\n"
                        + "  'connector' = 'datastore',\n"
                        + "  'project' = '"
                        + PROJECT
                        + "',\n"
                        + "  'kind' = 'Traced',\n"
                        + "  'emulator-endpoint' = '"
                        + EMULATOR.getEmulatorEndpoint()
                        + "',\n"
                        + "  'opentelemetry-tracing.enabled' = 'true'\n"
                        + ")");

        String refusal =
                "Option 'opentelemetry-tracing.enabled' = 'true' cannot be used with the"
                        + " flink-sql-connector-gcp-firestore jar.";
        assertThatThrownBy(() -> tEnv.executeSql("INSERT INTO traced VALUES ('a')"))
                .hasStackTraceContaining(refusal);
        assertThatThrownBy(() -> tEnv.executeSql("SELECT id FROM traced").collect())
                .hasStackTraceContaining(refusal);

        // The refusal removes an option outright, so it comes before the endpoint's grammar.
        tEnv.executeSql(
                "CREATE TABLE malformed (id STRING NOT NULL, PRIMARY KEY (id) NOT ENFORCED) WITH (\n"
                        + "  'connector' = 'datastore',\n"
                        + "  'project' = '"
                        + PROJECT
                        + "',\n"
                        + "  'kind' = 'Traced',\n"
                        + "  'emulator-endpoint' = 'no-port',\n"
                        + "  'opentelemetry-tracing.enabled' = 'true'\n"
                        + ")");
        for (String statement :
                new String[] {"INSERT INTO malformed VALUES ('a')", "SELECT id FROM malformed"}) {
            assertThatThrownBy(() -> tEnv.executeSql(statement).collect())
                    .as(statement)
                    .hasStackTraceContaining(refusal)
                    .satisfies(
                            e ->
                                    assertThat(ExceptionUtils.stringifyException(e))
                                            .doesNotContain("emulator-endpoint must be"));
        }
    }

    /**
     * A DataStream job built against this jar meets the same refusal from the builder. The
     * connector's own packages are not relocated, so the builder is reachable here without naming
     * an OpenTelemetry type. The source builder makes the same check, but its deserializer names a
     * relocated client-library type, which this test cannot implement.
     */
    @Test
    void openTelemetryTracingIsRefusedByTheSinkBuilder() {
        assertThatThrownBy(
                        () ->
                                DatastoreSink.<String>builder()
                                        .database(DatabaseDestination.of(PROJECT))
                                        .serializer((element, context) -> null)
                                        .enableOpenTelemetryTracing()
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith(
                        "enableOpenTelemetryTracing(...) cannot be used with the"
                                + " flink-sql-connector-gcp-firestore jar.");
    }
}
