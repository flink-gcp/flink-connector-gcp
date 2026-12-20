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

package io.github.flink.gcp.connector.bigquery.source;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.StandardSQLTypeName;
import io.github.flink.gcp.connector.bigquery.source.serializer.BigQueryRowDeserializationSchema;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The query source's tracing end to end against the emulator: the query runner's REST calls record
 * into the JobManager's instance, which in a MiniCluster is this JVM's. The result lands in a named
 * dataset, since where a destination-less query lands is BigQuery's own mechanism and the emulator
 * does not reproduce it.
 */
class BigQueryQuerySourceTracingITCase extends AbstractBigQuerySourceEmulatorITCase {

    private static final String TABLE = "traced_people";

    private static final AttributeKey<String> URL_FULL = AttributeKey.stringKey("url.full");

    /** Closing the SDK stops its exporter for good, so each test makes both. */
    private static InMemorySpanExporter exporter;

    /** Read by the supplier on the JobManager, which runs in this JVM. */
    private static OpenTelemetrySdk sdk;

    /** The supplier the builder takes; a static method reference captures nothing. */
    private static OpenTelemetry sdk() {
        return sdk;
    }

    @BeforeAll
    static void seed() throws Exception {
        createTable(
                TABLE,
                Field.newBuilder("name", StandardSQLTypeName.STRING)
                        .setMode(Field.Mode.REQUIRED)
                        .build());
        insert(TABLE, "name", "('alice'), ('bob')");
    }

    @BeforeEach
    void createSdk() {
        GlobalOpenTelemetry.resetForTest();
        exporter = InMemorySpanExporter.create();
        sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(
                                SdkTracerProvider.builder()
                                        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                                        .build())
                        .build();
    }

    @AfterEach
    void closeSdk() {
        GlobalOpenTelemetry.resetForTest();
        if (sdk != null) {
            sdk.close();
            sdk = null;
        }
    }

    /**
     * The global instance is left unset, so a runner that handed the client the global instance
     * instead of the supplied one would record nothing.
     */
    @Test
    void theQueryJobRecordsIntoTheSuppliedInstance() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        List<String> names = new ArrayList<>();
        try (CloseableIterator<GenericRecord> records =
                env.fromSource(
                                BigQuerySource.<GenericRecord>builder()
                                        .query(query())
                                        .parentProject(PROJECT)
                                        .queryLocation("US")
                                        .queryResultDataset(DATASET)
                                        .deserializer(
                                                BigQueryRowDeserializationSchema.genericRecord(
                                                        "{\"type\":\"record\",\"name\":\"P\","
                                                                + "\"fields\":[{\"name\":\"name\","
                                                                + "\"type\":\"string\"}]}"))
                                        .emulatorEndpoint(grpcEndpoint())
                                        .emulatorRestEndpoint(restEndpoint())
                                        .enableQueryOpenTelemetryTracing(
                                                BigQueryQuerySourceTracingITCase::sdk)
                                        .build(),
                                WatermarkStrategy.noWatermarks(),
                                "bigquery")
                        .executeAndCollect()) {
            records.forEachRemaining(record -> names.add(String.valueOf(record.get("name"))));
        }

        assertThat(names).containsExactlyInAnyOrder("alice", "bob");
        assertQueryJobTraced();
    }

    @Test
    void theTableOptionRecordsIntoTheJobManagersGlobalInstance() throws Exception {
        GlobalOpenTelemetry.set(sdk);
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        tEnv.executeSql(ddl(true));

        List<String> names = new ArrayList<>();
        try (CloseableIterator<Row> rows = tEnv.executeSql("SELECT name FROM people").collect()) {
            rows.forEachRemaining(row -> names.add(String.valueOf(row.getField(0))));
        }

        assertThat(names).containsExactlyInAnyOrder("alice", "bob");
        assertQueryJobTraced();
    }

    @Test
    void withoutTheOptionNothingIsRecorded() throws Exception {
        GlobalOpenTelemetry.set(sdk);
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        tEnv.executeSql(ddl(false));

        try (CloseableIterator<Row> rows = tEnv.executeSql("SELECT name FROM people").collect()) {
            rows.forEachRemaining(row -> {});
        }

        assertThat(exporter.getFinishedSpanItems()).isEmpty();
    }

    /** No agent and no registered global instance on the JobManager: the planning fails. */
    @Test
    void aJobManagerWithNoInstanceFailsTheJob() {
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        tEnv.executeSql(ddl(true));

        assertThatThrownBy(
                        () -> {
                            try (CloseableIterator<Row> rows =
                                    tEnv.executeSql("SELECT name FROM people").collect()) {
                                rows.forEachRemaining(row -> {});
                            }
                        })
                .hasStackTraceContaining("no-op tracer provider, so the BigQuery client")
                .hasStackTraceContaining("source split enumerators");
    }

    private static void assertQueryJobTraced() {
        List<SpanData> spans = exporter.getFinishedSpanItems();
        assertThat(spans)
                .extracting(SpanData::getName)
                .contains("com.google.cloud.bigquery.BigQuery.createJob");
        assertThat(spans)
                .filteredOn(span -> span.getKind() == SpanKind.CLIENT)
                .extracting(span -> span.getAttributes().get(URL_FULL))
                .anySatisfy(
                        url ->
                                assertThat(url)
                                        .startsWith("http://" + restEndpoint())
                                        .contains("/projects/" + PROJECT + "/jobs"));
    }

    private static String query() {
        return "SELECT name FROM `" + PROJECT + "." + DATASET + "." + TABLE + "`";
    }

    private static String ddl(boolean traced) {
        return "CREATE TABLE people (name STRING) WITH ("
                + "'connector' = 'bigquery', "
                + "'scan.query' = '"
                + query().replace("'", "''")
                + "', "
                + "'scan.parent-project' = '"
                + PROJECT
                + "', "
                + "'scan.query-location' = 'US', "
                + "'scan.query-result-dataset' = '"
                + DATASET
                + "', "
                + "'emulator-endpoint' = '"
                + grpcEndpoint()
                + "', "
                + "'emulator-rest-endpoint' = '"
                + restEndpoint()
                + "'"
                + (traced ? ", 'scan.query-opentelemetry-tracing.enabled' = 'true'" : "")
                + ")";
    }
}
