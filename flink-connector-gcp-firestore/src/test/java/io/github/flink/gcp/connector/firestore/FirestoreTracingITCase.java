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

package io.github.flink.gcp.connector.firestore;

import org.apache.flink.api.connector.source.Source;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import io.github.flink.gcp.connector.firestore.sink.FirestoreSink;
import io.github.flink.gcp.connector.firestore.sink.FirestoreWrite;
import io.github.flink.gcp.connector.firestore.source.FirestoreSource;
import io.github.flink.gcp.connector.firestore.source.FirestoreSourceBuilder;
import io.github.flink.gcp.connector.firestore.source.TestSources;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The Firestore client's OpenTelemetry tracing of {@code enableOpenTelemetryTracing} and the table
 * option, and its absence when neither is set, observed through an in-memory exporter while jobs
 * run against the emulator (ADR-0227).
 *
 * <p>An emulator client sends its calls over a channel the connector opens, which carries no gRPC
 * tracing interceptor, so the spans here are the client library's own, named after the library
 * method a component calls. The service path's gRPC spans are held by {@code FirestoreClientsTest}.
 * Which component resolves the supplier, and that the enumerator never does, is held by the unit
 * tests; these hold that each traced component's calls reach the exporter.
 */
class FirestoreTracingITCase extends AbstractFirestoreEmulatorITCase {

    private static final String BULK_WRITER_COMMIT = "BulkWriter.Commit";
    private static final String QUERY_GET = "Query.Get";
    private static final String DOCUMENT_GET = "DocumentReference.Get";

    private static final int RECORDS = 5;

    /** Closing the SDK stops its exporter for good, so each test makes both. */
    private static InMemorySpanExporter exporter;

    /** Read by the supplier on the TaskManager, which runs in this JVM. */
    private static OpenTelemetrySdk sdk;

    /** The supplier the DataStream jobs take; a static method reference captures nothing. */
    private static OpenTelemetry sdk() {
        return sdk;
    }

    /**
     * The library would record nothing, and the components refuse to start, with the switch off.
     */
    @BeforeAll
    static void theLibrarysTracingSwitchIsUnset() {
        String tracingSwitch = System.getenv(FirestoreTracing.ENABLE_TRACING_VARIABLE);
        assertThat(FirestoreTracing.turnsTracingOff(tracingSwitch))
                .as(
                        "%s is set to '%s', and the traced jobs here would refuse to start; unset"
                                + " it to run these tests",
                        FirestoreTracing.ENABLE_TRACING_VARIABLE, tracingSwitch)
                .isFalse();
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

    @Test
    void theSinkRecordsItsWrites() throws Exception {
        String collection = uniqueCollection();
        StreamExecutionEnvironment env = miniCluster();
        env.fromSequence(0, RECORDS - 1)
                .sinkTo(
                        FirestoreSink.<Long>builder()
                                .database(database())
                                .serializer(
                                        (element, context) ->
                                                FirestoreWrite.set(
                                                        collection + "/" + element,
                                                        Map.of("id", element)))
                                .emulatorEndpoint(emulatorEndpoint())
                                .enableOpenTelemetryTracing(FirestoreTracingITCase::sdk)
                                .build());
        env.execute("firestore-tracing-sink");

        assertThat(client().collection(collection).get().get(30, TimeUnit.SECONDS).size())
                .isEqualTo(RECORDS);
        assertThat(spans(BULK_WRITER_COMMIT)).as(names()).isNotEmpty();
    }

    @Test
    void theSourceReadersRecordTheirPagesAndTheEnumeratorNothing() throws Exception {
        String collection = arrange();

        List<String> paths =
                TestSources.collect(
                        source(
                                builder ->
                                        builder.enableOpenTelemetryTracing(
                                                FirestoreTracingITCase::sdk),
                                collection),
                        1);

        assertThat(paths).hasSize(RECORDS);
        // The five documents fit one page of one split, so the reader makes one query. The
        // enumerator's snapshot-time query and probe are queries too, and would add two if it
        // were traced.
        assertThat(spans(QUERY_GET)).as(names()).hasSize(1);
    }

    /**
     * Neither setting, with an SDK registered as the global instance as an OpenTelemetry Java agent
     * would: the client library would record into it by default, and the connector hands every
     * client the no-op instance instead, so nothing is recorded in any direction.
     */
    @Test
    void neitherSettingRecordsNothingIntoARegisteredGlobal() throws Exception {
        GlobalOpenTelemetry.set(sdk);
        String collection = uniqueCollection();
        StreamExecutionEnvironment env = miniCluster();
        env.fromSequence(0, RECORDS - 1)
                .sinkTo(
                        FirestoreSink.<Long>builder()
                                .database(database())
                                .serializer(
                                        (element, context) ->
                                                FirestoreWrite.set(
                                                        collection + "/" + element,
                                                        Map.of("id", element)))
                                .emulatorEndpoint(emulatorEndpoint())
                                .build());
        env.execute("firestore-untraced-sink");
        assertThat(TestSources.collect(source(builder -> builder, collection), 1)).hasSize(RECORDS);

        String tableCollection = uniqueCollection();
        TableEnvironment table = tableEnvironment();
        createTable(table, "dim", tableCollection, "'lookup.cache' = 'NONE'", "");
        createTable(
                table,
                "full_dim",
                tableCollection,
                "'lookup.cache' = 'FULL', 'lookup.full-cache.periodic-reload.interval' = '1 h'",
                "");
        createProbe(table);
        table.executeSql("INSERT INTO dim VALUES ('a', 1), ('b', 2)").await();
        assertThat(collect(table, "SELECT id, n FROM dim")).hasSize(2);
        assertThat(lookup(table, "dim")).hasSize(2);
        assertThat(lookup(table, "full_dim")).hasSize(2);

        assertThat(exporter.getFinishedSpanItems()).isEmpty();
    }

    /**
     * The table option records into the global instance of the TaskManager, which runs in this JVM;
     * the test registers the SDK there, as an OpenTelemetry Java agent would. One collection serves
     * the sink, the scan, a lookup and a {@code FULL} cache's load, so each direction's calls are
     * read after its own statement.
     */
    @Test
    void theTableOptionRecordsEveryDirectionIntoTheGlobalInstance() throws Exception {
        GlobalOpenTelemetry.set(sdk);
        String collection = uniqueCollection();
        TableEnvironment table = tableEnvironment();
        String tracing = ", 'opentelemetry-tracing.enabled' = 'true'";
        createTable(table, "dim", collection, "'lookup.cache' = 'NONE'", tracing);
        createTable(
                table,
                "full_dim",
                collection,
                "'lookup.cache' = 'FULL', 'lookup.full-cache.periodic-reload.interval' = '1 h'",
                tracing);
        createProbe(table);

        table.executeSql("INSERT INTO dim VALUES ('a', 1), ('b', 2)").await();
        assertThat(spans(BULK_WRITER_COMMIT)).as(names()).isNotEmpty();

        exporter.reset();
        assertThat(collect(table, "SELECT id, n FROM dim"))
                .containsExactlyInAnyOrder(Row.of("a", 1L), Row.of("b", 2L));
        assertThat(spans(QUERY_GET)).as(names()).hasSize(1);

        exporter.reset();
        assertThat(lookup(table, "dim"))
                .containsExactlyInAnyOrder(Row.of("a", 1L), Row.of("b", 2L));
        assertThat(spans(DOCUMENT_GET)).as(names()).hasSize(2);
        assertThat(spans(QUERY_GET)).as(names()).isEmpty();

        // A load plans with two queries, one for the snapshot time and one probing it, and reads
        // the two documents in one page, each through a client of its own: one or two queries is
        // a component missing.
        exporter.reset();
        assertThat(lookup(table, "full_dim"))
                .containsExactlyInAnyOrder(Row.of("a", 1L), Row.of("b", 2L));
        assertThat(spans(QUERY_GET)).as(names()).hasSize(3);
        assertThat(spans(DOCUMENT_GET)).as(names()).isEmpty();
    }

    /** Writes the documents a source reads through the test's own client. */
    private static String arrange() throws Exception {
        String collection = uniqueCollection();
        for (int i = 0; i < RECORDS; i++) {
            client().document(collection + "/d" + i)
                    .set(Map.of("id", (long) i))
                    .get(30, TimeUnit.SECONDS);
        }
        return collection;
    }

    private static Source<String, ?, ?> source(
            UnaryOperator<FirestoreSourceBuilder<String>> customizer, String collection) {
        return customizer
                .apply(
                        FirestoreSource.<String>builder()
                                .database(database())
                                .deserializer(new TestSources.DocumentPathDeserializer())
                                .collectionGroup(collection)
                                // The emulator does not partition.
                                .partitionCount(1)
                                .emulatorEndpoint(emulatorEndpoint()))
                .build();
    }

    private static TableEnvironment tableEnvironment() {
        TableEnvironment table =
                TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        table.getConfig().set("parallelism.default", "1");
        return table;
    }

    private static void createTable(
            TableEnvironment table,
            String name,
            String collection,
            String lookupOptions,
            String tracing) {
        table.executeSql(
                "CREATE TABLE "
                        + name
                        + " (id STRING NOT NULL, n BIGINT, PRIMARY KEY (id) NOT ENFORCED)"
                        + " WITH ('connector' = 'firestore', 'project' = '"
                        + PROJECT
                        + "', 'collection' = '"
                        + collection
                        + "', 'emulator-endpoint' = '"
                        + emulatorEndpoint()
                        + "', "
                        + lookupOptions
                        + tracing
                        + ")");
    }

    private static void createProbe(TableEnvironment table) {
        table.executeSql(
                "CREATE TEMPORARY VIEW probe AS SELECT k, PROCTIME() AS t"
                        + " FROM (VALUES ('a'), ('b')) AS v(k)");
    }

    private static List<Row> lookup(TableEnvironment table, String dimension) throws Exception {
        return collect(
                table,
                "SELECT p.k, d.n FROM probe AS p JOIN "
                        + dimension
                        + " FOR SYSTEM_TIME AS OF p.t AS d ON p.k = d.id");
    }

    private static StreamExecutionEnvironment miniCluster() {
        Configuration configuration = new Configuration();
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setParallelism(1);
        return env;
    }

    private static List<Row> collect(TableEnvironment table, String query) throws Exception {
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> iterator = table.executeSql(query).collect()) {
            iterator.forEachRemaining(rows::add);
        }
        return rows;
    }

    /** The spans of the given library method. */
    private static List<SpanData> spans(String name) {
        return exporter.getFinishedSpanItems().stream()
                .filter(span -> name.equals(span.getName()))
                .collect(Collectors.toList());
    }

    /** Every recorded span's name, for a failure message. */
    private static String names() {
        return exporter.getFinishedSpanItems().stream()
                .map(SpanData::getName)
                .collect(Collectors.toList())
                .toString();
    }
}
