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

package io.github.flink.gcp.connector.datastore;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import com.google.cloud.datastore.Entity;
import io.github.flink.gcp.connector.datastore.sink.DatastoreMutation;
import io.github.flink.gcp.connector.datastore.sink.DatastoreSink;
import io.github.flink.gcp.connector.datastore.source.DatastoreSource;
import io.github.flink.gcp.connector.datastore.source.TestSources;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The Datastore client's OpenTelemetry tracing of {@code enableOpenTelemetryTracing} and the table
 * option, observed through an in-memory exporter while jobs run against the emulator.
 *
 * <p>The real clients record the spans: gax's tracing factory traces each call whatever the
 * endpoint, so the jobs run the production client construction against the emulator. Which
 * component resolves the supplier, and that the enumerator never does, is held by the unit tests;
 * these hold that each traced component's calls reach the exporter.
 */
class DatastoreTracingITCase extends AbstractDatastoreEmulatorITCase {

    private static final String COMMIT = "google.datastore.v1.Datastore/Commit";
    private static final String RUN_QUERY = "google.datastore.v1.Datastore/RunQuery";
    private static final String LOOKUP = "google.datastore.v1.Datastore/Lookup";

    private static final AttributeKey<String> RPC_METHOD = AttributeKey.stringKey("rpc.method");

    private static final int RECORDS = 5;

    /** Closing the SDK stops its exporter for good, so each test makes both. */
    private static InMemorySpanExporter exporter;

    /** Read by the supplier on the TaskManager, which runs in this JVM. */
    private static OpenTelemetrySdk sdk;

    /** The supplier the DataStream jobs take; a static method reference captures nothing. */
    private static OpenTelemetry sdk() {
        return sdk;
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
    void theSinkRecordsItsCommits() throws Exception {
        String kind = uniqueKind();
        StreamExecutionEnvironment env = miniCluster();
        env.fromSequence(0, RECORDS - 1)
                .sinkTo(
                        DatastoreSink.<Long>builder()
                                .database(database())
                                .serializer(
                                        (element, context) ->
                                                DatastoreMutation.upsert(
                                                        Entity.newBuilder(key(kind, "e" + element))
                                                                .set("id", element)
                                                                .build()))
                                .emulatorEndpoint(emulatorEndpoint())
                                .enableOpenTelemetryTracing(DatastoreTracingITCase::sdk)
                                .build());
        env.execute("datastore-tracing-sink");

        assertThat(readAll(kind)).hasSize(RECORDS);
        List<SpanData> commits = clientSpans(COMMIT);
        assertThat(commits).isNotEmpty();
        assertEachCallHasItsOperationSpan(commits);
    }

    @Test
    void theSourceReadersRecordTheirPagesAndTheEnumeratorNothing() throws Exception {
        String kind = uniqueKind();
        for (int i = 0; i < RECORDS; i++) {
            client().put(Entity.newBuilder(key(kind, "e" + i)).set("id", (long) i).build());
        }

        List<String> names =
                TestSources.collect(
                        DatastoreSource.<String>builder()
                                .database(database())
                                .deserializer(new TestSources.KeyNameDeserializer())
                                .kind(kind)
                                .emulatorEndpoint(emulatorEndpoint())
                                .enableOpenTelemetryTracing(DatastoreTracingITCase::sdk)
                                .build(),
                        1);

        assertThat(names).hasSize(RECORDS);
        // The five entities fit one page of one split, so the reader makes one RunQuery call. The
        // enumerator's planning queries (the snapshot-time probe, the statistics read) are RunQuery
        // calls too, and would add calls if it were traced. Calls are counted by their operation
        // spans: a call gax retries carries one attempt span per attempt.
        assertThat(operationSpans(RUN_QUERY))
                .as("the reader's one page and nothing of the enumerator's")
                .hasSize(1);
        assertEachOperationHasAnAttempt(operationSpans(RUN_QUERY));
        assertEachCallHasItsOperationSpan(clientSpans(RUN_QUERY));
    }

    /**
     * The table option records into the global instance of the TaskManager, which runs in this JVM;
     * the test registers the SDK there, as an OpenTelemetry Java agent would. One table serves the
     * sink, the scan, a lookup and a {@code FULL} cache's load, so each direction's calls are read
     * after its own statement.
     */
    @Test
    void theTableOptionRecordsEveryDirectionIntoTheGlobalInstance() throws Exception {
        GlobalOpenTelemetry.set(sdk);
        String kind = uniqueKind();
        TableEnvironment table =
                TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        table.getConfig().set("parallelism.default", "1");
        for (String[] dim :
                new String[][] {
                    {"dim", "'lookup.cache' = 'NONE'"},
                    {
                        "full_dim",
                        "'lookup.cache' = 'FULL',"
                                + " 'lookup.full-cache.periodic-reload.interval' = '1 h'"
                    }
                }) {
            table.executeSql(
                    "CREATE TABLE "
                            + dim[0]
                            + " (id STRING NOT NULL, n BIGINT, PRIMARY KEY (id) NOT ENFORCED)"
                            + " WITH ('connector' = 'datastore', 'project' = '"
                            + PROJECT
                            + "', 'kind' = '"
                            + kind
                            + "', 'emulator-endpoint' = '"
                            + emulatorEndpoint()
                            + "', "
                            + dim[1]
                            + ", 'opentelemetry-tracing.enabled' = 'true')");
        }
        table.executeSql(
                "CREATE TEMPORARY VIEW probe AS SELECT k, PROCTIME() AS t"
                        + " FROM (VALUES ('a'), ('b')) AS v(k)");

        table.executeSql("INSERT INTO dim VALUES ('a', 1), ('b', 2)").await();
        assertThat(clientSpans(COMMIT)).isNotEmpty();

        exporter.reset();
        assertThat(collect(table, "SELECT id, n FROM dim"))
                .containsExactlyInAnyOrder(Row.of("a", 1L), Row.of("b", 2L));
        assertThat(clientSpans(RUN_QUERY)).isNotEmpty();

        exporter.reset();
        assertThat(
                        collect(
                                table,
                                "SELECT p.k, d.n FROM probe AS p JOIN dim"
                                        + " FOR SYSTEM_TIME AS OF p.t AS d ON p.k = d.id"))
                .containsExactlyInAnyOrder(Row.of("a", 1L), Row.of("b", 2L));
        assertThat(clientSpans(LOOKUP)).isNotEmpty();
        assertThat(clientSpans(RUN_QUERY)).isEmpty();

        // A load plans with one query for the snapshot time and reads its two entities in one
        // page, each through a client of its own: one call is either component missing.
        exporter.reset();
        assertThat(
                        collect(
                                table,
                                "SELECT p.k, d.n FROM probe AS p JOIN full_dim"
                                        + " FOR SYSTEM_TIME AS OF p.t AS d ON p.k = d.id"))
                .containsExactlyInAnyOrder(Row.of("a", 1L), Row.of("b", 2L));
        assertThat(operationSpans(RUN_QUERY))
                .as("the planner's snapshot-time query and the reader's page")
                .hasSize(2);
        assertEachOperationHasAnAttempt(operationSpans(RUN_QUERY));
        assertEachCallHasItsOperationSpan(clientSpans(RUN_QUERY));
        assertThat(clientSpans(LOOKUP)).isEmpty();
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

    /**
     * The client span of each attempt of the given method. Its operation span carries the same
     * method attribute, so the kind tells the two apart.
     */
    private static List<SpanData> clientSpans(String method) {
        return exporter.getFinishedSpanItems().stream()
                .filter(span -> method.equals(span.getAttributes().get(RPC_METHOD)))
                .filter(span -> span.getKind() == SpanKind.CLIENT)
                .collect(Collectors.toList());
    }

    /** The operation span of each call of the given method: one per call, whatever its attempts. */
    private static List<SpanData> operationSpans(String method) {
        return exporter.getFinishedSpanItems().stream()
                .filter(span -> method.equals(span.getAttributes().get(RPC_METHOD)))
                .filter(span -> span.getKind() == SpanKind.INTERNAL)
                .collect(Collectors.toList());
    }

    /**
     * Each operation span has at least one attempt span beneath it, of the same trace and method,
     * more when gax retried the call; a call whose attempt spans were lost fails here.
     */
    private static void assertEachOperationHasAnAttempt(List<SpanData> operations) {
        List<SpanData> spans = exporter.getFinishedSpanItems();
        for (SpanData operation : operations) {
            assertThat(spans)
                    .as("the attempt spans of %s among %s", operation, spans)
                    .anySatisfy(
                            span -> {
                                assertThat(span.getKind()).isEqualTo(SpanKind.CLIENT);
                                assertThat(span.getParentSpanId()).isEqualTo(operation.getSpanId());
                                assertThat(span.getTraceId()).isEqualTo(operation.getTraceId());
                                assertThat(span.getAttributes().get(RPC_METHOD))
                                        .isEqualTo(operation.getAttributes().get(RPC_METHOD));
                            });
        }
    }

    /**
     * Each attempt's client span is the child of an operation span of the same trace, which gax
     * starts for the call; a lost operation span or a broken parent link fails here.
     */
    private static void assertEachCallHasItsOperationSpan(List<SpanData> calls) {
        Map<String, SpanData> byId =
                exporter.getFinishedSpanItems().stream()
                        .collect(Collectors.toMap(SpanData::getSpanId, span -> span));
        for (SpanData call : calls) {
            SpanData operation = byId.get(call.getParentSpanId());
            assertThat(operation)
                    .as("the operation span of %s among %s", call, exporter.getFinishedSpanItems())
                    .isNotNull();
            assertThat(operation.getKind()).isEqualTo(SpanKind.INTERNAL);
            assertThat(operation.getTraceId()).isEqualTo(call.getTraceId());
            assertThat(operation.getAttributes().get(RPC_METHOD))
                    .isEqualTo(call.getAttributes().get(RPC_METHOD));
        }
    }
}
