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

package io.github.flink.gcp.connector.bigtable;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import com.google.cloud.bigtable.data.v2.models.RowMutationEntry;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.bigtable.sink.BigtableSink;
import io.github.flink.gcp.connector.bigtable.sink.conditional.BigtableConditionalSink;
import io.github.flink.gcp.connector.bigtable.sink.conditional.ConditionalFilter;
import io.github.flink.gcp.connector.bigtable.sink.conditional.ConditionalMutation;
import io.github.flink.gcp.connector.bigtable.sink.conditional.ConditionalRequest;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.BigtableReadModifyWriteAsync;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.ReadModifyWriteRequest;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.ReadModifyWriteResult;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.ReadModifyWriteRule;
import io.github.flink.gcp.connector.bigtable.source.BigtableSource;
import io.github.flink.gcp.connector.bigtable.source.TestSources;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The data client's OpenTelemetry tracing of {@code enableOpenTelemetryTracing} and the table
 * option, observed while jobs run against the emulator.
 *
 * <p>Which component resolves the supplier is held by {@link BigtableTracingSupplierTest}; these
 * hold that the supplier survives the job's serialization and that the component's calls are
 * recorded. The Change Streams source has no case: the emulator does not implement its RPCs.
 */
@Timeout(180)
class BigtableTracingITCase extends AbstractBigtableEmulatorITCase {

    private static final String MUTATE_ROWS = "Bigtable/MutateRows/attempt";
    private static final String READ_ROW = "Bigtable/ReadRow/attempt";
    private static final String READ_ROWS = "Bigtable/ReadRows/attempt";

    /** Read by the supplier on the TaskManager, which runs in this JVM. */
    private static SpanRecorder spans;

    /** The supplier the DataStream jobs take; a static method reference captures nothing. */
    private static OpenTelemetry openTelemetry() {
        return spans.openTelemetry();
    }

    @BeforeEach
    void openRecorder() {
        GlobalOpenTelemetry.resetForTest();
        spans = new SpanRecorder();
    }

    @AfterEach
    void closeRecorder() {
        GlobalOpenTelemetry.resetForTest();
        spans.close();
    }

    @Test
    void theSinkRecordsItsMutateRowsCalls() throws Exception {
        TableDestination table = createTable("tracing-sink");
        StreamExecutionEnvironment env = environment();
        env.fromData("a", "b")
                .sinkTo(
                        BigtableSink.<String>builder()
                                .table(table)
                                .serializer(
                                        (key, context) ->
                                                RowMutationEntry.create(key)
                                                        .setCell(FAMILY, "q", 1000, key))
                                .emulatorEndpoint(emulatorEndpoint())
                                .enableOpenTelemetryTracing(BigtableTracingITCase::openTelemetry)
                                .build());
        env.execute("bigtable-tracing-sink");

        assertThat(readRows(table)).hasSize(2);
        assertOnlyAttemptsNamed(MUTATE_ROWS);
    }

    @Test
    void theScanRecordsItsReadersCallsAndNotItsEnumerators() throws Exception {
        TableDestination table = createTable("tracing-scan");
        seedRows(table, "a", "b");
        List<String> keys = new ArrayList<>();
        try (CloseableIterator<String> rows =
                environment()
                        .fromSource(
                                BigtableSource.<String>builder()
                                        .table(table)
                                        .deserializer(new TestSources.RowKeyDeserializer())
                                        .emulatorEndpoint(emulatorEndpoint())
                                        .enableOpenTelemetryTracing(
                                                BigtableTracingITCase::openTelemetry)
                                        .build(),
                                WatermarkStrategy.noWatermarks(),
                                "scan",
                                Types.STRING)
                        .executeAndCollect()) {
            rows.forEachRemaining(keys::add);
        }

        assertThat(keys).containsExactlyInAnyOrder("a", "b");
        // The enumerator planned this scan with SampleRowKeys, which would be a name of its own.
        assertOnlyAttemptsNamed(READ_ROWS);
    }

    @Test
    void theConditionalSinkRecordsItsCalls() throws Exception {
        TableDestination table = createTable("tracing-conditional");
        StreamExecutionEnvironment env = environment();
        env.fromData("a", "b")
                .sinkTo(
                        BigtableConditionalSink.<String>builder()
                                .table(table)
                                .serializer(
                                        (key, context) ->
                                                ConditionalRequest.of(
                                                        ByteString.copyFromUtf8(key),
                                                        ConditionalFilter.rowExists(),
                                                        List.of(),
                                                        List.of(
                                                                ConditionalMutation.setCell(
                                                                        FAMILY,
                                                                        ByteString.copyFromUtf8(
                                                                                "q"),
                                                                        1000,
                                                                        ByteString.copyFromUtf8(
                                                                                key)))))
                                .emulatorEndpoint(endpoint())
                                .enableOpenTelemetryTracing(BigtableTracingITCase::openTelemetry)
                                .build());
        env.execute("bigtable-tracing-conditional");

        assertThat(readRows(table)).hasSize(2);
        assertOnlyAttemptsNamed("Bigtable/CheckAndMutateRow/attempt");
    }

    @Test
    void theReadModifyWriteHelperRecordsItsCalls() throws Exception {
        TableDestination table = createTable("tracing-read-modify-write");
        BigtableReadModifyWriteAsync<String> async =
                BigtableReadModifyWriteAsync.<String>builder()
                        .table(table)
                        .serializer(
                                (key, context) ->
                                        ReadModifyWriteRequest.of(
                                                ByteString.copyFromUtf8(key),
                                                List.of(
                                                        ReadModifyWriteRule.increment(
                                                                FAMILY,
                                                                ByteString.copyFromUtf8("n"),
                                                                1))))
                        .emulatorEndpoint(endpoint())
                        .enableOpenTelemetryTracing(BigtableTracingITCase::openTelemetry)
                        .build();
        List<Tuple2<String, ReadModifyWriteResult>> results = new ArrayList<>();
        try (CloseableIterator<Tuple2<String, ReadModifyWriteResult>> rows =
                async.orderedWait(environment().fromData("a", "b"), Duration.ofSeconds(30))
                        .executeAndCollect()) {
            rows.forEachRemaining(results::add);
        }

        assertThat(results).hasSize(2);
        assertOnlyAttemptsNamed("Bigtable/ReadModifyWriteRow/attempt");
    }

    /**
     * The table option records into the global instance of the TaskManager, which runs in this JVM;
     * the test registers the SDK there, as an OpenTelemetry Java agent would.
     */
    @Test
    void theTableOptionRecordsEveryDirectionIntoTheGlobalInstance() throws Exception {
        GlobalOpenTelemetry.set(spans.openTelemetry());
        createTable("tracing-sql");
        TableEnvironment table =
                TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        table.getConfig().set("parallelism.default", "1");
        createSqlTable(table, "dim", "'lookup.cache' = 'NONE'");
        createSqlTable(table, "async_dim", "'lookup.async' = 'true'");
        createSqlTable(
                table,
                "full_dim",
                "'lookup.cache' = 'FULL', 'lookup.full-cache.periodic-reload.interval' = '1 h'");
        table.executeSql(
                "CREATE TEMPORARY VIEW probe AS SELECT k, PROCTIME() AS t"
                        + " FROM (VALUES ('a'), ('b')) AS v(k)");

        table.executeSql("INSERT INTO dim VALUES ('a', ROW('1')), ('b', ROW('2'))").await();
        assertOnlyAttemptsNamed(MUTATE_ROWS);

        spans.reset();
        assertThat(collect(table, "SELECT rowkey, cf.q FROM dim"))
                .containsExactlyInAnyOrder(Row.of("a", "1"), Row.of("b", "2"));
        assertOnlyAttemptsNamed(READ_ROWS);

        for (String dimension : List.of("dim", "async_dim", "full_dim")) {
            spans.reset();
            assertThat(
                            collect(
                                    table,
                                    "SELECT p.k, d.cf.q FROM probe AS p JOIN "
                                            + dimension
                                            + " FOR SYSTEM_TIME AS OF p.t AS d"
                                            + " ON p.k = d.rowkey"))
                    .as(dimension)
                    .containsExactlyInAnyOrder(Row.of("a", "1"), Row.of("b", "2"));
            // A point lookup reads one row; a full cache scans the table.
            assertOnlyAttemptsNamed(dimension.equals("full_dim") ? READ_ROWS : READ_ROW);
        }
    }

    private static void createSqlTable(TableEnvironment table, String name, String option) {
        table.executeSql(
                "CREATE TABLE "
                        + name
                        + " (rowkey STRING, cf ROW<q STRING>, PRIMARY KEY (rowkey) NOT ENFORCED)"
                        + " WITH ('connector' = 'bigtable', 'project' = '"
                        + PROJECT
                        + "', 'instance' = '"
                        + INSTANCE
                        + "', 'table' = 'tracing-sql', 'emulator-endpoint' = '"
                        + emulatorEndpoint()
                        + "', 'sink.insert-only-input-mode' = 'insert-only', "
                        + option
                        + ", 'opentelemetry-tracing.enabled' = 'true')");
    }

    private static List<Row> collect(TableEnvironment table, String query) throws Exception {
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> iterator = table.executeSql(query).collect()) {
            iterator.forEachRemaining(rows::add);
        }
        return rows;
    }

    /** A transparent retry adds an attempt, so the one expected name is asserted, not a count. */
    private static void assertOnlyAttemptsNamed(String name) throws Exception {
        spans.awaitAllEnded();
        assertThat(spans.attempts()).isNotEmpty().containsOnly(name);
    }

    private static EmulatorEndpoint endpoint() {
        return EmulatorEndpoint.parse(emulatorEndpoint(), "emulatorEndpoint");
    }

    private static StreamExecutionEnvironment environment() {
        Configuration configuration = new Configuration();
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setParallelism(1);
        return env;
    }
}
