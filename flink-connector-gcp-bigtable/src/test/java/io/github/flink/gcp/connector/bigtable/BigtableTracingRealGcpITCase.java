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
import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.bigtable.SpanRecorder.Fault;
import io.github.flink.gcp.connector.bigtable.sink.BigtableDeliveryGuarantee;
import io.github.flink.gcp.connector.bigtable.sink.BigtableSink;
import io.github.flink.gcp.connector.bigtable.sink.BigtableStagedOptions;
import io.github.flink.gcp.connector.bigtable.sink.conditional.BigtableConditionalSink;
import io.github.flink.gcp.connector.bigtable.sink.conditional.ConditionalFilter;
import io.github.flink.gcp.connector.bigtable.sink.conditional.ConditionalMutation;
import io.github.flink.gcp.connector.bigtable.sink.conditional.ConditionalRequest;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.BigtableReadModifyWriteAsync;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.ReadModifyWriteRequest;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.ReadModifyWriteResult;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.ReadModifyWriteRule;
import io.github.flink.gcp.connector.bigtable.source.BigtableChangeStreamSource;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamMutationDeserializationSchema;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static io.github.flink.gcp.connector.bigtable.BigtableAdminProtos.rawFamily;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The data client's OpenTelemetry tracing against real Cloud Bigtable, for what the emulator does
 * not serve: the client's session path, Change Streams, the staged committer's metadata checks, and
 * the application-profile check at a regional endpoint (ADR-0230).
 *
 * <p>Only a point read is made to take the session path. On 2027-01-02 the service chose that path
 * for point reads by itself, and answered a conditional or read-modify-write request forced onto it
 * {@code UNIMPLEMENTED: Method is not available} for the test project.
 */
@Tag("gated")
@EnabledIfEnvironmentVariable(named = "BIGTABLE_IT_PROJECT", matches = ".+")
class BigtableTracingRealGcpITCase extends AbstractBigtableRealGcpITCase {

    private static final Logger LOG = LoggerFactory.getLogger(BigtableTracingRealGcpITCase.class);

    private static final String PROFILE = "tracing";
    private static final String MARKER = "flink_commit";

    /**
     * The client's own override of the configuration the service sends it, read when a client is
     * created and documented there as meant for tests. The second property makes the first a change
     * to the client's defaults rather than a whole configuration.
     */
    private static final Map<String, String> SESSIONS_ONLY =
            Map.of(
                    "bigtable.internal.client-config-override",
                    "session_configuration { session_diversion_configuration {"
                            + " global_diversion { session_load: 1 } } }",
                    "bigtable.internal.client-config-override-use-default",
                    "true");

    /** Read by the supplier on the TaskManager, which runs in this JVM. */
    private static SpanRecorder spans;

    private static OpenTelemetry openTelemetry() {
        return spans.openTelemetry();
    }

    @BeforeAll
    static void createProfile() {
        createSingleClusterAppProfile(PROFILE, true);
    }

    @BeforeEach
    void openRecorder() {
        GlobalOpenTelemetry.resetForTest();
        spans = new SpanRecorder();
    }

    @AfterEach
    void closeRecorder() {
        SESSIONS_ONLY.keySet().forEach(System::clearProperty);
        GlobalOpenTelemetry.resetForTest();
        spans.close();
    }

    /**
     * Every component that makes single-row calls, in a job. The service chooses whether the client
     * sends them on its classic or its session path, and {@link #assertAttempts} logs which ran.
     */
    @Test
    void singleRowCallsAreRecorded() throws Exception {
        TableDestination conditional = createTable("tracing-conditional");
        runConditionalSink(conditional);
        assertThat(readRows(conditional)).hasSize(2);
        assertAttempts(2, "Bigtable/CheckAndMutateRow/attempt");

        TableDestination counters = createTable("tracing-counters");
        assertThat(runReadModifyWrite(counters)).hasSize(2);
        assertAttempts(2, "Bigtable/ReadModifyWriteRow/attempt");

        TableDestination staged =
                createTable("tracing-staged", Map.of(FAMILY, rawFamily(), MARKER, rawFamily()));
        runStagedSink(staged);
        assertThat(readRows(staged)).hasSize(2);
        assertAttempts(2, "Bigtable/CheckAndMutateRow/attempt");

        GlobalOpenTelemetry.set(spans.openTelemetry());
        TableDestination dimension = createTable("tracing-dimension");
        seedRows(dimension, "a", "b");
        assertThat(lookUp(dimension, "'lookup.cache' = 'NONE'"))
                .containsExactlyInAnyOrder(Row.of("a", "a"), Row.of("b", "b"));
        assertAttempts(2, "Bigtable/ReadRow/attempt");
    }

    /** A point read on the session path, with an instance that works and ones that fail. */
    @ParameterizedTest
    @EnumSource(Fault.class)
    void aPointLookupOnTheSessionPathIsRecordedAndSurvivesAFailingInstance(Fault fault)
            throws Exception {
        spans.close();
        spans = new SpanRecorder(fault);
        GlobalOpenTelemetry.set(spans.openTelemetry());
        SESSIONS_ONLY.forEach(System::setProperty);
        TableDestination table =
                createTable(
                        "tracing-session-"
                                + fault.name().toLowerCase(Locale.ROOT).replace('_', '-'));
        seedRows(table, "a", "b");

        assertThat(lookUp(table, "'lookup.cache' = 'NONE'"))
                .containsExactlyInAnyOrder(Row.of("a", "a"), Row.of("b", "b"));

        if (fault == Fault.NONE) {
            spans.awaitAllEnded();
            assertThat(spans.attemptedOperations()).isEqualTo(2);
            assertThat(spans.attempts()).containsOnly("Bigtable/ReadRow/attempt");
            assertThat(spans.sessionAttempts()).isEqualTo(spans.attempts().size());
        } else {
            assertThat(spans.thrown()).as("the fault fired").isPositive();
        }
    }

    @Test
    void theChangeStreamSourceRecordsItsReadersCallsAndNotItsEnumerators() throws Exception {
        TableDestination table = createChangeStreamTable("tracing-change-stream");
        Instant start = awaitReadableChangeStreamStart(table, PROFILE, "marker");
        seedRows(table, "a", "b");
        BigtableChangeStreamMutationDeserializationSchema deserializer =
                new BigtableChangeStreamMutationDeserializationSchema();
        List<String> keys = new ArrayList<>();
        try (CloseableIterator<BigtableChangeStreamMutation> mutations =
                environment()
                        .fromSource(
                                BigtableChangeStreamSource.<BigtableChangeStreamMutation>builder()
                                        .table(table)
                                        .appProfileId(PROFILE)
                                        .deserializer(deserializer)
                                        .startPosition(StartPosition.at(start))
                                        .boundedTimestamp(Instant.now().plusSeconds(30))
                                        .enableOpenTelemetryTracing(
                                                BigtableTracingRealGcpITCase::openTelemetry)
                                        .build(),
                                WatermarkStrategy.noWatermarks(),
                                "change-stream")
                        .returns(deserializer.getProducedType())
                        .executeAndCollect()) {
            mutations.forEachRemaining(mutation -> keys.add(mutation.getRowKey().toStringUtf8()));
        }

        assertThat(keys).contains("a", "b");
        // The enumerator lists the partitions with a call that would be a name of its own.
        assertAttempts(1, "Bigtable/ReadChangeStream/attempt");
    }

    /**
     * At a configured endpoint a lookup first checks that its application profile is served there,
     * on a client of its own.
     */
    @Test
    void aLookupAndAFullCacheRecordTheirProfileCheckToo() throws Exception {
        GlobalOpenTelemetry.set(spans.openTelemetry());
        TableDestination table = createTable("tracing-regional");
        seedRows(table, "a", "b");
        String regional =
                "'endpoint' = '"
                        + REGIONAL_DATA_ENDPOINT
                        + "', 'scan.app-profile-id' = '"
                        + PROFILE
                        + "', ";

        assertThat(lookUp(table, regional + "'lookup.cache' = 'NONE'"))
                .containsExactlyInAnyOrder(Row.of("a", "a"), Row.of("b", "b"));
        assertAttempts(3, "Bigtable/SampleRowKeys/attempt", "Bigtable/ReadRow/attempt");

        assertThat(
                        lookUp(
                                table,
                                regional
                                        + "'lookup.cache' = 'FULL',"
                                        + " 'lookup.full-cache.periodic-reload.interval' = '1 h'"))
                .containsExactlyInAnyOrder(Row.of("a", "a"), Row.of("b", "b"));
        assertAttempts(2, "Bigtable/SampleRowKeys/attempt", "Bigtable/ReadRows/attempt");
    }

    private static void runConditionalSink(TableDestination table) throws Exception {
        StreamExecutionEnvironment env = environment();
        env.fromData("a", "b")
                .sinkTo(
                        BigtableConditionalSink.<String>builder()
                                .table(table)
                                .appProfileId(PROFILE)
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
                                .enableOpenTelemetryTracing(
                                        BigtableTracingRealGcpITCase::openTelemetry)
                                .build());
        env.execute("bigtable-tracing-conditional");
    }

    private static List<Tuple2<String, ReadModifyWriteResult>> runReadModifyWrite(
            TableDestination table) throws Exception {
        BigtableReadModifyWriteAsync<String> async =
                BigtableReadModifyWriteAsync.<String>builder()
                        .table(table)
                        .appProfileId(PROFILE)
                        .serializer(
                                (key, context) ->
                                        ReadModifyWriteRequest.of(
                                                ByteString.copyFromUtf8(key),
                                                List.of(
                                                        ReadModifyWriteRule.increment(
                                                                FAMILY,
                                                                ByteString.copyFromUtf8("n"),
                                                                1))))
                        .enableOpenTelemetryTracing(BigtableTracingRealGcpITCase::openTelemetry)
                        .build();
        List<Tuple2<String, ReadModifyWriteResult>> results = new ArrayList<>();
        try (CloseableIterator<Tuple2<String, ReadModifyWriteResult>> rows =
                async.orderedWait(environment().fromData("a", "b"), Duration.ofSeconds(60))
                        .executeAndCollect()) {
            rows.forEachRemaining(results::add);
        }
        return results;
    }

    /** The input ends, so the job's final checkpoint is the one that commits it. */
    private static void runStagedSink(TableDestination table) throws Exception {
        StreamExecutionEnvironment env = environment();
        env.enableCheckpointing(1_000);
        env.fromData(Types.STRING, "a", "b")
                .sinkTo(
                        BigtableSink.<String>builder()
                                .table(table)
                                .appProfileId(PROFILE)
                                .deliveryGuarantee(BigtableDeliveryGuarantee.EXACTLY_ONCE)
                                .stagedOptions(
                                        BigtableStagedOptions.builder()
                                                .markerFamily(MARKER)
                                                .build())
                                .serializer(
                                        (key, context) ->
                                                RowMutationEntry.create(key)
                                                        .setCell(FAMILY, "q", 1000, key))
                                .enableOpenTelemetryTracing(
                                        BigtableTracingRealGcpITCase::openTelemetry)
                                .build());
        env.execute("bigtable-tracing-staged");
    }

    /** Joins the keys {@code a} and {@code b} with the table through the option's global route. */
    private static List<Row> lookUp(TableDestination table, String options) throws Exception {
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        env.getConfig().set("parallelism.default", "1");
        env.executeSql(
                "CREATE TEMPORARY VIEW probe AS SELECT k, PROCTIME() AS t"
                        + " FROM (VALUES ('a'), ('b')) AS v(k)");
        env.executeSql(
                "CREATE TABLE dim (rowkey STRING, "
                        + FAMILY
                        + " ROW<q STRING>, PRIMARY KEY (rowkey) NOT ENFORCED)"
                        + " WITH ('connector' = 'bigtable', 'project' = '"
                        + table.getProject()
                        + "', 'instance' = '"
                        + table.getInstance()
                        + "', 'table' = '"
                        + table.getTable()
                        + "', "
                        + options
                        + ", 'opentelemetry-tracing.enabled' = 'true')");
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> iterator =
                env.executeSql(
                                "SELECT p.k, d."
                                        + FAMILY
                                        + ".q FROM probe AS p JOIN dim FOR SYSTEM_TIME AS OF p.t"
                                        + " AS d ON p.k = d.rowkey")
                        .collect()) {
            iterator.forEachRemaining(rows::add);
        }
        return rows;
    }

    /**
     * Requires every span to have ended and the attempts to carry exactly the given names, from at
     * least the given number of calls, then forgets them.
     */
    private static void assertAttempts(int calls, String... names) throws Exception {
        spans.awaitAllEnded();
        LOG.info(
                "Traced attempts={}, {} of them on the client's session path",
                spans.attempts(),
                spans.sessionAttempts());
        assertThat(spans.attemptedOperations()).isGreaterThanOrEqualTo(calls);
        assertThat(spans.attempts()).contains(names).containsOnly(names);
        spans.reset();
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
