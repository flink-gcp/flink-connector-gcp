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

package io.github.flink.gcp.connector.spanner;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.Collector;

import com.google.cloud.Timestamp;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.KeySet;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Partition;
import com.google.cloud.spanner.PartitionOptions;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.TimestampBound;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.spanner.sink.SpannerSink;
import io.github.flink.gcp.connector.spanner.sink.SpannerSinkBuilder;
import io.github.flink.gcp.connector.spanner.sink.SpannerWriterOptions;
import io.github.flink.gcp.connector.spanner.sink.writer.DefaultSpannerDatabaseAccessFactory;
import io.github.flink.gcp.connector.spanner.sink.writer.SpannerDatabaseAccess;
import io.github.flink.gcp.connector.spanner.source.PartitionHandoff;
import io.github.flink.gcp.connector.spanner.source.SpannerChangeStreamSource;
import io.github.flink.gcp.connector.spanner.source.SpannerChangeStreamSourceBuilder;
import io.github.flink.gcp.connector.spanner.source.SpannerReadOperation;
import io.github.flink.gcp.connector.spanner.source.SpannerSource;
import io.github.flink.gcp.connector.spanner.source.SpannerSourceBuilder;
import io.github.flink.gcp.connector.spanner.source.TestSources;
import io.github.flink.gcp.connector.spanner.source.batch.enumerator.BatchClientPartitionPlanner;
import io.github.flink.gcp.connector.spanner.source.batch.enumerator.PartitionPlan;
import io.github.flink.gcp.connector.spanner.source.batch.reader.BatchClientStructStreamOpener;
import io.github.flink.gcp.connector.spanner.source.batch.reader.StructStream;
import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.DefaultSpannerChangeStreamCoordinatorClientFactory;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.SpannerChangeStreamCoordinatorClient;
import io.github.flink.gcp.connector.spanner.source.changestream.reader.DefaultSpannerChangeStreamQueryClientFactory;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerChangeStreamDeserializationSchema;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * The client library's spans of every component that builds a client, read from an in-memory
 * exporter while a job reads or writes the emulator.
 *
 * <p>The test's own client was opened before any test registers a global instance, and a client
 * keeps the tracer it opened with, so it adds no spans.
 */
class SpannerTracingITCase extends AbstractSpannerEmulatorITCase {

    private static final String BATCH_WRITE = "CloudSpannerOperation.BatchWrite";
    private static final String STREAMING_READ = "CloudSpannerOperation.ExecuteStreamingRead";
    private static final String STREAMING_QUERY = "CloudSpannerOperation.ExecuteStreamingQuery";
    private static final String CREATE_SESSION = "CloudSpannerOperation.CreateMultiplexedSession";

    private static final String SINGERS_DDL =
            "CREATE TABLE singers (id INT64 NOT NULL, name STRING(64)) PRIMARY KEY (id)";

    private static final String TRACING = "'opentelemetry-tracing.enabled' = 'true'";

    private static final String FULL_CACHE =
            "'lookup.cache' = 'FULL', 'lookup.full-cache.periodic-reload.interval' = '1 h'";

    /** Closing the SDK stops its exporter for good, so each test makes both. */
    private static InMemorySpanExporter exporter;

    /** Read by the supplier on the TaskManager, which runs in this JVM. */
    private static OpenTelemetrySdk sdk;

    /**
     * Calls of the supplier in one job. Static because the supplier is serialized; at parallelism 1
     * only one TaskManager component should make one.
     */
    private static final AtomicInteger SUPPLIER_CALLS = new AtomicInteger();

    /** The supplier the DataStream jobs take; a static method reference captures nothing. */
    private static OpenTelemetry sdk() {
        SUPPLIER_CALLS.incrementAndGet();
        return sdk;
    }

    @BeforeEach
    void startOver() {
        TracingFramework.reset();
        GlobalOpenTelemetry.resetForTest();
        SUPPLIER_CALLS.set(0);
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
        TracingFramework.reset();
        if (sdk != null) {
            sdk.close();
            sdk = null;
        }
    }

    @Test
    void theSinkRecordsItsWrites() throws Exception {
        DatabaseDestination database = createDatabase(Dialect.GOOGLE_STANDARD_SQL, SINGERS_DDL);

        write(database, SpannerTracingITCase::sdk);

        assertThat(SUPPLIER_CALLS).hasValue(1);
        assertThat(spans(BATCH_WRITE)).as(names()).isNotEmpty();
        assertThat(spans(CREATE_SESSION)).as(names()).hasSize(1);
    }

    @Test
    void theSourceReadersRecordTheirReadsAndTheEnumeratorNothing() throws Exception {
        DatabaseDestination database = singersWithRows();

        assertThat(read(database, SpannerTracingITCase::sdk)).hasSize(3);

        assertThat(SUPPLIER_CALLS).as("the reader's call, and none on the JobManager").hasValue(1);
        assertThat(spans(STREAMING_READ)).as(names()).isNotEmpty();
        // The enumerator's client creates a session to take the snapshot; the reader's joins that
        // snapshot by id and creates none.
        assertThat(spans(CREATE_SESSION)).as(names()).isEmpty();
    }

    @Test
    void theChangeStreamReadersRecordTheirQueriesAndTheCoordinatorNothing() throws Exception {
        DatabaseDestination database = singersWithChangeStream();
        Timestamp first = insert(database, 1L);
        Timestamp last = insert(database, 2L);

        assertThat(readChanges(database, first, last, SpannerTracingITCase::sdk)).hasSize(2);

        assertThat(SUPPLIER_CALLS).as("the reader's call, and none on the JobManager").hasValue(1);
        // The reader's client asks for the database's dialect with one query of its own, so only a
        // second one is a partition's.
        assertThat(spans(STREAMING_QUERY)).as(names()).hasSizeGreaterThan(1);
        // One reader's client, at parallelism 1; the coordinator's would add a session.
        assertThat(spans(CREATE_SESSION)).as(names()).hasSize(1);
    }

    /**
     * Neither setting, with an SDK registered as the global instance as an OpenTelemetry Java agent
     * would: the client library would record into it once OpenTelemetry is its framework, and the
     * connector hands every client the no-op instance instead.
     */
    @Test
    void neitherSettingRecordsNothingIntoARegisteredGlobal() throws Exception {
        DatabaseDestination database = singersWithChangeStream();
        Timestamp first = insert(database, 1L);
        Timestamp last = insert(database, 2L);
        GlobalOpenTelemetry.set(sdk);

        write(database, null);
        assertThat(read(database, null)).isNotEmpty();
        assertThat(readChanges(database, first, last, null)).isNotEmpty();
        StreamTableEnvironment table = tableEnvironment();
        createTable(table, "dim", database, "'lookup.cache' = 'NONE'");
        createTable(table, "async_dim", database, "'lookup.async' = 'true'");
        createTable(table, "full_dim", database, FULL_CACHE);
        createProbe(table);
        table.executeSql("INSERT INTO dim VALUES (8, 'eight')").await();
        assertThat(collect(table, "SELECT id FROM dim")).isNotEmpty();
        assertThat(lookup(table, "dim")).hasSize(2);
        assertThat(lookup(table, "async_dim")).hasSize(2);
        assertThat(lookup(table, "full_dim")).hasSize(2);

        // Under OpenCensus nothing would reach the exporter whatever the clients were given, and
        // this
        // call would throw.
        assertThatCode(SpannerOptions::enableOpenTelemetryTraces).doesNotThrowAnyException();
        assertThat(exporter.getFinishedSpanItems()).as(names()).isEmpty();
    }

    /** An application may register its SDK after an untraced job has opened its clients. */
    @Test
    void anUntracedJobLeavesTheGlobalInstanceUnregistered() throws Exception {
        DatabaseDestination database = singersWithRows();
        // The test's own client, opened in this JVM, may have read it.
        GlobalOpenTelemetry.resetForTest();

        write(database, null);
        assertThat(read(database, null)).isNotEmpty();

        assertThatCode(() -> GlobalOpenTelemetry.set(sdk)).doesNotThrowAnyException();
    }

    /**
     * The library ends the span that is current when it creates a batch transaction or reads the
     * dialect, whatever instance the client has, so the connector makes those calls outside it.
     */
    @Test
    void untracedClientsLeaveTheCallersSpanRecording() throws Exception {
        DatabaseDestination database = singersWithChangeStream();
        insert(database, 1L);
        ClientEndpoint endpoint =
                ClientEndpoint.emulator(EmulatorEndpoint.parse(emulatorEndpoint(), "endpoint"));
        Span callers = sdk.getTracer("application").spanBuilder("caller").startSpan();

        try (Scope ignored = callers.makeCurrent();
                BatchClientPartitionPlanner planner =
                        new BatchClientPartitionPlanner(database, endpoint, false, null);
                BatchClientStructStreamOpener opener =
                        new BatchClientStructStreamOpener(database, endpoint, false, null)) {
            PartitionPlan plan =
                    planner.plan(
                            SpannerReadOperation.read(
                                    "singers", KeySet.all(), Collections.singletonList("id")),
                            TimestampBound.strong(),
                            PartitionOptions.getDefaultInstance(),
                            false,
                            null);
            assertThat(callers.isRecording()).as("after planning a batch read").isTrue();
            assertThat(((ReadableSpan) callers).getAttributes().isEmpty())
                    .as("no attribute of the planning RPCs on the caller's span")
                    .isTrue();

            for (Partition partition : plan.getPartitions()) {
                try (StructStream rows = opener.open(plan.getBatchTransactionId(), partition)) {
                    while (rows.next() != null) {
                        // Read to the end, as a reader does.
                    }
                }
            }
            assertThat(callers.isRecording()).as("after reading its partitions").isTrue();

            new DefaultSpannerChangeStreamQueryClientFactory(
                            database,
                            "changes",
                            SpannerRpcPriority.HIGH,
                            1,
                            endpoint,
                            null,
                            false,
                            null)
                    .create(null, null)
                    .close();
            assertThat(callers.isRecording()).as("after opening a Change Streams client").isTrue();

            try (SpannerChangeStreamCoordinatorClient coordinator =
                    new DefaultSpannerChangeStreamCoordinatorClientFactory(
                                    database,
                                    "changes",
                                    Duration.ofDays(7),
                                    endpoint,
                                    null,
                                    false,
                                    null)
                            .create(null)) {
                coordinator.initialize();
            }
            assertThat(callers.isRecording()).as("after the coordinator's metadata").isTrue();

            try (SpannerDatabaseAccess access =
                    new DefaultSpannerDatabaseAccessFactory(
                                    database, SpannerWriterOptions.builder().build(), endpoint)
                            .create()) {
                access.readCellWeights(null);
            }
            assertThat(callers.isRecording()).as("after a writer read the schema").isTrue();
            assertThat(Span.current()).as("the caller's context is restored").isSameAs(callers);
        } finally {
            callers.end();
        }
    }

    /** Why a component with tracing enabled is refused under OpenCensus (ADR-0228). */
    @Test
    void theLibraryIgnoresAnInstanceUnderOpenCensus() throws Exception {
        DatabaseDestination database = singersWithRows();
        SpannerOptions.enableOpenCensusTraces();

        queryWithAPlainClient(database, sdk);

        assertThat(exporter.getFinishedSpanItems()).as(names()).isEmpty();
    }

    /** Why a client without tracing is given the no-op instance (ADR-0228). */
    @Test
    void theLibraryRecordsIntoTheGlobalInstanceWhenGivenNone() throws Exception {
        DatabaseDestination database = singersWithRows();
        SpannerOptions.enableOpenTelemetryTraces();
        GlobalOpenTelemetry.set(sdk);

        queryWithAPlainClient(database, null);

        assertThat(spans(STREAMING_QUERY)).as(names()).hasSize(1);
    }

    /** One query through a client the connector did not build. */
    private static void queryWithAPlainClient(
            DatabaseDestination database, @Nullable OpenTelemetry instance) {
        SpannerOptions.Builder options =
                SpannerOptions.newBuilder()
                        .setProjectId(database.getProject())
                        .setEmulatorHost(emulatorEndpoint())
                        .setBuiltInMetricsEnabled(false);
        if (instance != null) {
            options.setOpenTelemetry(instance);
        }
        try (Spanner spanner = options.build().getService();
                ResultSet rows =
                        spanner.getDatabaseClient(
                                        DatabaseId.of(
                                                database.getProject(),
                                                database.getInstance(),
                                                database.getDatabase()))
                                .singleUse()
                                .executeQuery(Statement.of("SELECT id FROM singers"))) {
            int count = 0;
            while (rows.next()) {
                count++;
            }
            assertThat(count).isEqualTo(3);
        }
    }

    /**
     * The table option records into the global instance of the TaskManager, which runs in this JVM;
     * the test registers the SDK there, as an OpenTelemetry Java agent would.
     */
    @Test
    void theTableOptionRecordsTheSinkAndTheScanIntoTheGlobalInstance() throws Exception {
        DatabaseDestination database = singersWithRows();
        GlobalOpenTelemetry.set(sdk);
        StreamTableEnvironment table = tableEnvironment();
        createTable(table, "singers", database, TRACING);

        table.executeSql("INSERT INTO singers VALUES (8, 'eight')").await();
        assertThat(spans(BATCH_WRITE)).as(names()).isNotEmpty();

        exporter.reset();
        assertThat(collect(table, "SELECT id FROM singers")).hasSize(4);
        assertThat(spans(STREAMING_READ)).as(names()).isNotEmpty();
        assertThat(spans(CREATE_SESSION)).as(names()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void theTableOptionRecordsALookupsPointReads(boolean async) throws Exception {
        DatabaseDestination database = singersWithRows();
        GlobalOpenTelemetry.set(sdk);
        StreamTableEnvironment table = tableEnvironment();
        createTable(table, "dim", database, TRACING + ", 'lookup.async' = '" + async + "'");
        createProbe(table);

        assertThat(lookup(table, "dim")).hasSize(2);

        assertThat(spans(STREAMING_READ)).as(names()).hasSize(2);
        assertThat(spans(CREATE_SESSION)).as(names()).hasSize(1);
    }

    /**
     * A load plans on the TaskManager, so its planning is traced too: the planner's session, which
     * a scan's enumerator never records, and then the partition reads. The library records no span
     * for the partitioning itself.
     */
    @Test
    void theTableOptionRecordsAFullCachesPlanningAndItsReads() throws Exception {
        DatabaseDestination database = singersWithRows();
        GlobalOpenTelemetry.set(sdk);
        StreamTableEnvironment table = tableEnvironment();
        createTable(table, "dim", database, TRACING + ", " + FULL_CACHE);
        createProbe(table);

        assertThat(lookup(table, "dim")).hasSize(2);

        assertThat(spans(CREATE_SESSION)).as(names()).hasSize(1);
        assertThat(spans(STREAMING_READ)).as(names()).isNotEmpty();
    }

    private static void write(
            DatabaseDestination database, @Nullable OpenTelemetrySupplier supplier)
            throws Exception {
        SpannerSinkBuilder<Long> sink =
                SpannerSink.<Long>builder()
                        .database(database)
                        .serializer(
                                (id, context) ->
                                        Mutation.newInsertOrUpdateBuilder("singers")
                                                .set("id")
                                                .to(id)
                                                .build())
                        .emulatorEndpoint(emulatorEndpoint());
        if (supplier != null) {
            sink.enableOpenTelemetryTracing(supplier);
        }
        StreamExecutionEnvironment env = environment();
        env.fromSequence(10, 14).sinkTo(sink.build());
        env.execute("spanner-tracing-sink");
    }

    private static List<Long> read(
            DatabaseDestination database, @Nullable OpenTelemetrySupplier supplier)
            throws Exception {
        SpannerSourceBuilder<Long> source =
                SpannerSource.<Long>builder()
                        .database(database)
                        .readOperation(
                                SpannerReadOperation.read(
                                        "singers", KeySet.all(), Collections.singletonList("id")))
                        .deserializer(new TestSources.IdDeserializer())
                        .emulatorEndpoint(emulatorEndpoint());
        if (supplier != null) {
            source.enableOpenTelemetryTracing(supplier);
        }
        return collect(source.build());
    }

    private static List<DataChangeRecord> readChanges(
            DatabaseDestination database,
            Timestamp first,
            Timestamp last,
            @Nullable OpenTelemetrySupplier supplier)
            throws Exception {
        SpannerChangeStreamSourceBuilder<DataChangeRecord> source =
                SpannerChangeStreamSource.<DataChangeRecord>builder()
                        .database(database)
                        .changeStreamName("changes")
                        .deserializer(new Records())
                        .startPosition(StartPosition.at(instant(first)))
                        .boundedTimestamp(instant(last))
                        .heartbeatInterval(Duration.ofSeconds(1))
                        // No checkpointing here, and nothing reads order across partitions: an
                        // emulator split inside the range would otherwise wait for
                        // firstCheckpointTimeout (#2193).
                        .partitionHandoff(PartitionHandoff.IMMEDIATE)
                        .emulatorEndpoint(emulatorEndpoint());
        if (supplier != null) {
            source.enableOpenTelemetryTracing(supplier);
        }
        return collect(source.build());
    }

    private static <T> List<T> collect(Source<T, ?, ?> source) throws Exception {
        List<T> records = new ArrayList<>();
        try (CloseableIterator<T> collected =
                environment()
                        .fromSource(source, WatermarkStrategy.noWatermarks(), "source")
                        .executeAndCollect()) {
            collected.forEachRemaining(records::add);
        }
        return records;
    }

    private static List<Row> collect(StreamTableEnvironment table, String query) throws Exception {
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> collected = table.executeSql(query).collect()) {
            collected.forEachRemaining(rows::add);
        }
        return rows;
    }

    private static List<Row> lookup(StreamTableEnvironment table, String dimension)
            throws Exception {
        return collect(
                table,
                "SELECT p.k, d.name FROM probe AS p JOIN "
                        + dimension
                        + " FOR SYSTEM_TIME AS OF p.t AS d ON p.k = d.id");
    }

    private static void createProbe(StreamTableEnvironment table) {
        table.executeSql(
                "CREATE TEMPORARY VIEW probe AS SELECT k, PROCTIME() AS t"
                        + " FROM (VALUES (CAST(1 AS BIGINT)), (CAST(2 AS BIGINT))) AS v(k)");
    }

    private static void createTable(
            StreamTableEnvironment table,
            String name,
            DatabaseDestination database,
            String options) {
        table.executeSql(
                "CREATE TABLE "
                        + name
                        + " (id BIGINT, name STRING, PRIMARY KEY (id) NOT ENFORCED) WITH ("
                        + "'connector' = 'spanner', 'project' = '"
                        + database.getProject()
                        + "', 'instance' = '"
                        + database.getInstance()
                        + "', 'database' = '"
                        + database.getDatabase()
                        + "', 'table' = 'singers', 'emulator-endpoint' = '"
                        + emulatorEndpoint()
                        + "', "
                        + options
                        + ")");
    }

    private static StreamExecutionEnvironment environment() {
        Configuration configuration = new Configuration();
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setParallelism(1);
        return env;
    }

    private static StreamTableEnvironment tableEnvironment() {
        StreamExecutionEnvironment env = environment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        return StreamTableEnvironment.create(env);
    }

    private static DatabaseDestination singersWithRows() throws Exception {
        DatabaseDestination database = createDatabase(Dialect.GOOGLE_STANDARD_SQL, SINGERS_DDL);
        insert(database, 1L);
        insert(database, 2L);
        insert(database, 3L);
        return database;
    }

    private static DatabaseDestination singersWithChangeStream() throws Exception {
        return createDatabase(
                Dialect.GOOGLE_STANDARD_SQL,
                SINGERS_DDL,
                "CREATE CHANGE STREAM changes FOR singers");
    }

    private static Timestamp insert(DatabaseDestination database, long id) {
        return client(database)
                .write(
                        Collections.singletonList(
                                Mutation.newInsertBuilder("singers")
                                        .set("id")
                                        .to(id)
                                        .set("name")
                                        .to("singer-" + id)
                                        .build()));
    }

    private static Instant instant(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }

    /** The spans of the given name. */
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

    /** Passes each change record through. */
    private static final class Records
            implements SpannerChangeStreamDeserializationSchema<DataChangeRecord> {

        private static final long serialVersionUID = 1L;

        @Override
        public void deserialize(DataChangeRecord record, Collector<DataChangeRecord> out) {
            out.collect(record);
        }

        @Override
        public TypeInformation<DataChangeRecord> getProducedType() {
            return TypeInformation.of(DataChangeRecord.class);
        }
    }
}
