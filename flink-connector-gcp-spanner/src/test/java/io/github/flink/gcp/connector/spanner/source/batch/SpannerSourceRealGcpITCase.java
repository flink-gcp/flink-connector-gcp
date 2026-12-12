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

package io.github.flink.gcp.connector.spanner.source.batch;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.Collector;

import com.google.cloud.spanner.BatchClient;
import com.google.cloud.spanner.BatchReadOnlyTransaction;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.KeySet;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.Partition;
import com.google.cloud.spanner.PartitionOptions;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.SpannerException;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.TimestampBound;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.spanner.AbstractSpannerRealGcpITCase;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.RpcMethodSeriesReporter;
import io.github.flink.gcp.connector.spanner.source.SpannerChangeStreamSource;
import io.github.flink.gcp.connector.spanner.source.SpannerChangeStreamSourceBuilder;
import io.github.flink.gcp.connector.spanner.source.SpannerChangeStreamTestSourceFactory;
import io.github.flink.gcp.connector.spanner.source.SpannerReadOperation;
import io.github.flink.gcp.connector.spanner.source.SpannerSource;
import io.github.flink.gcp.connector.spanner.source.SpannerSourceBuilder;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.DefaultSpannerChangeStreamCoordinatorClientFactory;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.SpannerChangeStreamCoordinatorClient;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerStructDeserializationSchema;
import io.github.flink.gcp.connector.testutils.LogCapture;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static io.github.flink.gcp.connector.spanner.table.UnboundedQueryRows.firstRows;
import static io.github.flink.gcp.connector.testutils.Awaits.await;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What real Cloud Spanner does with a partitioned read — the three things {@code docs/adr/0085}
 * could not settle against the emulator.
 *
 * <p>The emulator planned exactly two partitions for every table it was asked about, one of them
 * empty, and ignored both partition hints, so split planning had no coverage at all. Its
 * partitionability check is its own and runs <em>stricter</em> than the service's, so which query
 * shapes Spanner will plan was unmeasured. And it accepts {@code dataBoostEnabled} while doing
 * nothing with it, so nothing showed the flag reaching anything.
 *
 * <p>What this class can and cannot claim about split planning: its table is a few thousand small
 * rows, which is far below the size at which Spanner splits a table, so a small partition count
 * here is a measurement of this scale and not evidence about a large one. That is worth having
 * anyway — it is what a reader of the docs page needs in order to know the hints are hints — and it
 * is a better answer than seeding gigabytes to make a number look impressive.
 *
 * <p>Issue #573 also keeps the Table API's named-schema path here so both dialects exercise writes,
 * bounded index scans, and synchronous and asynchronous lookups on the same billed instance this
 * class already owns.
 */
@Tag("gated")
@EnabledIfEnvironmentVariable(named = "SPANNER_IT_PROJECT", matches = ".+")
class SpannerSourceRealGcpITCase extends AbstractSpannerRealGcpITCase {

    private static final Logger LOG = LoggerFactory.getLogger(SpannerSourceRealGcpITCase.class);

    private static final int ROWS = 5_000;

    private static final int CHANGE_STREAM_ROWS = 5_000;
    private static final String ALL_CHANGES = "all_changes";
    private static final String EXPLICIT_CHANGES = "explicit_changes";
    private static final String TABLE_METADATA_CHANGES = "table_metadata_changes";
    private static final Duration CHANGE_STREAM_WAIT = Duration.ofMinutes(2);

    /** Spanner's commit limits are per transaction, so the seed goes in several. */
    private static final int SEED_BATCH = 500;

    private static DatabaseDestination database;
    private static Map<Dialect, DatabaseDestination> namedSchemaDatabases;
    private static Map<Dialect, DatabaseDestination> changeStreamDatabases;
    private static Map<Dialect, Instant> beforeChangeStreamCreation;

    @TempDir private static Path savepointDirectory;

    @BeforeAll
    static void createAndSeedDatabase() throws Exception {
        database =
                createDatabase(
                        Dialect.GOOGLE_STANDARD_SQL,
                        "CREATE TABLE singers (id INT64 NOT NULL, name STRING(64))"
                                + " PRIMARY KEY (id)");
        List<Mutation> rows = new ArrayList<>(SEED_BATCH);
        for (long id = 0; id < ROWS; id++) {
            rows.add(
                    Mutation.newInsertOrUpdateBuilder("singers")
                            .set("id")
                            .to(id)
                            .set("name")
                            .to("singer-" + id)
                            .build());
            if (rows.size() == SEED_BATCH) {
                client(database).write(rows);
                rows.clear();
            }
        }
        if (!rows.isEmpty()) {
            client(database).write(rows);
        }
        namedSchemaDatabases = new EnumMap<>(Dialect.class);
        changeStreamDatabases = new EnumMap<>(Dialect.class);
        beforeChangeStreamCreation = new EnumMap<>(Dialect.class);
        for (Dialect dialect : Dialect.values()) {
            namedSchemaDatabases.put(dialect, createNamedSchemaDatabase(dialect));
            beforeChangeStreamCreation.put(dialect, Instant.now().minusSeconds(5));
            changeStreamDatabases.put(dialect, createChangeStreamDatabase(dialect));
        }
    }

    @Test
    void measuresHowManyPartitionsTheServicePlans() throws Exception {
        Statement query = Statement.of("SELECT id FROM singers");
        try (BatchReadOnlyTransaction txn = transaction();
                AutoCloseable cleanup = txn::cleanup) {

            int byDefault = txn.partitionQuery(PartitionOptions.getDefaultInstance(), query).size();
            int withMaxPartitions =
                    txn.partitionQuery(
                                    PartitionOptions.newBuilder().setMaxPartitions(16).build(),
                                    query)
                            .size();
            int withPartitionSize =
                    txn.partitionQuery(
                                    PartitionOptions.newBuilder()
                                            .setPartitionSizeBytes(1024)
                                            .build(),
                                    query)
                            .size();
            int byRead =
                    txn.partitionRead(
                                    PartitionOptions.getDefaultInstance(),
                                    "singers",
                                    KeySet.all(),
                                    Collections.singletonList("id"),
                                    Options.dataBoostEnabled(false))
                            .size();

            LOG.info(
                    "Cloud Spanner partition planning over {} rows:"
                            + "\n  partitionQuery, default hints      : {}"
                            + "\n  partitionQuery, maxPartitions=16   : {}"
                            + "\n  partitionQuery, sizeBytes=1024     : {}"
                            + "\n  partitionRead,  default hints      : {}",
                    ROWS,
                    byDefault,
                    withMaxPartitions,
                    withPartitionSize,
                    byRead);

            // The service always plans at least one partition for a partitionable read; a count of
            // zero would mean the enumerator has nothing to assign and the job silently reads
            // nothing.
            assertThat(byDefault).isPositive();
            assertThat(byRead).isPositive();
        }
    }

    @Test
    void everyRowAppearsInExactlyOnePartition() throws Exception {
        try (BatchReadOnlyTransaction txn = transaction();
                AutoCloseable cleanup = txn::cleanup) {
            List<Partition> partitions =
                    txn.partitionQuery(
                            PartitionOptions.getDefaultInstance(),
                            Statement.of("SELECT id FROM singers"));

            Set<Long> seen = new HashSet<>();
            int total = 0;
            for (Partition partition : partitions) {
                for (long id : idsIn(txn, partition)) {
                    seen.add(id);
                    total++;
                }
            }

            // Complete and disjoint, which is what makes one partition per split a correct plan and
            // what an at-least-once bounded read is otherwise free to violate unnoticed.
            assertThat(total).isEqualTo(ROWS);
            assertThat(seen).hasSize(ROWS);
        }
    }

    @Test
    void measuresWhichQueryShapesTheServiceWillPlan() throws Exception {
        try (BatchReadOnlyTransaction txn = transaction();
                AutoCloseable cleanup = txn::cleanup) {
            Map<String, String> verdicts = new LinkedHashMap<>();
            for (String sql :
                    new String[] {
                        "SELECT id FROM singers",
                        "SELECT id FROM singers WHERE id > 10",
                        "SELECT COUNT(*) AS c FROM singers",
                        "SELECT id FROM singers ORDER BY id",
                        "SELECT id FROM singers LIMIT 10"
                    }) {
                verdicts.put(sql, plan(txn, sql));
            }

            LOG.info(
                    "Cloud Spanner root-partitionability, one shape per line:\n  {}",
                    verdicts.entrySet().stream()
                            .map(entry -> entry.getKey() + "\n    -> " + entry.getValue())
                            .collect(Collectors.joining("\n  ")));

            // The controls: a plain scan and a predicate are root-partitionable, so a refusal
            // anywhere above is about the shape, not the table, transaction or account.
            assertThat(verdicts.get("SELECT id FROM singers")).startsWith("planned");
            assertThat(verdicts.get("SELECT id FROM singers WHERE id > 10")).startsWith("planned");

            // Measured 2026-08-10: the service refuses the same three shapes the emulator does, so
            // the emulator's conservatism — real in principle, since its check is its own — did not
            // manifest on any shape tried here. What differs is the message, and that difference is
            // the whole reason the connector surfaces it unwrapped: Spanner names the condition and
            // links the documentation for it, where the emulator says only that it could not tell.
            // Asserted rather than merely logged so that a reworded refusal makes someone revisit
            // the docs sentence that quotes this.
            for (String sql :
                    new String[] {
                        "SELECT COUNT(*) AS c FROM singers",
                        "SELECT id FROM singers ORDER BY id",
                        "SELECT id FROM singers LIMIT 10"
                    }) {
                assertThat(verdicts.get(sql))
                        .startsWith("refused, INVALID_ARGUMENT")
                        .contains("root partitionable");
            }
        }
    }

    @Test
    void dataBoostServesAPartitionedRead() throws Exception {
        try (BatchReadOnlyTransaction txn = transaction();
                AutoCloseable cleanup = txn::cleanup) {
            List<Partition> partitions =
                    txn.partitionQuery(
                            PartitionOptions.getDefaultInstance(),
                            Statement.of("SELECT id FROM singers"),
                            Options.dataBoostEnabled(true));

            int total = 0;
            for (Partition partition : partitions) {
                total += idsIn(txn, partition).size();
            }

            LOG.info(
                    "Data Boost planned {} partitions and returned {} rows",
                    partitions.size(),
                    total);
            // The first evidence anywhere in this repository that the flag does something rather
            // than being accepted and ignored: the emulator takes it and changes nothing.
            // A boosted read returning the whole table is the measurement. It also exercises the
            // spanner.databases.useDataBoost permission, which a reader role does not carry.
            assertThat(total).isEqualTo(ROWS);
        }
    }

    @Test
    void readsEveryRowThroughTheProductionClient() throws Exception {
        // No emulatorEndpoint(...), so the source builds its client over application-default
        // credentials — the one path every emulator test in this module skips.
        assertThat(run(builder -> builder)).containsExactlyInAnyOrderElementsOf(allIds());
    }

    /**
     * The client-library metrics against the service, which the emulator cannot show: it sends
     * neither front end's timing header, so every attempt there counts as a connectivity error.
     *
     * <p>The Google front end's timing is recorded only for an attempt that does not use
     * DirectPath, and the Spanner API front end's only while {@code
     * SPANNER_DISABLE_AFE_SERVER_TIMING} is not {@code true}, so each assertion is conditional on
     * its own prerequisite. A positive count of timed attempts is the evidence; a millisecond sum
     * may round to zero.
     */
    @Test
    void reportsTheFrontEndTimingTheServiceSendsThroughAFlinkReporter() throws Exception {
        RpcMethodSeriesReporter.reset();
        try {
            assertThat(run(builder -> builder.exportClientMetricsToFlink(true)))
                    .containsExactlyInAnyOrderElementsOf(allIds());

            Map<String, Long> current = RpcMethodSeriesReporter.current();
            LOG.info("Client-metrics series of the production read: {}", current);
            assertThat(current)
                    .containsKeys(
                            "coordinator/PartitionQuery.operations",
                            "coordinator/BeginTransaction.operations",
                            "task/ExecuteStreamingSql.attempts");
            assertThat(current.get("coordinator/PartitionQuery.operations")).isPositive();
            assertThat(current.get("coordinator/BeginTransaction.operations")).isPositive();
            String reads = "task/ExecuteStreamingSql.";
            long attempts = current.get(reads + "attempts");
            assertThat(attempts).isPositive();
            if (!Boolean.parseBoolean(System.getenv("GOOGLE_SPANNER_ENABLE_DIRECT_ACCESS"))) {
                assertThat(current.get(reads + "attemptsWithGfeTiming"))
                        .isPositive()
                        .isEqualTo(attempts - current.get(reads + "gfeConnectivityErrors"));
            }
            if (!Boolean.parseBoolean(System.getenv("SPANNER_DISABLE_AFE_SERVER_TIMING"))) {
                assertThat(current.get(reads + "attemptsWithAfeTiming"))
                        .isPositive()
                        .isEqualTo(attempts - current.get(reads + "afeConnectivityErrors"));
            }
        } finally {
            RpcMethodSeriesReporter.reset();
        }
    }

    @Test
    void readsEveryRowWithDataBoostThroughTheSource() throws Exception {
        assertThat(run(builder -> builder.dataBoostEnabled(true)))
                .containsExactlyInAnyOrderElementsOf(allIds());
    }

    @ParameterizedTest
    @MethodSource("namedSchemaCases")
    void tableApiUsesANamedSchemaForWritesScansAndLookups(Dialect dialect, boolean quoted)
            throws Exception {
        DatabaseDestination namedSchemaDatabase = namedSchemaDatabases.get(dialect);
        TableEnvironment sink =
                TableEnvironment.create(
                        EnvironmentSettings.newInstance().inStreamingMode().build());
        sink.executeSql(
                namedSchemaTableDdl("named_sink", namedSchemaDatabase, dialect, false, quoted));
        sink.executeSql("INSERT INTO named_sink VALUES (1, 'Ada'), (2, 'Grace')").await();

        TableEnvironment source =
                TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        source.getConfig().set("parallelism.default", "1");
        source.executeSql(
                namedSchemaTableDdl("named_source", namedSchemaDatabase, dialect, false, quoted));
        assertThat(tableRows(source, "SELECT id FROM named_source WHERE name = 'Grace'"))
                .containsExactly(Row.of(2L));

        source.executeSql(
                "CREATE TABLE named_facts (id BIGINT, event_time AS PROCTIME()) WITH ("
                        + "'connector'='datagen', 'number-of-rows'='2', "
                        + "'fields.id.kind'='sequence', 'fields.id.start'='1', "
                        + "'fields.id.end'='2')");
        assertThat(lookupNames(source, "named_source")).containsExactly("Ada", "Grace");

        source.executeSql(
                namedSchemaTableDdl(
                        "named_async_source", namedSchemaDatabase, dialect, true, quoted));
        assertThat(lookupNames(source, "named_async_source")).containsExactly("Ada", "Grace");
    }

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void changeStreamMetadataMatchesTheServiceAndReportsExplicitColumns(Dialect dialect)
            throws Exception {
        DatabaseDestination changeStreamDatabase = changeStreamDatabases.get(dialect);
        try (LogCapture capture =
                        LogCapture.of(
                                DefaultSpannerChangeStreamCoordinatorClientFactory.class,
                                LogCapture.Level.INFO);
                SpannerChangeStreamCoordinatorClient all =
                        new DefaultSpannerChangeStreamCoordinatorClientFactory(
                                        changeStreamDatabase,
                                        ALL_CHANGES,
                                        Duration.ofDays(7),
                                        ClientEndpoint.serviceDefault(),
                                        null,
                                        true,
                                        null)
                                .create(null);
                SpannerChangeStreamCoordinatorClient explicit =
                        new DefaultSpannerChangeStreamCoordinatorClientFactory(
                                        changeStreamDatabase,
                                        EXPLICIT_CHANGES,
                                        Duration.ofDays(7),
                                        ClientEndpoint.serviceDefault(),
                                        null,
                                        true,
                                        null)
                                .create(null)) {
            assertThat(all.initialize()).isEqualTo(Duration.ofDays(1));
            assertThat(explicit.initialize()).isEqualTo(Duration.ofDays(7));

            String messages = String.join("\n", capture.getMessages());
            assertThat(messages)
                    .contains("scope=ALL")
                    .contains("retention=PT24H")
                    .contains("valueCaptureType=OLD_AND_NEW_VALUES")
                    .contains("excludeTtlDeletes=true")
                    .contains("excludeInserts=true")
                    .contains("allowTransactionExclusion=true")
                    .contains("watches an explicit column list")
                    .contains("changes")
                    .contains("Columns added later are not watched automatically");
        }
    }

    /**
     * What the emulator cannot show about the sink's change-stream options: that a batch write
     * carries the transaction tag into change stream records, and that the service honours the
     * exclusion for a batch write as it does for a commit. The emulator honours the exclusion but
     * records no tag at all, not even a commit's.
     *
     * <p>A database of its own, because the service lets at most three change streams track one
     * column and the shared change-stream database already has three on {@code changes}.
     */
    @ParameterizedTest
    @EnumSource(Dialect.class)
    void theSinkTagsItsWritesAndExcludesThemFromAStreamThatAllowsIt(Dialect dialect)
            throws Exception {
        DatabaseDestination target = createExclusionDatabase(dialect);
        long tagged = 1L;
        long excluded = tagged + 1;
        long plain = tagged + 2;
        // A commit's own timestamp, so the start is after the stream's creation by construction and
        // no local clock is compared with the service's.
        long start =
                client(target)
                        .write(
                                List.of(
                                        Mutation.newInsertOrUpdateBuilder("changes")
                                                .set("id")
                                                .to(tagged + 3)
                                                .set("value")
                                                .to("start")
                                                .build()))
                        .toSqlTimestamp()
                        .getTime();
        TableEnvironment sink =
                TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        sink.executeSql(
                changesSinkDdl(
                        "tagged_sink", target, dialect, "'sink.transaction-tag'='flink-tagged'"));
        sink.executeSql(
                changesSinkDdl(
                        "excluded_sink",
                        target,
                        dialect,
                        "'sink.exclude-txn-from-change-streams'='true',"
                                + " 'sink.transaction-tag'='flink-excluded'"));
        sink.executeSql("INSERT INTO tagged_sink VALUES (" + tagged + ", 'tagged')").await();
        sink.executeSql("INSERT INTO excluded_sink VALUES (" + excluded + ", 'excluded')").await();
        // Written last and outside the sink, so a read bounded at its commit has seen every record
        // the two sink writes could have produced.
        com.google.cloud.Timestamp last =
                client(target)
                        .write(
                                List.of(
                                        Mutation.newInsertOrUpdateBuilder("changes")
                                                .set("id")
                                                .to(plain)
                                                .set("value")
                                                .to("plain")
                                                .build()));
        long bound = Math.addExact(last.toSqlTimestamp().getTime(), 1);
        String ids = tagged + ", " + excluded + ", " + plain;

        TableEnvironment read =
                TableEnvironment.create(
                        EnvironmentSettings.newInstance().inStreamingMode().build());
        read.getConfig().set("parallelism.default", "1");
        read.executeSql(
                boundedTagTableDdl("excludable", "excludable", target, dialect, start, bound));
        read.executeSql(
                boundedTagTableDdl("recording", "recording", target, dialect, start, bound));

        // One row more than expected: a bounded read returns early only if an extra row arrives.
        assertThat(
                        firstRows(
                                read,
                                "SELECT id, tag FROM excludable WHERE id IN (" + ids + ")",
                                3,
                                CHANGE_STREAM_WAIT))
                .containsExactlyInAnyOrder(Row.of(tagged, "flink-tagged"), Row.of(plain, ""));
        assertThat(
                        firstRows(
                                read,
                                "SELECT id, tag FROM recording WHERE id IN (" + ids + ")",
                                4,
                                CHANGE_STREAM_WAIT))
                .containsExactlyInAnyOrder(
                        Row.of(tagged, "flink-tagged"),
                        Row.of(excluded, "flink-excluded"),
                        Row.of(plain, ""));
    }

    @ParameterizedTest
    @MethodSource("tableMetadataCases")
    void tableChangeStreamExposesServiceMetadataAndSourceWatermarks(
            Dialect dialect, String changelogMode) throws Exception {
        DatabaseDestination target = changeStreamDatabases.get(dialect);
        long firstId =
                30_000L + dialect.ordinal() * 100L + ("upsert".equals(changelogMode) ? 10L : 0L);
        long startupTimestampMillis = Instant.now().minusSeconds(5).toEpochMilli();
        com.google.cloud.Timestamp commit =
                client(target)
                        .write(
                                List.of(
                                        Mutation.newInsertOrUpdateBuilder("changes")
                                                .set("id")
                                                .to(firstId)
                                                .set("value")
                                                .to("metadata-a")
                                                .build(),
                                        Mutation.newInsertOrUpdateBuilder("changes")
                                                .set("id")
                                                .to(firstId + 1)
                                                .set("value")
                                                .to("metadata-b")
                                                .build()));
        TableEnvironment table =
                TableEnvironment.create(
                        EnvironmentSettings.newInstance().inStreamingMode().build());
        table.getConfig().set("parallelism.default", "1");
        table.executeSql(
                changeStreamMetadataTableDdl(
                        target, dialect, changelogMode, startupTimestampMillis));

        List<Row> rows =
                firstRows(
                        table,
                        "SELECT * FROM metadata_cdc WHERE id IN ("
                                + firstId
                                + ", "
                                + (firstId + 1)
                                + ")",
                        2,
                        CHANGE_STREAM_WAIT);
        Instant commitAtWatermarkPrecision =
                Instant.ofEpochMilli(commit.toSqlTimestamp().toInstant().toEpochMilli());

        assertThat(rows)
                .extracting(row -> row.getFieldAs(0))
                .containsExactlyInAnyOrder(firstId, firstId + 1);
        assertThat(rows)
                .allSatisfy(
                        row -> {
                            assertThat((Object) row.getField(2))
                                    .isEqualTo(commitAtWatermarkPrecision);
                            assertThat(row.getFieldAs(3).toString()).isNotBlank();
                            assertThat(row.getFieldAs(4).toString()).isNotBlank();
                            assertThat((Object) row.getField(5)).isEqualTo(true);
                            assertThat(row.getFieldAs(6).toString()).isEqualTo("changes");
                            assertThat(row.getFieldAs(7).toString()).isEqualTo("INSERT");
                            assertThat(row.getFieldAs(8).toString())
                                    .isEqualTo("NEW_ROW_AND_OLD_VALUES");
                            assertThat((Object) row.getField(9)).isEqualTo(1L);
                            assertThat((Object) row.getField(10)).isEqualTo(1L);
                            assertThat(row.getFieldAs(11).toString()).isEmpty();
                            assertThat((Object) row.getField(12)).isEqualTo(false);
                        });
        assertThat(rows).extracting(row -> row.getFieldAs(13)).containsExactlyInAnyOrder(0, 1);
    }

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void changeStreamRecoversFromCheckpointAndSavepoint(Dialect dialect) throws Exception {
        DatabaseDestination changeStreamDatabase = changeStreamDatabases.get(dialect);
        String runId = "recovery-" + dialect + "-" + UUID.randomUUID();
        SpannerChangeStreamRealGcpObservers.reset(runId);
        JobClient first =
                SpannerChangeStreamRealGcpObservers.start(
                        changeStreamSource(changeStreamDatabase, StartPosition.latest(), null),
                        runId,
                        null,
                        true);
        try (AutoCloseable cancel = cancelOnClose(first)) {
            awaitChangeStream(
                    "the initial Spanner query to start",
                    first,
                    () ->
                            SpannerChangeStreamRealGcpObservers.counter(
                                            runId, "changeStreamQueriesStarted")
                                    > 0,
                    runId);
            writeChangeRows(changeStreamDatabase, 0, CHANGE_STREAM_ROWS / 2);
            awaitChangeStream(
                    "the first half of the mutations",
                    first,
                    () ->
                            SpannerChangeStreamRealGcpObservers.uniqueIds(runId)
                                    >= CHANGE_STREAM_ROWS / 2,
                    runId);
            awaitChangeStream(
                    "a completed checkpoint",
                    first,
                    () -> SpannerChangeStreamRealGcpObservers.completedCheckpoint(runId) >= 0,
                    runId);

            long queriesBeforeFailure =
                    SpannerChangeStreamRealGcpObservers.counter(
                            runId, "changeStreamQueriesStarted");
            SpannerChangeStreamRealGcpObservers.armFailure(runId);
            writeChangeRows(
                    changeStreamDatabase, CHANGE_STREAM_ROWS / 2, CHANGE_STREAM_ROWS / 2 + 1);
            awaitChangeStream(
                    "the deliberate post-checkpoint failure",
                    first,
                    () -> SpannerChangeStreamRealGcpObservers.failed(runId),
                    runId);
            awaitChangeStream(
                    "a query to reopen after restart",
                    first,
                    () ->
                            SpannerChangeStreamRealGcpObservers.counter(
                                            runId, "changeStreamQueriesStarted")
                                    > queriesBeforeFailure,
                    runId);

            writeChangeRows(changeStreamDatabase, CHANGE_STREAM_ROWS / 2 + 1, CHANGE_STREAM_ROWS);
            awaitChangeStream(
                    "all change-stream mutations after restart",
                    first,
                    () ->
                            SpannerChangeStreamRealGcpObservers.uniqueIds(runId)
                                    >= CHANGE_STREAM_ROWS,
                    runId);
            awaitChangeStream(
                    "the service heartbeat watermark",
                    first,
                    () -> SpannerChangeStreamRealGcpObservers.watermarkAdvanced(runId),
                    runId);

            assertChangeStreamMetrics(runId);
            assertThat(SpannerChangeStreamRealGcpObservers.timestampMismatches(runId)).isZero();
            LOG.info(
                    "Cloud Spanner Change Streams {} checkpoint evidence: records={}, unique={},"
                            + " duplicates={}, metrics={}",
                    dialect,
                    SpannerChangeStreamRealGcpObservers.realRecordCount(runId),
                    SpannerChangeStreamRealGcpObservers.uniqueIds(runId),
                    SpannerChangeStreamRealGcpObservers.duplicateCount(runId),
                    SpannerChangeStreamRealGcpObservers.metricSummary(runId));

            String savepoint =
                    first.stopWithSavepoint(
                                    false,
                                    savepointDirectory.toUri().toString(),
                                    SavepointFormatType.CANONICAL)
                            .get(CHANGE_STREAM_WAIT.toSeconds(), TimeUnit.SECONDS);

            long stoppedGap = CHANGE_STREAM_ROWS;
            long afterRestore = CHANGE_STREAM_ROWS + 1L;
            writeChangeRows(changeStreamDatabase, stoppedGap, stoppedGap + 1);
            JobClient restored =
                    SpannerChangeStreamRealGcpObservers.start(
                            changeStreamSource(changeStreamDatabase, StartPosition.latest(), null),
                            runId,
                            savepoint,
                            false);
            try (AutoCloseable cancelRestored = cancelOnClose(restored)) {
                writeChangeRows(changeStreamDatabase, afterRestore, afterRestore + 1);
                awaitChangeStream(
                        "the mutation written while stopped and the mutation after restore",
                        restored,
                        () -> {
                            Set<Long> ids = SpannerChangeStreamRealGcpObservers.ids(runId);
                            return ids.contains(stoppedGap) && ids.contains(afterRestore);
                        },
                        runId);
                assertThat(SpannerChangeStreamRealGcpObservers.timestampMismatches(runId)).isZero();
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void startBeforeChangeStreamCreationGetsConnectorGuidance(Dialect dialect) throws Exception {
        DatabaseDestination changeStreamDatabase = changeStreamDatabases.get(dialect);
        String runId = "precreation-" + dialect + "-" + UUID.randomUUID();
        SpannerChangeStreamRealGcpObservers.reset(runId);
        JobClient job =
                SpannerChangeStreamRealGcpObservers.start(
                        changeStreamSource(
                                changeStreamDatabase,
                                StartPosition.at(beforeChangeStreamCreation.get(dialect)),
                                null),
                        runId,
                        null,
                        false);

        Throwable failure = executionFailure(job);
        assertThat(failureMessages(failure))
                .contains("initial start timestamp")
                .contains("change stream was created")
                .contains("StartPosition.latest()")
                .contains("StartPosition.at(...)");
    }

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void expiredRestoreFailsByDefaultAndCanUseAnExplicitFallback(Dialect dialect) throws Exception {
        DatabaseDestination changeStreamDatabase = changeStreamDatabases.get(dialect);
        Instant stale = Instant.now().minus(Duration.ofDays(2));
        String staleRun = "stale-savepoint-" + dialect + "-" + UUID.randomUUID();
        SpannerChangeStreamRealGcpObservers.reset(staleRun);
        JobClient scripted =
                SpannerChangeStreamRealGcpObservers.start(
                        SpannerChangeStreamTestSourceFactory.staleSource(stale, 2),
                        staleRun,
                        null,
                        false);
        String staleSavepoint;
        try (AutoCloseable cancel = cancelOnClose(scripted)) {
            awaitChangeStream(
                    "the scripted stale partitions",
                    scripted,
                    () -> SpannerChangeStreamRealGcpObservers.allRecords(staleRun) >= 2,
                    staleRun);
            staleSavepoint =
                    scripted.stopWithSavepoint(
                                    false,
                                    savepointDirectory.toUri().toString(),
                                    SavepointFormatType.CANONICAL)
                            .get(CHANGE_STREAM_WAIT.toSeconds(), TimeUnit.SECONDS);
        }

        String failedRun = "expired-default-" + dialect + "-" + UUID.randomUUID();
        SpannerChangeStreamRealGcpObservers.reset(failedRun);
        JobClient failedRestore =
                SpannerChangeStreamRealGcpObservers.start(
                        changeStreamSource(changeStreamDatabase, StartPosition.latest(), null),
                        failedRun,
                        staleSavepoint,
                        false);
        assertThat(failureMessages(executionFailure(failedRestore)))
                .contains("older than the computed earliest position")
                .contains("unavailable range")
                .contains("No restore fallback was configured");
        assertThat(
                        SpannerChangeStreamRealGcpObservers.counter(
                                failedRun, "changeStreamQueriesStarted"))
                .isZero();

        String fallbackRun = "expired-fallback-" + dialect + "-" + UUID.randomUUID();
        SpannerChangeStreamRealGcpObservers.reset(fallbackRun);
        JobClient fallbackRestore =
                SpannerChangeStreamRealGcpObservers.start(
                        changeStreamSource(
                                changeStreamDatabase,
                                StartPosition.latest(),
                                StartPosition.latest()),
                        fallbackRun,
                        staleSavepoint,
                        false);
        try (AutoCloseable cancel = cancelOnClose(fallbackRestore)) {
            awaitChangeStream(
                    "the fallback query",
                    fallbackRestore,
                    () ->
                            SpannerChangeStreamRealGcpObservers.counter(
                                            fallbackRun, "changeStreamQueriesStarted")
                                    > 0,
                    fallbackRun);
            long id = 20_000L + dialect.ordinal();
            writeChangeRows(changeStreamDatabase, id, id + 1);
            awaitChangeStream(
                    "the mutation after the explicit fallback",
                    fallbackRestore,
                    () -> SpannerChangeStreamRealGcpObservers.ids(fallbackRun).contains(id),
                    fallbackRun);
            assertThat(SpannerChangeStreamRealGcpObservers.allRecords(fallbackRun))
                    .isEqualTo(SpannerChangeStreamRealGcpObservers.realRecordCount(fallbackRun));
        }
    }

    private static Stream<Arguments> namedSchemaCases() {
        return Stream.of(Dialect.values())
                .flatMap(
                        dialect ->
                                Stream.of(
                                        Arguments.of(dialect, false), Arguments.of(dialect, true)));
    }

    private static Stream<Arguments> tableMetadataCases() {
        return Stream.of(Dialect.values())
                .flatMap(
                        dialect ->
                                Stream.of(
                                        Arguments.of(dialect, "full"),
                                        Arguments.of(dialect, "upsert")));
    }

    // ---------------------------------------------------------------- helpers

    /** Plans the query and reports what the service said, for the table this test logs. */
    private static String plan(BatchReadOnlyTransaction txn, String sql) {
        try {
            int partitions =
                    txn.partitionQuery(PartitionOptions.getDefaultInstance(), Statement.of(sql))
                            .size();
            return "planned, " + partitions + " partition(s)";
        } catch (SpannerException e) {
            // The message, not only the code: the emulator refuses these shapes too, and what
            // distinguishes the two refusals — and tells a user which constraint they met — is the
            // wording.
            return "refused, " + e.getErrorCode() + ": " + e.getMessage();
        }
    }

    private static BatchReadOnlyTransaction transaction() {
        BatchClient batch =
                spanner()
                        .getBatchClient(
                                DatabaseId.of(
                                        database.getProject(),
                                        database.getInstance(),
                                        database.getDatabase()));
        return batch.batchReadOnlyTransaction(TimestampBound.strong());
    }

    private static List<Long> idsIn(BatchReadOnlyTransaction txn, Partition partition) {
        List<Long> ids = new ArrayList<>();
        try (ResultSet resultSet = txn.execute(partition)) {
            while (resultSet.next()) {
                ids.add(resultSet.getLong("id"));
            }
        }
        return ids;
    }

    private static List<Long> allIds() {
        return LongStream.range(0, ROWS).boxed().collect(Collectors.toList());
    }

    private static List<Long> run(UnaryOperator<SpannerSourceBuilder<Long>> configure)
            throws Exception {
        Configuration configuration = new Configuration();
        // A retry would hide a read failure behind a green job, which is the one outcome these
        // tests must not produce.
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        // Observes the client metrics of a run that exports them; registers nothing otherwise.
        configuration.setString(
                "metrics.reporter.rpc.factory.class", RpcMethodSeriesReporter.class.getName());
        configuration.setString("metrics.reporter.rpc.interval", "100 ms");
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setParallelism(2);

        List<Long> ids = new ArrayList<>();
        try (CloseableIterator<Long> collected =
                env.fromSource(
                                configure
                                        .apply(
                                                SpannerSource.<Long>builder()
                                                        .database(database)
                                                        .readOperation(
                                                                SpannerReadOperation.query(
                                                                        Statement.of(
                                                                                "SELECT id FROM"
                                                                                        + " singers")))
                                                        .deserializer(new IdDeserializer()))
                                        .build(),
                                WatermarkStrategy.noWatermarks(),
                                "spanner")
                        .executeAndCollect()) {
            collected.forEachRemaining(ids::add);
        }
        return ids;
    }

    private static DatabaseDestination createNamedSchemaDatabase(Dialect dialect) throws Exception {
        if (dialect == Dialect.POSTGRESQL) {
            return createDatabase(
                    dialect,
                    "CREATE SCHEMA analytics",
                    "CREATE TABLE analytics.records ("
                            + "id bigint NOT NULL PRIMARY KEY, name varchar(64))",
                    "CREATE INDEX records_by_name ON analytics.records (name)",
                    "CREATE SCHEMA \"QuotedAnalytics\"",
                    "CREATE TABLE \"QuotedAnalytics\".\"QuotedRecords\" ("
                            + "id bigint NOT NULL PRIMARY KEY, name varchar(64))",
                    "CREATE INDEX \"QuotedRecordsByName\" ON"
                            + " \"QuotedAnalytics\".\"QuotedRecords\" (name)");
        }
        return createDatabase(
                dialect,
                "CREATE SCHEMA analytics",
                "CREATE TABLE analytics.records ("
                        + "id INT64 NOT NULL, name STRING(64)) PRIMARY KEY (id)",
                "CREATE INDEX analytics.records_by_name ON analytics.records (name)",
                "CREATE SCHEMA `QuotedAnalytics`",
                "CREATE TABLE `QuotedAnalytics`.`QuotedRecords` ("
                        + "id INT64 NOT NULL, name STRING(64)) PRIMARY KEY (id)",
                "CREATE INDEX `QuotedAnalytics`.`QuotedRecordsByName` ON"
                        + " `QuotedAnalytics`.`QuotedRecords` (name)");
    }

    private static DatabaseDestination createChangeStreamDatabase(Dialect dialect)
            throws Exception {
        if (dialect == Dialect.POSTGRESQL) {
            return createDatabase(
                    dialect,
                    "CREATE TABLE changes (id bigint NOT NULL PRIMARY KEY, value varchar)",
                    "CREATE CHANGE STREAM " + ALL_CHANGES + " FOR ALL WITH (retention_period='1d')",
                    "CREATE CHANGE STREAM "
                            + EXPLICIT_CHANGES
                            + " FOR changes(value) WITH (exclude_ttl_deletes=true,"
                            + " exclude_insert=true, allow_txn_exclusion=true)",
                    "CREATE CHANGE STREAM " + TABLE_METADATA_CHANGES + " FOR changes",
                    "ALTER CHANGE STREAM "
                            + TABLE_METADATA_CHANGES
                            + " SET (value_capture_type='NEW_ROW_AND_OLD_VALUES')");
        }
        return createDatabase(
                dialect,
                "CREATE TABLE changes (id INT64 NOT NULL, value STRING(MAX)) PRIMARY KEY (id)",
                "CREATE CHANGE STREAM " + ALL_CHANGES + " FOR ALL OPTIONS (retention_period='1d')",
                "CREATE CHANGE STREAM "
                        + EXPLICIT_CHANGES
                        + " FOR changes(value) OPTIONS (exclude_ttl_deletes=true,"
                        + " exclude_insert=true, allow_txn_exclusion=true)",
                "CREATE CHANGE STREAM " + TABLE_METADATA_CHANGES + " FOR changes",
                "ALTER CHANGE STREAM "
                        + TABLE_METADATA_CHANGES
                        + " SET OPTIONS (value_capture_type='NEW_ROW_AND_OLD_VALUES')");
    }

    private static SpannerChangeStreamSource<String> changeStreamSource(
            DatabaseDestination changeStreamDatabase,
            StartPosition start,
            @Nullable StartPosition resumeFallback) {
        SpannerChangeStreamSourceBuilder<String> builder =
                SpannerChangeStreamSource.<String>builder()
                        .database(changeStreamDatabase)
                        .changeStreamName(ALL_CHANGES)
                        .deserializer(SpannerChangeStreamRealGcpObservers.realDeserializer())
                        .startPosition(start)
                        .heartbeatInterval(Duration.ofSeconds(1))
                        .maxConcurrentQueriesPerSubtask(2);
        if (resumeFallback != null) {
            builder.resumeFallback(resumeFallback);
        }
        return builder.build();
    }

    private static void writeChangeRows(
            DatabaseDestination target, long fromInclusive, long toExclusive) {
        List<Mutation> mutations = new ArrayList<>(SEED_BATCH);
        for (long id = fromInclusive; id < toExclusive; id++) {
            mutations.add(
                    Mutation.newInsertOrUpdateBuilder("changes")
                            .set("id")
                            .to(id)
                            .set("value")
                            .to("value-" + id)
                            .build());
            if (mutations.size() == SEED_BATCH) {
                client(target).write(mutations);
                mutations.clear();
            }
        }
        if (!mutations.isEmpty()) {
            client(target).write(mutations);
        }
    }

    private static void awaitChangeStream(
            String description, JobClient job, BooleanSupplier condition, String runId)
            throws InterruptedException {
        await(
                description,
                CHANGE_STREAM_WAIT,
                () -> {
                    SpannerChangeStreamRealGcpObservers.sampleActiveQueries(runId);
                    if (condition.getAsBoolean()) {
                        return true;
                    }
                    return runningOrThrow(job, description);
                },
                () ->
                        "job="
                                + SpannerChangeStreamRealGcpObservers.jobStatus(job)
                                + "; records="
                                + SpannerChangeStreamRealGcpObservers.realRecordCount(runId)
                                + "; unique="
                                + SpannerChangeStreamRealGcpObservers.uniqueIds(runId)
                                + "; checkpoints="
                                + SpannerChangeStreamRealGcpObservers.completedCheckpoint(runId)
                                + "; metrics="
                                + SpannerChangeStreamRealGcpObservers.metricSummary(runId));
    }

    private static boolean runningOrThrow(JobClient job, String description) {
        JobStatus status = job.getJobStatus().join();
        if (!status.isGloballyTerminalState()) {
            return false;
        }
        try {
            job.getJobExecutionResult().join();
        } catch (CompletionException e) {
            throw new AssertionError(
                    "Job terminated with " + status + " while awaiting " + description + ".",
                    e.getCause());
        }
        throw new AssertionError(
                "Job terminated with " + status + " while awaiting " + description + ".");
    }

    private static void assertChangeStreamMetrics(String runId) {
        long discovered =
                SpannerChangeStreamRealGcpObservers.counter(
                        runId, "changeStreamPartitionsDiscovered");
        Map<String, Long> queries =
                SpannerChangeStreamRealGcpObservers.counterBySubtask(
                        runId, "changeStreamQueriesStarted");
        Map<String, Long> peaks = SpannerChangeStreamRealGcpObservers.peakActiveQueries(runId);
        assertThat(discovered).isPositive();
        assertThat(queries.values()).anyMatch(value -> value > 0);
        assertThat(peaks).isNotEmpty();
        assertThat(peaks.values()).allMatch(value -> value >= 0 && value <= 2);

        long activeSubtasks = queries.values().stream().filter(value -> value > 0).count();
        if (discovered >= 2) {
            assertThat(activeSubtasks).isGreaterThanOrEqualTo(2);
        } else {
            LOG.info(
                    "Cloud Spanner produced only {} discovered partition(s) in run {};"
                            + " cross-subtask partition distribution is best-effort evidence.",
                    discovered,
                    runId);
        }
        if (discovered >= 4) {
            assertThat(peaks.values()).anyMatch(value -> value == 2);
        } else {
            LOG.info(
                    "Cloud Spanner produced {} discovered partition(s) in run {};"
                            + " concurrent-query occupancy above one is best-effort evidence.",
                    discovered,
                    runId);
        }
    }

    static Throwable executionFailure(JobClient job) throws Exception {
        try (AutoCloseable cancel = cancelOnClose(job)) {
            try {
                job.getJobExecutionResult().get(CHANGE_STREAM_WAIT.toSeconds(), TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                return e.getCause();
            }
            throw new AssertionError("Expected the Change Streams job to fail.");
        }
    }

    private static String failureMessages(Throwable failure) {
        return causeChain(failure).stream()
                .map(cause -> cause.getClass().getSimpleName() + ": " + cause.getMessage())
                .collect(Collectors.joining("\n"));
    }

    private static List<Throwable> causeChain(Throwable failure) {
        List<Throwable> causes = new ArrayList<>();
        Throwable current = failure;
        while (current != null && !causes.contains(current)) {
            causes.add(current);
            current = current.getCause();
        }
        return causes;
    }

    private static AutoCloseable cancelOnClose(JobClient job) {
        return cancelOnClose(job, TimeUnit.SECONDS.toMillis(30));
    }

    static AutoCloseable cancelOnClose(JobClient job, long timeoutMillis) {
        return () -> {
            // Local execution shuts its MiniCluster down when this result completes, including
            // failed jobs. A completed result needs no further cancellation RPC.
            CompletableFuture<Void> terminated =
                    job.getJobExecutionResult().handle((result, failure) -> null);
            if (!terminated.isDone()) {
                try {
                    job.cancel().get(timeoutMillis, TimeUnit.MILLISECONDS);
                } catch (ExecutionException | TimeoutException | RuntimeException cancellation) {
                    // Completion can race the RPC and close the cluster first. Accept that race
                    // only after observing termination; preserve the cancellation failure
                    // otherwise.
                    try {
                        terminated.get(timeoutMillis, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException interrupted) {
                        interrupted.addSuppressed(cancellation);
                        throw interrupted;
                    } catch (ExecutionException | TimeoutException termination) {
                        cancellation.addSuppressed(termination);
                        throw cancellation;
                    }
                }
            }
            terminated.get(timeoutMillis, TimeUnit.MILLISECONDS);
        };
    }

    private static String namedSchemaTableDdl(
            String tableName,
            DatabaseDestination namedSchemaDatabase,
            Dialect dialect,
            boolean async,
            boolean quoted) {
        String schema = namedIdentifier(dialect, quoted, "analytics", "QuotedAnalytics");
        String table = namedIdentifier(dialect, quoted, "records", "QuotedRecords");
        String index = namedIdentifier(dialect, quoted, "records_by_name", "QuotedRecordsByName");
        return "CREATE TABLE "
                + tableName
                + " (id BIGINT, name STRING, PRIMARY KEY (id) NOT ENFORCED) WITH ("
                + "'connector'='spanner', "
                + "'project'='"
                + namedSchemaDatabase.getProject()
                + "', "
                + "'instance'='"
                + namedSchemaDatabase.getInstance()
                + "', "
                + "'database'='"
                + namedSchemaDatabase.getDatabase()
                + "', "
                + "'named-schema' = '"
                + schema
                + "', 'table'='"
                + table
                + "', "
                + "'scan.index'='"
                + index
                + "', 'dialect'='"
                + dialect.name()
                + "', 'lookup.async'='"
                + async
                + "')";
    }

    private static String namedIdentifier(
            Dialect dialect, boolean quoted, String unquoted, String quotedName) {
        if (!quoted) {
            return unquoted;
        }
        char quote = dialect == Dialect.POSTGRESQL ? '"' : '`';
        return quote + quotedName + quote;
    }

    private static List<Row> tableRows(TableEnvironment table, String sql) throws Exception {
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> collected = table.executeSql(sql).collect()) {
            collected.forEachRemaining(rows::add);
        }
        return rows;
    }

    private static DatabaseDestination createExclusionDatabase(Dialect dialect) throws Exception {
        if (dialect == Dialect.POSTGRESQL) {
            return createDatabase(
                    dialect,
                    "CREATE TABLE changes (id bigint NOT NULL PRIMARY KEY, value varchar)",
                    "CREATE CHANGE STREAM excludable FOR changes WITH (allow_txn_exclusion=true,"
                            + " value_capture_type='NEW_ROW_AND_OLD_VALUES')",
                    "CREATE CHANGE STREAM recording FOR changes"
                            + " WITH (value_capture_type='NEW_ROW_AND_OLD_VALUES')");
        }
        return createDatabase(
                dialect,
                "CREATE TABLE changes (id INT64 NOT NULL, value STRING(MAX)) PRIMARY KEY (id)",
                "CREATE CHANGE STREAM excludable FOR changes OPTIONS (allow_txn_exclusion=true,"
                        + " value_capture_type='NEW_ROW_AND_OLD_VALUES')",
                "CREATE CHANGE STREAM recording FOR changes"
                        + " OPTIONS (value_capture_type='NEW_ROW_AND_OLD_VALUES')");
    }

    private static String changesSinkDdl(
            String name, DatabaseDestination target, Dialect dialect, String sinkOptions) {
        return "CREATE TABLE "
                + name
                + " (id BIGINT, `value` STRING, PRIMARY KEY (id) NOT ENFORCED) WITH ("
                + "'connector'='spanner', 'project'='"
                + target.getProject()
                + "', 'instance'='"
                + target.getInstance()
                + "', 'database'='"
                + target.getDatabase()
                + "', 'table'='changes', 'dialect'='"
                + dialect.name()
                + "', "
                + sinkOptions
                + ")";
    }

    private static String boundedTagTableDdl(
            String name,
            String changeStream,
            DatabaseDestination target,
            Dialect dialect,
            long startupTimestampMillis,
            long boundedTimestampMillis) {
        return "CREATE TABLE "
                + name
                + " (id BIGINT, `value` STRING, "
                + "tag STRING METADATA FROM 'transaction-tag' VIRTUAL, "
                + "PRIMARY KEY (id) NOT ENFORCED) WITH ("
                + "'connector'='spanner', 'project'='"
                + target.getProject()
                + "', 'instance'='"
                + target.getInstance()
                + "', 'database'='"
                + target.getDatabase()
                + "', 'table'='changes', 'dialect'='"
                + dialect.name()
                + "', 'scan.mode'='change-stream', 'scan.change-stream.name'='"
                + changeStream
                + "', 'scan.change-stream.changelog-mode'='full'"
                + ", 'scan.startup.mode'='timestamp', 'scan.startup.timestamp-millis'='"
                + startupTimestampMillis
                + "', 'scan.bounded.timestamp-millis'='"
                + boundedTimestampMillis
                + "', 'scan.change-stream.heartbeat-interval'='1 s', 'scan.parallelism'='1')";
    }

    private static String changeStreamMetadataTableDdl(
            DatabaseDestination target,
            Dialect dialect,
            String changelogMode,
            long startupTimestampMillis) {
        return "CREATE TABLE metadata_cdc ("
                + "id BIGINT, `value` STRING, "
                + "commit_timestamp TIMESTAMP_LTZ(3) METADATA FROM 'commit-timestamp', "
                + "record_sequence STRING METADATA FROM 'sequence', "
                + "server_transaction_id STRING METADATA FROM 'server-transaction-id', "
                + "is_last_record BOOLEAN METADATA FROM 'is-last-record-in-transaction-in-partition', "
                + "source_table STRING METADATA FROM 'table', "
                + "mod_type STRING METADATA FROM 'mod-type', "
                + "value_capture_type STRING METADATA FROM 'value-capture-type', "
                + "records_in_transaction BIGINT METADATA FROM 'number-of-records-in-transaction', "
                + "partitions_in_transaction BIGINT METADATA FROM 'number-of-partitions-in-transaction', "
                + "transaction_tag STRING METADATA FROM 'transaction-tag', "
                + "system_transaction BOOLEAN METADATA FROM 'system-transaction', "
                + "mod_number INT METADATA FROM 'mod-number', "
                + "WATERMARK FOR commit_timestamp AS SOURCE_WATERMARK(), "
                + "PRIMARY KEY (id) NOT ENFORCED) WITH ("
                + "'connector'='spanner', 'project'='"
                + target.getProject()
                + "', 'instance'='"
                + target.getInstance()
                + "', 'database'='"
                + target.getDatabase()
                + "', 'table'='changes', 'dialect'='"
                + dialect.name()
                + "', 'scan.mode'='change-stream', 'scan.change-stream.name'='"
                + TABLE_METADATA_CHANGES
                + "', 'scan.change-stream.changelog-mode'='"
                + changelogMode
                + "', 'scan.startup.mode'='timestamp', 'scan.startup.timestamp-millis'='"
                + startupTimestampMillis
                + "', 'scan.change-stream.heartbeat-interval'='1 s', 'scan.parallelism'='1')";
    }

    private static List<String> lookupNames(TableEnvironment table, String source)
            throws Exception {
        return tableRows(
                        table,
                        "SELECT f.id, s.name FROM named_facts AS f LEFT JOIN "
                                + source
                                + " FOR SYSTEM_TIME AS OF f.event_time AS s "
                                + "ON f.id = s.id ORDER BY f.id")
                .stream()
                .map(row -> (String) row.getField(1))
                .collect(Collectors.toList());
    }

    /** Reads the one column these tests select. */
    private static final class IdDeserializer implements SpannerStructDeserializationSchema<Long> {

        private static final long serialVersionUID = 1L;

        @Override
        public void deserialize(Struct row, Collector<Long> out) {
            out.collect(row.getLong("id"));
        }

        @Override
        public TypeInformation<Long> getProducedType() {
            return TypeInformation.of(Long.class);
        }
    }
}
