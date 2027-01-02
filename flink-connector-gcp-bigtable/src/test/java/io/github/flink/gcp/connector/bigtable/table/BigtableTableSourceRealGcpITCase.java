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

package io.github.flink.gcp.connector.bigtable.table;

import org.apache.flink.api.common.time.Deadline;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.ExceptionUtils;

import com.google.api.gax.rpc.ApiException;
import com.google.cloud.bigtable.data.v2.models.RowCell;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.bigtable.AbstractBigtableRealGcpITCase;
import io.github.flink.gcp.connector.bigtable.BigtableAdminProtos;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;
import io.github.flink.gcp.connector.bigtable.ProfileEndpointChecks;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.readrows.enumerator.DataClientRowKeySampler;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The table source against real Cloud Bigtable, driven through SQL with <b>no</b> {@code
 * emulator-endpoint} option.
 *
 * <p>These service boundaries are not established by the emulator (ADR-0080). Split planning: the
 * emulator models no tablets, so only a pre-split real table makes a SQL scan actually plan several
 * splits. {@code scan.app-profile-id}: the emulator ignores profiles, so only the service can say
 * whether the option reached the wire. And the family filter's server-side answer: a declared
 * family the table lacks fails the read with {@code NOT_FOUND} rather than answering empty, while a
 * row-key-only projection — whose keys-only chain names no family — reads the same table fine,
 * which is what shows the pruning is served by the server and not by the converter. Filter
 * pushdown: the emulator can exercise the same filter proto, but only this suite proves that the
 * service accepts the conditional cell-existence filter composed with SQL row-key bounds and
 * projection. Change Streams: the emulator implements no Change Streams RPC, so only the service
 * can exercise the SQL mutation envelope, its metadata, its timestamp bounds, and keep-latest JSON
 * writes decoded as a selected-cell changelog end to end.
 */
@Tag("gated")
@EnabledIfEnvironmentVariable(named = "BIGTABLE_IT_PROJECT", matches = ".+")
class BigtableTableSourceRealGcpITCase extends AbstractBigtableRealGcpITCase {

    private static final Logger LOG =
            LoggerFactory.getLogger(BigtableTableSourceRealGcpITCase.class);

    private static final String APP_PROFILE = "flink-table-source-it";
    private static final String CHANGE_STREAM_APP_PROFILE = "flink-table-change-stream-it";

    private static String ddl(String flinkTable, String columns, String tableId, String... opts) {
        Map<String, String> options = new LinkedHashMap<>();
        options.put("connector", BigtableDynamicTableFactory.IDENTIFIER);
        options.put("project", PROJECT);
        options.put("instance", tableDestination(tableId).getInstance());
        options.put("table", tableId);
        for (int i = 0; i < opts.length; i += 2) {
            options.put(opts[i], opts[i + 1]);
        }
        return "CREATE TABLE "
                + flinkTable
                + " (\n  "
                + columns
                + ",\n  PRIMARY KEY (rowkey) NOT ENFORCED\n) "
                + options.entrySet().stream()
                        .map(e -> String.format("'%s' = '%s'", e.getKey(), e.getValue()))
                        .collect(Collectors.joining(",\n  ", "WITH (\n  ", "\n)"));
    }

    private static String declaredFamily() {
        return FAMILY + " ROW<q STRING>";
    }

    private static TableEnvironment tableEnvironment() {
        return TableEnvironment.create(EnvironmentSettings.inStreamingMode());
    }

    private static List<Row> collect(TableEnvironment tEnv, String query) throws Exception {
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> it = tEnv.executeSql(query).collect()) {
            it.forEachRemaining(rows::add);
        }
        return rows;
    }

    @Test
    void refusesADataBoostLookupAtARegionalEndpointBeforeReading() throws Exception {
        // Each point read would retry UNAVAILABLE for ten minutes, past Flink's async timeout and
        // a checkpoint's; the start-up check fails the lookup and the FULL cache's load at once
        // (#2496).
        TableDestination table = createTable("lookup-data-boost-regional");
        seedRows(table, "a");
        createDataBoostAppProfile("lookup-data-boost");
        for (String[] cache :
                new String[][] {
                    {"lookup.cache", "NONE"},
                    {"lookup.cache", "FULL", "lookup.full-cache.periodic-reload.interval", "1h"}
                }) {
            TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
            env.executeSql(
                    "CREATE TEMPORARY VIEW facts AS SELECT k, PROCTIME() AS t"
                            + " FROM (VALUES ('a')) AS v(k)");
            String[] options = new String[cache.length + 4];
            options[0] = "endpoint";
            options[1] = REGIONAL_DATA_ENDPOINT;
            options[2] = "scan.app-profile-id";
            options[3] = "lookup-data-boost";
            System.arraycopy(cache, 0, options, 4, cache.length);
            env.executeSql(
                    ddl("lk", "rowkey STRING,\n  " + declaredFamily(), table.getTable(), options));
            String join =
                    "SELECT f.k, b.cf.q FROM facts AS f JOIN lk FOR SYSTEM_TIME AS OF f.t AS b"
                            + " ON f.k = b.rowkey";
            long start = System.nanoTime();
            List<Row> rows;
            try {
                rows = CollectionUtil.iteratorToList(env.executeSql(join).collect());
            } catch (Exception thrown) {
                ExceptionUtils.assertThrowableWithMessage(
                        thrown,
                        "answered application profile 'lookup-data-boost' UNAVAILABLE twice");
                rows = null;
            }
            if (rows != null) {
                // Only a FULL cache can get here: Flink releases its first-load latch before it
                // publishes the load's failure, so the one row can see the empty cache instead
                // (the race BigtableTableSourceITCase#assertLoadFails records). A served load
                // would have joined row 'a'.
                assertThat(cache[1]).as("a lookup that did not fail").isEqualTo("FULL");
                assertThat(rows).as("rows of a refused FULL load").isEmpty();
            }
            assertThat(Duration.ofNanos(System.nanoTime() - start))
                    .as("lookup cache %s", cache[1])
                    .isLessThan(Duration.ofMinutes(2));
        }
        // The decision the FULL load makes, against the real service and without the race.
        assertThatThrownBy(
                        () ->
                                ProfileEndpointChecks.checkServed(
                                        "The Bigtable FULL lookup cache",
                                        BigtableReadTarget.table(table, null),
                                        "lookup-data-boost",
                                        ClientEndpoint.service(
                                                ServiceEndpoint.parse(
                                                        REGIONAL_DATA_ENDPOINT, "endpoint")),
                                        () -> null,
                                        null,
                                        null))
                .hasMessageContaining(
                        "answered application profile 'lookup-data-boost' UNAVAILABLE twice");
    }

    @Test
    void readsAPreSplitTableThroughSql() throws Exception {
        // The pre-split table makes SampleRowKeys answer with real tablet boundaries, which the
        // emulator cannot (ADR-0080). What the row assertion shows is that a SQL scan over such a
        // table is complete and correct; split planning itself — that those boundaries become
        // several splits — is pinned by BigtableSourceRealGcpITCase, which measures the samples
        // directly.
        TableDestination table = createTableWithSplits("table-source-splits", "b", "c");
        seedRows(table, "a1", "b1", "c1", "d1");
        TableEnvironment tEnv = tableEnvironment();
        tEnv.executeSql(ddl("bt", "rowkey STRING,\n  " + declaredFamily(), "table-source-splits"));

        assertThat(collect(tEnv, "SELECT rowkey, " + FAMILY + ".q FROM bt"))
                .containsExactlyInAnyOrder(
                        Row.of("a1", "a1"),
                        Row.of("b1", "b1"),
                        Row.of("c1", "c1"),
                        Row.of("d1", "d1"));
    }

    @Test
    void readsThroughTheConfiguredApplicationProfile() throws Exception {
        TableDestination table = createTable("table-source-app-profile");
        seedRows(table, "r1");
        createSingleClusterAppProfile(APP_PROFILE);
        TableEnvironment tEnv = tableEnvironment();
        tEnv.executeSql(
                ddl(
                        "bt",
                        "rowkey STRING,\n  " + declaredFamily(),
                        "table-source-app-profile",
                        "scan.app-profile-id",
                        APP_PROFILE));

        assertThat(collect(tEnv, "SELECT rowkey FROM bt")).containsExactly(Row.of("r1"));
    }

    @Test
    void failsWhenTheApplicationProfileDoesNotExist() throws Exception {
        // The load-bearing half: a factory that dropped the option would pass the test above by
        // reading through the instance's default profile, and fail only here. NOT_FOUND, asserted
        // on the status name in the chain's messages — Flink transports a task-side failure as
        // SerializedThrowable, which keeps the original class only as a message prefix, and
        // assertThrowableWithMessage rethrows the chain on a miss (#481's measured rule).
        TableDestination table = createTable("table-source-profile-missing");
        seedRows(table, "r1");
        TableEnvironment tEnv = tableEnvironment();
        tEnv.executeSql(
                ddl(
                        "with_profile",
                        "rowkey STRING,\n  " + declaredFamily(),
                        "table-source-profile-missing",
                        "scan.app-profile-id",
                        "no-such-profile"));
        // The control: the same table reads fine through the default profile, so the only failure
        // left for the read below to earn is the profile's.
        tEnv.executeSql(
                ddl(
                        "without_profile",
                        "rowkey STRING,\n  " + declaredFamily(),
                        "table-source-profile-missing"));
        assertThat(collect(tEnv, "SELECT rowkey FROM without_profile"))
                .containsExactly(Row.of("r1"));

        assertThat(TableJobFailures.awaitFailure(tEnv, "SELECT rowkey FROM with_profile"))
                .satisfies(
                        thrown -> ExceptionUtils.assertThrowableWithMessage(thrown, "NOT_FOUND"));
    }

    @Test
    void aDeclaredFamilyTheTableLacksFailsTheScanAndTheKeysOnlyChainDoesNot() throws Exception {
        // The projection filter is served by the server, and this is the pair that shows it: the
        // same DDL over the same table fails a SELECT * with the service's NOT_FOUND — the family
        // filter names 'absent', which the source deliberately does not pre-validate — and answers
        // a SELECT rowkey, whose keys-only chain names no family at all.
        TableDestination table = createTable("table-source-absent-family");
        seedRows(table, "r1");
        TableEnvironment tEnv = tableEnvironment();
        tEnv.executeSql(
                ddl(
                        "bt",
                        "rowkey STRING,\n  " + declaredFamily() + ",\n  absent ROW<q STRING>",
                        "table-source-absent-family"));

        assertThat(TableJobFailures.awaitFailure(tEnv, "SELECT * FROM bt"))
                .satisfies(
                        thrown -> ExceptionUtils.assertThrowableWithMessage(thrown, "NOT_FOUND"));
        assertThat(collect(tEnv, "SELECT rowkey FROM bt")).containsExactly(Row.of("r1"));
    }

    @Test
    void combinesSqlRowKeyBoundsAndAQualifierPrefilterOnTheService() throws Exception {
        TableDestination table = createTable("table-source-filter-pushdown");
        seedRows(table, "a0", "b0", "c0", "d0");
        TableEnvironment tEnv = tableEnvironment();
        tEnv.executeSql(
                ddl(
                        "bt",
                        "rowkey STRING,\n  " + declaredFamily(),
                        "table-source-filter-pushdown",
                        "scan.row-range.start-closed",
                        "a0",
                        "scan.row-range.end-open",
                        "d0"));

        assertThat(
                        collect(
                                tEnv,
                                "SELECT rowkey FROM bt "
                                        + "WHERE rowkey >= 'b0' AND rowkey < 'd0' "
                                        + "AND "
                                        + FAMILY
                                        + ".q = 'b0'"))
                .containsExactly(Row.of("b0"));
    }

    @Test
    void readsTheChangeStreamMutationEnvelopeAndMetadataThroughSql() throws Exception {
        TableDestination table = createChangeStreamTable("table-change-stream-source");
        String sourceCluster = createSingleClusterAppProfile(CHANGE_STREAM_APP_PROFILE);
        Instant start =
                awaitReadableChangeStreamStart(table, CHANGE_STREAM_APP_PROFILE, "start-marker");
        ByteString binaryRowKey = ByteString.copyFrom(new byte[] {0x00, (byte) 0x80, (byte) 0xff});
        ByteString binaryQualifier = ByteString.copyFrom(new byte[] {0x00, (byte) 0xff});
        ByteString binaryValue = ByteString.copyFrom(new byte[] {(byte) 0xff, 0x00});
        ByteString orderedDeleteRowKey = ByteString.copyFromUtf8("ordered-delete");

        mutateRow(
                table,
                binaryRowKey,
                mutation -> mutation.setCell(FAMILY, binaryQualifier, binaryValue));
        mutateRow(
                table,
                orderedDeleteRowKey,
                mutation ->
                        mutation.setCell(FAMILY, "q", "value")
                                .deleteCells(FAMILY, "q")
                                .deleteFamily(FAMILY));
        Instant end = Instant.now().plusSeconds(120);

        TableEnvironment tEnv = tableEnvironment();
        tEnv.executeSql(changeStreamTableDdl(table, start, end));
        List<Row> rows =
                collect(
                        tEnv,
                        "SELECT row_key, entry_index, kind, family, qualifier, entry_value, "
                                + "mutation_type, source_cluster, committed_at, tie_breaker, "
                                + "low_watermark "
                                + "FROM table_mutations CROSS JOIN UNNEST(entries) AS entry_table("
                                + "entry_index, kind, family, qualifier, entry_timestamp, "
                                + "entry_value, delete_range)");

        List<List<Row>> binaryCommits = commitsOf(rows, binaryRowKey);
        List<Row> binaryEntries = binaryCommits.get(0);
        assertThat(binaryEntries).hasSize(1);
        Row binaryEntry = binaryEntries.get(0);
        assertThat(binaryEntry.getField(1)).isEqualTo(0);
        assertThat(binaryEntry.getField(2)).isEqualTo("SET_CELL");
        assertThat(binaryEntry.getField(3)).isEqualTo(FAMILY);
        assertRawValue((Row) binaryEntry.getField(4), binaryQualifier);
        assertRawValue((Row) binaryEntry.getField(5), binaryValue);

        List<List<Row>> orderedDeleteCommits = commitsOf(rows, orderedDeleteRowKey);
        List<Row> orderedDeleteEntries = orderedDeleteCommits.get(0);
        assertThat(orderedDeleteEntries).hasSize(3);
        assertThat(orderedDeleteEntries)
                .extracting(row -> row.getField(1))
                .containsExactly(0, 1, 2);
        assertThat(orderedDeleteEntries)
                .extracting(row -> row.getField(2))
                .containsExactly("SET_CELL", "DELETE_CELLS", "DELETE_FAMILY");

        List<Row> acceptedEntries = new ArrayList<>();
        binaryCommits.forEach(acceptedEntries::addAll);
        orderedDeleteCommits.forEach(acceptedEntries::addAll);
        assertThat(acceptedEntries)
                .allSatisfy(
                        row -> {
                            assertThat(row.getKind()).isEqualTo(RowKind.INSERT);
                            assertThat(row.getField(6)).isEqualTo("USER");
                            assertThat(row.getField(7)).isEqualTo(sourceCluster);
                            assertThat((Instant) row.getField(8)).isBetween(start, end);
                            assertThat(row.getField(9)).isInstanceOf(Integer.class);
                            assertThat(row.getField(10)).isInstanceOf(Instant.class);
                        });
    }

    @Test
    void readsKeepLatestJsonThroughSelectedCellChangeStreams() throws Exception {
        TableDestination table = createChangeStreamTable("table-selected-cell-keep-latest");
        String profile = "flink-selected-cell-it";
        String sourceCluster = createSingleClusterAppProfile(profile);
        Instant start = awaitReadableChangeStreamStart(table, profile, "start-marker");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        StreamTableEnvironment tEnv =
                StreamTableEnvironment.create(env, EnvironmentSettings.inStreamingMode());
        tEnv.executeSql(
                ddl(
                        "profile_writes",
                        "rowkey STRING, " + FAMILY + " ROW<`current` STRING>",
                        table.getTable(),
                        "sink.app-profile-id",
                        profile,
                        "sink.write-mode",
                        "keep-latest",
                        "sink.insert-only-input-mode",
                        "insert-only"));
        tEnv.executeSql(
                        "INSERT INTO profile_writes VALUES ('profile#1', "
                                + "ROW(JSON_OBJECT('name' VALUE 'Alice', "
                                + "'tier' VALUE 'gold' NULL ON NULL)))")
                .await();
        String replacement =
                "INSERT INTO profile_writes VALUES ('profile#1', "
                        + "ROW(JSON_OBJECT('name' VALUE CAST(NULL AS STRING), "
                        + "'tier' VALUE 'silver' NULL ON NULL)))";
        // Each completed job serializes a fresh entry; this does not inject checkpoint recovery.
        tEnv.executeSql(replacement).await();
        tEnv.executeSql(replacement).await();
        mutateRow(
                table,
                ByteString.copyFromUtf8("profile#1"),
                mutation -> mutation.deleteCells(FAMILY, "current"));
        Instant end = writeServerTimeMarker(table, "end-marker").plusSeconds(120);

        tEnv.executeSql(
                ddl(
                        "profile_changes",
                        "rowkey STRING, name STRING, tier STRING,"
                                + " commit_ts TIMESTAMP_LTZ(9) NOT NULL, tie_breaker INT NOT NULL",
                        table.getTable(),
                        "scan.mode",
                        "change-stream",
                        "scan.change-stream.changelog-mode",
                        "selected-cell",
                        "scan.app-profile-id",
                        profile,
                        "scan.change-stream.selected-cell.family",
                        FAMILY,
                        "scan.change-stream.selected-cell.qualifier-base64",
                        "Y3VycmVudA==",
                        "scan.change-stream.selected-cell.source-cluster-id",
                        sourceCluster,
                        "scan.change-stream.commit-timestamp-column",
                        "commit_ts",
                        "scan.change-stream.tie-breaker-column",
                        "tie_breaker",
                        "scan.startup.mode",
                        "timestamp",
                        "scan.startup.timestamp-millis",
                        Long.toString(start.toEpochMilli()),
                        "scan.bounded.timestamp-millis",
                        Long.toString(end.toEpochMilli()),
                        "value.format",
                        "json",
                        "value.json.fail-on-missing-field",
                        "true",
                        "value.json.ignore-parse-errors",
                        "false"));

        List<Row> changes = new ArrayList<>();
        // Request an upsert stream: SQL result collection normalizes updates into retractions
        // and can suppress the repeated replacement, hiding the source's actual changelog.
        try (CloseableIterator<Row> rows =
                tEnv.toChangelogStream(
                                tEnv.sqlQuery(
                                        "SELECT rowkey, name, tier, commit_ts, tie_breaker"
                                                + " FROM profile_changes"),
                                Schema.newBuilder().primaryKey("rowkey").build(),
                                ChangelogMode.upsert())
                        .executeAndCollect()) {
            rows.forEachRemaining(changes::add);
        }
        List<Row> projected =
                changes.stream()
                        .map(
                                row ->
                                        Row.ofKind(
                                                row.getKind(),
                                                row.getField(0),
                                                row.getField(1),
                                                row.getField(2)))
                        .collect(Collectors.toList());
        assertThat(projected)
                .startsWith(
                        Row.ofKind(RowKind.UPDATE_AFTER, "profile#1", "Alice", "gold"),
                        Row.ofKind(RowKind.UPDATE_AFTER, "profile#1", null, "silver"),
                        Row.ofKind(RowKind.UPDATE_AFTER, "profile#1", null, "silver"));
        // The test's own client may retry the delete after the service applied an attempt it then
        // answered UNAVAILABLE, and each applied attempt is a commit of its own, so the source
        // emits one DELETE per commit (#2531).
        assertThat(projected.subList(3, projected.size()))
                .isNotEmpty()
                .containsOnly(Row.ofKind(RowKind.DELETE, "profile#1", null, null));
        // Each change is its own commit, made one after another, so their commit times increase,
        // retried deletes included. The delete's is its own (#1960): a delete completed from the
        // row Flink held would repeat the last replacement's instead.
        // The tie breaker's value is pinned by the unit tests; the service gives no expected one.
        assertThat(changes)
                .extracting(change -> (Instant) change.getField(3))
                .isSorted()
                .doesNotHaveDuplicates();
    }

    private static void assertRawValue(Row value, ByteString expected) {
        assertThat(value.getField(0)).isEqualTo("RAW_VALUE");
        assertThat((byte[]) value.getField(1)).containsExactly(expected.toByteArray());
        assertThat(value.getField(2)).isNull();
    }

    /**
     * Returns the row key's commits in commit order, each with its entries by entry index. The
     * test's own client may retry a write after the service applied an attempt it then answered
     * UNAVAILABLE, and each applied attempt is a commit of its own, so every later commit of the
     * key must repeat the first one's entries field for field, its commit metadata aside (#2531).
     */
    private static List<List<Row>> commitsOf(List<Row> rows, ByteString rowKey) {
        Map<Instant, List<Row>> byCommit = new TreeMap<>();
        for (Row row : rows) {
            if (Arrays.equals((byte[]) row.getField(0), rowKey.toByteArray())) {
                byCommit.computeIfAbsent((Instant) row.getField(8), commit -> new ArrayList<>())
                        .add(row);
            }
        }
        assertThat(byCommit).as("commits of row key %s", rowKey).isNotEmpty();
        List<List<Row>> commits = new ArrayList<>(byCommit.values());
        List<List<Row>> entries = new ArrayList<>();
        for (List<Row> commit : commits) {
            commit.sort(Comparator.comparingInt(row -> (Integer) row.getField(1)));
            // Every field up to the source cluster: entry index, kind, family, qualifier, value,
            // mutation type and source cluster. Commit time, tie breaker and watermark differ.
            entries.add(
                    commit.stream()
                            .map(
                                    row ->
                                            Row.of(
                                                    row.getField(1),
                                                    row.getField(2),
                                                    row.getField(3),
                                                    row.getField(4),
                                                    row.getField(5),
                                                    row.getField(6),
                                                    row.getField(7)))
                            .collect(Collectors.toList()));
        }
        assertThat(entries)
                .as("every commit of row key %s repeats the first commit's entries", rowKey)
                .containsOnly(entries.get(0));
        return commits;
    }

    private static String changeStreamTableDdl(TableDestination table, Instant start, Instant end) {
        return "CREATE TABLE table_mutations (\n"
                + "  row_key BYTES,\n"
                + "  entries ARRAY<ROW<\n"
                + "    entry_index INT,\n"
                + "    kind STRING,\n"
                + "    family STRING,\n"
                + "    qualifier ROW<value_type STRING, bytes_value BYTES, long_value BIGINT>,\n"
                + "    `timestamp` ROW<value_type STRING, bytes_value BYTES, long_value BIGINT>,\n"
                + "    `value` ROW<value_type STRING, bytes_value BYTES, long_value BIGINT>,\n"
                + "    delete_range ROW<start_bound STRING, start_micros BIGINT, "
                + "end_bound STRING, end_micros BIGINT>\n"
                + "  >>,\n"
                + "  mutation_type STRING NOT NULL METADATA FROM 'mutation-type' VIRTUAL,\n"
                + "  source_cluster STRING METADATA FROM 'source-cluster-id' VIRTUAL,\n"
                + "  committed_at TIMESTAMP_LTZ(9) NOT NULL METADATA FROM "
                + "'commit-timestamp' VIRTUAL,\n"
                + "  tie_breaker INT NOT NULL METADATA FROM 'tie-breaker' VIRTUAL,\n"
                + "  low_watermark TIMESTAMP_LTZ(9) NOT NULL METADATA FROM "
                + "'estimated-low-watermark' VIRTUAL\n"
                + ") WITH (\n"
                + "  'connector' = 'bigtable',\n"
                + "  'project' = '"
                + PROJECT
                + "',\n"
                + "  'instance' = '"
                + table.getInstance()
                + "',\n"
                + "  'table' = '"
                + table.getTable()
                + "',\n"
                + "  'scan.mode' = 'change-stream',\n"
                + "  'scan.change-stream.changelog-mode' = 'envelope',\n"
                + "  'scan.app-profile-id' = '"
                + CHANGE_STREAM_APP_PROFILE
                + "',\n"
                + "  'scan.startup.mode' = 'timestamp',\n"
                + "  'scan.startup.timestamp-millis' = '"
                + start.toEpochMilli()
                + "',\n"
                + "  'scan.bounded.timestamp-millis' = '"
                + end.toEpochMilli()
                + "'\n"
                + ")";
    }

    // ------------------------------------------------------------------------
    //  Continuous materialized views (#1998, ADR-0223)
    // ------------------------------------------------------------------------

    /** How long a new view may take to show its source rows: its first population included. */
    private static final Duration VIEW_POPULATION = Duration.ofMinutes(6);

    private static final String VIEW_FAMILY = "data";

    /**
     * Creates a source table with rows {@code a#1}, {@code a#2} and {@code b#1}, each holding an
     * amount, a label and a millisecond time as UTF-8 text in family {@code data}.
     */
    private static TableDestination viewSource(String tableId) {
        TableDestination table =
                createTable(tableId, Map.of(VIEW_FAMILY, BigtableAdminProtos.rawFamily()));
        String[][] rows = {
            {"a#1", "5", "x", "1000"}, {"a#2", "7", "w", "3000"}, {"b#1", "2", "null", "2000"}
        };
        for (String[] row : rows) {
            mutateRow(
                    table,
                    ByteString.copyFromUtf8(row[0]),
                    mutation ->
                            mutation.setCell(VIEW_FAMILY, "amount", row[1])
                                    .setCell(VIEW_FAMILY, "label", row[2])
                                    .setCell(VIEW_FAMILY, "at", row[3]));
        }
        return table;
    }

    /**
     * Reads a view until it holds the expected number of rows, logging every refusal on the way:
     * what a read of a view still in its first population answers is one of the things measured.
     */
    private static List<com.google.cloud.bigtable.data.v2.models.Row> awaitView(
            String viewId, int rows) throws Exception {
        long start = System.nanoTime();
        Deadline deadline = Deadline.fromNow(VIEW_POPULATION);
        String last = null;
        while (true) {
            String outcome;
            try {
                List<com.google.cloud.bigtable.data.v2.models.Row> read =
                        readMaterializedView(viewId);
                if (read.size() == rows) {
                    LOG.info(
                            "Materialized view {} held {} rows after {}",
                            viewId,
                            rows,
                            Duration.ofNanos(System.nanoTime() - start));
                    return read;
                }
                outcome = read.size() + " rows";
            } catch (ApiException e) {
                outcome = e.getStatusCode().getCode() + ": " + e.getMessage();
            }
            if (!outcome.equals(last)) {
                LOG.info(
                        "Materialized view {} after {}: {}",
                        viewId,
                        Duration.ofNanos(System.nanoTime() - start),
                        outcome);
                last = outcome;
            }
            assertThat(deadline.hasTimeLeft())
                    .as("view %s still answered %s after %s", viewId, outcome, VIEW_POPULATION)
                    .isTrue();
            Thread.sleep(2000);
        }
    }

    private static void logCells(
            String viewId, List<com.google.cloud.bigtable.data.v2.models.Row> rows) {
        for (com.google.cloud.bigtable.data.v2.models.Row row : rows) {
            for (RowCell cell : row.getCells()) {
                LOG.info(
                        "Materialized view {} row {} cell {}:{} @{} = {}",
                        viewId,
                        hex(row.getKey()),
                        cell.getFamily(),
                        cell.getQualifier().toStringUtf8(),
                        cell.getTimestamp(),
                        hex(cell.getValue()));
            }
        }
    }

    private static byte[] longBytes(long value) {
        return ByteBuffer.allocate(Long.BYTES).putLong(value).array();
    }

    private static String hex(ByteString bytes) {
        StringBuilder out = new StringBuilder();
        for (byte b : bytes.toByteArray()) {
            out.append(String.format("%02x", b));
        }
        return out.toString();
    }

    private static ByteString cell(
            com.google.cloud.bigtable.data.v2.models.Row row, String qualifier) {
        List<RowCell> cells = row.getCells("default", qualifier);
        assertThat(cells).as("cells of default:%s", qualifier).hasSize(1);
        return cells.get(0).getValue();
    }

    private static String viewDdl(String flinkTable, String columns, String viewId) {
        return "CREATE TABLE "
                + flinkTable
                + " (\n  "
                + columns
                + ",\n  PRIMARY KEY (rowkey) NOT ENFORCED\n) WITH (\n"
                + "  'connector' = 'bigtable',\n"
                + "  'project' = '"
                + PROJECT
                + "',\n  'instance' = '"
                + tableDestination("unused").getInstance()
                + "',\n  'materialized-view-id' = '"
                + viewId
                + "'\n)";
    }

    @Test
    void readsAMaterializedViewKeyedByItsKeyColumn() throws Exception {
        viewSource("mv-totals-source");
        createMaterializedView(
                "mv-totals",
                "SELECT SPLIT(_key, b'#')[SAFE_OFFSET(0)] AS _key,"
                        + " COUNT(*) AS n,"
                        + " SUM(CAST(CAST(data['amount'] AS STRING) AS INT64)) AS total,"
                        + " AVG(CAST(CAST(data['amount'] AS STRING) AS INT64)) AS mean,"
                        + " MAX(CAST(data['label'] AS STRING)) AS label,"
                        + " MAX(TIMESTAMP_MILLIS(CAST(CAST(data['at'] AS STRING) AS INT64)))"
                        + " AS last_at,"
                        + " MIN(CAST(data['label'] AS STRING) = 'null') AS flag"
                        + " FROM `mv-totals-source` GROUP BY _key");
        List<com.google.cloud.bigtable.data.v2.models.Row> raw = awaitView("mv-totals", 2);
        logCells("mv-totals", raw);

        // The encodings Google documents for a view's cells, measured on the wire.
        com.google.cloud.bigtable.data.v2.models.Row a = raw.get(0);
        assertThat(a.getKey().toStringUtf8()).isEqualTo("a");
        assertThat(cell(a, "n").toByteArray()).isEqualTo(longBytes(2));
        assertThat(cell(a, "total").toByteArray()).isEqualTo(longBytes(12));
        assertThat(cell(a, "mean").toByteArray())
                .isEqualTo(longBytes(Double.doubleToLongBits(6.0)));
        assertThat(cell(a, "label").toStringUtf8()).isEqualTo("x");
        assertThat(cell(a, "last_at").toByteArray()).isEqualTo(longBytes(3_000_000L));
        assertThat(cell(raw.get(1), "flag").toByteArray()).isEqualTo(new byte[] {1});
        assertThat(a.getCells()).allSatisfy(c -> assertThat(c.getTimestamp()).isZero());

        TableEnvironment tEnv = tableEnvironment();
        tEnv.executeSql(
                viewDdl(
                        "totals",
                        "rowkey STRING,\n  `default` ROW<n BIGINT, total BIGINT, mean DOUBLE,"
                                + " label STRING, last_at BIGINT, flag BOOLEAN>",
                        "mv-totals"));
        // The label 'null' is a value of the view, not a SQL NULL.
        assertThat(
                        collect(
                                tEnv,
                                "SELECT rowkey, t.`default`.n, t.`default`.total,"
                                        + " t.`default`.mean, t.`default`.label,"
                                        + " t.`default`.last_at, t.`default`.flag FROM totals AS t"))
                .containsExactlyInAnyOrder(
                        Row.of("a", 2L, 12L, 6.0, "x", 3_000_000L, false),
                        Row.of("b", 1L, 2L, 2.0, "null", 2_000_000L, true));

        // Every row of a view carries a marker cell, empty in both qualifier and value, which a
        // map over the view's family leaves out.
        assertThat(raw)
                .allSatisfy(
                        row ->
                                assertThat(row.getCells("default", ByteString.EMPTY))
                                        .singleElement()
                                        .satisfies(c -> assertThat(c.getValue()).isEmpty()));
        tEnv.executeSql(
                viewDdl(
                        "totals_map",
                        "rowkey STRING,\n  `default` MAP<STRING, BYTES>",
                        "mv-totals"));
        List<Row> mapRows = collect(tEnv, "SELECT rowkey, t.`default` FROM totals_map AS t");
        assertThat(mapRows).hasSize(2);
        for (Row row : mapRows) {
            @SuppressWarnings("unchecked")
            Map<String, byte[]> family = (Map<String, byte[]>) row.getField(1);
            assertThat(family)
                    .as("row %s", row.getField(0))
                    .containsOnlyKeys("n", "total", "mean", "label", "last_at", "flag");
        }

        for (String cache : List.of("NONE", "FULL")) {
            TableEnvironment lookups = tableEnvironment();
            lookups.executeSql(
                    "CREATE TEMPORARY VIEW facts AS SELECT k, PROCTIME() AS t"
                            + " FROM (VALUES ('a'), ('b'), ('c')) AS v(k)");
            String ddl =
                    viewDdl("totals", "rowkey STRING,\n  `default` ROW<total BIGINT>", "mv-totals");
            lookups.executeSql(
                    ddl.substring(0, ddl.length() - 2)
                            + ",\n  'lookup.cache' = '"
                            + cache
                            + "'"
                            + (cache.equals("FULL")
                                    ? ",\n  'lookup.full-cache.periodic-reload.interval' = '1h'"
                                    : "")
                            + "\n)");
            assertThat(
                            collect(
                                    lookups,
                                    "SELECT f.k, b.`default`.total FROM facts AS f"
                                            + " JOIN totals FOR SYSTEM_TIME AS OF f.t AS b"
                                            + " ON f.k = b.rowkey"))
                    .as("lookup cache %s", cache)
                    .containsExactlyInAnyOrder(Row.of("a", 12L), Row.of("b", 2L));
        }

        DataClientRowKeySampler sampler =
                new DataClientRowKeySampler(null, ClientEndpoint.serviceDefault());
        try {
            sampler.useCredentials(null);
            LOG.info(
                    "SampleRowKeys of mv-totals answered {}",
                    sampler.sample(
                            BigtableReadTarget.materializedView(
                                    PROJECT,
                                    tableDestination("unused").getInstance(),
                                    "mv-totals")));
        } finally {
            sampler.close();
        }
    }

    @Test
    void readsAMaterializedViewKeyedByItsOrderByColumnsAsRawBytes() throws Exception {
        viewSource("mv-index-source");
        createMaterializedView(
                "mv-index",
                "SELECT CAST(data['label'] AS STRING) AS label, _key AS original_key,"
                        + " CAST(CAST(data['amount'] AS STRING) AS INT64) AS amount"
                        + " FROM `mv-index-source` ORDER BY label, original_key");
        List<com.google.cloud.bigtable.data.v2.models.Row> raw = awaitView("mv-index", 3);
        logCells("mv-index", raw);

        TableEnvironment tEnv = tableEnvironment();
        tEnv.executeSql(
                viewDdl("idx", "rowkey BYTES,\n  `default` ROW<amount BIGINT>", "mv-index"));
        // The structured key reads as the raw bytes the service stores, each beside its own row's
        // amount.
        List<List<Object>> expected = new ArrayList<>();
        for (com.google.cloud.bigtable.data.v2.models.Row row : raw) {
            expected.add(
                    List.of(
                            row.getKey(),
                            ByteBuffer.wrap(cell(row, "amount").toByteArray()).getLong()));
        }
        assertThat(expected).extracting(pair -> pair.get(1)).containsExactlyInAnyOrder(5L, 7L, 2L);
        assertThat(collect(tEnv, "SELECT rowkey, t.`default`.amount FROM idx AS t"))
                .extracting(
                        row ->
                                List.<Object>of(
                                        ByteString.copyFrom((byte[]) row.getField(0)),
                                        row.getField(1)))
                .containsExactlyInAnyOrderElementsOf(expected);

        // A source family the query selects whole keeps its own name, with the source's bytes and
        // cell timestamp 0, so a table declares it as a family of its own.
        createMaterializedView(
                "mv-index-family",
                "SELECT CAST(data['label'] AS STRING) AS label, _key AS original_key, data"
                        + " FROM `mv-index-source` ORDER BY label, original_key");
        List<com.google.cloud.bigtable.data.v2.models.Row> family = awaitView("mv-index-family", 3);
        logCells("mv-index-family", family);
        assertThat(family)
                .allSatisfy(
                        row ->
                                assertThat(row.getCells(VIEW_FAMILY))
                                        .extracting(RowCell::getQualifier)
                                        .containsExactly(
                                                ByteString.copyFromUtf8("amount"),
                                                ByteString.copyFromUtf8("at"),
                                                ByteString.copyFromUtf8("label")))
                .allSatisfy(
                        row ->
                                assertThat(row.getCells(VIEW_FAMILY))
                                        .allSatisfy(c -> assertThat(c.getTimestamp()).isZero()));
        tEnv.executeSql(
                viewDdl(
                        "idx_family",
                        "rowkey BYTES,\n  `data` ROW<amount STRING, label STRING, `at` STRING>",
                        "mv-index-family"));
        assertThat(
                        collect(
                                tEnv,
                                "SELECT t.`data`.amount, t.`data`.label, t.`data`.`at` FROM idx_family AS t"))
                .containsExactlyInAnyOrder(
                        Row.of("5", "x", "1000"),
                        Row.of("7", "w", "3000"),
                        Row.of("2", "null", "2000"));
    }
}
