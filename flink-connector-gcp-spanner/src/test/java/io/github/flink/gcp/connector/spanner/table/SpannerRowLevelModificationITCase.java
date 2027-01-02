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

package io.github.flink.gcp.connector.spanner.table;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.Mutation;
import io.github.flink.gcp.connector.spanner.AbstractSpannerEmulatorITCase;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code DELETE}, {@code UPDATE} and {@code TRUNCATE TABLE} through the production factory.
 *
 * <p>The DDL declares the columns in another order than the key and leaves {@code note} out, so a
 * row read by the wrong position, or written whole, would show in the table.
 */
class SpannerRowLevelModificationITCase extends AbstractSpannerEmulatorITCase {

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void deletesTheRowsAConditionSelects(Dialect dialect) throws Exception {
        DatabaseDestination database = seeded(dialect, "");
        TableEnvironment table = table(database, dialect, "");

        table.executeSql("DELETE FROM records WHERE total = 20").await();
        assertThat(rows(database, "orders")).containsExactly("eu/1/10/a", "us/1/30/c");

        table.executeSql("DELETE FROM records WHERE tenant = 'us' AND id = 1").await();
        assertThat(rows(database, "orders")).containsExactly("eu/1/10/a");

        table.executeSql("DELETE FROM records WHERE total IN (SELECT MAX(total) FROM records)")
                .await();
        assertThat(rows(database, "orders")).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void updatesOnlyTheAssignedColumns(Dialect dialect) throws Exception {
        DatabaseDestination database = seeded(dialect, "");

        table(database, dialect, "")
                .executeSql("UPDATE records SET total = total + 1 WHERE tenant = 'eu'")
                .await();

        assertThat(rows(database, "orders")).containsExactly("eu/1/11/a", "eu/2/21/b", "us/1/30/c");
    }

    /**
     * A second run, as after a failure, computes the same values only if it reads the same
     * snapshot. The subquery makes the statement scan the table twice, where Flink rebuilds the
     * source from the table's options, so it also holds that the option survives that.
     */
    @ParameterizedTest
    @EnumSource(Dialect.class)
    void aRepeatedUpdateAppliesOnceAtAFixedReadTimestamp(Dialect dialect) throws Exception {
        DatabaseDestination database = seeded(dialect, "");
        Timestamp snapshot = seed(database, "orders");
        String fixed = "'scan.timestamp-bound.read-timestamp' = '" + snapshot + "',";
        String update =
                "UPDATE records SET total = total + 1 "
                        + "WHERE total IN (SELECT MIN(total) FROM records)";

        // One scan in the executed plan is the source Flink rebuilt for both uses of the table.
        assertThat(
                        table(database, dialect, fixed)
                                .explainSql(update)
                                .split("== Optimized Execution Plan ==")[1]
                                .split("TableSourceScan\\(", -1))
                .hasSize(2);
        table(database, dialect, fixed).executeSql(update).await();
        table(database, dialect, fixed).executeSql(update).await();
        assertThat(rows(database, "orders")).containsExactly("eu/1/11/a", "eu/2/20/b", "us/1/30/c");

        table(database, dialect, "").executeSql(update).await();
        assertThat(rows(database, "orders")).containsExactly("eu/1/12/a", "eu/2/20/b", "us/1/30/c");
    }

    /** The fixed read timestamp stands in for writers that change the table during the job. */
    @ParameterizedTest
    @EnumSource(Dialect.class)
    void anUpdateMeetsWhatOtherWritersChangedAfterTheScan(Dialect dialect) throws Exception {
        DatabaseDestination database = seeded(dialect, "");
        String fixed =
                "'scan.timestamp-bound.read-timestamp' = '" + seed(database, "orders") + "',";
        client(database).write(List.of(row("orders", "eu", 1, 90, "changed")));

        table(database, dialect, fixed)
                .executeSql("UPDATE records SET total = total + 1 WHERE tenant = 'eu'")
                .await();
        assertThat(rows(database, "orders"))
                .containsExactly("eu/1/11/changed", "eu/2/21/b", "us/1/30/c");

        client(database).write(List.of(Mutation.delete("orders", Key.of("us", 1L))));
        TableEnvironment table = table(database, dialect, fixed);
        assertThatThrownBy(
                        () ->
                                table.executeSql("UPDATE records SET total = 0 WHERE tenant = 'us'")
                                        .await())
                .hasStackTraceContaining("NOT_FOUND");
        assertThat(rows(database, "orders")).containsExactly("eu/1/11/changed", "eu/2/21/b");
    }

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void aDeleteWithoutAConditionOrAKeyAndATruncationNeedNoJob(Dialect dialect) throws Exception {
        DatabaseDestination database = seeded(dialect, "");
        TableEnvironment table = table(database, dialect, "");

        assertThat(delete(table, "records")).isEqualTo("partitioned DML");
        assertThat(rows(database, "orders")).isEmpty();

        seed(database, "orders");
        table.executeSql("CREATE TABLE keyless LIKE records (EXCLUDING CONSTRAINTS)");
        assertThat(delete(table, "keyless WHERE total = 20")).isEqualTo("partitioned DML");
        assertThat(rows(database, "orders")).containsExactly("eu/1/10/a", "us/1/30/c");
        table.executeSql("TRUNCATE TABLE keyless");
        assertThat(rows(database, "orders")).isEmpty();
    }

    /**
     * Flink drops a condition on a NULL it does not expect, and its generated code turns the NULL
     * into an empty string or -1, which can be the key of another row.
     */
    @Test
    void aTableWhereSpannerAllowsNullAgainstTheDeclarationIsRefused() throws Exception {
        DatabaseDestination database =
                createDatabase(
                        Dialect.GOOGLE_STANDARD_SQL,
                        "CREATE TABLE orders (tenant STRING(MAX), id INT64 NOT NULL,"
                                + " total INT64, note STRING(MAX)) PRIMARY KEY (tenant, id)");
        client(database)
                .write(
                        List.of(
                                row("orders", null, 1, 10, "null"),
                                row("orders", "", 1, 99, "empty")));
        TableEnvironment nullableKey = table(database, Dialect.GOOGLE_STANDARD_SQL, "");
        TableEnvironment nullableValue =
                table(
                        database,
                        Dialect.GOOGLE_STANDARD_SQL,
                        "'table' = 'orders',",
                        "total BIGINT NOT NULL, id BIGINT, PRIMARY KEY (id) NOT ENFORCED");
        TableEnvironment misspelled =
                table(
                        database,
                        Dialect.GOOGLE_STANDARD_SQL,
                        "'table' = 'orders',",
                        "totl BIGINT NOT NULL, id BIGINT");

        assertThatThrownBy(
                        () -> misspelled.executeSql("DELETE FROM records WHERE totl IS NOT NULL"))
                .hasStackTraceContaining("because the columns [totl] are NOT NULL");
        for (String statement :
                List.of(
                        "DELETE FROM records",
                        "DELETE FROM records WHERE total IS NOT NULL",
                        "DELETE FROM records WHERE total = 10 OR total = 11",
                        "DELETE FROM records WHERE total IN (SELECT MIN(total) FROM records)",
                        "UPDATE records SET total = 0 WHERE total = 10")) {
            assertThatThrownBy(() -> nullableKey.executeSql(statement).await())
                    .as(statement)
                    .hasStackTraceContaining("because the columns [tenant] are NOT NULL");
            assertThatThrownBy(() -> nullableValue.executeSql(statement).await())
                    .as(statement)
                    .hasStackTraceContaining("because the columns [total] are NOT NULL");
        }
        assertThat(query(database, "SELECT note, total FROM orders ORDER BY note"))
                .extracting(row -> row.getString(0) + row.getLong(1))
                .containsExactly("empty99", "null10");

        nullableKey.executeSql("TRUNCATE TABLE records");
        assertThat(query(database, "SELECT note FROM orders")).isEmpty();
    }

    /** Spanner would compare the parameter as a DOUBLE, which 2^53 + 1 rounds to 2^53. */
    @ParameterizedTest
    @EnumSource(Dialect.class)
    void aColumnOfAnotherTypeThanDeclaredIsNotCompared(Dialect dialect) throws Exception {
        DatabaseDestination database =
                createDatabase(
                        dialect,
                        dialect == Dialect.POSTGRESQL
                                ? "CREATE TABLE scores (id bigint PRIMARY KEY, score float8)"
                                : "CREATE TABLE scores (id INT64 NOT NULL, score FLOAT64)"
                                        + " PRIMARY KEY (id)");
        client(database)
                .write(
                        List.of(
                                Mutation.newInsertBuilder("scores")
                                        .set("id")
                                        .to(1L)
                                        .set("score")
                                        .to(9007199254740992.0)
                                        .build()));
        TableEnvironment table =
                table(
                        database,
                        dialect,
                        "'table' = 'scores',",
                        "id BIGINT, score BIGINT, PRIMARY KEY (id) NOT ENFORCED");

        assertThatThrownBy(() -> delete(table, "records WHERE score = 9007199254740993"))
                .hasStackTraceContaining("Expected: INT64 actual: FLOAT64");
        assertThat(query(database, "SELECT id FROM scores")).hasSize(1);
    }

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void aJobScansTheKeyAndTheColumnsItNeedsAlone(Dialect dialect) throws Exception {
        TableEnvironment table =
                table(
                        seeded(dialect, ""),
                        dialect,
                        "'table' = 'orders',",
                        "note STRING, id BIGINT, total BIGINT, tenant STRING,"
                                + " PRIMARY KEY (tenant, id) NOT ENFORCED");

        assertThat(table.explainSql("DELETE FROM records WHERE total = 3 OR total = 4"))
                .contains("Sink(table=[default_catalog.default_database.records]")
                .contains("fields=[tenant, id]")
                .contains("project=[id, total, tenant]");
        assertThat(table.explainSql("UPDATE records SET total = total + 1 WHERE tenant = 'eu'"))
                .contains("Sink(table=[default_catalog.default_database.records]")
                .contains("fields=[tenant, id, total]");
    }

    /**
     * Spanner evaluates a pushed-down condition in place of Flink, so it has to select the rows a
     * scan would leave to Flink. One query has Flink evaluate every condition on the same rows.
     */
    @ParameterizedTest
    @EnumSource(Dialect.class)
    void aPushedDownConditionSelectsTheRowsAScanDoes(Dialect dialect) throws Exception {
        boolean postgresql = dialect == Dialect.POSTGRESQL;
        DatabaseDestination database =
                createDatabase(
                        dialect,
                        postgresql
                                ? "CREATE TABLE typed (id bigint PRIMARY KEY, n bigint, flag boolean,"
                                        + " born date, at_time timestamptz, word varchar)"
                                : "CREATE TABLE typed (id INT64 NOT NULL, n INT64, flag BOOL,"
                                        + " born DATE, at_time TIMESTAMP, word STRING(MAX))"
                                        + " PRIMARY KEY (id)");
        Timestamp[] times = {
            Timestamp.parseTimestamp("2026-01-01T00:00:00.123456000Z"),
            Timestamp.parseTimestamp("2026-01-01T00:00:00.123457000Z"),
            Timestamp.parseTimestamp("2026-01-02T00:00:00Z")
        };
        List<Mutation> rows = new ArrayList<>();
        rows.add(Mutation.newInsertOrUpdateBuilder("typed").set("id").to(0L).build());
        for (int i = 1; i <= 3; i++) {
            rows.add(
                    Mutation.newInsertOrUpdateBuilder("typed")
                            .set("id")
                            .to((long) i)
                            .set("n")
                            .to(i * 10L)
                            .set("flag")
                            .to(i != 2)
                            .set("born")
                            .to(Date.fromYearMonthDay(2026, 1, i))
                            .set("at_time")
                            .to(times[i - 1])
                            .set("word")
                            .to(new String[] {"a", "it's", "A"}[i - 1])
                            .build());
        }
        TableEnvironment table =
                table(
                        database,
                        dialect,
                        "'table' = 'typed',",
                        "twice AS n * 2, word STRING, at_time TIMESTAMP_LTZ(9), born DATE,"
                                + " flag BOOLEAN, n BIGINT, id BIGINT,"
                                + " PRIMARY KEY (id) NOT ENFORCED");
        table.getConfig().set("table.local-time-zone", "Asia/Tokyo");
        for (String scanned :
                List.of(
                        "n + 1 = 11",
                        "n = 10 OR n = 20",
                        "word > 'a'",
                        "twice = 20",
                        "n < 2E1",
                        "at_time < TIMESTAMP '2026-01-02 09:00:00'")) {
            client(database).write(rows);
            assertThat(delete(table, "records WHERE " + scanned)).as(scanned).isEqualTo("job");
        }

        // Flink offers a statement without a condition to the sink only from a plain table scan.
        client(database).write(rows);
        assertThat(delete(table, "records")).isEqualTo("job");
        assertThat(ids(database)).isEmpty();

        table.executeSql(
                "CREATE TABLE plain WITH ('table' = 'typed') LIKE records"
                        + " (EXCLUDING GENERATED OVERWRITING OPTIONS)");
        List<String> conditions =
                List.of(
                        "n = 20",
                        "n <> 20",
                        "n < 20",
                        "20 <= n",
                        "20 >= n",
                        "n > 20",
                        "20 > n",
                        "n BETWEEN 10 AND 20",
                        "NOT (n > 10)",
                        "flag",
                        "NOT flag",
                        "flag = FALSE",
                        "flag <> TRUE",
                        "n IS NULL",
                        "word IS NOT NULL AND n >= 20",
                        "word = 'it''s'",
                        "word <> 'a'",
                        "born = DATE '2026-01-02'",
                        "born <> DATE '2026-01-02'",
                        "born < DATE '2026-01-02'",
                        "born <= DATE '2026-01-02'",
                        "born > DATE '2026-01-02'",
                        "born >= DATE '2026-01-02'",
                        "at_time <= TO_TIMESTAMP_LTZ(1767225600124, 3)",
                        "at_time > TO_TIMESTAMP_LTZ(1767225600123, 3) AND id < 3",
                        "at_time < CAST(TIMESTAMP '2026-01-01 09:00:00.123457'"
                                + " AS TIMESTAMP_LTZ(9))",
                        "at_time < '2026-01-01 09:00:00.123457'",
                        "at_time >= CAST(TIMESTAMP '2026-01-01 09:00:00.123457'"
                                + " AS TIMESTAMP_LTZ(9))",
                        "at_time = CAST(TIMESTAMP '2026-01-01 09:00:00.123457'"
                                + " AS TIMESTAMP_LTZ(9))",
                        "at_time <> CAST(TIMESTAMP '2026-01-01 09:00:00.123457'"
                                + " AS TIMESTAMP_LTZ(9))",
                        "id = 1 AND n = 10");
        client(database).write(rows);
        List<List<String>> kept = new ArrayList<>();
        conditions.forEach(condition -> kept.add(new ArrayList<>()));
        try (CloseableIterator<Row> evaluated =
                table.executeSql(
                                "SELECT id, ("
                                        + String.join(") IS TRUE, (", conditions)
                                        + ") IS TRUE FROM plain")
                        .collect()) {
            while (evaluated.hasNext()) {
                Row row = evaluated.next();
                for (int i = 0; i < conditions.size(); i++) {
                    if (!row.<Boolean>getFieldAs(i + 1)) {
                        kept.get(i).add(String.valueOf(row.getField(0)));
                    }
                }
            }
        }

        for (int i = 0; i < conditions.size(); i++) {
            String condition = conditions.get(i);
            client(database).write(rows);
            // A table with a computed column first, which shifts the indexes of the others.
            assertThat(delete(table, "records WHERE " + condition))
                    .as(condition)
                    .isEqualTo("partitioned DML");
            assertThat(ids(database))
                    .as(condition)
                    .containsExactlyInAnyOrderElementsOf(kept.get(i))
                    .hasSizeBetween(1, rows.size() - 1);
        }

        for (String type : List.of("VARCHAR(9)", "CHAR(4)")) {
            TableEnvironment limited =
                    table(
                            database,
                            dialect,
                            "'table' = 'typed',",
                            "word " + type + ", id BIGINT, PRIMARY KEY (id) NOT ENFORCED");
            for (String condition : List.of("word = 'it''s'", "word <> 'it''s'")) {
                client(database).write(rows);
                List<String> selected = new ArrayList<>();
                try (CloseableIterator<Row> evaluated =
                        limited.executeSql("SELECT id FROM records WHERE " + condition).collect()) {
                    evaluated.forEachRemaining(
                            row -> selected.add(String.valueOf(row.getField(0))));
                }
                assertThat(selected).as(type + " " + condition).isNotEmpty();
                assertThat(delete(limited, "records WHERE " + condition))
                        .as(type + " " + condition)
                        .isEqualTo("partitioned DML");
                assertThat(ids(database))
                        .as(type + " " + condition)
                        .hasSize(rows.size() - selected.size())
                        .doesNotContainAnyElementsOf(selected);
            }
        }

        client(database).write(rows);
        assertThat(
                        delete(
                                table,
                                "records WHERE at_time >= CAST("
                                        + "TIMESTAMP '2026-01-01 09:00:00.1234565'"
                                        + " AS TIMESTAMP_LTZ(9))"))
                .isEqualTo(postgresql ? "job" : "partitioned DML");
        assertThat(ids(database)).containsExactlyInAnyOrder("0", "1");
    }

    private static List<String> ids(DatabaseDestination database) {
        return query(database, "SELECT id FROM typed").stream()
                .map(row -> String.valueOf(row.getLong(0)))
                .collect(Collectors.toList());
    }

    /** Runs a delete and returns what ran it. */
    private static String delete(TableEnvironment table, String rest) throws Exception {
        TableResult result = table.executeSql("DELETE FROM " + rest);
        result.await();
        return result.getJobClient().isPresent() ? "job" : "partitioned DML";
    }

    /** Flink hands a hint to the scan only, so a sink that ignored it would delete the new row. */
    @ParameterizedTest
    @EnumSource(Dialect.class)
    void aHintedReadTimestampStillChoosesTheRows(Dialect dialect) throws Exception {
        DatabaseDestination database = seeded(dialect, "");
        Timestamp snapshot = seed(database, "orders");
        client(database).write(List.of(row("orders", "us", 2, 30, "new")));
        TableEnvironment table = table(database, dialect, "");
        String hint = " /*+ OPTIONS('scan.timestamp-bound.read-timestamp'='" + snapshot + "') */";

        // Leaves the scan of an eligible table behind, which the next statement must not use.
        assertThat(delete(table, "records WHERE total IN (SELECT 0 FROM records)"))
                .isEqualTo("job");
        assertThat(delete(table, "records" + hint + " WHERE total = 30")).isEqualTo("job");
        assertThat(rows(database, "orders"))
                .containsExactly("eu/1/10/a", "eu/2/20/b", "us/2/30/new");

        assertThat(delete(table, "records" + hint)).isEqualTo("job");
        assertThat(rows(database, "orders")).containsExactly("us/2/30/new");

        assertThat(delete(table, "records")).isEqualTo("partitioned DML");
        assertThat(rows(database, "orders")).isEmpty();
    }

    /** Flink would read the keys from the hinted table and change those rows of the other one. */
    @ParameterizedTest
    @EnumSource(Dialect.class)
    void aHintThatReadsAnotherTableIsRefused(Dialect dialect) throws Exception {
        DatabaseDestination database =
                createDatabase(
                        dialect, ordersTable(dialect, "orders"), ordersTable(dialect, "archive"));
        seed(database, "orders");
        client(database).write(List.of(row("archive", "eu", 1, 7, "archived")));
        TableEnvironment table = table(database, dialect, "");
        String hinted = "records /*+ OPTIONS('table'='archive') */";

        for (String statement :
                List.of(
                        "DELETE FROM " + hinted,
                        "DELETE FROM " + hinted + " WHERE total = 7",
                        "DELETE FROM " + hinted + " WHERE id IN (SELECT id FROM records)",
                        "UPDATE " + hinted + " SET total = 0 WHERE total = 7",
                        "UPDATE "
                                + hinted
                                + " SET total = 0 WHERE id IN (5, (SELECT MAX(id) FROM records))")) {
            assertThatThrownBy(() -> table.executeSql(statement).await())
                    .as(statement)
                    .hasStackTraceContaining("would read another table than the Spanner table");
        }
        assertThat(rows(database, "orders")).hasSize(3);

        // A subquery can read another table through a Flink table of its own.
        table.executeSql("CREATE TABLE other LIKE records");
        String other = "other /*+ OPTIONS('table'='archive') */";
        table.executeSql(
                        "UPDATE records SET total = 1 WHERE id IN (5, (SELECT MAX(id) FROM "
                                + other
                                + "))")
                .await();
        assertThat(rows(database, "orders")).containsExactly("eu/1/1/a", "eu/2/20/b", "us/1/1/c");
        table.executeSql(
                        "DELETE FROM records WHERE id IN (SELECT id FROM "
                                + other
                                + " WHERE total = 7)")
                .await();
        assertThat(rows(database, "orders")).containsExactly("eu/2/20/b");
    }

    /** Keys of one type would name another row in another order, without an error. */
    @ParameterizedTest
    @EnumSource(Dialect.class)
    void aKeyDeclaredInAnotherOrderIsRefusedForAJob(Dialect dialect) throws Exception {
        DatabaseDestination database = seeded(dialect, "");
        String columns = "tenant STRING, id BIGINT, total BIGINT, PRIMARY KEY (%s) NOT ENFORCED";

        for (String key : List.of("id, tenant", "id")) {
            TableEnvironment table =
                    table(database, dialect, "'table' = 'orders',", String.format(columns, key));
            for (String statement :
                    List.of(
                            "DELETE FROM records WHERE total = 10 OR total = 11",
                            "UPDATE records SET total = 0 WHERE total = 10")) {
                assertThatThrownBy(() -> table.executeSql(statement).await())
                        .hasStackTraceContaining("needs its primary key [tenant, id] declared");
            }
            assertThat(delete(table, "records WHERE total = 0")).isEqualTo("partitioned DML");
        }
        assertThat(rows(database, "orders")).hasSize(3);
    }

    /** The key condition is pushed into the scan, where Spanner would compare it exactly. */
    @ParameterizedTest
    @EnumSource(Dialect.class)
    void aKeyComparedWithADoubleSelectsTheRowsFlinkDoes(Dialect dialect) throws Exception {
        DatabaseDestination database = seeded(dialect, "");
        client(database).write(List.of(row("orders", "a", 9999999999999999L, 1, "rounded")));

        // Flink rounds the key to 1E16.
        assertThat(delete(table(database, dialect, ""), "records WHERE tenant = 'a' AND id < 1E16"))
                .isEqualTo("job");
        assertThat(rows(database, "orders")).contains("a/9999999999999999/1/rounded");
    }

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void aTableThatSpannerDoesNotHaveIsNamed(Dialect dialect) throws Exception {
        TableEnvironment table = table(seeded(dialect, ""), dialect, "'named-schema' = 'absent',");

        for (String statement :
                List.of("DELETE FROM records", "UPDATE records SET total = 0 WHERE id = 1")) {
            assertThatThrownBy(() -> table.executeSql(statement).await())
                    .hasStackTraceContaining("has no table of that name");
        }
    }

    /** Two columns of one type, assigned in another order than the table declares them. */
    @ParameterizedTest
    @EnumSource(Dialect.class)
    void eachAssignmentReachesItsOwnColumn(Dialect dialect) throws Exception {
        DatabaseDestination database =
                createDatabase(
                        dialect,
                        dialect == Dialect.POSTGRESQL
                                ? "CREATE TABLE pairs (id bigint PRIMARY KEY, a bigint, b bigint)"
                                : "CREATE TABLE pairs (id INT64 NOT NULL, a INT64, b INT64)"
                                        + " PRIMARY KEY (id)");
        client(database)
                .write(List.of(Mutation.newInsertBuilder("pairs").set("id").to(1L).build()));
        TableEnvironment table =
                table(
                        database,
                        dialect,
                        "'table' = 'pairs',",
                        "id BIGINT, a BIGINT, b BIGINT, PRIMARY KEY (id) NOT ENFORCED");

        table.executeSql("UPDATE records SET b = 22, a = 11").await();

        assertThat(query(database, "SELECT a, b FROM pairs"))
                .singleElement()
                .satisfies(
                        row -> {
                            assertThat(row.getLong(0)).isEqualTo(11L);
                            assertThat(row.getLong(1)).isEqualTo(22L);
                        });
    }

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void reachesATableInANamedSchema(Dialect dialect) throws Exception {
        DatabaseDestination database = seeded(dialect, "sales.");
        TableEnvironment table = table(database, dialect, "'named-schema' = 'sales',");

        assertThat(delete(table, "records WHERE tenant = 'us'")).isEqualTo("partitioned DML");
        table.executeSql("UPDATE records SET total = 0 WHERE id = 2").await();
        assertThat(rows(database, "sales.orders")).containsExactly("eu/1/10/a", "eu/2/0/b");

        table.executeSql("TRUNCATE TABLE records");
        assertThat(rows(database, "sales.orders")).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void aFailedTruncationReachesTheCaller(Dialect dialect) throws Exception {
        DatabaseDestination database = seeded(dialect, "");
        TableEnvironment table = table(database, dialect, "'named-schema' = 'absent',");

        assertThatThrownBy(() -> table.executeSql("TRUNCATE TABLE records"))
                .hasStackTraceContaining("Failed to delete rows of the Spanner table");
    }

    private static DatabaseDestination seeded(Dialect dialect, String schema) throws Exception {
        List<String> ddl = new ArrayList<>();
        if (!schema.isEmpty()) {
            ddl.add("CREATE SCHEMA sales");
        }
        ddl.add(ordersTable(dialect, schema + "orders"));
        DatabaseDestination database = createDatabase(dialect, ddl.toArray(new String[0]));
        seed(database, schema + "orders");
        return database;
    }

    private static String ordersTable(Dialect dialect, String name) {
        return "CREATE TABLE "
                + name
                + (dialect == Dialect.POSTGRESQL
                        ? " (tenant varchar NOT NULL, id bigint NOT NULL,"
                                + " total bigint, note varchar, PRIMARY KEY (tenant, id))"
                        : " (tenant STRING(MAX) NOT NULL, id INT64 NOT NULL,"
                                + " total INT64, note STRING(MAX)) PRIMARY KEY (tenant, id)");
    }

    /** Writes the three rows and returns the commit timestamp, a snapshot that holds them. */
    private static Timestamp seed(DatabaseDestination database, String name) {
        return client(database)
                .write(
                        List.of(
                                row(name, "eu", 1, 10, "a"),
                                row(name, "eu", 2, 20, "b"),
                                row(name, "us", 1, 30, "c")));
    }

    private static Mutation row(String name, String tenant, long id, long total, String note) {
        return Mutation.newInsertOrUpdateBuilder(name)
                .set("tenant")
                .to(tenant)
                .set("id")
                .to(id)
                .set("total")
                .to(total)
                .set("note")
                .to(note)
                .build();
    }

    private static List<String> rows(DatabaseDestination database, String name) {
        return query(database, "SELECT tenant, id, total, note FROM " + name + " ORDER BY 1, 2")
                .stream()
                .map(
                        row ->
                                row.getString(0)
                                        + "/"
                                        + row.getLong(1)
                                        + "/"
                                        + row.getLong(2)
                                        + "/"
                                        + row.getString(3))
                .collect(Collectors.toList());
    }

    private static TableEnvironment table(
            DatabaseDestination database, Dialect dialect, String options) {
        return table(
                database,
                dialect,
                options + "'table' = 'orders',",
                "total BIGINT, id BIGINT, tenant STRING, PRIMARY KEY (tenant, id) NOT ENFORCED");
    }

    private static TableEnvironment table(
            DatabaseDestination database, Dialect dialect, String options, String columns) {
        TableEnvironment table = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        table.executeSql(
                "CREATE TABLE records ("
                        + columns
                        + ") WITH ("
                        + options
                        + "'connector' = 'spanner', 'project' = '"
                        + database.getProject()
                        + "', 'instance' = '"
                        + database.getInstance()
                        + "', 'database' = '"
                        + database.getDatabase()
                        + "', 'dialect' = '"
                        + dialect.name()
                        + "', 'emulator-endpoint' = '"
                        + emulatorEndpoint()
                        + "')");
        return table;
    }
}
