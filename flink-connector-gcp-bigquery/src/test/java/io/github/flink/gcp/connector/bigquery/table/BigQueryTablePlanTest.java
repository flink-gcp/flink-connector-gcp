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

package io.github.flink.gcp.connector.bigquery.table;

import org.apache.flink.table.api.ApiExpression;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Expressions;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.TableEnvironment;

import io.github.flink.gcp.connector.testutils.FlinkVersions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/** Planner-level coverage for BigQuery source abilities. */
class BigQueryTablePlanTest {

    @ParameterizedTest
    @ValueSource(strings = {"AND", "OR", "mixed"})
    void nestedSqlAndTableApiFiltersReachTheSourceAndRemainResiduals(String shape) {
        TableEnvironment table = tableEnvironment();
        StringBuilder ddl = new StringBuilder("CREATE TABLE events (");
        StringBuilder sql = new StringBuilder("(".repeat(31)).append("c0 = 'a'");
        ApiExpression predicate = Expressions.$("c0").isEqual("a");
        for (int i = 0; i < 32; i++) {
            if (i > 0) {
                ddl.append(", ");
                boolean and = shape.equals("AND") || (shape.equals("mixed") && i % 2 == 0);
                sql.append(and ? " AND " : " OR ").append('c').append(i).append(" = 'a')");
                ApiExpression leaf = Expressions.$("c" + i).isEqual("a");
                predicate = and ? predicate.and(leaf) : predicate.or(leaf);
            }
            ddl.append('c').append(i).append(" STRING");
        }
        ddl.append(") WITH ('connector'='bigquery', 'project'='p', 'dataset'='d', 'table'='t')");
        table.executeSql(ddl.toString());

        String sqlPlan = table.explainSql("SELECT c0 FROM events WHERE " + sql);
        String tablePlan =
                table.from("events").filter(predicate).select(Expressions.$("c0")).explain();

        for (String plan : new String[] {sqlPlan, tablePlan}) {
            assertThat(plan)
                    .containsPattern("filter=\\[[^\\]]*" + Pattern.quote("=(c0"))
                    .containsPattern("where=\\[[^\\]]*" + Pattern.quote("=(c0"))
                    .contains("=(c31");
        }
    }

    @Test
    void aSafeFilterIsPushedAndAlsoRetainedAboveTheSource() {
        TableEnvironment table = tableEnvironment();
        createDirectSource(table, "events");

        String plan = table.explainSql("SELECT name FROM events WHERE id >= 7");

        assertThat(plan)
                .contains("filter=[>=(id")
                .contains("project=[id, name]")
                .contains("Calc(select=[name], where=[>=(id");
    }

    @Test
    void aDoubleFilterIsPushedAndAlsoRetainedAboveTheSource() {
        TableEnvironment table = tableEnvironment();
        createDirectSource(table, "events");

        String plan = table.explainSql("SELECT name FROM events WHERE score > 0.5");

        assertThat(plan)
                .contains("filter=[>(score")
                .contains("project=[name, score]")
                .contains("Calc(select=[name], where=[>(score");
    }

    @Test
    void projectionSafeAndStringFiltersCompose() {
        TableEnvironment table = tableEnvironment();
        createDirectSource(table, "events");

        String plan = table.explainSql("SELECT name FROM events WHERE id >= 7 AND name = 'alice'");

        assertThat(plan)
                // Flink renders AND in lower case through 2.3 and in upper case on 2.4-SNAPSHOT.
                // Which spelling it picks is not what this test is about, so both are matched.
                .containsIgnoringCase("filter=[and(>=(id")
                .contains("project=[id, name]")
                .containsIgnoringCase("where=[and(>=(id")
                .contains("=(name");
    }

    @Test
    void addedScalarTypesReachTheSourceAsLiteralComparisons() {
        TableEnvironment table = tableEnvironment();
        createDirectSource(table, "events");

        assertPushed(table, "name = 'alice'", "=(name");
        assertPushed(table, "millis_time >= TIMESTAMP '2026-08-29 12:34:56.123'", ">=(millis_time");
        assertPushed(table, "millis_time IS NOT NULL", "millis_time");
        assertPushed(
                table,
                "millis_event = CAST(TIMESTAMP '2026-08-29 03:34:56.123' AS TIMESTAMP_LTZ(3))",
                "=(millis_event");
        assertPushed(table, "clock_time = TIME '12:34:56'", "=(clock_time");
        assertPushed(table, "id >= 7 AND clock_time = TIME '12:34:56'", "=(clock_time");
        assertPushed(table, "clock_time IS NULL", "clock_time");
        assertPushed(table, "binary_value < X'80'", "<(binary_value");
        assertPushed(table, "binary_value IS NOT NULL", "binary_value");
        assertPushed(table, "amount = 7.250000000", "=(amount");
        assertPushed(table, "single_score <= CAST(1.0 AS FLOAT)", "<=(single_score");
        assertPushed(
                table, "civil_time >= TIMESTAMP '2026-08-29 12:34:56.123456'", ">=(civil_time");
        assertPushed(
                table,
                "event_time >= CAST(TIMESTAMP '2026-08-29 03:34:56.123456' AS TIMESTAMP_LTZ(6))",
                ">=(event_time");
    }

    @Test
    void programmaticTimePrecisionsReachTheSourceOnEverySupportedVersion() {
        for (int precision = 0; precision <= 3; precision++) {
            TableEnvironment table = tableEnvironment();
            table.createTemporaryTable(
                    "events",
                    TableDescriptor.forConnector("bigquery")
                            .schema(
                                    Schema.newBuilder()
                                            .column("name", DataTypes.STRING())
                                            .column("clock_time", DataTypes.TIME(precision))
                                            .build())
                            .option("project", "p")
                            .option("dataset", "d")
                            .option("table", "t")
                            .build());
            assertThat(
                            table.from("events")
                                    .getResolvedSchema()
                                    .getColumn("clock_time")
                                    .get()
                                    .getDataType())
                    .isEqualTo(DataTypes.TIME(precision));
            assertPushed(table, "clock_time = TIME '12:34:56'", "=(clock_time");
        }
    }

    @Test
    void deliberatelyUnsupportedShapesRemainOnlyAboveTheSource() {
        TableEnvironment table = tableEnvironment();
        createDirectSource(table, "events");

        assertResidual(table, "fixed > 'aaaa'", "fixed");
        assertResidual(table, "fixed IS NULL", "fixed");
        assertResidual(table, "name <> 'alice'", "name");
        assertResidual(table, "UPPER(name) = 'ALICE'", "name");
        assertResidual(table, "id = other_id", "id");
    }

    @Test
    void querySourcesExposeTheSameFilterAbility() {
        TableEnvironment table = tableEnvironment();
        table.executeSql(
                "CREATE TABLE query_events (id BIGINT, name STRING, score DOUBLE) WITH ("
                        + "'connector'='bigquery', 'project'='p', "
                        + "'scan.query'='SELECT id, name, score FROM `p.d.t`',"
                        + " 'scan.query-location'='US')");

        String plan = table.explainSql("SELECT name FROM query_events WHERE id = 7");

        assertThat(plan)
                .contains("filter=[=(id")
                .contains("project=[id, name]")
                .contains("Calc(select=[name], where=[=(id");
    }

    @Test
    void fixedBinaryFiltersRespectTheResolvedExpressionShape() {
        TableEnvironment table = tableEnvironment();
        table.executeSql(
                "CREATE TABLE events (name STRING, fixed_binary BINARY(2)) WITH ("
                        + "'connector'='bigquery', 'project'='p', 'dataset'='d', 'table'='t')");
        for (String operator : new String[] {"=", "<>", "<", "<=", ">", ">="}) {
            assertPushed(table, "fixed_binary " + operator + " X'0080'", "fixed_binary");
            assertPushed(table, "X'0080' " + operator + " fixed_binary", "fixed_binary");
        }
        for (String literal : new String[] {"X''", "X'80'", "X'008000'"}) {
            for (String operator : new String[] {"<", "<=", ">", ">="}) {
                assertPushed(table, "fixed_binary " + operator + " " + literal, "fixed_binary");
                assertPushed(table, literal + " " + operator + " fixed_binary", "fixed_binary");
            }
            for (String operator : new String[] {"=", "<>"}) {
                assertResidual(table, "fixed_binary " + operator + " " + literal, "CAST");
                assertResidual(table, literal + " " + operator + " fixed_binary", "CAST");
            }
        }
        assertPushed(table, "fixed_binary IS NULL", "fixed_binary");
        assertPushed(table, "fixed_binary IS NOT NULL", "fixed_binary");
        assertPushed(table, "fixed_binary = CAST(X'80' AS BINARY(2))", "fixed_binary");
        assertPushed(table, "fixed_binary = CAST(X'008000' AS BINARY(2))", "fixed_binary");
        assertResidual(table, "CAST(fixed_binary AS BINARY(1)) = X'00'", "CAST");
        assertResidual(table, "CAST(fixed_binary AS VARBINARY(1)) < X'80'", "CAST");
    }

    @Test
    void nestedFieldsAreProjectedWithoutAWhereAndFilteredInsideTheSource() {
        TableEnvironment table = tableEnvironment();
        table.executeSql(
                "CREATE TABLE nested (id BIGINT, r ROW<a BIGINT, b STRING, c ROW<d BIGINT, e STRING>>,"
                        + " span ROW<`start` DATE, `end` DATE>) WITH ("
                        + "'connector'='bigquery', 'project'='p', 'dataset'='d', 'table'='t')");

        assertThat(table.explainSql("SELECT r.c.e, r.a, id FROM nested"))
                .contains("project=[r_c_e, r_a, id]");

        // Every predicate stays residual, so the planner keeps a filtering Calc above the scan.
        // Before Flink 2.5 it then pushes whole top-level columns; from 2.5 (FLINK-39804) it
        // pushes the fields the query and the predicate read. The predicate names the declared
        // paths either way.
        assertThat(table.explainSql("SELECT r.b FROM nested WHERE r.a = 5 AND r.c.d IS NULL"))
                .containsPattern("filter=\\[[^\\]]*=\\(r\\.a, 5")
                .containsPattern("filter=\\[[^\\]]*IS NULL\\(r\\.c\\.d\\)")
                .contains(
                        FlinkVersions.isAtLeast(2, 5)
                                ? new String[] {
                                    "project=[r_b, r_a, r_c_d]",
                                    "Calc(select=[r_b AS b], where=[AND(=(r_a, 5), IS NULL(r_c_d))])"
                                }
                                : new String[] {
                                    "project=[r]",
                                    "Calc(select=[r.b AS b], where=[AND(=(r.a, 5), IS NULL(r.c.d))])"
                                });

        assertThat(table.explainSql("SELECT id FROM nested WHERE span.`start` IS NULL"))
                .contains("filter=[]")
                .contains(
                        FlinkVersions.isAtLeast(2, 5)
                                ? "where=[IS NULL(span_start)]"
                                : "where=[IS NULL(span.start)]");
    }

    @Test
    void nestedPredicatesReachASourceThatDoesNotAdvertiseNestedProjection() {
        // A descriptor, not DDL: Flink 1.20 drops NOT NULL from a ROW field declared in DDL.
        TableEnvironment table = tableEnvironment();
        table.createTemporaryTable(
                "guarded",
                TableDescriptor.forConnector("bigquery")
                        .schema(
                                Schema.newBuilder()
                                        .column(
                                                "r",
                                                DataTypes.ROW(
                                                        DataTypes.FIELD("a", DataTypes.BIGINT())))
                                        .column(
                                                "loose",
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "a", DataTypes.BIGINT().notNull())))
                                        .build())
                        .option("project", "p")
                        .option("dataset", "d")
                        .option("table", "t")
                        .build());

        assertThat(table.explainSql("SELECT r.a FROM guarded")).contains("project=[r]");
        assertThat(table.explainSql("SELECT r.a FROM guarded WHERE r.a = 5"))
                .containsPattern("filter=\\[[^\\]]*=\\(r\\.a, 5");
        // loose.a is NOT NULL under a nullable ROW, so its predicate stays with Flink.
        assertThat(table.explainSql("SELECT r.a FROM guarded WHERE loose.a = 5"))
                .contains("filter=[]");
    }

    private static TableEnvironment tableEnvironment() {
        return TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
    }

    private static void createDirectSource(TableEnvironment table, String name) {
        table.executeSql(
                "CREATE TABLE "
                        + name
                        + " (id BIGINT, other_id BIGINT, name STRING, score DOUBLE, "
                        + "amount DECIMAL(38, 9), single_score FLOAT, fixed CHAR(4), "
                        + "civil_time TIMESTAMP(6), event_time TIMESTAMP_LTZ(6), "
                        + "millis_time TIMESTAMP(3), millis_event TIMESTAMP_LTZ(3), "
                        + "clock_time TIME(3), binary_value BYTES) WITH ("
                        + "'connector'='bigquery', 'project'='p', 'dataset'='d', 'table'='t')");
    }

    private static void assertPushed(TableEnvironment table, String predicate, String marker) {
        String plan = table.explainSql("SELECT name FROM events WHERE " + predicate);
        assertThat(plan)
                .containsPattern("filter=\\[[^\\]]*" + Pattern.quote(marker))
                .contains("Calc(");
    }

    private static void assertResidual(TableEnvironment table, String predicate, String marker) {
        String plan = table.explainSql("SELECT name FROM events WHERE " + predicate);
        assertThat(plan).contains("filter=[]").contains("Calc(").contains(marker);
    }
}
