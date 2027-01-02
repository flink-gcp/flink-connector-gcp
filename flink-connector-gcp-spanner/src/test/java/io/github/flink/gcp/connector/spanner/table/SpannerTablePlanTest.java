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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Planner-level coverage for abilities applied to the production factory. */
class SpannerTablePlanTest {

    @Test
    void changeStreamMetadataAndSourceWatermarkReachThePlanner() {
        TableEnvironment table =
                TableEnvironment.create(
                        EnvironmentSettings.newInstance().inStreamingMode().build());
        table.executeSql(
                "CREATE TABLE changes ("
                        + "id BIGINT, name STRING, "
                        + "commit_time TIMESTAMP_LTZ(3) METADATA FROM 'commit-timestamp', "
                        + "record_sequence STRING METADATA FROM 'sequence', "
                        + "mod_number INT METADATA FROM 'mod-number', "
                        + "WATERMARK FOR commit_time AS SOURCE_WATERMARK()) WITH ("
                        + "'connector'='spanner', 'project'='p', 'instance'='i', "
                        + "'database'='d', 'table'='people', 'scan.mode'='change-stream', "
                        + "'scan.change-stream.name'='people_changes', "
                        + "'scan.change-stream.changelog-mode'='full')");

        assertThat(
                        table.explainSql(
                                "SELECT id, commit_time, record_sequence, mod_number FROM changes"))
                .contains("commit_time", "record_sequence", "mod_number")
                .containsIgnoringCase("watermark");
    }

    @Test
    void plannerPushesTopLevelProjectionIntoTheSource() {
        TableEnvironment table =
                TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        table.executeSql(
                "CREATE TABLE people (id BIGINT, name STRING) WITH ("
                        + "'connector'='spanner', 'project'='p', 'instance'='i', "
                        + "'database'='d', 'table'='people')");

        assertThat(table.explainSql("SELECT name FROM people"))
                .contains(
                        "TableSourceScan(table=[[default_catalog, default_database, people, project=[name]]], fields=[name])");
    }

    @Test
    void temporalJoinUsesTheCompleteCompositePrimaryKeyLookup() {
        TableEnvironment table =
                TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        table.executeSql(
                "CREATE TABLE facts (region STRING, account BIGINT, event_time AS PROCTIME()) "
                        + "WITH ('connector'='datagen', 'number-of-rows'='1')");
        table.executeSql(
                "CREATE TABLE accounts (region STRING, account BIGINT, name STRING, "
                        + "PRIMARY KEY (region, account) NOT ENFORCED) WITH ("
                        + "'connector'='spanner', 'project'='p', 'instance'='i', "
                        + "'database'='d', 'table'='accounts')");

        assertThat(
                        table.explainSql(
                                "SELECT a.name FROM facts AS f LEFT JOIN accounts "
                                        + "FOR SYSTEM_TIME AS OF f.event_time AS a "
                                        + "ON f.account = a.account AND f.region = a.region"))
                .contains("LookupJoin")
                .contains("region=region")
                .contains("account=account");
    }

    @Test
    void exactCompositePrimaryKeyFiltersAreConsumedByTheSource() {
        TableEnvironment table =
                TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        table.executeSql(
                "CREATE TABLE records (tenant STRING, id BIGINT, name STRING, "
                        + "PRIMARY KEY (tenant, id) NOT ENFORCED) WITH ("
                        + "'connector'='spanner', 'project'='p', 'instance'='i', "
                        + "'database'='d', 'table'='records')");

        String plan =
                table.explainSql(
                        "SELECT name FROM records WHERE tenant = 'eu' AND id >= 7 AND id < 9");

        assertThat(plan)
                // Flink renders AND in lower case through 2.3 and in upper case on 2.4-SNAPSHOT.
                // Which spelling it picks is not what this test is about, so both are matched.
                .containsIgnoringCase("filter=[and(=(tenant")
                .contains(">=(id")
                .contains("<(id")
                .doesNotContain("Calc(select=[name]");
    }

    @Test
    void infiniteStringCastsRemainResidual() {
        TableEnvironment table = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        table.executeSql(
                "CREATE TABLE floats (ratio DOUBLE, id BIGINT, "
                        + "PRIMARY KEY (ratio, id) NOT ENFORCED) WITH ("
                        + "'connector'='spanner', 'project'='p', 'instance'='i', "
                        + "'database'='d', 'table'='floats')");
        for (String bound : new String[] {"Infinity", "-Infinity"}) {
            for (String operator : new String[] {"<", "<=", ">", ">="}) {
                String condition = "ratio " + operator + " CAST('" + bound + "' AS DOUBLE)";
                assertThat(table.explainSql("SELECT id FROM floats WHERE " + condition))
                        .as(condition)
                        .contains("where=[")
                        .doesNotContain("filter=[" + operator + "(ratio");
            }
        }
    }

    @Test
    void secondaryIndexPrefiltersRemainAsFlinkResiduals() {
        TableEnvironment table =
                TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        table.executeSql(
                "CREATE TABLE records (tenant STRING, id BIGINT, score BIGINT, name STRING, "
                        + "PRIMARY KEY (tenant, id) NOT ENFORCED) WITH ("
                        + "'connector'='spanner', 'project'='p', 'instance'='i', "
                        + "'database'='d', 'table'='records', "
                        + "'scan.index'='records_by_score')");

        String plan = table.explainSql("SELECT name FROM records WHERE score = 5");

        assertThat(plan).contains("filter=[=(score").contains("Calc(select=[name], where=[=(score");
    }

    /**
     * The key file does not exist, so a statement that passes the checks of its table stops at the
     * metadata it asks Spanner for next, before a request.
     */
    private static TableEnvironment rowLevelTable(String columns, String options) {
        TableEnvironment table = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        table.executeSql(
                "CREATE TABLE records ("
                        + columns
                        + ") WITH ('connector'='spanner', 'project'='p', 'instance'='i', "
                        + "'database'='d', 'table'='records', "
                        + "'service-account-key-file'='/no/such/key.json'"
                        + options
                        + ")");
        return table;
    }

    private static void assertPassesTheChecksOfItsTable(TableEnvironment table, String statement) {
        assertThatThrownBy(() -> table.explainSql(statement))
                .hasStackTraceContaining("could not be read from Spanner")
                .hasStackTraceContaining("service-account key file");
    }

    private static final String KEYED =
            "name STRING, id BIGINT, total BIGINT, tenant STRING, "
                    + "PRIMARY KEY (tenant, id) NOT ENFORCED";

    @ParameterizedTest
    @ValueSource(
            strings = {
                "DELETE FROM records",
                "DELETE FROM records WHERE total = 3 OR total = 4",
                "UPDATE records SET total = 1"
            })
    void aRowLevelStatementFailsIfTheNullabilityCannotBeRead(String statement) {
        assertPassesTheChecksOfItsTable(rowLevelTable(KEYED, ""), statement);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "DELETE FROM records WHERE total = 3 OR total = 4",
                "UPDATE records SET total = 1 WHERE total > 3"
            })
    void rowLevelStatementsNeedAKeyThatReadsBackUnchanged(String statement) {
        assertThatThrownBy(() -> rowLevelTable("id BIGINT, total BIGINT", "").explainSql(statement))
                .hasStackTraceContaining("needs the table's primary key declared");
        assertThatThrownBy(
                        () ->
                                rowLevelTable(
                                                "at_time TIMESTAMP_LTZ(3), total BIGINT, "
                                                        + "PRIMARY KEY (at_time) NOT ENFORCED",
                                                "")
                                        .explainSql(statement))
                .hasStackTraceContaining("needs the PRIMARY KEY column 'at_time' declared")
                .hasStackTraceContaining("TIMESTAMP_LTZ(9)");
        assertPassesTheChecksOfItsTable(
                rowLevelTable(
                        "at_time TIMESTAMP_LTZ(9), total BIGINT, "
                                + "PRIMARY KEY (at_time) NOT ENFORCED",
                        ""),
                statement);
    }

    /** Partitioned DML would run the first statement if it did not notice the hint. */
    @ParameterizedTest
    @ValueSource(strings = {"DELETE FROM %s WHERE total = 3", "UPDATE %s SET total = 1"})
    void aHintThatReadsAnotherTableIsRefused(String statement) {
        for (String option : List.of("project", "instance", "database", "named-schema", "table")) {
            String hinted = "records /*+ OPTIONS('" + option + "'='another') */";
            assertThatThrownBy(
                            () ->
                                    rowLevelTable(KEYED, "")
                                            .explainSql(String.format(statement, hinted)))
                    .as(option)
                    .hasStackTraceContaining("would read another table than the Spanner table");
        }
        TableEnvironment emulated = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        emulated.executeSql(
                "CREATE TABLE records ("
                        + KEYED
                        + ") WITH ('connector'='spanner', 'project'='p', 'instance'='i', "
                        + "'database'='d', 'table'='records', 'emulator-endpoint'='localhost:1')");
        String hinted = "records /*+ OPTIONS('emulator-endpoint'='localhost:2') */";
        assertThatThrownBy(() -> emulated.explainSql(String.format(statement, hinted)))
                .hasStackTraceContaining("would read another table than the Spanner table");
    }

    @ParameterizedTest
    @ValueSource(strings = {"VARCHAR(3)", "CHAR(3)", "VARBINARY(3)", "BINARY(3)", "STRING"})
    void onlyAKeyFlinkWouldTrimOrPadIsRefused(String type) {
        TableEnvironment table =
                rowLevelTable(
                        "code " + type + ", total BIGINT, PRIMARY KEY (code) NOT ENFORCED", "");
        String statement = "DELETE FROM records WHERE total = 3 OR total = 4";
        assertPassesTheChecksOfItsTable(table, statement);

        table.getConfig().set("table.exec.sink.type-length-enforcer", "TRIM_PAD");
        if (type.equals("STRING")) {
            assertPassesTheChecksOfItsTable(table, statement);
        } else {
            assertThatThrownBy(() -> table.explainSql(statement))
                    .hasStackTraceContaining("while the PRIMARY KEY column 'code' is " + type);
        }
    }

    @Test
    void anUpdateRefusesWhatSpannerCannotUpdate() {
        assertThatThrownBy(
                        () ->
                                rowLevelTable("twice AS total * 2, " + KEYED, "")
                                        .explainSql("UPDATE records SET total = 1, twice = 7"))
                .hasStackTraceContaining("cannot assign the column 'twice', which is not a");
        assertThatThrownBy(
                        () -> rowLevelTable(KEYED, "").explainSql("UPDATE records SET id = id + 1"))
                .hasStackTraceContaining("cannot assign the PRIMARY KEY column 'id'");
        assertThatThrownBy(
                        () ->
                                rowLevelTable(KEYED, ", 'generated-columns'='total'")
                                        .explainSql("UPDATE records SET total = 1"))
                .hasStackTraceContaining("cannot assign the column 'total', which Spanner");
        assertThatThrownBy(
                        () ->
                                rowLevelTable(KEYED, ", 'generated-columns'='tenant'")
                                        .explainSql("UPDATE records SET total = 1"))
                .hasStackTraceContaining("PRIMARY KEY column 'tenant' is generated");
        assertPassesTheChecksOfItsTable(
                rowLevelTable(KEYED, ", 'generated-columns'='tenant'"),
                "DELETE FROM records WHERE total = 1 OR total = 2");
    }
}
