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

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Which statements the planner pushes a limit for, and that Flink keeps its own limit above the
 * scan ({@code docs/adr/0229}). Plans only, in batch and streaming mode alike.
 */
class BigQueryTableLimitPushDownPlanTest {

    private static String scan(boolean batch, String query) {
        TableEnvironment table =
                TableEnvironment.create(
                        batch
                                ? EnvironmentSettings.inBatchMode()
                                : EnvironmentSettings.inStreamingMode());
        String columns = " (id BIGINT, s STRING, r ROW<a BIGINT, b STRING>) WITH (";
        String direct = "'connector' = 'bigquery', 'project' = 'p', 'dataset' = 'd', 'table' = 't'";
        table.executeSql("CREATE TABLE t" + columns + direct + ")");
        table.executeSql(
                "CREATE TABLE restricted"
                        + columns
                        + direct
                        + ", 'scan.row-restriction' = 'id > 0')");
        table.executeSql(
                "CREATE TABLE q"
                        + columns
                        + "'connector' = 'bigquery', 'project' = 'p', 'scan.query' = 'SELECT 1',"
                        + " 'scan.query-location' = 'US')");
        String plan = table.explainSql(query);
        // The optimized physical plan alone: the abstract syntax tree repeats the statement.
        return plan.substring(
                plan.indexOf("== Optimized Physical Plan =="),
                plan.indexOf("== Optimized Execution Plan =="));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "SELECT * FROM t LIMIT 5",
                "SELECT s FROM t LIMIT 5",
                "SELECT t.r.a FROM t LIMIT 5",
                "SELECT UPPER(s) FROM t LIMIT 5",
                "SELECT * FROM restricted LIMIT 5",
                "SELECT * FROM q LIMIT 5",
            })
    void aLimitDirectlyAboveTheScanIsPushedAndKept(String query) {
        for (boolean batch : new boolean[] {true, false}) {
            assertThat(scan(batch, query))
                    .as("batch=%s", batch)
                    .contains("limit=[5]")
                    .contains("Limit(");
        }
    }

    @Test
    void aFilterAboveALimitedSubqueryStaysAboveTheScan() {
        for (boolean batch : new boolean[] {true, false}) {
            assertThat(scan(batch, "SELECT * FROM (SELECT * FROM t LIMIT 5) WHERE id = 1"))
                    .as("batch=%s", batch)
                    .contains("limit=[5]")
                    .contains("where=[")
                    .doesNotContain("filter=[");
        }
    }

    @Test
    void anOffsetIsPushedWithTheFetch() {
        for (boolean batch : new boolean[] {true, false}) {
            assertThat(scan(batch, "SELECT * FROM t LIMIT 5 OFFSET 3"))
                    .as("batch=%s", batch)
                    .contains("limit=[8]");
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                // Every predicate stays a residual, so a filter sits between.
                "SELECT * FROM t WHERE id = 1 LIMIT 5",
                "SELECT * FROM t WHERE s > 'x' LIMIT 5",
                "SELECT * FROM t ORDER BY id LIMIT 5",
                "SELECT s, COUNT(*) FROM t GROUP BY s LIMIT 5",
                "SELECT DISTINCT s FROM t LIMIT 5",
                "SELECT * FROM (SELECT * FROM t UNION ALL SELECT * FROM q) LIMIT 5",
            })
    void aLimitAboveAnotherOperatorIsNotPushed(String query) {
        for (boolean batch : new boolean[] {true, false}) {
            assertThat(scan(batch, query)).as("batch=%s", batch).doesNotContain("limit=[");
        }
    }
}
