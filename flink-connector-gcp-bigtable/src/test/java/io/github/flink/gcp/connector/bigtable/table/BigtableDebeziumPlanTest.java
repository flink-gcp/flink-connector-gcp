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

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.TableEnvironment;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A Debezium table is an insert-only log whatever its input: the planner sees only inserts and so
 * adds no {@code ChangelogNormalize}, which would otherwise hold state per key and rewrite the
 * selected-cell input's updates and deletes. Not an ITCase: the plan is built before any client is
 * opened.
 */
class BigtableDebeziumPlanTest {

    private static final String COMMON_OPTIONS =
            "  'connector' = 'bigtable',\n"
                    + "  'project' = 'my-project',\n"
                    + "  'instance' = 'my-instance',\n"
                    + "  'table' = 'profiles',\n"
                    + "  'scan.mode' = 'change-stream',\n"
                    + "  'scan.app-profile-id' = 'single-cluster-profile',\n"
                    + "  'scan.change-stream.changelog-mode' = 'debezium',\n";

    @Test
    void theEnvelopeInputPlansAsAnInsertOnlySource() {
        String plan =
                plan(
                        "CREATE TABLE mutations (\n"
                                + "  `before` ROW<row_key BYTES, entries ARRAY<ROW<entry_index"
                                + " INT, kind STRING, family STRING, qualifier ROW<value_type"
                                + " STRING, bytes_value BYTES, long_value BIGINT>, `timestamp`"
                                + " ROW<value_type STRING, bytes_value BYTES, long_value BIGINT>,"
                                + " `value` ROW<value_type STRING, bytes_value BYTES, long_value"
                                + " BIGINT>, delete_range ROW<start_bound STRING, start_micros"
                                + " BIGINT, end_bound STRING, end_micros BIGINT>>>>,\n"
                                + "  `after` ROW<row_key BYTES, entries ARRAY<ROW<entry_index"
                                + " INT, kind STRING, family STRING, qualifier ROW<value_type"
                                + " STRING, bytes_value BYTES, long_value BIGINT>, `timestamp`"
                                + " ROW<value_type STRING, bytes_value BYTES, long_value BIGINT>,"
                                + " `value` ROW<value_type STRING, bytes_value BYTES, long_value"
                                + " BIGINT>, delete_range ROW<start_bound STRING, start_micros"
                                + " BIGINT, end_bound STRING, end_micros BIGINT>>>>,\n"
                                + "  op STRING,\n"
                                + "  `source` ROW<ts_ns BIGINT, tie_breaker INT>\n"
                                + ") WITH (\n"
                                + COMMON_OPTIONS
                                + "  'scan.change-stream.debezium.input-mode' = 'envelope'\n"
                                + ")",
                        "SELECT op, `source`.ts_ns FROM mutations");

        assertThat(plan).contains("changelogMode=[I]").doesNotContain("ChangelogNormalize");
    }

    @Test
    void theSelectedCellInputPlansAsAnInsertOnlySource() {
        String plan =
                plan(
                        "CREATE TABLE profiles (\n"
                                + "  key_profile_id STRING,\n"
                                + "  `before` ROW<profile_id STRING, name STRING>,\n"
                                + "  `after` ROW<profile_id STRING, name STRING>,\n"
                                + "  op STRING\n"
                                + ") WITH (\n"
                                + COMMON_OPTIONS
                                + "  'scan.change-stream.debezium.input-mode' = 'selected-cell',\n"
                                + "  'scan.change-stream.selected-cell.family' = 'state',\n"
                                + "  'scan.change-stream.selected-cell.qualifier-base64' ="
                                + " 'Y3VycmVudA==',\n"
                                + "  'scan.change-stream.selected-cell.source-cluster-id' ="
                                + " 'cluster-a',\n"
                                + "  'value.format' = 'json'\n"
                                + ")",
                        "SELECT key_profile_id, op, `after`.name FROM profiles");

        assertThat(plan).contains("changelogMode=[I]").doesNotContain("ChangelogNormalize");
        assertThat(plan).doesNotContain("changelogMode=[I,UA");
    }

    private static String plan(String ddl, String query) {
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        env.executeSql(ddl);
        return env.explainSql(query, ExplainDetail.CHANGELOG_MODE);
    }
}
