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

import io.github.flink.gcp.connector.testutils.FlinkVersions;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Whether the planner puts a {@code ChangelogNormalize} between an upsert change-stream source and
 * a sink that accepts key-only deletes, which decides whose coordinates a delete carries (#1960).
 *
 * <p>That operator completes a key-only delete from the last row it holds for the key, coordinate
 * columns included. Flink 2.x removes it when the query reads no metadata column, filters nothing
 * and needs no update-before rows, and Flink 2.5 lifts the metadata condition for such a sink;
 * Flink 1.20 always keeps it after an upsert source. The documentation's version split rests on
 * these plans, so a Flink upgrade that changes one fails here first.
 */
class SpannerChangeStreamCoordinatePlanTest {

    private static final String SOURCE =
            "CREATE TABLE order_changes (\n"
                    + "  OrderId BIGINT NOT NULL,\n"
                    + "  Status STRING,\n"
                    + "  commit_ts TIMESTAMP_LTZ(9) NOT NULL,\n"
                    + "  record_sequence STRING NOT NULL,\n"
                    + "  mod_number INT NOT NULL,\n"
                    + "  metadata_commit_ts TIMESTAMP_LTZ(9) METADATA FROM 'commit-timestamp'"
                    + " VIRTUAL,\n"
                    + "  PRIMARY KEY (OrderId) NOT ENFORCED\n"
                    + ") WITH (\n"
                    + "  'connector' = 'spanner',\n"
                    + "  'project' = 'p',\n"
                    + "  'instance' = 'i',\n"
                    + "  'database' = 'd',\n"
                    + "  'table' = 'Orders',\n"
                    + "  'scan.mode' = 'change-stream',\n"
                    + "  'scan.change-stream.name' = 'order_changes',\n"
                    + "  'scan.change-stream.changelog-mode' = 'upsert',\n"
                    + "  'scan.change-stream.commit-timestamp-column' = 'commit_ts',\n"
                    + "  'scan.change-stream.sequence-column' = 'record_sequence',\n"
                    + "  'scan.change-stream.mod-number-column' = 'mod_number'\n"
                    + ")";

    /** A sink that declares its primary key, so it accepts a key-only delete. */
    private static final String SINK =
            "CREATE TABLE replica (\n"
                    + "  OrderId BIGINT NOT NULL,\n"
                    + "  Status STRING,\n"
                    + "  Committed STRING,\n"
                    + "  PRIMARY KEY (OrderId) NOT ENFORCED\n"
                    + ") WITH (\n"
                    + "  'connector' = 'spanner',\n"
                    + "  'project' = 'p',\n"
                    + "  'instance' = 'i',\n"
                    + "  'database' = 'd',\n"
                    + "  'table' = 'Replica',\n"
                    + "  'emulator-endpoint' = 'localhost:1'\n"
                    + ")";

    @Test
    void plansTheDebeziumModeWithCommitMetadataAndSourceWatermark() {
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        env.executeSql(
                """
                CREATE TABLE envelopes (
                    `before` ROW<id BIGINT, name STRING>, `after` ROW<id BIGINT, name STRING>, op STRING,
                    key_id BIGINT, `source` ROW<mod_number INT, `table` STRING>,
                    commit_ts TIMESTAMP_LTZ(3) METADATA FROM 'commit-timestamp' VIRTUAL,
                    WATERMARK FOR commit_ts AS SOURCE_WATERMARK()
                ) WITH (
                    'connector' = 'spanner', 'project' = 'p', 'instance' = 'i', 'database' = 'd',
                    'table' = 'Orders', 'scan.mode' = 'change-stream',
                    'scan.change-stream.name' = 'changes',
                    'scan.change-stream.changelog-mode' = 'debezium'
                )
                """);
        assertThat(
                        env.explainSql(
                                "SELECT e.`before`.name, e.`after`.name, op, key_id, e.`source`.`table`, e.`source`.mod_number, commit_ts FROM envelopes AS e"))
                .contains("envelopes", "commit_ts");
    }

    @Test
    void physicalCoordinateColumnsLetFlink2HandADeleteOnAsItIs() {
        String plan =
                plan(
                        "INSERT INTO replica SELECT OrderId, Status, CONCAT(CAST(commit_ts AS"
                                + " STRING), '/', record_sequence, '/', CAST(mod_number AS"
                                + " STRING)) FROM order_changes");

        if (FlinkVersions.isAtLeast(2, 0)) {
            assertThat(plan).doesNotContain("ChangelogNormalize");
        } else {
            assertThat(plan).contains("ChangelogNormalize");
        }
    }

    @Test
    void theCommitTimestampMetadataColumnKeepsTheNormalizeBeforeFlink25() {
        String plan =
                plan(
                        "INSERT INTO replica SELECT OrderId, Status, CAST(metadata_commit_ts AS"
                                + " STRING) FROM order_changes");

        // Flink 2.5 (FLINK-41803) drops it for a sink that accepts key-only deletes, which then
        // carry their own metadata.
        if (FlinkVersions.isAtLeast(2, 5)) {
            assertThat(plan).doesNotContain("ChangelogNormalize");
        } else {
            assertThat(plan).contains("ChangelogNormalize");
        }
    }

    @Test
    void aFilterOnANonKeyColumnKeepsTheNormalize() {
        // The control on every version: these plans can show the operator.
        String plan =
                plan(
                        "INSERT INTO replica SELECT OrderId, Status, CAST(commit_ts AS STRING)"
                                + " FROM order_changes WHERE Status <> 'x'");

        assertThat(plan).contains("ChangelogNormalize");
    }

    private static String plan(String insert) {
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        env.executeSql(SOURCE);
        env.executeSql(SINK);
        return env.explainSql(insert);
    }
}
