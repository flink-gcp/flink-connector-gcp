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

package io.github.flink.gcp.connector.docs;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.internal.TableEnvironmentInternal;
import org.apache.flink.table.operations.Operation;
import org.apache.flink.table.operations.SinkModifyOperation;
import org.apache.flink.table.operations.ddl.CreateTableOperation;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Holds the planner behavior that the Table connector page's "Writing selected-cell changes to
 * Kafka" section rests on (#2557): the planner puts a {@code ChangelogNormalize} in front of both
 * documented Kafka sinks, so a delete carries the deleted row's commit time and the delete of a key
 * the job has not seen is dropped, and the operator hands the Debezium sink the old row of every
 * update, which it writes as the {@code d} record before the {@code c}.
 *
 * <p>The causes differ by sink. {@code upsert-kafka} declares no key-only deletes, so a Kafka
 * connector release that declared them would let Flink 2.x drop the operator there. The {@code
 * debezium-json} sink takes its changelog mode from the format, which asks for the old row of every
 * update, and only this operator produces it from an upsert source; a format release that stopped
 * asking would change the operator's output mode. On Flink 1.20 the operator follows every upsert
 * source whatever the sink, so only the output modes can fail there.
 */
class BigtableSelectedCellKafkaPlanTest {

    private static final String FILE = "flink/BigtableTableReference.sql";

    /** A sink that declares its primary key, so it accepts a key-only delete. */
    private static final String KEY_ONLY_DELETE_SINK =
            "CREATE TABLE replica (\n"
                    + "  rowkey STRING,\n"
                    + "  cf ROW<name STRING>,\n"
                    + "  PRIMARY KEY (rowkey) NOT ENFORCED\n"
                    + ") WITH (\n"
                    + "  'connector' = 'bigtable',\n"
                    + "  'project' = 'my-project',\n"
                    + "  'instance' = 'my-instance',\n"
                    + "  'table' = 'replica',\n"
                    + "  'emulator-endpoint' = 'localhost:1'\n"
                    + ")";

    @Test
    void bothDocumentedKafkaSinksReceiveNormalizedRows() {
        TableEnvironmentInternal table =
                (TableEnvironmentInternal)
                        TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        // Classified by the parser, and only CREATE TABLE is executed, so no statement in either
        // region can submit a job against the documented source.
        Map<String, Operation> inserts = new LinkedHashMap<>();
        for (String tag : List.of("selected-cell-commit-columns", "selected-cell-kafka")) {
            for (String statement : DocumentationSqlPlanTest.flinkRegionStatements(FILE, tag)) {
                List<Operation> operations = table.getParser().parse(statement);
                assertThat(operations).as(statement).hasSize(1);
                Operation operation = operations.get(0);
                if (operation instanceof SinkModifyOperation) {
                    String sink =
                            ((SinkModifyOperation) operation)
                                    .getContextResolvedTable()
                                    .getIdentifier()
                                    .getObjectName();
                    assertThat(inserts.put(sink, operation))
                            .as("a second INSERT into %s", sink)
                            .isNull();
                } else {
                    assertThat(operation).as(statement).isInstanceOf(CreateTableOperation.class);
                    table.executeInternal(operation);
                }
            }
        }
        table.executeSql(KEY_ONLY_DELETE_SINK);

        // The control, through the same source and environment: on Flink 2.x a sink that accepts
        // key-only deletes gets no operator, so the one below comes from the Kafka sinks rather
        // than from the source or its DDL.
        String control =
                table.explainSql(
                        "INSERT INTO replica SELECT profile_id, ROW(name) FROM profile_changes");
        String version = DataTypes.class.getPackage().getImplementationVersion();
        assertThat(version).as("the Flink version on the classpath").isNotNull();
        if (version.startsWith("1.")) {
            assertThat(control).contains("ChangelogNormalize");
        } else {
            assertThat(control).doesNotContain("ChangelogNormalize");
        }

        assertThat(inserts.keySet())
                .as("the sinks of the selected-cell-kafka region")
                .containsExactly("profile_latest", "profile_changelog");
        assertThat(plan(table, inserts.get("profile_latest")))
                .contains("ChangelogNormalize(key=[profile_id], changelogMode=[I,UA,D])");
        assertThat(plan(table, inserts.get("profile_changelog")))
                .contains("ChangelogNormalize(key=[profile_id], changelogMode=[I,UB,UA,D])");
    }

    private static String plan(TableEnvironmentInternal table, Operation insert) {
        return table.explainInternal(List.of(insert), ExplainDetail.CHANGELOG_MODE);
    }
}
