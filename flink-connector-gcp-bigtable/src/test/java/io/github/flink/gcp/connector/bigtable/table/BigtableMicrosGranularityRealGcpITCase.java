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
import org.apache.flink.table.api.TableEnvironment;

import com.google.bigtable.admin.v2.Instance;
import com.google.bigtable.admin.v2.Table;
import com.google.cloud.bigtable.data.v2.models.Row;
import com.google.cloud.bigtable.data.v2.models.RowCell;
import io.github.flink.gcp.connector.bigtable.AbstractBigtableRealGcpITCase;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The service's answer for microsecond-granularity tables, which only an Enterprise Plus instance
 * can hold (ADR-0149's 2026-12-12 refinement).
 *
 * <p>The emulator cannot give it through the production client: {@code newBuilderForEmulator}
 * rounds every client-generated timestamp to the millisecond whatever the table's granularity. So
 * this class is where the writer clock's microseconds are shown to reach a {@code MICROS} table
 * through both the MutateRows path and the CheckAndMutateRow path, and where an aggregate
 * contribution's millisecond address is shown to be accepted by one.
 *
 * <p>It asks the harness for an instance in the Enterprise Plus edition, whose nodes cost more than
 * the Enterprise ones every other gated class uses; the instance lives only as long as this class
 * runs.
 */
@Tag("gated")
@EnabledIfEnvironmentVariable(named = "BIGTABLE_IT_PROJECT", matches = ".+")
@AbstractBigtableRealGcpITCase.InstanceEdition(Instance.Edition.ENTERPRISE_PLUS)
class BigtableMicrosGranularityRealGcpITCase extends AbstractBigtableRealGcpITCase {

    /**
     * Writer-clock readings per test. They are taken microseconds apart, so for all of them to fall
     * on a whole millisecond they would have to share one aligned microsecond, which a clock of
     * microsecond resolution or finer does not produce.
     */
    private static final int READINGS = 10;

    private static TableEnvironment environment() {
        return TableEnvironment.create(EnvironmentSettings.inStreamingMode());
    }

    private static String options(String tableId, String... keysAndValues) {
        StringBuilder options =
                new StringBuilder("'connector'='bigtable', 'project'='")
                        .append(PROJECT)
                        .append("', 'instance'='")
                        .append(tableDestination(tableId).getInstance())
                        .append("', 'table'='")
                        .append(tableId)
                        .append("'");
        for (int i = 0; i < keysAndValues.length; i += 2) {
            options.append(", '")
                    .append(keysAndValues[i])
                    .append("'='")
                    .append(keysAndValues[i + 1])
                    .append("'");
        }
        return options.toString();
    }

    private static String nullTimestampRows() {
        return IntStream.range(0, READINGS)
                .mapToObj(i -> "('clock-" + i + "', ROW('v'), CAST(NULL AS TIMESTAMP_LTZ(6)))")
                .collect(Collectors.joining(", "));
    }

    private static List<Long> timestamps(TableDestination table, String family, String prefix) {
        return readRows(table).stream()
                .filter(row -> row.getKey().toStringUtf8().startsWith(prefix))
                .flatMap(row -> row.getCells(family).stream())
                .map(RowCell::getTimestamp)
                .collect(Collectors.toList());
    }

    @Test
    void theSinkCreatesAMicrosecondTableAndTheWriterClockKeepsItsMicroseconds() throws Exception {
        String id = "micros-created";
        TableEnvironment env = environment();
        env.getConfig().setLocalTimeZone(java.time.ZoneId.of("UTC"));
        env.executeSql(
                "CREATE TABLE bt (rowkey STRING, cf ROW<q STRING>,"
                        + " ts TIMESTAMP_LTZ(6) METADATA FROM 'timestamp',"
                        + " PRIMARY KEY (rowkey) NOT ENFORCED) WITH ("
                        + options(
                                id,
                                "sink.create-disposition",
                                "create-if-needed",
                                "sink.table-create.gc-rule.max-versions",
                                "1",
                                "sink.table-create.timestamp-granularity",
                                "micros",
                                // Plans the plain INSERT on Flink 2.3 too (ADR-0102).
                                "sink.insert-only-input-mode",
                                "insert-only")
                        + ")");

        long beforeMicros = System.currentTimeMillis() * 1_000L;
        env.executeSql(
                        "INSERT INTO bt VALUES "
                                + nullTimestampRows()
                                + ", ('explicit', ROW('v'),"
                                + " CAST('2023-11-14 22:13:20.123456' AS TIMESTAMP_LTZ(6)))")
                .await();
        long afterMicros = (System.currentTimeMillis() + 1) * 1_000L;

        assertThat(describeTable(id).getGranularity()).isEqualTo(Table.TimestampGranularity.MICROS);
        TableDestination table = tableDestination(id);
        // An explicit sub-millisecond value is stored exactly, with no truncate-to-millis.
        assertThat(timestamps(table, "cf", "explicit")).containsExactly(1_700_000_000_123_456L);
        // The writer clock's readings arrive whole: a MILLIS table would have stored each one's
        // millisecond, so a sub-millisecond part on any of them is the service keeping it.
        assertThat(timestamps(table, "cf", "clock-"))
                .hasSize(READINGS)
                .allSatisfy(micros -> assertThat(micros).isBetween(beforeMicros, afterMicros))
                .anyMatch(micros -> micros % 1_000L != 0);
    }

    @Test
    void insertIfAbsentKeepsTheWriterClockMicrosecondsThroughCheckAndMutate() throws Exception {
        String id = "micros-insert-if-absent";
        TableDestination table = createTable(id, Table.TimestampGranularity.MICROS);
        TableEnvironment env = environment();
        env.executeSql(
                "CREATE TABLE bt (rowkey STRING, cf ROW<q STRING>,"
                        + " ts TIMESTAMP_LTZ(6) METADATA FROM 'timestamp') WITH ("
                        + options(id, "sink.write-mode", "insert-if-absent")
                        + ")");

        env.executeSql("INSERT INTO bt VALUES " + nullTimestampRows()).await();

        assertThat(timestamps(table, FAMILY, "clock-"))
                .hasSize(READINGS)
                .anyMatch(micros -> micros % 1_000L != 0);
    }

    @Test
    void anAggregateContributionIsAddressedByItsMillisecond() throws Exception {
        // The writer clock's millisecond, sent unchanged, is a valid address on a MICROS table
        // too.
        String id = "micros-aggregate";
        TableEnvironment env = environment();
        env.executeSql(
                "CREATE TABLE bt (rowkey STRING, totals ROW<q BIGINT>) WITH ("
                        + options(
                                id,
                                "sink.write-mode",
                                "aggregate",
                                "sink.aggregate.column-family-types",
                                "totals:int64-sum",
                                "sink.create-disposition",
                                "create-if-needed",
                                "sink.table-create.gc-rule.max-versions",
                                "2",
                                "sink.table-create.timestamp-granularity",
                                "micros")
                        + ")");

        env.executeSql("INSERT INTO bt VALUES ('r', ROW(CAST(7 AS BIGINT)))").await();

        assertThat(describeTable(id).getGranularity()).isEqualTo(Table.TimestampGranularity.MICROS);
        Row row = readRows(tableDestination(id)).get(0);
        assertThat(row.getCells("totals", "q"))
                .singleElement()
                .satisfies(cell -> assertThat(cell.getTimestamp() % 1_000L).isZero());
    }
}
