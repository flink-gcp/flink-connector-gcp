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

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import io.github.flink.gcp.connector.bigquery.sink.cdc.DebeziumBigtableCdcSequenceNumberProvider;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The BigQuery {@code bigtable} Debezium profile must give a commit timestamp and tie breaker the
 * sequence the documented native selected-cell SQL gives the same coordinates. The expression is
 * read from the rendered SQL resource itself and evaluated by Flink, so neither side can drift
 * without this test noticing.
 */
class BigtableDebeziumSequenceSqlTest {

    private static final DateTimeFormatter LITERAL =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSSSSS");

    private static final List<Instant> COMMITS =
            Arrays.asList(
                    Instant.parse("1970-01-01T00:00:00Z"),
                    Instant.parse("2026-12-20T01:02:03.123456789Z"),
                    Instant.parse("2026-12-20T01:02:59.999999999Z"),
                    Instant.parse("2038-01-19T03:14:08.000000001Z"),
                    Instant.parse("2200-06-30T23:59:59.5Z"));

    private static final List<Integer> TIE_BREAKERS =
            Arrays.asList(Integer.MIN_VALUE, -1, 0, 1, Integer.MAX_VALUE);

    @ParameterizedTest
    @ValueSource(strings = {"UTC", "Asia/Kolkata"})
    void theProfileMatchesTheNativeSqlExpression(String zone) throws Exception {
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        env.getConfig().set("table.local-time-zone", zone);
        StringBuilder values = new StringBuilder();
        Map<Integer, String> expected = new LinkedHashMap<>();
        DebeziumBigtableCdcSequenceNumberProvider provider =
                new DebeziumBigtableCdcSequenceNumberProvider();
        int id = 0;
        for (Instant commit : COMMITS) {
            for (int tieBreaker : TIE_BREAKERS) {
                if (id > 0) {
                    values.append(",\n");
                }
                values.append(
                        String.format(
                                "(%d, CAST(TIMESTAMP '%s' AS TIMESTAMP_LTZ(9)), CAST(%d AS INT))",
                                id,
                                LITERAL.format(LocalDateTime.ofInstant(commit, ZoneId.of(zone))),
                                tieBreaker));
                Map<String, String> source = new HashMap<>();
                source.put("connector", "bigtable");
                source.put(
                        "ts_ns",
                        Long.toString(commit.getEpochSecond() * 1_000_000_000L + commit.getNano()));
                source.put("tie_breaker", Integer.toString(tieBreaker));
                expected.put(id, provider.getSequenceNumber(source));
                id++;
            }
        }

        TableResult result =
                env.executeSql(
                        "SELECT id, "
                                + documentedSequenceExpression()
                                + " FROM (VALUES "
                                + values
                                + ") AS t(id, commit_ts, tie_breaker)");
        Map<Integer, String> actual = new LinkedHashMap<>();
        try (CloseableIterator<Row> rows = result.collect()) {
            while (rows.hasNext()) {
                Row row = rows.next();
                actual.put((Integer) row.getField(0), (String) row.getField(1));
            }
        }

        assertThat(actual).isEqualTo(expected);
    }

    /** The {@code CONCAT_WS} call of the documented selected-cell to BigQuery example. */
    private static String documentedSequenceExpression() throws Exception {
        String sql =
                Files.readString(
                        repositoryRoot()
                                .resolve(
                                        "flink-connector-gcp-docs-validation/src/test/resources"
                                                + "/sql-snippets/BigtableExamples.sql"));
        int region = sql.indexOf("-- tag::selected-cell-bigquery-cdc[]");
        int start = sql.indexOf("CONCAT_WS('/',", region);
        assertThat(region).isNotNegative();
        assertThat(start).isGreaterThan(region);
        int depth = 0;
        for (int i = start; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')' && --depth == 0) {
                return sql.substring(start, i + 1);
            }
        }
        throw new AssertionError("The documented sequence expression is not closed");
    }

    private static Path repositoryRoot() {
        Path candidate = Path.of("").toAbsolutePath();
        while (candidate != null) {
            if (Files.isRegularFile(candidate.resolve("docs/hugo.toml"))
                    && Files.isRegularFile(candidate.resolve("pom.xml"))) {
                return candidate;
            }
            candidate = candidate.getParent();
        }
        throw new AssertionError("Could not locate the repository root from " + Path.of(""));
    }
}
