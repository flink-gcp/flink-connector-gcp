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

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.utils.FactoryMocks;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.StandardSQLTypeName;
import io.github.flink.gcp.connector.bigquery.source.AbstractBigQuerySourceEmulatorITCase;
import io.github.flink.gcp.connector.bigquery.table.source.BigQueryDynamicSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** The bounded {@code bigquery} table source, planned and executed against the emulator. */
class BigQueryTableSourceITCase extends AbstractBigQuerySourceEmulatorITCase {

    private static final String TABLE = "table_source_people";

    @BeforeAll
    static void seed() throws Exception {
        createTable(
                TABLE,
                Field.newBuilder("id", StandardSQLTypeName.INT64)
                        .setMode(Field.Mode.REQUIRED)
                        .build(),
                Field.newBuilder("name", StandardSQLTypeName.STRING)
                        .setMode(Field.Mode.REQUIRED)
                        .build(),
                Field.newBuilder("alias", StandardSQLTypeName.STRING)
                        .setMode(Field.Mode.REQUIRED)
                        .build(),
                Field.newBuilder("score", StandardSQLTypeName.FLOAT64)
                        .setMode(Field.Mode.REQUIRED)
                        .build());
        insert(
                TABLE,
                "id, name, alias, score",
                "(1, 'Ada', 'analytical', 1.0), "
                        + "(2, 'Grace', 'compiler', 2.0), "
                        + "(3, 'Linus', 'kernel', 3.0)");
    }

    @Test
    void scansProjectedRowsThroughThePlanner() throws Exception {
        TableEnvironment table = tableEnvironment();

        assertThat(rows(table, "SELECT name FROM people WHERE id >= 2 ORDER BY name"))
                .extracting(row -> row.getFieldAs(0).toString())
                .containsExactly("Grace", "Linus");
    }

    @Test
    void countsRowsThroughAnEmptyProjection() throws Exception {
        TableEnvironment table = tableEnvironment();

        assertThat(rows(table, "SELECT COUNT(*) FROM people"))
                .singleElement()
                .satisfies(row -> assertThat((Object) row.getField(0)).isEqualTo(3L));
    }

    @Test
    void appliesStringComparisonThroughTheGeneratedRestrictionAndResidual() throws Exception {
        TableEnvironment table = tableEnvironment();

        assertThat(rows(table, "SELECT id FROM people WHERE alias = 'analytical' ORDER BY id"))
                .extracting(row -> row.getFieldAs(0))
                .containsExactly(1L);
    }

    @Test
    void appliesConjunctionsAndDisjunctionsWithoutChangingResults() throws Exception {
        TableEnvironment table = tableEnvironment();

        assertThat(rows(table, "SELECT id FROM people WHERE id >= 2 AND name = 'Grace'"))
                .extracting(row -> row.getFieldAs(0))
                .containsExactly(2L);
        assertThat(rows(table, "SELECT id FROM people WHERE name = 'Ada' OR id = 3 ORDER BY id"))
                .extracting(row -> row.getFieldAs(0))
                .containsExactly(1L, 3L);
    }

    @Test
    void appliesDoubleComparisonThroughTheGeneratedRestrictionAndResidual() throws Exception {
        TableEnvironment table = tableEnvironment();

        assertThat(rows(table, "SELECT id FROM people WHERE score > 1.5 ORDER BY id"))
                .extracting(row -> row.getFieldAs(0))
                .containsExactly(2L, 3L);
    }

    @Test
    void aLimitedStatementReturnsRowsOfTheUnlimitedScan() throws Exception {
        TableEnvironment table = tableEnvironment();
        List<Row> all = rows(table, "SELECT id, name FROM people");

        assertThat(rows(table, "SELECT id, name FROM people LIMIT 2"))
                .hasSize(2)
                .doesNotHaveDuplicates()
                .isSubsetOf(all);
        // The planner pushes the offset and the fetch together.
        assertThat(rows(table, "SELECT id, name FROM people LIMIT 1 OFFSET 2")).hasSize(1);
        assertThat(rows(table, "SELECT id, name FROM people LIMIT 100"))
                .containsExactlyInAnyOrderElementsOf(all);
    }

    @Test
    void theRuntimeSourceOfALimitedScanEmitsAtMostTheLimit() throws Exception {
        // Run without Flink's own limit above it, which would hide an unbounded read.
        Map<String, String> options = new HashMap<>();
        options.put("connector", "bigquery");
        options.put("project", PROJECT);
        options.put("dataset", DATASET);
        options.put("table", TABLE);
        options.put("emulator-endpoint", grpcEndpoint());
        BigQueryDynamicSource dynamic =
                (BigQueryDynamicSource)
                        FactoryMocks.createTableSource(
                                ResolvedSchema.of(Column.physical("id", DataTypes.BIGINT())),
                                options);
        dynamic.applyLimit(2);
        Source<RowData, ?, ?> source =
                ((SourceProvider)
                                dynamic.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE))
                        .createSource();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        List<Long> ids = new ArrayList<>();
        try (CloseableIterator<Long> rows =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "limited")
                        .map(row -> row.getLong(0))
                        .returns(Types.LONG)
                        .executeAndCollect()) {
            rows.forEachRemaining(ids::add);
        }

        assertThat(ids).hasSize(2).doesNotHaveDuplicates();
    }

    private static TableEnvironment tableEnvironment() {
        TableEnvironment table =
                TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        table.getConfig().set("parallelism.default", "1");
        table.executeSql(
                "CREATE TABLE people (id BIGINT, name STRING, alias STRING, score DOUBLE) "
                        + TableDdl.withOptions(
                                PROJECT,
                                DATASET,
                                TABLE,
                                new String[] {"emulator-endpoint", grpcEndpoint()}));
        return table;
    }

    private static List<Row> rows(TableEnvironment table, String sql) throws Exception {
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> iterator = table.executeSql(sql).collect()) {
            iterator.forEachRemaining(rows::add);
        }
        return rows;
    }
}
