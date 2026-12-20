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

import org.apache.flink.streaming.api.lineage.LineageDataset;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.factories.utils.FactoryMocks;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;
import org.apache.flink.table.types.DataType;

import io.github.flink.gcp.connector.base.lineage.PhysicalResourceFacet;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;
import io.github.flink.gcp.connector.bigtable.source.readrows.BigtableScanSource;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code materialized-view-id} option: a source reads the view instead of {@code table}, the
 * other surfaces refuse it, and the columns are held to what a view's cells encode.
 *
 * <p>Assertions match the stack rather than the message: {@code FactoryUtil} wraps what the factory
 * throws and lists every option of the {@code WITH} clause, so each needle is a sentence the
 * factory writes with the refused key inside it.
 */
class BigtableMaterializedViewTableTest {

    private static final ResolvedSchema SCHEMA =
            schema(DataTypes.BYTES(), DataTypes.ROW(DataTypes.FIELD("total", DataTypes.BIGINT())));

    private static ResolvedSchema schema(DataType rowKey, DataType family) {
        return ResolvedSchema.of(
                Column.physical("rowkey", rowKey), Column.physical("default", family));
    }

    private static Map<String, String> viewOptions() {
        Map<String, String> options = new HashMap<>();
        options.put("connector", BigtableDynamicTableFactory.IDENTIFIER);
        options.put("project", "my-project");
        options.put("instance", "my-instance");
        options.put("materialized-view-id", "totals");
        return options;
    }

    private static BigtableScanSource<?> built(ResolvedSchema schema, Map<String, String> options) {
        options.put("emulator-endpoint", "localhost:1");
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) FactoryMocks.createTableSource(schema, options))
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        return (BigtableScanSource<?>) provider.createSource();
    }

    @Test
    void aSourceReadsTheViewInsteadOfATable() {
        BigtableScanSource<?> source = built(SCHEMA, viewOptions());

        assertThat(source.getConfig().getTarget())
                .isEqualTo(
                        BigtableReadTarget.materializedView("my-project", "my-instance", "totals"));
        // A Table source names its logical table; the facet names the view.
        List<LineageDataset> datasets = source.getLineageVertex().datasets();
        assertThat(datasets).hasSize(1);
        assertThat(datasets.get(0).namespace()).isEqualTo("bigtable://my-project/my-instance");
        assertThat(((PhysicalResourceFacet) datasets.get(0).facets().get("gcp")).resources())
                .singleElement()
                .satisfies(
                        resource -> {
                            assertThat(resource.kind()).isEqualTo("bigtable-materialized-view");
                            assertThat(resource.name()).isEqualTo("materializedViews/totals");
                        });
    }

    @Test
    void refusesTheViewBesideATable() {
        Map<String, String> options = viewOptions();
        options.put("table", "events");

        assertThatThrownBy(() -> FactoryMocks.createTableSource(SCHEMA, options))
                .hasStackTraceContaining(
                        "Option 'materialized-view-id' cannot be used with 'table': a materialized"
                                + " view belongs to its instance");
    }

    @Test
    void refusesTheViewBesideAnAuthorizedView() {
        Map<String, String> options = viewOptions();
        options.put("authorized-view-id", "v");

        assertThatThrownBy(() -> FactoryMocks.createTableSource(SCHEMA, options))
                .hasStackTraceContaining(
                        "Option 'materialized-view-id' cannot be used with 'authorized-view-id'");
    }

    @Test
    void refusesTheViewOnATableThatIsWrittenTo() {
        Map<String, String> options = viewOptions();
        options.put("table", "events");

        assertThatThrownBy(() -> FactoryMocks.createTableSink(SCHEMA, options))
                .hasStackTraceContaining(
                        "Option 'materialized-view-id' cannot be used on a table that is written"
                                + " to: a materialized view is read-only.");
    }

    @Test
    void refusesTheViewOnAChangeStreamTable() {
        Map<String, String> options = viewOptions();
        options.put("scan.mode", "change-stream");

        assertThatThrownBy(() -> FactoryMocks.createTableSource(SCHEMA, options))
                .hasStackTraceContaining(
                        "Options 'materialized-view-id' are not valid when 'scan.mode' ="
                                + " 'change-stream'");
    }

    @Test
    void stillRequiresATableWithoutAView() {
        Map<String, String> options = viewOptions();
        options.remove("materialized-view-id");

        assertThatThrownBy(() -> FactoryMocks.createTableSource(SCHEMA, options))
                .hasStackTraceContaining("Missing required options are:\n\ntable");
        assertThatThrownBy(() -> FactoryMocks.createTableSink(SCHEMA, options))
                .hasStackTraceContaining("Missing required options are:\n\ntable");
        options.put("scan.mode", "change-stream");
        assertThatThrownBy(() -> FactoryMocks.createTableSource(SCHEMA, options))
                .hasStackTraceContaining("Missing required options are:\n\ntable");
    }

    @Test
    void namesTheOptionWhenItsValueIsNotAPathComponent() {
        Map<String, String> options = viewOptions();
        options.put("materialized-view-id", "a/b");

        assertThatThrownBy(() -> FactoryMocks.createTableSource(SCHEMA, options))
                .hasStackTraceContaining("Option 'materialized-view-id' is invalid:")
                .hasStackTraceContaining("materializedViewId must not contain '/': 'a/b'");
    }

    @Test
    void acceptsTheTypesAViewsCellsEncode() {
        ResolvedSchema schema =
                schema(
                        DataTypes.STRING(),
                        DataTypes.ROW(
                                DataTypes.FIELD("flag", DataTypes.BOOLEAN()),
                                DataTypes.FIELD("total", DataTypes.BIGINT()),
                                DataTypes.FIELD("mean", DataTypes.DOUBLE()),
                                DataTypes.FIELD("name", DataTypes.STRING()),
                                DataTypes.FIELD("code", DataTypes.CHAR(2)),
                                DataTypes.FIELD("sketch", DataTypes.BYTES())));

        assertThatCode(() -> FactoryMocks.createTableSource(schema, viewOptions()))
                .doesNotThrowAnyException();
        assertThatCode(
                        () ->
                                FactoryMocks.createTableSource(
                                        schema(
                                                DataTypes.BYTES(),
                                                DataTypes.MAP(
                                                        DataTypes.BYTES(), DataTypes.BIGINT())),
                                        viewOptions()))
                .doesNotThrowAnyException();
    }

    @Test
    void refusesAColumnWhoseTypeAViewsCellsDoNotEncode() {
        for (DataType type :
                new DataType[] {
                    DataTypes.TIMESTAMP(3),
                    DataTypes.TIMESTAMP_LTZ(3),
                    DataTypes.DATE(),
                    DataTypes.TIME(),
                    DataTypes.INT(),
                    DataTypes.FLOAT(),
                    DataTypes.DECIMAL(10, 2)
                }) {
            ResolvedSchema qualifier =
                    schema(DataTypes.BYTES(), DataTypes.ROW(DataTypes.FIELD("at", type)));
            assertThatThrownBy(() -> FactoryMocks.createTableSource(qualifier, viewOptions()))
                    .as("%s", type)
                    .hasStackTraceContaining(
                            "so the column 'default.at' cannot be "
                                    + type.getLogicalType().asSummaryString());
            ResolvedSchema map = schema(DataTypes.BYTES(), DataTypes.MAP(DataTypes.STRING(), type));
            assertThatThrownBy(() -> FactoryMocks.createTableSource(map, viewOptions()))
                    .as("map of %s", type)
                    .hasStackTraceContaining(
                            "so the column 'default' cannot be "
                                    + type.getLogicalType().asSummaryString());
        }
        // The same declarations stay legal on a table, whose cells this connector encodes.
        Map<String, String> table = viewOptions();
        table.remove("materialized-view-id");
        table.put("table", "events");
        assertThatCode(
                        () ->
                                FactoryMocks.createTableSource(
                                        schema(
                                                DataTypes.BYTES(),
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "at", DataTypes.TIMESTAMP(3)))),
                                        table))
                .doesNotThrowAnyException();
    }

    @Test
    void refusesARowKeyThatIsNotBytesOrAString() {
        ResolvedSchema schema =
                schema(DataTypes.BIGINT(), DataTypes.ROW(DataTypes.FIELD("n", DataTypes.BIGINT())));

        assertThatThrownBy(() -> FactoryMocks.createTableSource(schema, viewOptions()))
                .hasStackTraceContaining("so the row-key column 'rowkey' cannot be BIGINT");
    }
}
