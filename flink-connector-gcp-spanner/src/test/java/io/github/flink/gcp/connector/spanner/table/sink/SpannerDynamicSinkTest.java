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

package io.github.flink.gcp.connector.spanner.table.sink;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.RowLevelModificationScanContext;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.factories.utils.FactoryMocks;
import org.apache.flink.table.runtime.connector.sink.SinkRuntimeProviderContext;
import org.apache.flink.types.RowKind;

import io.github.flink.gcp.connector.base.lineage.internal.TableLineageSink;
import io.github.flink.gcp.connector.spanner.sink.SpannerMutationsSink;
import io.github.flink.gcp.connector.spanner.sink.serializer.SingleTableSerializationSchema;
import io.github.flink.gcp.connector.spanner.table.ScannedTables;
import io.github.flink.gcp.connector.spanner.table.SpannerTableLineage;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SpannerDynamicSinkTest {

    private static final ResolvedSchema SCHEMA =
            ResolvedSchema.of(
                    Column.physical("id", DataTypes.BIGINT().notNull()),
                    Column.physical("name", DataTypes.STRING()));

    private static Map<String, String> options() {
        Map<String, String> options = new HashMap<>();
        options.put("connector", "spanner");
        options.put("project", "project");
        options.put("instance", "instance");
        options.put("database", "database");
        options.put("table", "people");
        return options;
    }

    private static DynamicTableSink sink(boolean primaryKey) {
        return sink(primaryKey, options());
    }

    private static DynamicTableSink sink(boolean primaryKey, Map<String, String> options) {
        ResolvedSchema schema = SCHEMA;
        if (primaryKey) {
            schema =
                    new ResolvedSchema(
                            SCHEMA.getColumns(),
                            Collections.emptyList(),
                            UniqueConstraint.primaryKey("pk", Arrays.asList("id")));
        }
        return FactoryMocks.createTableSink(schema, options);
    }

    @Test
    void noPrimaryKeyIsAppendOnly() {
        assertThat(sink(false).getChangelogMode(ChangelogMode.all()))
                .isEqualTo(ChangelogMode.insertOnly());
    }

    @Test
    void aPrimaryKeyAcceptsUpsertsButKeepsInsertOnlyInputsAppendOnly() {
        ChangelogMode upsert = sink(true).getChangelogMode(ChangelogMode.all());

        assertThat(upsert).isEqualTo(CrossVersionChangelogMode.upsert());
        assertThat(upsert.getContainedKinds())
                .containsExactlyInAnyOrder(RowKind.INSERT, RowKind.UPDATE_AFTER, RowKind.DELETE);
        assertThat(sink(true).getChangelogMode(ChangelogMode.insertOnly()))
                .isEqualTo(ChangelogMode.insertOnly());
    }

    @Test
    void theSinksSerializerDeclaresItsTableSoTheWriterReadsThatTableAlone() {
        DynamicTableSink sink = sink(true);

        Sink<?> runtime =
                ((SinkV2Provider)
                                sink.getSinkRuntimeProvider(new SinkRuntimeProviderContext(false)))
                        .createSink();
        if (runtime instanceof TableLineageSink) {
            runtime = ((TableLineageSink<?>) runtime).delegate();
        }

        assertThat(
                        SingleTableSerializationSchema.tableOf(
                                ((SpannerMutationsSink<?>) runtime).getConfig().getSerializer()))
                .isEqualTo("people");
    }

    /** The planner copies a sink, and a copy that lost the statement would write whole rows. */
    @Test
    void aCopyKeepsTheRowLevelStatement() {
        // A missing key file ends the metadata read that follows, before a request.
        Map<String, String> options = options();
        options.put("service-account-key-file", "/no/such/key.json");
        RowLevelModificationScanContext scanned =
                ScannedTables.after(
                        null,
                        SpannerTableLineage.from(
                                FactoryMocks.IDENTIFIER.asSummaryString(),
                                Configuration.fromMap(options)),
                        null);
        SpannerDynamicSink delete = (SpannerDynamicSink) sink(true, options);
        assertThatThrownBy(() -> delete.applyRowLevelDelete(scanned))
                .hasStackTraceContaining("service-account key file");
        SpannerDynamicSink update = (SpannerDynamicSink) sink(true, options);
        List<Column> assigned = List.of(SCHEMA.getColumn("name").orElseThrow());
        assertThatThrownBy(() -> update.applyRowLevelUpdate(assigned, scanned))
                .hasStackTraceContaining("service-account key file");

        assertThat(delete.copy()).isEqualTo(delete).hasSameHashCodeAs(delete);
        assertThat(update.copy()).isEqualTo(update).hasSameHashCodeAs(update);
        assertThat(delete).isNotEqualTo(update).isNotEqualTo(sink(true, options));
    }

    /** Flink passes one context, which the source of another connector can keep or replace. */
    @Test
    void aStatementWhoseScansAreNotKnownIsRefused() {
        SpannerDynamicSink sink = (SpannerDynamicSink) sink(true);
        RowLevelModificationScanContext foreign = new RowLevelModificationScanContext() {};
        RowLevelModificationScanContext kept =
                ScannedTables.after(
                        foreign,
                        SpannerTableLineage.from(
                                FactoryMocks.IDENTIFIER.asSummaryString(),
                                Configuration.fromMap(options())),
                        null);

        // A scan of another Spanner table can follow a source that dropped the information.
        RowLevelModificationScanContext incomplete =
                ScannedTables.after(
                        null,
                        SpannerTableLineage.from("other", Configuration.fromMap(options())),
                        null);

        assertThat(kept).isSameAs(foreign);
        for (RowLevelModificationScanContext context : Arrays.asList(kept, incomplete, null)) {
            assertThatThrownBy(() -> sink.applyRowLevelDelete(context))
                    .hasMessageContaining("cannot tell which table it reads");
            assertThatThrownBy(() -> sink.applyRowLevelUpdate(List.of(), context))
                    .hasMessageContaining("cannot tell which table it reads");
        }
    }

    @Test
    void aTruncationReadsTheConfiguredKeyFile() {
        Map<String, String> options = options();
        options.put("service-account-key-file", "/no/such/key.json");
        SpannerDynamicSink sink =
                (SpannerDynamicSink) FactoryMocks.createTableSink(SCHEMA, options);

        assertThatThrownBy(sink::executeTruncation)
                .hasStackTraceContaining("service-account key file");
    }
}
