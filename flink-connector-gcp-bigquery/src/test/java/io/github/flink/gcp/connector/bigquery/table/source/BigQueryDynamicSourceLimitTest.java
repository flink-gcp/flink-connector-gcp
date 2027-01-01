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

package io.github.flink.gcp.connector.bigquery.table.source;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;

import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.source.BigQueryStorageReadSource;
import io.github.flink.gcp.connector.bigquery.source.reader.BigQuerySplitReader;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What a limit the planner applies makes the scan ask for ({@code docs/adr/0229}). */
class BigQueryDynamicSourceLimitTest {

    private static BigQueryDynamicSource source() {
        return source(7, 3);
    }

    private static BigQueryDynamicSource source(int maxStreams, int preferredMinStreams) {
        return BigQueryDynamicSource.builder()
                .physicalDataType(
                        DataTypes.ROW(
                                DataTypes.FIELD("id", DataTypes.BIGINT()),
                                DataTypes.FIELD("name", DataTypes.STRING())))
                .table(TableDestination.of("p", "d", "t"))
                .parentProject("p")
                .lineageTableName("catalog.db.input")
                .emulatorEndpoint("localhost:1")
                .rowRestriction("id > 0")
                .maxStreamCount(maxStreams)
                .preferredMinStreamCount(preferredMinStreams)
                .build();
    }

    @SuppressWarnings("unchecked")
    private static BigQueryStorageReadSource<RowData> scan(BigQueryDynamicSource source) {
        return (BigQueryStorageReadSource<RowData>)
                ((SourceProvider)
                                source.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE))
                        .createSource();
    }

    private static void assertReads(
            BigQueryDynamicSource source, long rowsPerStream, int max, int preferredMin) {
        BigQueryStorageReadSource<RowData> scan = scan(source);

        assertThat(scan.getStreamRowLimit()).isEqualTo(rowsPerStream);
        assertThat(scan.getConfig().getMaxStreamCount()).isEqualTo(max);
        assertThat(scan.getConfig().getPreferredMinStreamCount()).isEqualTo(preferredMin);
        assertThat(scan.getConfig().getRowRestriction()).contains("id > 0");
        assertThat(scan.getLineageVertex().datasets())
                .singleElement()
                .satisfies(dataset -> assertThat(dataset.name()).isEqualTo("catalog.db.input"));
    }

    @Test
    void aScanWithoutALimitReadsEveryStreamToItsEnd() {
        assertReads(source(), BigQuerySplitReader.NO_STREAM_ROW_LIMIT, 7, 3);
    }

    @Test
    void aLimitUpToTheBoundaryReadsOneStream() {
        long boundary = 100_000L;
        BigQueryDynamicSource source = source();
        source.applyLimit(boundary);

        assertReads(source, boundary, 1, 0);
        assertReads((BigQueryDynamicSource) source.copy(), boundary, 1, 0);
    }

    @Test
    void aLargerLimitKeepsTheScansStreamsAndBoundsEach() {
        long larger = 100_001L;
        BigQueryDynamicSource source = source();
        source.applyLimit(larger);

        assertReads(source, larger, 7, 3);
    }

    @Test
    void aLimitDoesNotHideStreamCountsTheScanRefuses() {
        BigQueryDynamicSource negative = source(-1, 0);
        negative.applyLimit(5);
        BigQueryDynamicSource crossed = source(2, 3);
        crossed.applyLimit(5);

        assertThatThrownBy(() -> scan(negative))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("'scan.max-stream-count' is invalid");
        assertThatThrownBy(() -> scan(crossed))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("preferredMinStreamCount must be at most maxStreamCount");
    }

    @Test
    void aLimitBesideAPushedFilterIsDropped() {
        // The planner never pushes both: a limit beside a necessary condition could stop before a
        // row Flink's residual keeps.
        BigQueryDynamicSource source = source();
        source.applyFilters(
                Collections.singletonList(
                        CallExpression.permanent(
                                BuiltInFunctionDefinitions.GREATER_THAN,
                                Arrays.asList(
                                        new FieldReferenceExpression(
                                                "id", DataTypes.BIGINT(), 0, 0),
                                        new ValueLiteralExpression(5L)),
                                DataTypes.BOOLEAN())));
        source.applyLimit(5);

        assertReads(source, BigQuerySplitReader.NO_STREAM_ROW_LIMIT, 7, 3);
    }
}
