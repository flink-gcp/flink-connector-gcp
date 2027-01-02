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

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.table.data.RowData;
import org.apache.flink.types.RowKind;

import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.Mutation;
import io.github.flink.gcp.connector.spanner.sink.serializer.SingleTableSerializationSchema;
import io.github.flink.gcp.connector.spanner.table.SpannerTableSchemaConverter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Serializes the rows of a row-level {@code DELETE} or {@code UPDATE}.
 *
 * <p>Such a row does not have the table's layout, which {@link RowDataSerializationSchema} reads:
 * it holds the columns the sink asked the planner for, here the primary key in its declared order
 * and then the updated columns.
 *
 * <p>An update is Spanner's {@code update} and not {@code insertOrUpdate}: a row another writer
 * deleted after the scan must not come back with only the columns written here, and the columns the
 * statement does not assign must keep what another writer stored in them.
 */
@Internal
final class RowLevelSerializationSchema implements SingleTableSerializationSchema<RowData> {

    private static final long serialVersionUID = 1L;

    private final String table;
    private final List<SpannerTableSchemaConverter.Column> keyColumns;
    private final List<SpannerTableSchemaConverter.Column> updatedColumns;

    /**
     * Creates the serializer.
     *
     * @param table the table to write to
     * @param keyColumns the primary-key columns, in the order the rows carry them
     * @param updatedColumns the updated columns, in the order the rows carry them after the key;
     *     empty for a {@code DELETE}
     */
    RowLevelSerializationSchema(
            String table,
            List<SpannerTableSchemaConverter.Column> keyColumns,
            List<SpannerTableSchemaConverter.Column> updatedColumns) {
        this.table = table;
        this.keyColumns = new ArrayList<>(keyColumns);
        this.updatedColumns = new ArrayList<>(updatedColumns);
    }

    @Override
    public String table() {
        return table;
    }

    @Override
    public Mutation serialize(RowData row, SinkWriter.Context context) throws IOException {
        RowKind expected = updatedColumns.isEmpty() ? RowKind.DELETE : RowKind.UPDATE_AFTER;
        if (row.getRowKind() != expected) {
            throw new IOException(
                    "A row-level statement hands the Spanner table sink "
                            + expected
                            + " rows only, but it received "
                            + row.getRowKind()
                            + ".");
        }
        return updatedColumns.isEmpty() ? delete(row) : update(row);
    }

    private Mutation delete(RowData row) {
        Key.Builder key = Key.newBuilder();
        for (int i = 0; i < keyColumns.size(); i++) {
            SpannerTableSchemaConverter.Column column = keyColumns.get(i);
            key.appendObject(
                    RowDataToSpannerValueConverter.keyPart(
                            row,
                            i,
                            column.getLogicalType(),
                            column.getSpannerType(),
                            column.getName()));
        }
        return Mutation.delete(table, key.build());
    }

    private Mutation update(RowData row) {
        Mutation.WriteBuilder builder = Mutation.newUpdateBuilder(table);
        int position = 0;
        for (SpannerTableSchemaConverter.Column column : keyColumns) {
            set(builder, row, position++, column);
        }
        for (SpannerTableSchemaConverter.Column column : updatedColumns) {
            set(builder, row, position++, column);
        }
        return builder.build();
    }

    private static void set(
            Mutation.WriteBuilder builder,
            RowData row,
            int position,
            SpannerTableSchemaConverter.Column column) {
        builder.set(column.getName())
                .to(
                        RowDataToSpannerValueConverter.convert(
                                row,
                                position,
                                column.getLogicalType(),
                                column.getSpannerType(),
                                column.getName()));
    }
}
