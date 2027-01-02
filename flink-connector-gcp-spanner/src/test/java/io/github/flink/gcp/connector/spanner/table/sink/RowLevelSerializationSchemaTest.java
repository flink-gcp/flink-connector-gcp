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

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;

import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.Mutation;
import io.github.flink.gcp.connector.spanner.table.SpannerTableSchemaConverter;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RowLevelSerializationSchemaTest {

    private static final List<SpannerTableSchemaConverter.Column> COLUMNS =
            SpannerTableSchemaConverter.of(
                            (RowType)
                                    DataTypes.ROW(
                                                    DataTypes.FIELD("name", DataTypes.STRING()),
                                                    DataTypes.FIELD(
                                                            "id", DataTypes.BIGINT().notNull()),
                                                    DataTypes.FIELD("total", DataTypes.BIGINT()),
                                                    DataTypes.FIELD(
                                                            "tenant", DataTypes.STRING().notNull()))
                                            .getLogicalType(),
                            new int[] {3, 1},
                            Dialect.GOOGLE_STANDARD_SQL,
                            Collections.emptyList(),
                            Collections.emptyMap(),
                            Collections.emptyMap())
                    .getColumns();

    private static final List<SpannerTableSchemaConverter.Column> KEY =
            List.of(COLUMNS.get(3), COLUMNS.get(1));

    private static GenericRowData row(RowKind kind, Object... values) {
        GenericRowData row = GenericRowData.of(values);
        row.setRowKind(kind);
        return row;
    }

    @Test
    void aDeleteReadsTheKeyByPositionInTheDeclaredKeyOrder() throws Exception {
        Mutation mutation =
                new RowLevelSerializationSchema("people", KEY, List.of())
                        .serialize(row(RowKind.DELETE, StringData.fromString("eu"), 7L), null);

        assertThat(mutation.getOperation()).isEqualTo(Mutation.Op.DELETE);
        assertThat(mutation.getTable()).isEqualTo("people");
        assertThat(mutation.getKeySet().getKeys()).containsExactly(Key.of("eu", 7L));
    }

    @Test
    void anUpdateWritesOnlyTheKeyAndTheUpdatedColumnsToAnExistingRow() throws Exception {
        Mutation mutation =
                new RowLevelSerializationSchema("people", KEY, List.of(COLUMNS.get(2)))
                        .serialize(
                                row(RowKind.UPDATE_AFTER, StringData.fromString("eu"), 7L, 12L),
                                null);

        assertThat(mutation.getOperation()).isEqualTo(Mutation.Op.UPDATE);
        assertThat(mutation.asMap()).containsOnlyKeys("tenant", "id", "total");
        assertThat(mutation.asMap().get("tenant").getString()).isEqualTo("eu");
        assertThat(mutation.asMap().get("id").getInt64()).isEqualTo(7L);
        assertThat(mutation.asMap().get("total").getInt64()).isEqualTo(12L);
    }

    @Test
    void aRowOfAnotherKindIsRefused() {
        GenericRowData insert = row(RowKind.INSERT, StringData.fromString("eu"), 7L);

        assertThatThrownBy(
                        () ->
                                new RowLevelSerializationSchema("people", KEY, List.of())
                                        .serialize(insert, null))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("DELETE rows only")
                .hasMessageContaining("INSERT");
    }
}
