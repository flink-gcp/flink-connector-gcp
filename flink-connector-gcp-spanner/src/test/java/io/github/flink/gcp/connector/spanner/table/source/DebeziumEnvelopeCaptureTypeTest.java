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

package io.github.flink.gcp.connector.spanner.table.source;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import com.google.cloud.spanner.Dialect;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerTableName;
import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;
import io.github.flink.gcp.connector.spanner.source.changestream.Mod;
import io.github.flink.gcp.connector.spanner.source.changestream.ModType;
import io.github.flink.gcp.connector.spanner.source.changestream.ValueCaptureType;
import io.github.flink.gcp.connector.spanner.source.changestream.debezium.DebeziumEnvelopeFunction;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.spanner.table.SpannerTableSchemaConverter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The images of the {@code debezium} mode for every value capture type and mod type. The record
 * shapes follow the real-Spanner measurement in
 * https://github.com/flink-gcp/flink-connector-gcp/issues/2567: under {@code OLD_AND_NEW_VALUES}
 * and {@code NEW_VALUES} an update lists only the key and the changed column.
 */
class DebeziumEnvelopeCaptureTypeTest {

    private static final DatabaseDestination DATABASE =
            DatabaseDestination.of("project", "instance", "database");
    private static final RowType IMAGE =
            (RowType)
                    DataTypes.ROW(
                                    DataTypes.FIELD("id", DataTypes.BIGINT()),
                                    DataTypes.FIELD("a", DataTypes.STRING()),
                                    DataTypes.FIELD("b", DataTypes.STRING()))
                            .getLogicalType();
    private static final DataChangeRecord.ColumnType ID =
            new DataChangeRecord.ColumnType("id", "{\"code\":\"INT64\"}", true, 1);
    private static final DataChangeRecord.ColumnType A =
            new DataChangeRecord.ColumnType("a", "{\"code\":\"STRING\"}", false, 2);
    private static final DataChangeRecord.ColumnType B =
            new DataChangeRecord.ColumnType("b", "{\"code\":\"STRING\"}", false, 3);
    private static final List<DataChangeRecord.ColumnType> ALL = List.of(ID, A, B);
    private static final List<DataChangeRecord.ColumnType> CHANGED = List.of(ID, A);
    private static final String KEYS = "{\"id\":\"1\"}";

    static Stream<Arguments> images() {
        return Stream.of(
                // INSERT: the after image holds what new_values sends, under every capture type.
                Arguments.of(
                        ValueCaptureType.OLD_AND_NEW_VALUES,
                        ModType.INSERT,
                        ALL,
                        new Mod(KEYS, "{\"a\":\"a1\",\"b\":\"b1\"}", "{}"),
                        null,
                        image("a1", "b1")),
                Arguments.of(
                        ValueCaptureType.NEW_VALUES,
                        ModType.INSERT,
                        ALL,
                        new Mod(KEYS, "{\"a\":\"a1\",\"b\":\"b1\"}", "{}"),
                        null,
                        image("a1", "b1")),
                Arguments.of(
                        ValueCaptureType.NEW_ROW,
                        ModType.INSERT,
                        ALL,
                        new Mod(KEYS, "{\"a\":\"a1\",\"b\":\"b1\"}", "{}"),
                        null,
                        image("a1", "b1")),
                Arguments.of(
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        ModType.INSERT,
                        ALL,
                        new Mod(KEYS, "{\"a\":\"a1\",\"b\":\"b1\"}", "{}"),
                        null,
                        image("a1", "b1")),
                // UPDATE of column a only, as measured.
                Arguments.of(
                        ValueCaptureType.OLD_AND_NEW_VALUES,
                        ModType.UPDATE,
                        CHANGED,
                        new Mod(KEYS, "{\"a\":\"a2\"}", "{\"a\":\"a1\"}"),
                        image("a1", null),
                        image("a2", null)),
                Arguments.of(
                        ValueCaptureType.NEW_VALUES,
                        ModType.UPDATE,
                        CHANGED,
                        new Mod(KEYS, "{\"a\":\"a2\"}", "{}"),
                        image(null, null),
                        image("a2", null)),
                Arguments.of(
                        ValueCaptureType.NEW_ROW,
                        ModType.UPDATE,
                        ALL,
                        new Mod(KEYS, "{\"a\":\"a2\",\"b\":\"b1\"}", "{}"),
                        image(null, null),
                        image("a2", "b1")),
                Arguments.of(
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        ModType.UPDATE,
                        ALL,
                        new Mod(KEYS, "{\"a\":\"a2\",\"b\":\"b1\"}", "{\"a\":\"a1\"}"),
                        image("a1", "b1"),
                        image("a2", "b1")),
                // An absent old_values member reads as an empty one, as in Debezium.
                Arguments.of(
                        ValueCaptureType.NEW_ROW,
                        ModType.UPDATE,
                        ALL,
                        new Mod(KEYS, "{\"a\":\"a2\",\"b\":\"b1\"}", null),
                        image(null, null),
                        image("a2", "b1")),
                // DELETE: the old-value types send every column, the others none.
                Arguments.of(
                        ValueCaptureType.OLD_AND_NEW_VALUES,
                        ModType.DELETE,
                        ALL,
                        new Mod(KEYS, "{}", "{\"a\":\"a2\",\"b\":\"b1\"}"),
                        image("a2", "b1"),
                        null),
                Arguments.of(
                        ValueCaptureType.NEW_VALUES,
                        ModType.DELETE,
                        ALL,
                        new Mod(KEYS, "{}", "{}"),
                        image(null, null),
                        null),
                Arguments.of(
                        ValueCaptureType.NEW_ROW,
                        ModType.DELETE,
                        ALL,
                        new Mod(KEYS, "{}", "{}"),
                        image(null, null),
                        null),
                Arguments.of(
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        ModType.DELETE,
                        ALL,
                        new Mod(KEYS, "{}", "{\"a\":\"a2\",\"b\":\"b1\"}"),
                        image("a2", "b1"),
                        null));
    }

    @ParameterizedTest(name = "[{index}] {0} {1}")
    @MethodSource("images")
    void bothApisBuildTheImagesFromWhatTheRecordSends(
            ValueCaptureType capture,
            ModType type,
            List<DataChangeRecord.ColumnType> columns,
            Mod mod,
            @Nullable GenericRowData before,
            @Nullable GenericRowData after)
            throws Exception {
        DataChangeRecord change = record(capture, type, columns, mod);
        String op =
                switch (type) {
                    case INSERT -> "c";
                    case UPDATE -> "u";
                    case DELETE -> "d";
                };

        List<RowData> dataStream = new ArrayList<>();
        adapter().flatMap(change, collector(dataStream));
        assertThat(dataStream).hasSize(1);
        RowData envelope = dataStream.get(0);
        assertThat(envelope.isNullAt(0) ? null : envelope.getRow(0, 3)).isEqualTo(before);
        assertThat(envelope.isNullAt(1) ? null : envelope.getRow(1, 3)).isEqualTo(after);
        assertThat(envelope.getString(2)).isEqualTo(StringData.fromString(op));

        List<RowData> table = new ArrayList<>();
        sqlReader().deserialize(change, collector(table));
        assertThat(table)
                .containsExactly(GenericRowData.of(1L, before, after, StringData.fromString(op)));
    }

    @ParameterizedTest
    @EnumSource(ValueCaptureType.class)
    void refusesARecordThatOmitsADeclaredKeyColumnUnderEveryCaptureType(ValueCaptureType capture) {
        DataChangeRecord change =
                record(
                        capture,
                        ModType.UPDATE,
                        List.of(A),
                        new Mod(KEYS, "{\"a\":\"a2\"}", "{\"a\":\"a1\"}"));
        assertThatThrownBy(() -> adapter().flatMap(change, collector(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasNoCause()
                .hasMessageContaining("the record omits a declared primary-key column");
    }

    static Stream<Arguments> completeRecords() {
        return Stream.of(
                // A record that lists every watched column may not omit a declared one.
                Arguments.of(
                        ValueCaptureType.OLD_AND_NEW_VALUES,
                        ModType.INSERT,
                        CHANGED,
                        new Mod(KEYS, "{\"a\":\"a1\"}", "{}"),
                        "the record omits a declared table column"),
                Arguments.of(
                        ValueCaptureType.NEW_ROW,
                        ModType.UPDATE,
                        CHANGED,
                        new Mod(KEYS, "{\"a\":\"a2\"}", "{}"),
                        "the record omits a declared table column"),
                Arguments.of(
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        ModType.UPDATE,
                        CHANGED,
                        new Mod(KEYS, "{\"a\":\"a2\"}", "{\"a\":\"a1\"}"),
                        "the record omits a declared table column"),
                Arguments.of(
                        ValueCaptureType.NEW_VALUES,
                        ModType.DELETE,
                        CHANGED,
                        new Mod(KEYS, "{}", "{}"),
                        "the record omits a declared table column"),
                // Nor may it leave out the value of a column it lists.
                Arguments.of(
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        ModType.INSERT,
                        ALL,
                        new Mod(KEYS, "{\"a\":\"a1\"}", "{}"),
                        "a required row value is absent"),
                Arguments.of(
                        ValueCaptureType.NEW_ROW,
                        ModType.UPDATE,
                        ALL,
                        new Mod(KEYS, "{\"a\":\"a2\"}", "{}"),
                        "a required row value is absent"),
                Arguments.of(
                        ValueCaptureType.OLD_AND_NEW_VALUES,
                        ModType.DELETE,
                        ALL,
                        new Mod(KEYS, "{}", "{\"a\":\"a2\"}"),
                        "a required row value is absent"));
    }

    @ParameterizedTest(name = "[{index}] {0} {1} {4}")
    @MethodSource("completeRecords")
    void refusesWhatIsMissingWhereSpannerSendsEveryColumn(
            ValueCaptureType capture,
            ModType type,
            List<DataChangeRecord.ColumnType> columns,
            Mod mod,
            String message) {
        assertBothApisRefuse(record(capture, type, columns, mod), message);
    }

    static Stream<Arguments> partialUpdatesMissingAListedValue() {
        return Stream.of(
                // Spanner sends the old value of every column an OLD_AND_NEW_VALUES update lists.
                Arguments.of(
                        ValueCaptureType.OLD_AND_NEW_VALUES,
                        "absent old_values",
                        new Mod(KEYS, "{\"a\":\"a2\"}", null)),
                Arguments.of(
                        ValueCaptureType.OLD_AND_NEW_VALUES,
                        "old_values without a",
                        new Mod(KEYS, "{\"a\":\"a2\"}", "{}")),
                // And the new value of every column it lists, under both partial capture types.
                Arguments.of(
                        ValueCaptureType.OLD_AND_NEW_VALUES,
                        "new_values without a",
                        new Mod(KEYS, "{}", "{\"a\":\"a1\"}")),
                Arguments.of(
                        ValueCaptureType.NEW_VALUES,
                        "new_values without a",
                        new Mod(KEYS, "{}", "{}")));
    }

    @ParameterizedTest(name = "[{index}] {0} {1}")
    @MethodSource("partialUpdatesMissingAListedValue")
    void refusesAPartialUpdateThatLeavesOutTheValueOfAColumnItLists(
            ValueCaptureType capture, String missing, Mod mod) {
        assertBothApisRefuse(
                record(capture, ModType.UPDATE, CHANGED, mod), "a required row value is absent");
    }

    private static void assertBothApisRefuse(DataChangeRecord change, String message) {
        assertThatThrownBy(() -> adapter().flatMap(change, collector(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasNoCause()
                .hasMessageContaining(message);
        assertThatThrownBy(() -> sqlReader().deserialize(change, collector(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining(message);
    }

    @Test
    void keepsTheTypeCheckOfEveryColumnTheRecordLists() {
        DataChangeRecord change =
                record(
                        ValueCaptureType.NEW_VALUES,
                        ModType.UPDATE,
                        List.of(
                                ID,
                                new DataChangeRecord.ColumnType(
                                        "a", "{\"code\":\"INT64\"}", false, 2)),
                        new Mod(KEYS, "{\"a\":\"2\"}", "{}"));
        assertThatThrownBy(() -> adapter().flatMap(change, collector(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasNoCause()
                .hasMessageContaining("record column type differs from the table DDL");
    }

    @Test
    void theOtherModesStillRefuseARecordThatOmitsADeclaredColumn() {
        DataChangeRecord change =
                record(
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        ModType.UPDATE,
                        CHANGED,
                        new Mod(KEYS, "{\"a\":\"a2\"}", "{\"a\":\"a1\"}"));
        for (ChangeStreamRowLayout layout :
                List.of(new ChangeStreamRowLayout.Full(), new ChangeStreamRowLayout.Upsert(null))) {
            var reader =
                    new SpannerChangeStreamRowDataDeserializationSchema(
                            schema(new int[] {0}),
                            SpannerTableName.of(null, "people", Dialect.GOOGLE_STANDARD_SQL),
                            layout,
                            new ReadableMetadata[0],
                            TypeInformation.of(RowData.class));
            assertThatThrownBy(() -> reader.deserialize(change, collector(new ArrayList<>())))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("the record omits a declared table column");
        }
    }

    private static DebeziumEnvelopeFunction adapter() {
        return DebeziumEnvelopeFunction.builder()
                .database(DATABASE)
                .changeStreamName("changes")
                .table("people")
                .imageType(IMAGE)
                .primaryKey("id")
                .build();
    }

    private static SpannerChangeStreamDeserializationSchema<RowData> sqlReader() {
        RowType value =
                new RowType(
                        List.of(
                                new RowType.RowField("key_id", IMAGE.getTypeAt(0)),
                                new RowType.RowField("before", IMAGE),
                                new RowType.RowField("after", IMAGE),
                                new RowType.RowField("op", DataTypes.STRING().getLogicalType())));
        DebeziumEnvelopeLayout layout = new DebeziumEnvelopeLayout(value, DATABASE, "changes");
        return layout.deserializer(
                schema(layout.getKeyIndexes()),
                SpannerTableName.of(null, "people", Dialect.GOOGLE_STANDARD_SQL),
                TypeInformation.of(RowData.class));
    }

    private static SpannerTableSchemaConverter schema(int[] keys) {
        return SpannerTableSchemaConverter.of(
                IMAGE, keys, Dialect.GOOGLE_STANDARD_SQL, List.of(), Map.of(), Map.of());
    }

    private static GenericRowData image(@Nullable String a, @Nullable String b) {
        return GenericRowData.of(
                1L,
                a == null ? null : StringData.fromString(a),
                b == null ? null : StringData.fromString(b));
    }

    private static DataChangeRecord record(
            ValueCaptureType capture,
            ModType type,
            List<DataChangeRecord.ColumnType> columns,
            Mod mod) {
        return DataChangeRecord.builder()
                .commitTimestamp(Instant.parse("2026-12-20T00:00:00.123456789Z"))
                .recordSequence("0001")
                .serverTransactionId("tx-1")
                .lastRecordInTransactionInPartition(true)
                .tableName("people")
                .columnTypes(columns)
                .mods(List.of(mod))
                .modType(type)
                .valueCaptureType(capture)
                .numberOfRecordsInTransaction(1)
                .numberOfPartitionsInTransaction(1)
                .transactionTag("")
                .systemTransaction(false)
                .build();
    }

    private static Collector<RowData> collector(List<RowData> rows) {
        return new Collector<>() {
            @Override
            public void collect(RowData record) {
                rows.add(record);
            }

            @Override
            public void close() {}
        };
    }
}
