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
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;
import org.apache.flink.util.InstantiationUtil;

import com.google.cloud.spanner.Dialect;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerTableName;
import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;
import io.github.flink.gcp.connector.spanner.source.changestream.Mod;
import io.github.flink.gcp.connector.spanner.source.changestream.ModType;
import io.github.flink.gcp.connector.spanner.source.changestream.ValueCaptureType;
import io.github.flink.gcp.connector.spanner.source.changestream.debezium.DebeziumEnvelopeFunction;
import io.github.flink.gcp.connector.spanner.table.SpannerTableSchemaConverter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SpannerChangeStreamRowDataDeserializationSchemaTest {

    private static final List<DataChangeRecord.ColumnType> COLUMNS =
            Arrays.asList(
                    new DataChangeRecord.ColumnType("id", "{\"code\":\"INT64\"}", true, 1),
                    new DataChangeRecord.ColumnType("name", "{\"code\":\"STRING\"}", false, 2));

    private static final DatabaseDestination DATABASE =
            DatabaseDestination.of("project", "instance", "database");
    private static final RowType IMAGE =
            (RowType)
                    DataTypes.ROW(
                                    DataTypes.FIELD("id", DataTypes.BIGINT()),
                                    DataTypes.FIELD("op", DataTypes.STRING()),
                                    DataTypes.FIELD("name", DataTypes.STRING()),
                                    DataTypes.FIELD("city", DataTypes.STRING()))
                            .getLogicalType();
    private static final List<DataChangeRecord.ColumnType> COMPOSITE =
            List.of(
                    COLUMNS.get(0),
                    column("op", "{\"code\":\"STRING\"}", true, 2),
                    column("name", "{\"code\":\"STRING\"}", false, 3),
                    column("city", "{\"code\":\"STRING\"}", false, 4));
    private static final String KEYS = "{\"id\":\"7\",\"op\":\"east\"}";
    private static final String VALUES = "{\"name\":null,\"city\":\"Tokyo\"}";

    @Test
    void envelopesCarryBothClocksAndEverySourceFieldOncePerMod() throws Exception {
        RowType sourceType = (RowType) DebeziumEnvelopeLayout.valueType(IMAGE).getTypeAt(3);
        assertThat(sourceType.getFieldNames())
                .containsExactly(
                        "connector",
                        "ts_ms",
                        "ts_us",
                        "ts_ns",
                        "snapshot",
                        "db",
                        "sequence",
                        "project_id",
                        "instance_id",
                        "database_id",
                        "change_stream_name",
                        "table",
                        "server_transaction_id",
                        "number_records_in_transaction",
                        "number_of_partitions_in_transaction",
                        "transaction_tag",
                        "system_transaction",
                        "value_capture_type",
                        "mod_number",
                        "is_last_record_in_transaction_in_partition");
        Instant now = Instant.ofEpochSecond(23, 123456789);
        AtomicInteger samples = new AtomicInteger();
        DebeziumEnvelopeLayout layout =
                InstantiationUtil.clone(
                        new DebeziumEnvelopeLayout(
                                DebeziumEnvelopeLayout.valueType(IMAGE), DATABASE, "changes"));
        DataChangeRecordToRowDataConverter converter =
                new DataChangeRecordToRowDataConverter(
                        SpannerTableSchemaConverter.of(
                                IMAGE,
                                new int[] {0, 1},
                                Dialect.GOOGLE_STANDARD_SQL,
                                List.of(),
                                Map.of(),
                                Map.of()),
                        table(null, "people"),
                        layout,
                        () -> now.plusSeconds(samples.getAndIncrement()));
        DataChangeRecord input =
                record(
                                "People",
                                COMPOSITE,
                                ModType.UPDATE,
                                ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                                List.of(
                                        new Mod(KEYS, VALUES, "{\"name\":\"Ada\"}"),
                                        new Mod(
                                                "{\"id\":\"8\",\"op\":\"west\"}",
                                                VALUES,
                                                "{\"name\":\"Grace\"}")))
                        .toBuilder()
                        .commitTimestamp(Instant.ofEpochSecond(17, 987654321))
                        .numberOfRecordsInTransaction(4)
                        .numberOfPartitionsInTransaction(3)
                        .systemTransaction(true)
                        .lastRecordInTransactionInPartition(false)
                        .transactionTag("billing")
                        .build();
        var rows = converter.convert(input);
        assertThat(samples.get()).isOne();
        assertThat(rows).hasSize(2);
        for (int i = 0; i < 2; i++) {
            RowData row = rows.get(i).getRow();
            assertThat(row.getRowKind()).isEqualTo(RowKind.INSERT);
            assertThat(row.getString(2).toString()).isEqualTo("u");
            assertThat(row.getRow(0, 4).getString(2).toString())
                    .isEqualTo(i == 0 ? "Ada" : "Grace");
            assertThat(row.getRow(0, 4).getString(3).toString()).isEqualTo("Tokyo");
            assertThat(row.getRow(1, 4).isNullAt(2)).isTrue();
            assertThat(row.getRow(1, 4).getLong(0)).isEqualTo(7L + i);
            assertThat(row.getLong(4)).isEqualTo(23123L);
            assertThat(row.getLong(5)).isEqualTo(23123456L);
            assertThat(row.getLong(6)).isEqualTo(23123456789L);
            GenericRowData source = (GenericRowData) row.getRow(3, 20);
            assertThat(source)
                    .isEqualTo(
                            GenericRowData.of(
                                    string("spanner"),
                                    17987L,
                                    17987654L,
                                    17987654321L,
                                    string("false"),
                                    string("database"),
                                    string("0001"),
                                    string("project"),
                                    string("instance"),
                                    string("database"),
                                    string("changes"),
                                    string("People"),
                                    string("tx-1"),
                                    4L,
                                    3L,
                                    string("billing"),
                                    true,
                                    string("NEW_ROW_AND_OLD_VALUES"),
                                    i,
                                    false));
        }
        assertThatThrownBy(
                        () ->
                                converter.convert(
                                        input.toBuilder()
                                                .commitTimestamp(
                                                        Instant.ofEpochSecond(10_000_000_000L))
                                                .build()))
                .isInstanceOf(IOException.class)
                .hasNoCause()
                .hasMessageContaining("envelope timestamp exceeds BIGINT range")
                .hasMessageContaining("modIndex=0");
    }

    private static StringData string(String value) {
        return StringData.fromString(value);
    }

    @Test
    void envelopeCopiesCompositeKeyFromTheAvailableImageInDeclaredOrder() throws Exception {
        RowType value =
                new RowType(
                        List.of(
                                new RowType.RowField("key_op", IMAGE.getTypeAt(1)),
                                new RowType.RowField("op", DataTypes.STRING().getLogicalType()),
                                new RowType.RowField("after", IMAGE),
                                new RowType.RowField("key_id", IMAGE.getTypeAt(0)),
                                new RowType.RowField(
                                        "source",
                                        (RowType)
                                                DataTypes.ROW(
                                                                DataTypes.FIELD(
                                                                        "mod_number",
                                                                        DataTypes.INT().notNull()),
                                                                DataTypes.FIELD(
                                                                        "sequence",
                                                                        DataTypes.STRING()))
                                                        .getLogicalType()),
                                new RowType.RowField("before", IMAGE)));
        DebeziumEnvelopeLayout layout = new DebeziumEnvelopeLayout(value, DATABASE, "changes");
        var reader =
                layout.deserializer(
                        SpannerTableSchemaConverter.of(
                                layout.getImageType(),
                                layout.getKeyIndexes(),
                                Dialect.GOOGLE_STANDARD_SQL,
                                List.of(),
                                Map.of(),
                                Map.of()),
                        table(null, "people"),
                        TypeInformation.of(RowData.class));
        List<RowData> rows = new ArrayList<>();
        reader.deserialize(
                record(
                        "people",
                        COMPOSITE,
                        ModType.INSERT,
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        List.of(new Mod(KEYS, VALUES, null))),
                collector(rows));
        reader.deserialize(
                record(
                        "people",
                        COMPOSITE,
                        ModType.DELETE,
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        List.of(new Mod(KEYS, null, VALUES))),
                collector(rows));
        GenericRowData image = GenericRowData.of(7L, string("east"), null, string("Tokyo"));
        GenericRowData source = GenericRowData.of(0, string("0001"));
        assertThat(rows)
                .containsExactly(
                        GenericRowData.of(string("east"), string("c"), image, 7L, source, null),
                        GenericRowData.of(string("east"), string("d"), null, 7L, source, image));
    }

    @Test
    void envelopeMetadataPreservesTheOriginalModNumber() throws Exception {
        DebeziumEnvelopeLayout layout =
                new DebeziumEnvelopeLayout(
                        DebeziumEnvelopeLayout.valueType(IMAGE), DATABASE, "changes");
        var reader =
                new SpannerChangeStreamRowDataDeserializationSchema(
                        SpannerTableSchemaConverter.of(
                                IMAGE,
                                new int[0],
                                Dialect.GOOGLE_STANDARD_SQL,
                                List.of(),
                                Map.of(),
                                Map.of()),
                        table(null, "people"),
                        layout,
                        new ReadableMetadata[] {ReadableMetadata.MOD_NUMBER},
                        TypeInformation.of(RowData.class));
        List<RowData> rows = new ArrayList<>();
        reader.deserialize(
                record(
                        "people",
                        COMPOSITE,
                        ModType.INSERT,
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        List.of(
                                new Mod(KEYS, VALUES, null),
                                new Mod("{\"id\":\"8\",\"op\":\"west\"}", VALUES, null))),
                collector(rows));
        assertThat(rows).extracting(row -> row.getInt(7)).containsExactly(0, 1);
        assertThat(rows.get(1).getRow(3, 20).getString(15).toString()).isEmpty();
    }

    private static DebeziumEnvelopeFunction adapter() {
        return DebeziumEnvelopeFunction.builder()
                .database(DATABASE)
                .changeStreamName("changes")
                .table("people")
                .imageType(IMAGE)
                .primaryKey("op", "id")
                .build();
    }

    @Test
    void keySerializerProjectsCompositeKeysInDeclaredOrderForUpdatesAndDeletes() throws Exception {
        var adapter = adapter();
        List<RowData> keys = new ArrayList<>();
        var serializer =
                adapter.keySerializationSchema(
                        key -> {
                            keys.add(key);
                            return new byte[] {1};
                        });
        List<RowData> output = new ArrayList<>();
        adapter.flatMap(
                record(
                        "people",
                        COMPOSITE,
                        ModType.UPDATE,
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        List.of(new Mod(KEYS, VALUES, "{\"name\":\"Ada\"}"))),
                collector(output));
        adapter.flatMap(
                record(
                        "people",
                        COMPOSITE,
                        ModType.DELETE,
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        List.of(new Mod("{\"id\":\"8\",\"op\":\"west\"}", null, VALUES))),
                collector(output));
        for (RowData row : output) {
            assertThat(serializer.serialize(row)).containsExactly(1);
        }
        assertThat(keys)
                .containsExactly(
                        GenericRowData.of(string("east"), 7L),
                        GenericRowData.of(string("west"), 8L));
    }

    @Test
    void adapterSkipsOtherTablesAndRefusesWholeMalformedRecordsWithoutLeakingValues()
            throws Exception {
        DebeziumEnvelopeFunction adapter = InstantiationUtil.clone(adapter());
        List<RowData> output = new ArrayList<>();
        DataChangeRecord input =
                record(
                        "people",
                        COMPOSITE,
                        ModType.INSERT,
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        List.of(
                                new Mod(KEYS, VALUES, null),
                                new Mod(KEYS, "{\"city\":\"private\"}", null)));
        adapter.flatMap(input.toBuilder().tableName("other").build(), collector(output));
        assertThatThrownBy(() -> adapter.flatMap(input, collector(output)))
                .isInstanceOf(IOException.class)
                .hasNoCause()
                .hasMessageContaining("a required row value is absent")
                .hasMessageContaining("modIndex=1")
                .hasMessageNotContaining("private");
        List<DataChangeRecord.ColumnType> columns = new ArrayList<>(COMPOSITE);
        columns.set(1, column("op", "{\"code\":\"STRING\"}", false, 2));
        assertThatThrownBy(
                        () ->
                                adapter.flatMap(
                                        input.toBuilder().columnTypes(columns).build(),
                                        collector(output)))
                .hasNoCause()
                .hasMessageContaining("record primary key differs")
                .hasMessageContaining("primaryKey(...)");
        assertThat(output).isEmpty();
        adapter.flatMap(
                input.toBuilder().mods(input.getMods().subList(0, 1)).build(), collector(output));
        assertThat(adapter.getKeyType().getFieldNames()).containsExactly("op", "id");
        assertThatThrownBy(
                        () -> adapter.keySerializationSchema(key -> null).serialize(output.get(0)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("returned null");
    }

    @Test
    void fullModeEmitsInsertAdjacentUpdatePairAndDelete() throws Exception {
        SpannerChangeStreamRowDataDeserializationSchema deserializer =
                deserializer(new ChangeStreamRowLayout.Full(), table(null, "people"));
        List<RowData> rows = new ArrayList<>();
        Collector<RowData> collector = collector(rows);

        deserializer.deserialize(
                record(
                        "people",
                        ModType.INSERT,
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        new Mod("{\"id\":\"1\"}", "{\"name\":\"Ada\"}", null)),
                collector);
        deserializer.deserialize(
                record(
                        "people",
                        ModType.UPDATE,
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        new Mod("{\"id\":\"1\"}", "{\"name\":\"Grace\"}", "{\"name\":\"Ada\"}")),
                collector);
        deserializer.deserialize(
                record(
                        "people",
                        ModType.DELETE,
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        new Mod("{\"id\":\"1\"}", null, "{\"name\":\"Grace\"}")),
                collector);

        assertThat(rows)
                .extracting(RowData::getRowKind)
                .containsExactly(
                        RowKind.INSERT,
                        RowKind.UPDATE_BEFORE,
                        RowKind.UPDATE_AFTER,
                        RowKind.DELETE);
        assertRow(rows.get(0), 1L, "Ada");
        assertRow(rows.get(1), 1L, "Ada");
        assertRow(rows.get(2), 1L, "Grace");
        assertRow(rows.get(3), 1L, "Grace");
    }

    @Test
    void appendsSelectedMetadataInPlannerOrderAndPreservesModIdentity() throws Exception {
        SpannerChangeStreamRowDataDeserializationSchema deserializer =
                deserializer(
                        new ChangeStreamRowLayout.Full(),
                        table(null, "people"),
                        ReadableMetadata.MOD_NUMBER,
                        ReadableMetadata.COMMIT_TIMESTAMP,
                        ReadableMetadata.SEQUENCE,
                        ReadableMetadata.SERVER_TRANSACTION_ID,
                        ReadableMetadata.IS_LAST_RECORD_IN_TRANSACTION_IN_PARTITION,
                        ReadableMetadata.TABLE,
                        ReadableMetadata.MOD_TYPE,
                        ReadableMetadata.VALUE_CAPTURE_TYPE,
                        ReadableMetadata.NUMBER_OF_RECORDS_IN_TRANSACTION,
                        ReadableMetadata.NUMBER_OF_PARTITIONS_IN_TRANSACTION,
                        ReadableMetadata.TRANSACTION_TAG,
                        ReadableMetadata.SYSTEM_TRANSACTION);
        List<RowData> rows = new ArrayList<>();

        deserializer.deserialize(
                record(
                        "people",
                        COLUMNS,
                        ModType.UPDATE,
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        Arrays.asList(
                                new Mod(
                                        "{\"id\":\"1\"}",
                                        "{\"name\":\"Grace\"}",
                                        "{\"name\":\"Ada\"}"),
                                new Mod(
                                        "{\"id\":\"2\"}",
                                        "{\"name\":\"Lin\"}",
                                        "{\"name\":\"Lynn\"}"))),
                collector(rows));

        assertThat(rows)
                .extracting(RowData::getRowKind)
                .containsExactly(
                        RowKind.UPDATE_BEFORE,
                        RowKind.UPDATE_AFTER,
                        RowKind.UPDATE_BEFORE,
                        RowKind.UPDATE_AFTER);
        assertThat(rows).extracting(row -> row.getInt(2)).containsExactly(0, 0, 1, 1);
        RowData first = rows.get(0);
        assertThat(first.getTimestamp(3, 9).toInstant())
                .isEqualTo(Instant.parse("2026-08-13T00:00:00.123456789Z"));
        assertThat(first.getString(4).toString()).isEqualTo("0001");
        assertThat(first.getString(5).toString()).isEqualTo("tx-1");
        assertThat(first.getBoolean(6)).isTrue();
        assertThat(first.getString(7).toString()).isEqualTo("people");
        assertThat(first.getString(8).toString()).isEqualTo("UPDATE");
        assertThat(first.getString(9).toString()).isEqualTo("NEW_ROW_AND_OLD_VALUES");
        assertThat(first.getLong(10)).isEqualTo(1L);
        assertThat(first.getLong(11)).isEqualTo(1L);
        assertThat(first.getString(12).toString()).isEmpty();
        assertThat(first.getBoolean(13)).isFalse();
    }

    @Test
    void upsertModeEmitsKeyOnlyDeletesAndValidatesTheRuntimePrimaryKey() throws Exception {
        SpannerChangeStreamRowDataDeserializationSchema deserializer =
                deserializer(new ChangeStreamRowLayout.Upsert(null), table(null, "people"));
        List<RowData> rows = new ArrayList<>();
        Collector<RowData> collector = collector(rows);

        deserializer.deserialize(
                record(
                        "people",
                        ModType.INSERT,
                        ValueCaptureType.NEW_ROW,
                        new Mod("{\"id\":\"1\"}", "{\"name\":\"Ada\"}", null)),
                collector);
        deserializer.deserialize(
                record(
                        "people",
                        ModType.UPDATE,
                        ValueCaptureType.NEW_ROW,
                        new Mod("{\"id\":\"2\"}", "{\"name\":null}", null)),
                collector);
        deserializer.deserialize(
                record(
                        "people",
                        ModType.DELETE,
                        ValueCaptureType.NEW_ROW,
                        new Mod("{\"id\":\"2\"}", null, null)),
                collector);

        assertThat(rows)
                .extracting(RowData::getRowKind)
                .containsExactly(RowKind.INSERT, RowKind.UPDATE_AFTER, RowKind.DELETE);
        assertRow(rows.get(0), 1L, "Ada");
        assertRow(rows.get(1), 2L, null);
        assertRow(rows.get(2), 2L, null);

        List<DataChangeRecord.ColumnType> wrongKey =
                Arrays.asList(
                        new DataChangeRecord.ColumnType("id", "{\"code\":\"INT64\"}", false, 1),
                        new DataChangeRecord.ColumnType("name", "{\"code\":\"STRING\"}", true, 2));
        assertThatThrownBy(
                        () ->
                                deserializer.deserialize(
                                        record(
                                                "people",
                                                wrongKey,
                                                ModType.INSERT,
                                                ValueCaptureType.NEW_ROW,
                                                Collections.singletonList(
                                                        new Mod(
                                                                "{\"id\":\"3\"}",
                                                                "{\"name\":\"bad\"}",
                                                                null))),
                                        collector))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("record primary key differs from the table DDL")
                .hasMessageContaining("modIndex=-1");
    }

    /**
     * With and without readable metadata: a physical-only query, the case the coordinate columns
     * exist for, takes the deserializer's path that appends no metadata.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void fillsTheCoordinateColumnsOfEveryRowAKeyOnlyDeleteIncluded(boolean withMetadata)
            throws Exception {
        SpannerChangeStreamRowDataDeserializationSchema deserializer =
                coordinateDeserializer(
                        withMetadata
                                ? new ReadableMetadata[] {ReadableMetadata.TABLE}
                                : new ReadableMetadata[0]);
        List<RowData> rows = new ArrayList<>();

        deserializer.deserialize(
                record(
                        "people",
                        COLUMNS,
                        ModType.UPDATE,
                        ValueCaptureType.NEW_ROW,
                        Arrays.asList(
                                new Mod("{\"id\":\"1\"}", "{\"name\":\"Ada\"}", null),
                                new Mod("{\"id\":\"2\"}", "{\"name\":\"Lin\"}", null))),
                collector(rows));
        deserializer.deserialize(
                DataChangeRecord.builder()
                        .commitTimestamp(Instant.parse("2026-08-13T00:00:01.000000002Z"))
                        .recordSequence("0007")
                        .serverTransactionId("tx-2")
                        .lastRecordInTransactionInPartition(true)
                        .tableName("people")
                        .columnTypes(COLUMNS)
                        .mods(Collections.singletonList(new Mod("{\"id\":\"1\"}", null, null)))
                        .modType(ModType.DELETE)
                        .valueCaptureType(ValueCaptureType.NEW_ROW)
                        .numberOfRecordsInTransaction(1)
                        .numberOfPartitionsInTransaction(1)
                        .transactionTag("")
                        .systemTransaction(false)
                        .build(),
                collector(rows));

        assertThat(rows)
                .extracting(RowData::getRowKind)
                .containsExactly(RowKind.UPDATE_AFTER, RowKind.UPDATE_AFTER, RowKind.DELETE);
        assertThat(rows).extracting(RowData::getArity).containsOnly(withMetadata ? 6 : 5);
        assertThat(rows)
                .extracting(row -> row.getTimestamp(0, 9).toInstant())
                .containsExactly(
                        Instant.parse("2026-08-13T00:00:00.123456789Z"),
                        Instant.parse("2026-08-13T00:00:00.123456789Z"),
                        Instant.parse("2026-08-13T00:00:01.000000002Z"));
        assertThat(rows).extracting(row -> row.getLong(1)).containsExactly(1L, 2L, 1L);
        assertThat(rows).extracting(row -> row.getInt(2)).containsExactly(0, 1, 0);
        assertThat(rows)
                .extracting(row -> row.isNullAt(3) ? null : row.getString(3).toString())
                .containsExactly("Ada", "Lin", null);
        assertThat(rows)
                .extracting(row -> row.getString(4).toString())
                .containsExactly("0001", "0001", "0007");
        if (withMetadata) {
            // Metadata is still appended after the declared physical row.
            assertThat(rows).extracting(row -> row.getString(5).toString()).containsOnly("people");
        }
    }

    @Test
    void widensAKeyOnlyDeleteOverANotNullPrimitiveColumn() throws Exception {
        // A key-only delete leaves every non-key watched column null, a NOT NULL one included.
        // Flink 1.20's field getter for a NOT NULL BIGINT unboxes without a null check, so the
        // widening must read the watched row with nullable getters.
        RowType declared =
                RowType.of(
                        new org.apache.flink.table.types.logical.LogicalType[] {
                            new BigIntType(false),
                            new BigIntType(false),
                            new LocalZonedTimestampType(false, 9)
                        },
                        new String[] {"id", "amount", "commit_ts"});
        ChangeStreamCoordinateColumns coordinateColumns =
                ChangeStreamCoordinateColumns.resolve(
                        declared, new int[] {0}, "commit_ts", null, null);
        SpannerChangeStreamRowDataDeserializationSchema deserializer =
                new SpannerChangeStreamRowDataDeserializationSchema(
                        SpannerTableSchemaConverter.of(
                                coordinateColumns.getDataType(),
                                coordinateColumns.getDataPrimaryKeyIndexes(),
                                Dialect.GOOGLE_STANDARD_SQL,
                                Collections.emptyList(),
                                Collections.emptyList(),
                                Collections.emptyMap(),
                                Collections.emptyMap()),
                        table(null, "people"),
                        new ChangeStreamRowLayout.Upsert(coordinateColumns),
                        new ReadableMetadata[0],
                        TypeInformation.of(RowData.class));
        List<RowData> rows = new ArrayList<>();

        deserializer.deserialize(
                record(
                        "people",
                        Arrays.asList(
                                column("id", "{\"code\":\"INT64\"}", true, 1),
                                column("amount", "{\"code\":\"INT64\"}", false, 2)),
                        ModType.DELETE,
                        ValueCaptureType.NEW_ROW,
                        Collections.singletonList(new Mod("{\"id\":\"1\"}", null, null))),
                collector(rows));

        assertThat(rows).hasSize(1);
        RowData delete = rows.get(0);
        assertThat(delete.getRowKind()).isEqualTo(RowKind.DELETE);
        assertThat(delete.getLong(0)).isEqualTo(1L);
        assertThat(delete.isNullAt(1)).isTrue();
        assertThat(delete.getTimestamp(2, 9).toInstant())
                .isEqualTo(Instant.parse("2026-08-13T00:00:00.123456789Z"));
    }

    @Test
    void refusesARecordThatCarriesAColumnACoordinateFills() {
        // A watched column of a coordinate column's name would otherwise be replaced by the
        // coordinate on every row without a word.
        List<DataChangeRecord.ColumnType> watched =
                Arrays.asList(
                        column("id", "{\"code\":\"INT64\"}", true, 1),
                        column("name", "{\"code\":\"STRING\"}", false, 2),
                        column("record_sequence", "{\"code\":\"STRING\"}", false, 3));

        assertThatThrownBy(
                        () ->
                                coordinateDeserializer(new ReadableMetadata[0])
                                        .deserialize(
                                                record(
                                                        "people",
                                                        watched,
                                                        ModType.INSERT,
                                                        ValueCaptureType.NEW_ROW,
                                                        Collections.singletonList(
                                                                new Mod(
                                                                        "{\"id\":\"1\"}",
                                                                        "{\"name\":\"Ada\",\"record_sequence\":\"x\"}",
                                                                        null))),
                                                collector(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining(
                        "the record carries a watched column the table fills with a"
                                + " change-stream coordinate");
    }

    /**
     * The declared table puts the three coordinate columns around the watched ones, so a watched
     * value landing on a coordinate's position, or the reverse, shows as a wrong value.
     */
    private static SpannerChangeStreamRowDataDeserializationSchema coordinateDeserializer(
            ReadableMetadata[] metadata) {
        RowType declared =
                RowType.of(
                        new org.apache.flink.table.types.logical.LogicalType[] {
                            new LocalZonedTimestampType(false, 9),
                            new BigIntType(false),
                            new IntType(false),
                            new VarCharType(),
                            new VarCharType(false, VarCharType.MAX_LENGTH)
                        },
                        new String[] {"commit_ts", "id", "mod_number", "name", "record_sequence"});
        ChangeStreamCoordinateColumns coordinateColumns =
                ChangeStreamCoordinateColumns.resolve(
                        declared, new int[] {1}, "commit_ts", "record_sequence", "mod_number");
        return new SpannerChangeStreamRowDataDeserializationSchema(
                SpannerTableSchemaConverter.of(
                        coordinateColumns.getDataType(),
                        coordinateColumns.getDataPrimaryKeyIndexes(),
                        Dialect.GOOGLE_STANDARD_SQL,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyMap()),
                table(null, "people"),
                new ChangeStreamRowLayout.Upsert(coordinateColumns),
                metadata,
                TypeInformation.of(RowData.class));
    }

    @Test
    void validatesCompositePrimaryKeysAsASetNotByTableColumnPosition() throws Exception {
        RowType rowType =
                RowType.of(
                        new org.apache.flink.table.types.logical.LogicalType[] {
                            new BigIntType(false), new BigIntType(false), new VarCharType()
                        },
                        new String[] {"id", "tenant", "name"});
        SpannerTableSchemaConverter schema =
                SpannerTableSchemaConverter.of(
                        rowType,
                        new int[] {1, 0},
                        Dialect.GOOGLE_STANDARD_SQL,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyMap());
        SpannerChangeStreamRowDataDeserializationSchema deserializer =
                new SpannerChangeStreamRowDataDeserializationSchema(
                        schema,
                        table(null, "people"),
                        new ChangeStreamRowLayout.Upsert(null),
                        new ReadableMetadata[0],
                        TypeInformation.of(RowData.class));
        List<DataChangeRecord.ColumnType> columns =
                Arrays.asList(
                        column("id", "{\"code\":\"INT64\"}", true, 1),
                        column("tenant", "{\"code\":\"INT64\"}", true, 2),
                        column("name", "{\"code\":\"STRING\"}", false, 3));
        List<RowData> rows = new ArrayList<>();

        deserializer.deserialize(
                record(
                        "people",
                        columns,
                        ModType.INSERT,
                        ValueCaptureType.NEW_ROW,
                        Collections.singletonList(
                                new Mod(
                                        "{\"id\":\"1\",\"tenant\":\"2\"}",
                                        "{\"name\":\"Ada\"}",
                                        null))),
                collector(rows));

        assertThat(rows).singleElement();
        assertThat(rows.get(0).getLong(0)).isEqualTo(1L);
        assertThat(rows.get(0).getLong(1)).isEqualTo(2L);
    }

    @Test
    void stagesTheWholeRecordBeforeCollectingAndSanitizesFailures() {
        SpannerChangeStreamRowDataDeserializationSchema deserializer =
                deserializer(new ChangeStreamRowLayout.Full(), table(null, "people"));
        List<RowData> rows = new ArrayList<>();

        assertThatThrownBy(
                        () ->
                                deserializer.deserialize(
                                        record(
                                                "people",
                                                COLUMNS,
                                                ModType.INSERT,
                                                ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                                                Arrays.asList(
                                                        new Mod(
                                                                "{\"id\":\"1\"}",
                                                                "{\"name\":\"secret-first\"}",
                                                                null),
                                                        new Mod("{\"id\":\"2\"}", "{}", null))),
                                        collector(rows)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("table=people")
                .hasMessageContaining("transaction=tx-1")
                .hasMessageContaining("sequence=0001")
                .hasMessageContaining("modIndex=1")
                .hasMessageContaining("a required row value is absent")
                .hasMessageNotContaining("secret-first")
                .hasNoCause();
        assertThat(rows).isEmpty();
    }

    @Test
    void aValueThatFailsToParseIsNeitherQuotedNorGivenAsTheReason() {
        SpannerChangeStreamRowDataDeserializationSchema deserializer =
                deserializer(new ChangeStreamRowLayout.Full(), table(null, "people"));

        assertThatThrownBy(
                        () ->
                                deserializer.deserialize(
                                        record(
                                                "people",
                                                COLUMNS,
                                                ModType.INSERT,
                                                ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                                                Collections.singletonList(
                                                        new Mod(
                                                                "{\"id\":\"secret-key\"}",
                                                                "{\"name\":\"Ada\"}",
                                                                null))),
                                        collector(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasMessageStartingWith(
                        "Could not convert Spanner change-stream record (table=people")
                .hasMessageContaining("modIndex=0")
                .hasMessageNotContaining("secret-key")
                .hasNoCause();
    }

    @Test
    void filtersByDialectAwareExactTableNameAndRejectsTypeOrCaptureMismatch() throws Exception {
        SpannerChangeStreamRowDataDeserializationSchema deserializer =
                deserializer(new ChangeStreamRowLayout.Full(), table("Analytics", "People"));
        List<RowData> rows = new ArrayList<>();

        deserializer.deserialize(
                record(
                        "analytics.people",
                        ModType.INSERT,
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        new Mod("{\"id\":\"1\"}", "{\"name\":\"Ada\"}", null)),
                collector(rows));
        deserializer.deserialize(
                record(
                        "analytics.people_archive",
                        ModType.INSERT,
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        new Mod("{\"id\":\"2\"}", "{\"name\":\"ignored\"}", null)),
                collector(rows));
        assertThat(rows).hasSize(1);

        List<DataChangeRecord.ColumnType> wrongType =
                Arrays.asList(
                        new DataChangeRecord.ColumnType("id", "{\"code\":\"STRING\"}", true, 1),
                        COLUMNS.get(1));
        assertThatThrownBy(
                        () ->
                                deserializer.deserialize(
                                        record(
                                                "analytics.people",
                                                wrongType,
                                                ModType.INSERT,
                                                ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                                                Collections.singletonList(
                                                        new Mod(
                                                                "{\"id\":\"1\"}",
                                                                "{\"name\":\"Ada\"}",
                                                                null))),
                                        collector(rows)))
                .isInstanceOf(IOException.class);

        assertThatThrownBy(
                        () ->
                                deserializer.deserialize(
                                        record(
                                                "analytics.people",
                                                ModType.UPDATE,
                                                ValueCaptureType.NEW_VALUES,
                                                new Mod(
                                                        "{\"id\":\"1\"}",
                                                        "{\"name\":\"Ada\"}",
                                                        null)),
                                        collector(rows)))
                .isInstanceOf(IOException.class);
    }

    @ParameterizedTest
    @EnumSource(ValueCaptureType.class)
    void fullModeConvertsOnlyNewRowAndOldValuesCapture(ValueCaptureType capture) throws Exception {
        assertCaptureCheck(
                new ChangeStreamRowLayout.Full(),
                capture,
                capture == ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                "full changelog mode requires NEW_ROW_AND_OLD_VALUES value capture");
    }

    @ParameterizedTest
    @EnumSource(ValueCaptureType.class)
    void upsertModeConvertsOnlyNewRowCaptures(ValueCaptureType capture) throws Exception {
        assertCaptureCheck(
                new ChangeStreamRowLayout.Upsert(null),
                capture,
                capture == ValueCaptureType.NEW_ROW
                        || capture == ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                "upsert changelog mode requires NEW_ROW or NEW_ROW_AND_OLD_VALUES value capture");
    }

    /**
     * Converts an insert that lists every declared column and sends every value, so the capture
     * type is the only thing that can refuse it.
     */
    private static void assertCaptureCheck(
            ChangeStreamRowLayout layout,
            ValueCaptureType capture,
            boolean accepted,
            String refusal)
            throws Exception {
        SpannerChangeStreamRowDataDeserializationSchema deserializer =
                deserializer(layout, table(null, "people"));
        DataChangeRecord change =
                record(
                        "people",
                        ModType.INSERT,
                        capture,
                        new Mod("{\"id\":\"1\"}", "{\"name\":\"Ada\"}", "{}"));
        List<RowData> rows = new ArrayList<>();
        if (accepted) {
            deserializer.deserialize(change, collector(rows));
            assertThat(rows).singleElement().satisfies(row -> assertRow(row, 1L, "Ada"));
        } else {
            assertThatThrownBy(() -> deserializer.deserialize(change, collector(rows)))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining(refusal);
            assertThat(rows).isEmpty();
        }
    }

    @Test
    void ignoresExtraWatchedColumnsAndRejectsRecordsFromAnOlderMissingColumnSchema()
            throws Exception {
        SpannerChangeStreamRowDataDeserializationSchema deserializer =
                deserializer(new ChangeStreamRowLayout.Full(), table(null, "people"));
        List<DataChangeRecord.ColumnType> evolved = new ArrayList<>(COLUMNS);
        evolved.add(new DataChangeRecord.ColumnType("future", "{\"code\":\"STRING\"}", false, 3));
        List<RowData> rows = new ArrayList<>();

        deserializer.deserialize(
                record(
                        "people",
                        evolved,
                        ModType.INSERT,
                        ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                        Collections.singletonList(
                                new Mod(
                                        "{\"id\":\"1\"}",
                                        "{\"name\":\"Ada\",\"future\":\"ignored\"}",
                                        null))),
                collector(rows));
        assertThat(rows).hasSize(1);
        assertRow(rows.get(0), 1L, "Ada");

        assertThatThrownBy(
                        () ->
                                deserializer.deserialize(
                                        record(
                                                "people",
                                                Collections.singletonList(COLUMNS.get(0)),
                                                ModType.INSERT,
                                                ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                                                Collections.singletonList(
                                                        new Mod(
                                                                "{\"id\":\"2\"}",
                                                                "{\"name\":\"Grace\"}",
                                                                null))),
                                        collector(rows)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("the record omits a declared table column")
                .hasMessageContaining("modIndex=-1");
    }

    @Test
    void convertsEveryGoogleSqlPhysicalTypeFromItsChangeStreamJsonEncoding() throws Exception {
        RowType rowType =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                                        DataTypes.FIELD("enabled", DataTypes.BOOLEAN()),
                                        DataTypes.FIELD("ratio32", DataTypes.FLOAT()),
                                        DataTypes.FIELD("ratio64", DataTypes.DOUBLE()),
                                        DataTypes.FIELD("amount", DataTypes.DECIMAL(38, 9)),
                                        DataTypes.FIELD("text", DataTypes.STRING()),
                                        DataTypes.FIELD("document", DataTypes.STRING()),
                                        DataTypes.FIELD("external_id", DataTypes.STRING()),
                                        DataTypes.FIELD("raw", DataTypes.BYTES()),
                                        DataTypes.FIELD("payload", DataTypes.BYTES()),
                                        DataTypes.FIELD("state", DataTypes.BIGINT()),
                                        DataTypes.FIELD("day", DataTypes.DATE()),
                                        DataTypes.FIELD("at", DataTypes.TIMESTAMP_LTZ(9)),
                                        DataTypes.FIELD(
                                                "numbers", DataTypes.ARRAY(DataTypes.BIGINT())),
                                        DataTypes.FIELD("missing", DataTypes.STRING()))
                                .getLogicalType();
        SpannerTableSchemaConverter schema =
                SpannerTableSchemaConverter.of(
                        rowType,
                        new int[] {0},
                        Dialect.GOOGLE_STANDARD_SQL,
                        Collections.singletonList("document"),
                        Collections.singletonList("external_id"),
                        Collections.singletonMap("payload", "example.Payload"),
                        Collections.singletonMap("state", "example.State"));
        List<DataChangeRecord.ColumnType> columns =
                Arrays.asList(
                        column("id", "{\"code\":\"INT64\"}", true, 1),
                        column("enabled", "{\"code\":\"BOOL\"}", false, 2),
                        column("ratio32", "{\"code\":\"FLOAT32\"}", false, 3),
                        column("ratio64", "{\"code\":\"FLOAT64\"}", false, 4),
                        column("amount", "{\"code\":\"NUMERIC\"}", false, 5),
                        column("text", "{\"code\":\"STRING\"}", false, 6),
                        column("document", "{\"code\":\"JSON\"}", false, 7),
                        column("external_id", "{\"code\":\"UUID\"}", false, 8),
                        column("raw", "{\"code\":\"BYTES\"}", false, 9),
                        column(
                                "payload",
                                "{\"code\":\"PROTO\",\"proto_type_fqn\":\"example.Payload\"}",
                                false,
                                10),
                        column(
                                "state",
                                "{\"code\":\"ENUM\",\"proto_type_fqn\":\"example.State\"}",
                                false,
                                11),
                        column("day", "{\"code\":\"DATE\"}", false, 12),
                        column("at", "{\"code\":\"TIMESTAMP\"}", false, 13),
                        column(
                                "numbers",
                                "{\"code\":\"ARRAY\",\"array_element_type\":{\"code\":\"INT64\"}}",
                                false,
                                14),
                        column("missing", "{\"code\":\"STRING\"}", false, 15));
        String values =
                "{\"enabled\":true,\"ratio32\":\"1.25\",\"ratio64\":\"-Infinity\","
                        + "\"amount\":\"12.340000000\",\"text\":\"hello\","
                        + "\"document\":\"{\\\"ok\\\":true}\","
                        + "\"external_id\":\"f81d4fae-7dec-11d0-a765-00a0c91e6bf6\","
                        + "\"raw\":\"AQI=\",\"payload\":\"AwQ=\",\"state\":\"2\","
                        + "\"day\":\"2026-08-13\",\"at\":\"2026-08-13T01:02:03.123456789Z\","
                        + "\"numbers\":[\"5\",null,\"8\"],\"missing\":null}";
        List<RowData> rows = new ArrayList<>();

        new SpannerChangeStreamRowDataDeserializationSchema(
                        schema,
                        table(null, "people"),
                        new ChangeStreamRowLayout.Upsert(null),
                        new ReadableMetadata[0],
                        TypeInformation.of(RowData.class))
                .deserialize(
                        record(
                                "people",
                                columns,
                                ModType.INSERT,
                                ValueCaptureType.NEW_ROW,
                                Collections.singletonList(new Mod("{\"id\":\"7\"}", values, null))),
                        collector(rows));

        RowData row = rows.get(0);
        assertThat(row.getLong(0)).isEqualTo(7L);
        assertThat(row.getBoolean(1)).isTrue();
        assertThat(row.getFloat(2)).isEqualTo(1.25F);
        assertThat(row.getDouble(3)).isEqualTo(Double.NEGATIVE_INFINITY);
        assertThat(row.getDecimal(4, 38, 9))
                .isEqualTo(DecimalData.fromBigDecimal(new BigDecimal("12.340000000"), 38, 9));
        assertThat(row.getString(5).toString()).isEqualTo("hello");
        assertThat(row.getString(6).toString()).isEqualTo("{\"ok\":true}");
        assertThat(row.getString(7).toString()).isEqualTo("f81d4fae-7dec-11d0-a765-00a0c91e6bf6");
        assertThat(row.getBinary(8)).containsExactly(1, 2);
        assertThat(row.getBinary(9)).containsExactly(3, 4);
        assertThat(row.getLong(10)).isEqualTo(2L);
        assertThat(row.getInt(11)).isEqualTo((int) LocalDate.parse("2026-08-13").toEpochDay());
        assertThat(row.getTimestamp(12, 9).toInstant())
                .isEqualTo(java.time.Instant.parse("2026-08-13T01:02:03.123456789Z"));
        ArrayData numbers = row.getArray(13);
        assertThat(numbers.getLong(0)).isEqualTo(5L);
        assertThat(numbers.isNullAt(1)).isTrue();
        assertThat(numbers.getLong(2)).isEqualTo(8L);
        assertThat(row.isNullAt(14)).isTrue();
    }

    @Test
    void truncatesTimestampColumnValuesToTheDeclaredPrecision() throws Exception {
        RowType rowType =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                                        DataTypes.FIELD("at", DataTypes.TIMESTAMP_LTZ(6)),
                                        DataTypes.FIELD(
                                                "ats", DataTypes.ARRAY(DataTypes.TIMESTAMP_LTZ(3))))
                                .getLogicalType();
        SpannerTableSchemaConverter schema =
                SpannerTableSchemaConverter.of(
                        rowType,
                        new int[] {0},
                        Dialect.GOOGLE_STANDARD_SQL,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyMap());
        List<DataChangeRecord.ColumnType> columns =
                Arrays.asList(
                        column("id", "{\"code\":\"INT64\"}", true, 1),
                        column("at", "{\"code\":\"TIMESTAMP\"}", false, 2),
                        column(
                                "ats",
                                "{\"code\":\"ARRAY\",\"array_element_type\":{\"code\":\"TIMESTAMP\"}}",
                                false,
                                3));
        String values =
                "{\"at\":\"2026-08-13T01:02:03.123456789Z\","
                        + "\"ats\":[\"2026-08-13T01:02:03.123456789Z\"]}";
        List<RowData> rows = new ArrayList<>();

        new SpannerChangeStreamRowDataDeserializationSchema(
                        schema,
                        table(null, "people"),
                        new ChangeStreamRowLayout.Upsert(null),
                        new ReadableMetadata[0],
                        TypeInformation.of(RowData.class))
                .deserialize(
                        record(
                                "people",
                                columns,
                                ModType.INSERT,
                                ValueCaptureType.NEW_ROW,
                                Collections.singletonList(new Mod("{\"id\":\"7\"}", values, null))),
                        collector(rows));

        RowData row = rows.get(0);
        assertThat(row.getTimestamp(1, 6).toInstant())
                .isEqualTo(Instant.parse("2026-08-13T01:02:03.123456Z"));
        assertThat(row.getArray(2).getTimestamp(0, 3).toInstant())
                .isEqualTo(Instant.parse("2026-08-13T01:02:03.123Z"));
    }

    @Test
    void convertsPostgresqlAnnotatedNumericAndJsonbDescriptors() throws Exception {
        RowType rowType =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                                        DataTypes.FIELD("amount", DataTypes.DECIMAL(5, 2)),
                                        DataTypes.FIELD("document", DataTypes.STRING()))
                                .getLogicalType();
        SpannerTableSchemaConverter schema =
                SpannerTableSchemaConverter.of(
                        rowType,
                        new int[] {0},
                        Dialect.POSTGRESQL,
                        Collections.singletonList("document"),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyMap());
        List<DataChangeRecord.ColumnType> columns =
                Arrays.asList(
                        column("id", "{\"code\":\"INT64\"}", true, 1),
                        column(
                                "amount",
                                "{\"code\":\"NUMERIC\",\"type_annotation\":\"PG_NUMERIC\"}",
                                false,
                                2),
                        column(
                                "document",
                                "{\"code\":\"JSON\",\"type_annotation\":\"PG_JSONB\"}",
                                false,
                                3));
        List<RowData> rows = new ArrayList<>();

        new SpannerChangeStreamRowDataDeserializationSchema(
                        schema,
                        SpannerTableName.of(null, "people", Dialect.POSTGRESQL),
                        new ChangeStreamRowLayout.Upsert(null),
                        new ReadableMetadata[0],
                        TypeInformation.of(RowData.class))
                .deserialize(
                        record(
                                "people",
                                columns,
                                ModType.INSERT,
                                ValueCaptureType.NEW_ROW,
                                Collections.singletonList(
                                        new Mod(
                                                "{\"id\":\"1\"}",
                                                "{\"amount\":\"12.30\",\"document\":\"{\\\"ok\\\":true}\"}",
                                                null))),
                        collector(rows));

        assertThat(rows.get(0).getDecimal(1, 5, 2).toBigDecimal()).isEqualByComparingTo("12.30");
        assertThat(rows.get(0).getString(2).toString()).isEqualTo("{\"ok\":true}");
    }

    @Test
    void convertsEveryGoogleSqlArrayEncodingIncludingNullArraysAndElements() throws Exception {
        RowType rowType =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                                        DataTypes.FIELD(
                                                "bools", DataTypes.ARRAY(DataTypes.BOOLEAN())),
                                        DataTypes.FIELD(
                                                "ints", DataTypes.ARRAY(DataTypes.BIGINT())),
                                        DataTypes.FIELD(
                                                "floats", DataTypes.ARRAY(DataTypes.FLOAT())),
                                        DataTypes.FIELD(
                                                "doubles", DataTypes.ARRAY(DataTypes.DOUBLE())),
                                        DataTypes.FIELD(
                                                "numerics",
                                                DataTypes.ARRAY(DataTypes.DECIMAL(38, 9))),
                                        DataTypes.FIELD(
                                                "strings", DataTypes.ARRAY(DataTypes.STRING())),
                                        DataTypes.FIELD(
                                                "jsons", DataTypes.ARRAY(DataTypes.STRING())),
                                        DataTypes.FIELD(
                                                "uuids", DataTypes.ARRAY(DataTypes.STRING())),
                                        DataTypes.FIELD(
                                                "bytes", DataTypes.ARRAY(DataTypes.BYTES())),
                                        DataTypes.FIELD(
                                                "protos", DataTypes.ARRAY(DataTypes.BYTES())),
                                        DataTypes.FIELD(
                                                "enums", DataTypes.ARRAY(DataTypes.BIGINT())),
                                        DataTypes.FIELD(
                                                "timestamps",
                                                DataTypes.ARRAY(DataTypes.TIMESTAMP_LTZ(9))),
                                        DataTypes.FIELD("dates", DataTypes.ARRAY(DataTypes.DATE())))
                                .getLogicalType();
        SpannerTableSchemaConverter schema =
                SpannerTableSchemaConverter.of(
                        rowType,
                        new int[] {0},
                        Dialect.GOOGLE_STANDARD_SQL,
                        Collections.singletonList("jsons[]"),
                        Collections.singletonList("uuids[]"),
                        Collections.singletonMap("protos[]", "example.Payload"),
                        Collections.singletonMap("enums[]", "example.State"));
        List<DataChangeRecord.ColumnType> columns =
                Arrays.asList(
                        column("id", "{\"code\":\"INT64\"}", true, 1),
                        arrayColumn("bools", "{\"code\":\"BOOL\"}", 2),
                        arrayColumn("ints", "{\"code\":\"INT64\"}", 3),
                        arrayColumn("floats", "{\"code\":\"FLOAT32\"}", 4),
                        arrayColumn("doubles", "{\"code\":\"FLOAT64\"}", 5),
                        arrayColumn("numerics", "{\"code\":\"NUMERIC\"}", 6),
                        arrayColumn("strings", "{\"code\":\"STRING\"}", 7),
                        arrayColumn("jsons", "{\"code\":\"JSON\"}", 8),
                        arrayColumn("uuids", "{\"code\":\"UUID\"}", 9),
                        arrayColumn("bytes", "{\"code\":\"BYTES\"}", 10),
                        arrayColumn(
                                "protos",
                                "{\"code\":\"PROTO\",\"proto_type_fqn\":\"example.Payload\"}",
                                11),
                        arrayColumn(
                                "enums",
                                "{\"code\":\"ENUM\",\"proto_type_fqn\":\"example.State\"}",
                                12),
                        arrayColumn("timestamps", "{\"code\":\"TIMESTAMP\"}", 13),
                        arrayColumn("dates", "{\"code\":\"DATE\"}", 14));
        String populated =
                "{\"bools\":[true,null],\"ints\":[\"1\",null],"
                        + "\"floats\":[\"1.25\",null],\"doubles\":[\"-Infinity\",null],"
                        + "\"numerics\":[\"12.340000000\",null],\"strings\":[\"x\",null],"
                        + "\"jsons\":[\"{\\\"ok\\\":true}\",null],"
                        + "\"uuids\":[\"f81d4fae-7dec-11d0-a765-00a0c91e6bf6\",null],"
                        + "\"bytes\":[\"AQI=\",null],\"protos\":[\"AwQ=\",null],"
                        + "\"enums\":[\"2\",null],"
                        + "\"timestamps\":[\"2026-08-13T01:02:03.123456789Z\",null],"
                        + "\"dates\":[\"2026-08-13\",null]}";
        String allNull =
                "{\"bools\":null,\"ints\":null,\"floats\":null,\"doubles\":null,"
                        + "\"numerics\":null,\"strings\":null,\"jsons\":null,"
                        + "\"uuids\":null,\"bytes\":null,\"protos\":null,\"enums\":null,"
                        + "\"timestamps\":null,\"dates\":null}";
        List<RowData> rows = new ArrayList<>();

        new SpannerChangeStreamRowDataDeserializationSchema(
                        schema,
                        table(null, "people"),
                        new ChangeStreamRowLayout.Upsert(null),
                        new ReadableMetadata[0],
                        TypeInformation.of(RowData.class))
                .deserialize(
                        record(
                                "people",
                                columns,
                                ModType.INSERT,
                                ValueCaptureType.NEW_ROW,
                                Arrays.asList(
                                        new Mod("{\"id\":\"7\"}", populated, null),
                                        new Mod("{\"id\":\"8\"}", allNull, null))),
                        collector(rows));

        assertPopulatedArrays(rows.get(0), rowType);
        for (int index = 1; index < rowType.getFieldCount(); index++) {
            assertThat(rows.get(1).isNullAt(index)).as(rowType.getFieldNames().get(index)).isTrue();
        }
    }

    @Test
    void convertsPostgresqlArrayEncodingsIncludingNullArraysAndElements() throws Exception {
        RowType rowType =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                                        DataTypes.FIELD(
                                                "numerics",
                                                DataTypes.ARRAY(DataTypes.DECIMAL(5, 2))),
                                        DataTypes.FIELD(
                                                "jsons", DataTypes.ARRAY(DataTypes.STRING())))
                                .getLogicalType();
        SpannerTableSchemaConverter schema =
                SpannerTableSchemaConverter.of(
                        rowType,
                        new int[] {0},
                        Dialect.POSTGRESQL,
                        Collections.singletonList("jsons[]"),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyMap());
        List<DataChangeRecord.ColumnType> columns =
                Arrays.asList(
                        column("id", "{\"code\":\"INT64\"}", true, 1),
                        arrayColumn(
                                "numerics",
                                "{\"code\":\"NUMERIC\",\"type_annotation\":\"PG_NUMERIC\"}",
                                2),
                        arrayColumn(
                                "jsons",
                                "{\"code\":\"JSON\",\"type_annotation\":\"PG_JSONB\"}",
                                3));
        List<RowData> rows = new ArrayList<>();

        new SpannerChangeStreamRowDataDeserializationSchema(
                        schema,
                        SpannerTableName.of(null, "people", Dialect.POSTGRESQL),
                        new ChangeStreamRowLayout.Upsert(null),
                        new ReadableMetadata[0],
                        TypeInformation.of(RowData.class))
                .deserialize(
                        record(
                                "people",
                                columns,
                                ModType.INSERT,
                                ValueCaptureType.NEW_ROW,
                                Arrays.asList(
                                        new Mod(
                                                "{\"id\":\"1\"}",
                                                "{\"numerics\":[\"12.30\",null],\"jsons\":[\"{\\\"ok\\\":true}\",null]}",
                                                null),
                                        new Mod(
                                                "{\"id\":\"2\"}",
                                                "{\"numerics\":null,\"jsons\":null}",
                                                null))),
                        collector(rows));

        assertPopulatedArrays(rows.get(0), rowType);
        assertThat(rows.get(1).isNullAt(1)).isTrue();
        assertThat(rows.get(1).isNullAt(2)).isTrue();
    }

    private static DataChangeRecord.ColumnType arrayColumn(
            String name, String elementDescriptor, long ordinal) {
        return column(
                name,
                "{\"code\":\"ARRAY\",\"array_element_type\":" + elementDescriptor + "}",
                false,
                ordinal);
    }

    private static void assertPopulatedArrays(RowData row, RowType rowType) {
        for (int index = 1; index < rowType.getFieldCount(); index++) {
            ArrayData array = row.getArray(index);
            assertThat(array.size()).as(rowType.getFieldNames().get(index)).isEqualTo(2);
            org.apache.flink.table.types.logical.LogicalType elementType =
                    ((ArrayType) rowType.getTypeAt(index)).getElementType();
            assertThat(ArrayData.createElementGetter(elementType).getElementOrNull(array, 0))
                    .as(rowType.getFieldNames().get(index))
                    .isNotNull();
            assertThat(array.isNullAt(1)).as(rowType.getFieldNames().get(index)).isTrue();
        }
    }

    private static DataChangeRecord.ColumnType column(
            String name, String descriptor, boolean key, long ordinal) {
        return new DataChangeRecord.ColumnType(name, descriptor, key, ordinal);
    }

    private static SpannerChangeStreamRowDataDeserializationSchema deserializer(
            ChangeStreamRowLayout layout, SpannerTableName table, ReadableMetadata... metadata) {
        RowType rowType =
                RowType.of(
                        new org.apache.flink.table.types.logical.LogicalType[] {
                            new BigIntType(false), new VarCharType()
                        },
                        new String[] {"id", "name"});
        return new SpannerChangeStreamRowDataDeserializationSchema(
                SpannerTableSchemaConverter.of(
                        rowType,
                        new int[] {0},
                        Dialect.GOOGLE_STANDARD_SQL,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyMap()),
                table,
                layout,
                metadata,
                TypeInformation.of(RowData.class));
    }

    private static SpannerTableName table(String schema, String table) {
        return SpannerTableName.of(schema, table, Dialect.GOOGLE_STANDARD_SQL);
    }

    private static DataChangeRecord record(
            String table, ModType type, ValueCaptureType capture, Mod mod) {
        return record(table, COLUMNS, type, capture, Collections.singletonList(mod));
    }

    private static DataChangeRecord record(
            String table,
            List<DataChangeRecord.ColumnType> columns,
            ModType type,
            ValueCaptureType capture,
            List<Mod> mods) {
        return DataChangeRecord.builder()
                .commitTimestamp(Instant.parse("2026-08-13T00:00:00.123456789Z"))
                .recordSequence("0001")
                .serverTransactionId("tx-1")
                .lastRecordInTransactionInPartition(true)
                .tableName(table)
                .columnTypes(columns)
                .mods(mods)
                .modType(type)
                .valueCaptureType(capture)
                .numberOfRecordsInTransaction(1)
                .numberOfPartitionsInTransaction(1)
                .transactionTag("")
                .systemTransaction(false)
                .build();
    }

    private static void assertRow(RowData row, long id, String name) {
        GenericRowData generic = (GenericRowData) row;
        assertThat(generic.getField(0)).isEqualTo(id);
        assertThat(generic.getField(1))
                .isEqualTo(name == null ? null : StringData.fromString(name));
    }

    private static Collector<RowData> collector(List<RowData> rows) {
        return new Collector<RowData>() {
            @Override
            public void collect(RowData record) {
                rows.add(record);
            }

            @Override
            public void close() {}
        };
    }
}
