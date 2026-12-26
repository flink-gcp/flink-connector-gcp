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

package io.github.flink.gcp.connector.bigtable.table.source;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;

import com.google.cloud.bigtable.data.v2.models.ChangeStreamMutation;
import com.google.cloud.bigtable.data.v2.models.ChangeStreamRecord;
import com.google.cloud.bigtable.data.v2.models.ChangeStreamRecordAdapter.ChangeStreamRecordBuilder;
import com.google.cloud.bigtable.data.v2.models.DefaultChangeStreamRecordAdapter;
import com.google.cloud.bigtable.data.v2.models.Range;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.source.changestream.reader.TestBigtableChangeStreamMutations;
import io.github.flink.gcp.connector.bigtable.table.SelectedCellGarbageCollection;
import io.github.flink.gcp.connector.bigtable.table.SelectedCellTableSchema;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SelectedCellRowDataDeserializationSchemaTest {

    private static final String FAMILY = "state";
    private static final ByteString QUALIFIER = ByteString.copyFromUtf8("current");
    private static final DataType PHYSICAL_TYPE =
            DataTypes.ROW(
                    DataTypes.FIELD("name", DataTypes.STRING()),
                    DataTypes.FIELD("row_id", DataTypes.STRING().notNull()),
                    DataTypes.FIELD("score", DataTypes.INT()));
    private static final SelectedCellTableSchema TABLE_SCHEMA =
            SelectedCellTableSchema.of(PHYSICAL_TYPE, new int[] {1}, null, null);

    @Test
    void decodesAnUpsertAndInsertsTheNonLeadingKeyBeforeMetadata() throws Exception {
        SelectedCellRowDataDeserializationSchema schema =
                schema(
                        oneRow(StringData.fromString("Alice"), 7),
                        new ChangeStreamReadableMetadata[] {
                            ChangeStreamReadableMetadata.SOURCE_CLUSTER_ID
                        });
        List<RowData> output = new ArrayList<>();

        schema.deserialize(upsert(), collectingInto(output));

        assertThat(output).hasSize(1);
        RowData row = output.get(0);
        assertThat(row.getRowKind()).isEqualTo(RowKind.UPDATE_AFTER);
        assertThat(row.getString(0).toString()).isEqualTo("Alice");
        assertThat(row.getString(1).toString()).isEqualTo("row-1");
        assertThat(row.getInt(2)).isEqualTo(7);
        assertThat(row.getString(3).toString()).isEqualTo("cluster-1");
    }

    @Test
    void resetsTheFormatCollectorBetweenUpserts() throws Exception {
        SelectedCellRowDataDeserializationSchema schema =
                schema(
                        oneRow(StringData.fromString("Alice"), 7),
                        new ChangeStreamReadableMetadata[0]);
        List<RowData> output = new ArrayList<>();

        schema.deserialize(upsert(), collectingInto(output));
        schema.deserialize(upsert(), collectingInto(output));

        assertThat(output).hasSize(2);
        assertThat(output)
                .allSatisfy(row -> assertThat(row.getRowKind()).isEqualTo(RowKind.UPDATE_AFTER));
    }

    @Test
    void emitsAKeyOnlyDeleteWithoutInvokingTheFormat() throws Exception {
        SelectedCellRowDataDeserializationSchema schema =
                schema(
                        (bytes, out) -> {
                            throw new AssertionError("delete must not invoke the value format");
                        },
                        new ChangeStreamReadableMetadata[0]);
        List<RowData> output = new ArrayList<>();

        schema.deserialize(delete(), collectingInto(output));

        assertThat(output).hasSize(1);
        RowData row = output.get(0);
        assertThat(row.getRowKind()).isEqualTo(RowKind.DELETE);
        assertThat(row.isNullAt(0)).isTrue();
        assertThat(row.getString(1).toString()).isEqualTo("row-1");
        assertThat(row.isNullAt(2)).isTrue();
    }

    @Test
    void aRowDeleteOfOneDeleteFamilyPerFamilyIsAKeyOnlyDelete() throws Exception {
        // The shape a real row deletion arrived in (#2557): one DeleteFamily per family.
        SelectedCellRowDataDeserializationSchema schema =
                schema(
                        (bytes, out) -> {
                            throw new AssertionError("delete must not invoke the value format");
                        },
                        new ChangeStreamReadableMetadata[0]);
        List<RowData> output = new ArrayList<>();

        schema.deserialize(
                mutation(
                        builder -> {
                            builder.deleteFamily("audit");
                            builder.deleteFamily(FAMILY);
                            builder.deleteFamily("meta");
                        }),
                collectingInto(output));

        assertThat(output).hasSize(1);
        RowData row = output.get(0);
        assertThat(row.getRowKind()).isEqualTo(RowKind.DELETE);
        assertThat(row.getString(1).toString()).isEqualTo("row-1");
    }

    @Test
    void fillsTheCommitColumnsOfAnUpsertAndDecodesTheRestThroughTheFormat() throws Exception {
        Instant commitTime = Instant.parse("2026-10-31T00:00:01.123456789Z");
        List<RowData> output = new ArrayList<>();

        commitColumnSchema(oneRow(StringData.fromString("Alice"), 7))
                .deserialize(
                        mutation(
                                ByteString.copyFromUtf8("row-1"),
                                commitTime,
                                -3,
                                builder -> {
                                    builder.deleteCells(
                                            FAMILY, QUALIFIER, Range.TimestampRange.unbounded());
                                    builder.startCell(FAMILY, QUALIFIER, 1L);
                                    builder.cellValue(ByteString.copyFromUtf8("payload"));
                                    builder.finishCell();
                                }),
                        collectingInto(output));

        assertThat(output).hasSize(1);
        RowData row = output.get(0);
        assertThat(row.getRowKind()).isEqualTo(RowKind.UPDATE_AFTER);
        assertThat(row.getTimestamp(0, 9).toInstant()).isEqualTo(commitTime);
        assertThat(row.getString(1).toString()).isEqualTo("row-1");
        assertThat(row.getString(2).toString()).isEqualTo("Alice");
        assertThat(row.getInt(3)).isEqualTo(-3);
        assertThat(row.getInt(4)).isEqualTo(7);
    }

    @Test
    void aKeyOnlyDeleteCarriesItsOwnCommitColumns() throws Exception {
        // The point of the commit columns (#1960): a delete's own coordinates, not those of the
        // change it deletes, so a sink downstream can order the two.
        Instant commitTime = Instant.parse("2026-10-31T00:00:02.000000002Z");
        List<RowData> output = new ArrayList<>();

        commitColumnSchema(
                        payload(
                                (bytes, out) -> {
                                    throw new AssertionError(
                                            "delete must not invoke the value format");
                                }))
                .deserialize(
                        mutation(
                                ByteString.copyFromUtf8("row-1"),
                                commitTime,
                                8,
                                builder ->
                                        builder.deleteCells(
                                                FAMILY,
                                                QUALIFIER,
                                                Range.TimestampRange.unbounded())),
                        collectingInto(output));

        assertThat(output).hasSize(1);
        RowData row = output.get(0);
        assertThat(row.getRowKind()).isEqualTo(RowKind.DELETE);
        assertThat(row.getTimestamp(0, 9).toInstant()).isEqualTo(commitTime);
        assertThat(row.getString(1).toString()).isEqualTo("row-1");
        assertThat(row.isNullAt(2)).isTrue();
        assertThat(row.getInt(3)).isEqualTo(8);
        assertThat(row.isNullAt(4)).isTrue();
    }

    @Test
    void aMalformedRowKeyIsReportedWithTheKeyEscaped() {
        // The guard RowToRowDataConverter's row-key decode carries, on this path: a BIGINT primary
        // key meeting the four-byte key an external writer stored used to surface as a bare
        // ArrayIndexOutOfBoundsException naming nothing. The delete path, so no value format runs.
        // A raw-byte key rather than delete()'s "row-1": these four bytes are control characters,
        // so the assertion below can tell escaping from a toStringUtf8() rendering.
        DataType type =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.BIGINT().notNull()),
                        DataTypes.FIELD("score", DataTypes.INT()));
        SelectedCellRowDataDeserializationSchema schema =
                new SelectedCellRowDataDeserializationSchema(
                        payload(
                                (bytes, out) -> {
                                    throw new AssertionError(
                                            "delete must not invoke the value format");
                                }),
                        new SelectedCellMutationClassifier(
                                FAMILY,
                                QUALIFIER,
                                "cluster-1",
                                SelectedCellGarbageCollection.DELETE),
                        SelectedCellTableSchema.of(type, new int[] {0}, null, null),
                        TrailingBytes.IGNORE,
                        new ChangeStreamReadableMetadata[0],
                        InternalTypeInfo.of((RowType) type.getLogicalType()));
        BigtableChangeStreamMutation delete =
                mutation(
                        ByteString.copyFrom(new byte[] {0, 0, 0, 7}),
                        builder ->
                                builder.deleteCells(
                                        FAMILY, QUALIFIER, Range.TimestampRange.unbounded()));

        assertThatThrownBy(() -> schema.deserialize(delete, collectingInto(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining(
                        "The row key of the row '\\x00\\x00\\x00\\x07' holds 4 byte(s)")
                .hasMessageContaining("primary-key column type cannot decode")
                .hasCauseInstanceOf(ArrayIndexOutOfBoundsException.class);
    }

    @Test
    void anOverflowingDecimalPrimaryKeyIsReportedTheWayAnUndecodableOneIs() {
        // A decimal key wider than the declared DECIMAL(5, 2) used to decode to null —
        // DecimalData.fromBigDecimal answers an overflow with null rather than throwing, so the
        // guard above never fired and the changelog row carried a null NOT NULL primary key
        // (#1038). The codec now throws, and this path wraps it like any other key failure.
        DataType type =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.DECIMAL(5, 2).notNull()),
                        DataTypes.FIELD("score", DataTypes.INT()));
        SelectedCellRowDataDeserializationSchema schema =
                new SelectedCellRowDataDeserializationSchema(
                        payload(
                                (bytes, out) -> {
                                    throw new AssertionError(
                                            "delete must not invoke the value format");
                                }),
                        new SelectedCellMutationClassifier(
                                FAMILY,
                                QUALIFIER,
                                "cluster-1",
                                SelectedCellGarbageCollection.DELETE),
                        SelectedCellTableSchema.of(type, new int[] {0}, null, null),
                        TrailingBytes.IGNORE,
                        new ChangeStreamReadableMetadata[0],
                        InternalTypeInfo.of((RowType) type.getLogicalType()));
        BigtableChangeStreamMutation delete =
                mutation(
                        // 12345678.90 in the cell layout: scale 2, then the unscaled value.
                        ByteString.copyFrom(
                                new byte[] {0, 0, 0, 2, 0x49, (byte) 0x96, 0x02, (byte) 0xd2}),
                        builder ->
                                builder.deleteCells(
                                        FAMILY, QUALIFIER, Range.TimestampRange.unbounded()));

        assertThatThrownBy(() -> schema.deserialize(delete, collectingInto(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("8 byte(s)")
                .hasMessageContaining("primary-key column type cannot decode")
                .cause()
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("precision 10 and scale 2")
                .hasMessageContaining("DECIMAL(5, 2)");
    }

    @Test
    void anOverlongRowKeyDeleteIsReportedUnderReject() {
        // Issue #1037's sharpest arm: a DELETE routed by a nine-byte key on a BIGINT primary key
        // silently deletes the prefix's row under the HBase-compatible default, which is why the
        // docs recommend REJECT for this mode — under it, the same mutation fails with the guard's
        // message instead of emitting a wrong-keyed changelog row.
        DataType type =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.BIGINT().notNull()),
                        DataTypes.FIELD("score", DataTypes.INT()));
        SelectedCellRowDataDeserializationSchema schema =
                new SelectedCellRowDataDeserializationSchema(
                        payload(
                                (bytes, out) -> {
                                    throw new AssertionError(
                                            "delete must not invoke the value format");
                                }),
                        new SelectedCellMutationClassifier(
                                FAMILY,
                                QUALIFIER,
                                "cluster-1",
                                SelectedCellGarbageCollection.DELETE),
                        SelectedCellTableSchema.of(type, new int[] {0}, null, null),
                        TrailingBytes.REJECT,
                        new ChangeStreamReadableMetadata[0],
                        InternalTypeInfo.of((RowType) type.getLogicalType()));
        BigtableChangeStreamMutation delete =
                mutation(
                        ByteString.copyFrom(new byte[] {0, 0, 0, 0, 0, 0, 0, 7, 0x7f}),
                        builder ->
                                builder.deleteCells(
                                        FAMILY, QUALIFIER, Range.TimestampRange.unbounded()));

        assertThatThrownBy(() -> schema.deserialize(delete, collectingInto(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("holds 9 byte(s)")
                .hasMessageContaining(
                        "primary-key column type cannot decode under"
                                + " 'decode.trailing-bytes' = 'reject'.")
                .hasCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void underDeleteAGarbageCollectionOfTheSelectedCellIsAKeyOnlyDelete() throws Exception {
        // A released behaviour change (#2557): the job used to fail on this mutation.
        SelectedCellRowDataDeserializationSchema schema =
                schema(
                        payload(
                                (bytes, out) -> {
                                    throw new AssertionError(
                                            "delete must not invoke the value format");
                                }),
                        new ChangeStreamReadableMetadata[0],
                        SelectedCellGarbageCollection.DELETE);
        List<RowData> output = new ArrayList<>();

        schema.deserialize(selectedCellCollection(), collectingInto(output));

        assertThat(output).hasSize(1);
        RowData row = output.get(0);
        assertThat(row.getRowKind()).isEqualTo(RowKind.DELETE);
        assertThat(row.getString(1).toString()).isEqualTo("row-1");
        assertThat(row.isNullAt(0)).isTrue();
        assertThat(row.isNullAt(2)).isTrue();
    }

    @Test
    void underIgnoreAGarbageCollectionOfTheSelectedCellEmitsNothing() throws Exception {
        // A released behaviour change (#2557): the job used to fail on this mutation.
        SelectedCellRowDataDeserializationSchema schema =
                schema(
                        payload(
                                (bytes, out) -> {
                                    throw new AssertionError(
                                            "a collection must not invoke the value format");
                                }),
                        new ChangeStreamReadableMetadata[0],
                        SelectedCellGarbageCollection.IGNORE);
        List<RowData> output = new ArrayList<>();

        schema.deserialize(selectedCellCollection(), collectingInto(output));

        assertThat(output).isEmpty();
    }

    /** A collection of the selected cell in the shape a measured one took (#2557). */
    private static BigtableChangeStreamMutation selectedCellCollection() {
        ChangeStreamRecordBuilder<ChangeStreamRecord> builder =
                new DefaultChangeStreamRecordAdapter().createChangeStreamRecordBuilder();
        builder.startGcMutation(
                ByteString.copyFromUtf8("row-1"), Instant.parse("2026-08-13T00:00:00Z"), 0);
        builder.deleteCells(FAMILY, QUALIFIER, Range.TimestampRange.create(0L, 2L));
        return TestBigtableChangeStreamMutations.convert(
                (ChangeStreamMutation)
                        builder.finishChangeStreamMutation(
                                "token", Instant.parse("2026-08-12T23:59:00Z")));
    }

    @Test
    void emitsNothingForAnUnrelatedMutation() throws Exception {
        SelectedCellRowDataDeserializationSchema schema =
                schema(
                        oneRow(StringData.fromString("unused"), 0),
                        new ChangeStreamReadableMetadata[0]);
        List<RowData> output = new ArrayList<>();

        schema.deserialize(unrelated(), collectingInto(output));

        assertThat(output).isEmpty();
    }

    @Test
    void rejectsZeroMultipleAndNullFormatRows() {
        assertFormatCardinality((bytes, out) -> {}, "emitted 0 rows");
        assertFormatCardinality(
                (bytes, out) -> {
                    out.collect(GenericRowData.of(StringData.fromString("one"), 1));
                    out.collect(GenericRowData.of(StringData.fromString("two"), 2));
                },
                "emitted 2 rows");
        SelectedCellRowDataDeserializationSchema schema =
                schema((bytes, out) -> out.collect(null), new ChangeStreamReadableMetadata[0]);
        assertThatThrownBy(() -> schema.deserialize(upsert(), collectingInto(new ArrayList<>())))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("must not collect null");
    }

    @Test
    void rejectsAFormatThatEmitsANonInsertRowDespiteItsDeclaredMode() {
        GenericRowData update = GenericRowData.of(StringData.fromString("Alice"), 7);
        update.setRowKind(RowKind.UPDATE_AFTER);
        SelectedCellRowDataDeserializationSchema schema =
                schema((bytes, out) -> out.collect(update), new ChangeStreamReadableMetadata[0]);

        assertThatThrownBy(() -> schema.deserialize(upsert(), collectingInto(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("declared an insert-only changelog")
                .hasMessageContaining("UPDATE_AFTER");
    }

    private static void assertFormatCardinality(
            CollectorDeserializer deserializer, String expected) {
        SelectedCellRowDataDeserializationSchema schema =
                schema(deserializer, new ChangeStreamReadableMetadata[0]);
        assertThatThrownBy(() -> schema.deserialize(upsert(), collectingInto(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("exactly one non-null row")
                .hasMessageContaining(expected);
    }

    private static SelectedCellRowDataDeserializationSchema schema(
            DeserializationSchema<RowData> payload, ChangeStreamReadableMetadata[] metadata) {
        return schema(payload, metadata, SelectedCellGarbageCollection.DELETE);
    }

    private static SelectedCellRowDataDeserializationSchema schema(
            DeserializationSchema<RowData> payload,
            ChangeStreamReadableMetadata[] metadata,
            SelectedCellGarbageCollection garbageCollection) {
        TypeInformation<RowData> producedType =
                InternalTypeInfo.of((RowType) PHYSICAL_TYPE.getLogicalType());
        return new SelectedCellRowDataDeserializationSchema(
                payload,
                new SelectedCellMutationClassifier(
                        FAMILY, QUALIFIER, "cluster-1", garbageCollection),
                TABLE_SCHEMA,
                TrailingBytes.IGNORE,
                metadata,
                producedType);
    }

    /**
     * A table whose commit columns sit on both sides of the key and of the payload, so a payload
     * field landing on a commit column's position, or the reverse, shows as a wrong value.
     */
    private static SelectedCellRowDataDeserializationSchema commitColumnSchema(
            DeserializationSchema<RowData> payload) {
        DataType type =
                DataTypes.ROW(
                        DataTypes.FIELD("commit_ts", DataTypes.TIMESTAMP_LTZ(9).notNull()),
                        DataTypes.FIELD("row_id", DataTypes.STRING().notNull()),
                        DataTypes.FIELD("name", DataTypes.STRING()),
                        DataTypes.FIELD("tie_breaker", DataTypes.INT().notNull()),
                        DataTypes.FIELD("score", DataTypes.INT()));
        SelectedCellTableSchema tableSchema =
                SelectedCellTableSchema.of(type, new int[] {1}, "commit_ts", "tie_breaker");
        assertThat(tableSchema.getPayloadDataType()).isEqualTo(TABLE_SCHEMA.getPayloadDataType());
        return new SelectedCellRowDataDeserializationSchema(
                payload,
                new SelectedCellMutationClassifier(
                        FAMILY, QUALIFIER, "cluster-1", SelectedCellGarbageCollection.DELETE),
                tableSchema,
                TrailingBytes.IGNORE,
                new ChangeStreamReadableMetadata[0],
                InternalTypeInfo.of((RowType) type.getLogicalType()));
    }

    private static SelectedCellRowDataDeserializationSchema schema(
            CollectorDeserializer payload, ChangeStreamReadableMetadata[] metadata) {
        return schema(payload(payload), metadata);
    }

    private static DeserializationSchema<RowData> payload(CollectorDeserializer deserializer) {
        return new DeserializationSchema<RowData>() {
            @Override
            public RowData deserialize(byte[] message) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void deserialize(byte[] message, Collector<RowData> out) throws IOException {
                deserializer.deserialize(message, out);
            }

            @Override
            public boolean isEndOfStream(RowData nextElement) {
                return false;
            }

            @Override
            public TypeInformation<RowData> getProducedType() {
                return InternalTypeInfo.of(
                        (RowType) TABLE_SCHEMA.getPayloadDataType().getLogicalType());
            }
        };
    }

    private static DeserializationSchema<RowData> oneRow(Object... fields) {
        return new DeserializationSchema<RowData>() {
            @Override
            public RowData deserialize(byte[] message) {
                return GenericRowData.of(fields);
            }

            @Override
            public boolean isEndOfStream(RowData nextElement) {
                return false;
            }

            @Override
            public TypeInformation<RowData> getProducedType() {
                return InternalTypeInfo.of(
                        (RowType) TABLE_SCHEMA.getPayloadDataType().getLogicalType());
            }
        };
    }

    private static BigtableChangeStreamMutation upsert() {
        return mutation(
                builder -> {
                    builder.deleteCells(FAMILY, QUALIFIER, Range.TimestampRange.unbounded());
                    builder.startCell(FAMILY, QUALIFIER, 1L);
                    builder.cellValue(ByteString.copyFromUtf8("payload"));
                    builder.finishCell();
                });
    }

    private static BigtableChangeStreamMutation delete() {
        return mutation(
                builder ->
                        builder.deleteCells(FAMILY, QUALIFIER, Range.TimestampRange.unbounded()));
    }

    private static BigtableChangeStreamMutation unrelated() {
        return mutation(builder -> builder.deleteFamily("other"));
    }

    private static BigtableChangeStreamMutation mutation(
            java.util.function.Consumer<ChangeStreamRecordBuilder<ChangeStreamRecord>> entries) {
        return mutation(ByteString.copyFromUtf8("row-1"), entries);
    }

    private static BigtableChangeStreamMutation mutation(
            ByteString rowKey,
            java.util.function.Consumer<ChangeStreamRecordBuilder<ChangeStreamRecord>> entries) {
        return mutation(rowKey, Instant.parse("2026-08-13T00:00:00Z"), 0, entries);
    }

    private static BigtableChangeStreamMutation mutation(
            ByteString rowKey,
            Instant commitTime,
            int tieBreaker,
            java.util.function.Consumer<ChangeStreamRecordBuilder<ChangeStreamRecord>> entries) {
        ChangeStreamRecordBuilder<ChangeStreamRecord> builder =
                new DefaultChangeStreamRecordAdapter().createChangeStreamRecordBuilder();
        builder.startUserMutation(rowKey, "cluster-1", commitTime, tieBreaker);
        entries.accept(builder);
        return TestBigtableChangeStreamMutations.convert(
                (ChangeStreamMutation)
                        builder.finishChangeStreamMutation(
                                "token", Instant.parse("2026-08-12T23:59:00Z")));
    }

    private static Collector<RowData> collectingInto(List<RowData> output) {
        return new Collector<RowData>() {
            @Override
            public void collect(RowData record) {
                output.add(record);
            }

            @Override
            public void close() {}
        };
    }

    @FunctionalInterface
    private interface CollectorDeserializer {
        void deserialize(byte[] bytes, Collector<RowData> out) throws IOException;
    }
}
