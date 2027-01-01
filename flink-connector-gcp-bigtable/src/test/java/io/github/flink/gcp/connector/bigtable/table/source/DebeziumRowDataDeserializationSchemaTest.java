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

import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation.MutationType;
import io.github.flink.gcp.connector.bigtable.table.ChangeStreamDebeziumInputMode;
import io.github.flink.gcp.connector.bigtable.table.SelectedCellGarbageCollection;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DebeziumRowDataDeserializationSchemaTest {

    private static final TableDestination TABLE =
            TableDestination.of("my-project", "my-instance", "profiles");
    private static final String FAMILY = "state";
    private static final ByteString QUALIFIER = ByteString.copyFromUtf8("current");
    private static final Instant COMMIT = Instant.parse("2026-12-20T01:02:03.123456789Z");
    private static final Instant NOW = Instant.parse("2026-12-20T05:06:07.987654321Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

    private static final DataType IMAGE_TYPE =
            DataTypes.ROW(
                    DataTypes.FIELD("name", DataTypes.STRING()),
                    DataTypes.FIELD("profile_id", DataTypes.STRING()),
                    DataTypes.FIELD("tier", DataTypes.STRING()));
    private static final RowType IMAGE = (RowType) IMAGE_TYPE.getLogicalType();

    @Test
    void theEnvelopeInputWrapsEveryEntryKindAsACreate() throws Exception {
        BigtableChangeStreamMutation mutation =
                mutation(
                        MutationType.USER,
                        "cluster-a",
                        new BigtableChangeStreamMutation.SetCellEntry(
                                "family",
                                ByteString.copyFrom(new byte[] {0, (byte) 0xff}),
                                123_456L,
                                ByteString.copyFromUtf8("value")),
                        new BigtableChangeStreamMutation.DeleteCellsEntry(
                                "family",
                                ByteString.EMPTY,
                                new BigtableChangeStreamMutation.TimestampRange(
                                        BigtableChangeStreamMutation.TimestampBound.closed(0L),
                                        BigtableChangeStreamMutation.TimestampBound.open(0L))),
                        new BigtableChangeStreamMutation.DeleteFamilyEntry("family"),
                        new BigtableChangeStreamMutation.AddToCellEntry(
                                "aggregate",
                                new BigtableChangeStreamMutation.RawValue(
                                        ByteString.copyFromUtf8("q")),
                                new BigtableChangeStreamMutation.RawTimestamp(456_789L),
                                new BigtableChangeStreamMutation.Int64Value(7L)),
                        new BigtableChangeStreamMutation.MergeToCellEntry(
                                "aggregate",
                                new BigtableChangeStreamMutation.RawValue(
                                        ByteString.copyFromUtf8("q")),
                                new BigtableChangeStreamMutation.RawTimestamp(987_654L),
                                new BigtableChangeStreamMutation.BytesValue(
                                        ByteString.copyFromUtf8("fragment"))));

        RowData row = only(envelopeSchema(), mutation);

        assertThat(row.getRowKind()).isEqualTo(RowKind.INSERT);
        assertThat(row.isNullAt(0)).as("before").isTrue();
        RowData after = row.getRow(1, 2);
        RowData expected = new BigtableChangeStreamMutationToRowDataConverter().convert(mutation);
        assertThat(after.getBinary(0)).isEqualTo(expected.getBinary(0));
        assertThat(after.getArray(1)).isEqualTo(expected.getArray(1));
        assertThat(after.getArray(1).size()).isEqualTo(5);
        assertThat(row.getString(2).toString()).isEqualTo("c");
        assertFullSource(row.getRow(3, 14), "USER", "cluster-a", -4, null, null);
        assertThat(row.getLong(4)).isEqualTo(NOW.toEpochMilli());
        assertThat(row.getLong(5)).isEqualTo(1_797_743_167_987_654L);
        assertThat(row.getLong(6)).isEqualTo(1_797_743_167_987_654_321L);
    }

    @Test
    void theEnvelopeInputKeepsAGarbageCollectionAsACreateWithoutASourceCluster() throws Exception {
        RowData row =
                only(
                        envelopeSchema(),
                        mutation(
                                MutationType.GARBAGE_COLLECTION,
                                "",
                                new BigtableChangeStreamMutation.DeleteFamilyEntry(FAMILY)));

        assertThat(row.getString(2).toString()).isEqualTo("c");
        RowData source = row.getRow(3, 14);
        assertThat(source.getString(9).toString()).isEqualTo("GARBAGE_COLLECTION");
        assertThat(source.isNullAt(10)).isTrue();
    }

    @Test
    void aReplacementIsAnUpdateWithAKeyOnlyBefore() throws Exception {
        RowData row =
                only(
                        selectedCellSchema("cluster-a", oneRow("Ada", "gold")),
                        mutation(MutationType.USER, "cluster-a", deleteColumn(), set("payload")));

        assertThat(row.getString(2).toString()).isEqualTo("u");
        RowData before = row.getRow(0, 3);
        assertThat(before.isNullAt(0)).isTrue();
        assertThat(before.getString(1).toString()).isEqualTo("row-1");
        assertThat(before.isNullAt(2)).isTrue();
        RowData after = row.getRow(1, 3);
        assertThat(after.getString(0).toString()).isEqualTo("Ada");
        assertThat(after.getString(1).toString()).isEqualTo("row-1");
        assertThat(after.getString(2).toString()).isEqualTo("gold");
        assertFullSource(row.getRow(3, 14), "USER", "cluster-a", -4, FAMILY, QUALIFIER);
    }

    @Test
    void aFullDeleteIsADeleteWithAKeyOnlyBeforeAndNoAfter() throws Exception {
        RowData row =
                only(
                        selectedCellSchema("cluster-a", unusedFormat()),
                        mutation(
                                MutationType.USER,
                                "cluster-a",
                                new BigtableChangeStreamMutation.DeleteFamilyEntry(FAMILY)));

        assertThat(row.getString(2).toString()).isEqualTo("d");
        assertThat(row.getRow(0, 3).getString(1).toString()).isEqualTo("row-1");
        assertThat(row.isNullAt(1)).as("after").isTrue();
    }

    @Test
    void underDeleteAGarbageCollectionOfTheSelectedCellIsADeleteWhateverItsRange()
            throws Exception {
        for (BigtableChangeStreamMutation.Entry entry : selectedCellCollections()) {
            // A garbage-collection mutation has no source cluster, so the configured one is
            // not compared: the schema is configured for a cluster no mutation names.
            RowData row =
                    only(
                            selectedCellSchema("cluster-z", unusedFormat()),
                            mutation(MutationType.GARBAGE_COLLECTION, "", entry));

            assertThat(row.getString(2).toString()).as("op for %s", entry.getKind()).isEqualTo("d");
            assertThat(row.getRow(0, 3).getString(1).toString()).isEqualTo("row-1");
            RowData source = row.getRow(3, 14);
            assertThat(source.getString(9).toString()).isEqualTo("GARBAGE_COLLECTION");
            assertThat(source.isNullAt(10)).isTrue();
            assertThat(source.getString(12).toString()).isEqualTo(FAMILY);
            assertThat(source.getBinary(13)).isEqualTo(QUALIFIER.toByteArray());
        }
    }

    @Test
    void underIgnoreAGarbageCollectionOfTheSelectedCellEmitsNothing() throws Exception {
        for (BigtableChangeStreamMutation.Entry entry : selectedCellCollections()) {
            List<RowData> output = new ArrayList<>();
            selectedCellSchema("cluster-a", unusedFormat(), SelectedCellGarbageCollection.IGNORE)
                    .deserialize(
                            mutation(MutationType.GARBAGE_COLLECTION, "", entry),
                            collectingInto(output));

            assertThat(output).as("output for %s", entry.getKind()).isEmpty();
        }
    }

    private static List<BigtableChangeStreamMutation.Entry> selectedCellCollections() {
        return Arrays.asList(
                new BigtableChangeStreamMutation.DeleteCellsEntry(
                        FAMILY,
                        QUALIFIER,
                        new BigtableChangeStreamMutation.TimestampRange(
                                BigtableChangeStreamMutation.TimestampBound.closed(5L),
                                BigtableChangeStreamMutation.TimestampBound.open(9L))),
                deleteColumn(),
                new BigtableChangeStreamMutation.DeleteFamilyEntry(FAMILY));
    }

    @Test
    void aDeleteReportsTheSelectedCellAndKeepsAnEmptyQualifierDistinctFromNull() throws Exception {
        DebeziumRowDataDeserializationSchema schema =
                new DebeziumRowDataDeserializationSchema(
                        selectedCellLayout(),
                        new SelectedCellMutationClassifier(
                                FAMILY,
                                ByteString.EMPTY,
                                "cluster-a",
                                SelectedCellGarbageCollection.DELETE),
                        decoder(unusedFormat()),
                        new ChangeStreamReadableMetadata[0],
                        TypeInformation.of(RowData.class),
                        CLOCK);

        RowData row =
                only(
                        schema,
                        mutation(
                                MutationType.USER,
                                "cluster-a",
                                new BigtableChangeStreamMutation.DeleteFamilyEntry(FAMILY)));

        assertThat(row.getString(2).toString()).isEqualTo("d");
        RowData source = row.getRow(3, 14);
        assertThat(source.getString(12).toString()).isEqualTo(FAMILY);
        assertThat(source.isNullAt(13)).as("an empty qualifier is not null").isFalse();
        assertThat(source.getBinary(13)).isEmpty();
    }

    @Test
    void aGarbageCollectionOfAnotherCellEmitsNothing() throws Exception {
        List<RowData> output = new ArrayList<>();
        selectedCellSchema("cluster-a", unusedFormat())
                .deserialize(
                        mutation(
                                MutationType.GARBAGE_COLLECTION,
                                "",
                                new BigtableChangeStreamMutation.DeleteCellsEntry(
                                        FAMILY,
                                        ByteString.copyFromUtf8("other"),
                                        new BigtableChangeStreamMutation.TimestampRange(
                                                BigtableChangeStreamMutation.TimestampBound
                                                        .unbounded(),
                                                BigtableChangeStreamMutation.TimestampBound
                                                        .unbounded())),
                                new BigtableChangeStreamMutation.DeleteFamilyEntry("other")),
                        collectingInto(output));

        assertThat(output).isEmpty();
    }

    @Test
    void aUserWriteFromAnotherClusterStillFails() {
        assertThatThrownBy(
                        () ->
                                selectedCellSchema("cluster-a", unusedFormat())
                                        .deserialize(
                                                mutation(
                                                        MutationType.USER,
                                                        "cluster-b",
                                                        deleteColumn()),
                                                collectingInto(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("came from source cluster 'cluster-b'");
    }

    @Test
    void fillsTheKeyCopyAndAppendsMetadataAfterTheDeclaredRow() throws Exception {
        RowType value =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("op", DataTypes.STRING()),
                                        DataTypes.FIELD("key_profile_id", DataTypes.STRING()),
                                        DataTypes.FIELD("after", IMAGE_TYPE),
                                        DataTypes.FIELD("before", IMAGE_TYPE),
                                        DataTypes.FIELD(
                                                "source",
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "tie_breaker", DataTypes.INT()),
                                                        DataTypes.FIELD(
                                                                "selected_cell_qualifier",
                                                                DataTypes.BYTES().notNull()),
                                                        DataTypes.FIELD(
                                                                "ts_ns", DataTypes.BIGINT()))))
                                .getLogicalType();
        DebeziumRowLayout layout =
                DebeziumRowLayout.of(
                        ChangeStreamDebeziumInputMode.SELECTED_CELL,
                        value,
                        "key_",
                        TABLE,
                        "profile");
        DebeziumRowDataDeserializationSchema schema =
                new DebeziumRowDataDeserializationSchema(
                        layout,
                        new SelectedCellMutationClassifier(
                                FAMILY,
                                QUALIFIER,
                                "cluster-a",
                                SelectedCellGarbageCollection.DELETE),
                        decoder(oneRow("Ada", "gold")),
                        new ChangeStreamReadableMetadata[] {
                            ChangeStreamReadableMetadata.MUTATION_TYPE
                        },
                        TypeInformation.of(RowData.class),
                        CLOCK);
        List<RowData> output = new ArrayList<>();

        schema.deserialize(
                mutation(MutationType.USER, "cluster-a", deleteColumn(), set("payload")),
                collectingInto(output));

        RowData row = output.get(0);
        assertThat(row.getArity()).isEqualTo(6);
        assertThat(row.getString(0).toString()).isEqualTo("u");
        assertThat(row.getString(1).toString()).isEqualTo("row-1");
        RowData source = row.getRow(4, 3);
        assertThat(source.getInt(0)).isEqualTo(-4);
        assertThat(source.getBinary(1)).isEqualTo(QUALIFIER.toByteArray());
        assertThat(source.getLong(2)).isEqualTo(1_797_728_523_123_456_789L);
        assertThat(row.getString(5).toString()).isEqualTo("USER");
    }

    @Test
    void theOuterTimestampsAreSampledOncePerMutation() throws Exception {
        // Each instant() call moves the clock on by a second, so a second sample would put the
        // three timestamps a second apart.
        Clock advancing = new AdvancingClock(NOW, Duration.ofSeconds(1));
        DebeziumRowDataDeserializationSchema envelope =
                new DebeziumRowDataDeserializationSchema(
                        envelopeLayout(),
                        null,
                        null,
                        new ChangeStreamReadableMetadata[0],
                        TypeInformation.of(RowData.class),
                        advancing);
        DebeziumRowDataDeserializationSchema selectedCell =
                new DebeziumRowDataDeserializationSchema(
                        selectedCellLayout(),
                        new SelectedCellMutationClassifier(
                                FAMILY,
                                QUALIFIER,
                                "cluster-a",
                                SelectedCellGarbageCollection.DELETE),
                        decoder(oneRow("Ada", "gold")),
                        new ChangeStreamReadableMetadata[0],
                        TypeInformation.of(RowData.class),
                        advancing);

        for (RowData row :
                Arrays.asList(
                        only(
                                envelope,
                                mutation(
                                        MutationType.USER,
                                        "cluster-a",
                                        new BigtableChangeStreamMutation.DeleteFamilyEntry(
                                                FAMILY))),
                        only(
                                selectedCell,
                                mutation(
                                        MutationType.USER,
                                        "cluster-a",
                                        deleteColumn(),
                                        set("payload"))))) {
            long millis = row.getLong(4);
            long micros = row.getLong(5);
            long nanos = row.getLong(6);
            assertThat(Math.floorDiv(micros, 1_000L)).as("ts_us against ts_ms").isEqualTo(millis);
            assertThat(Math.floorDiv(nanos, 1_000L)).as("ts_ns against ts_us").isEqualTo(micros);
            assertThat(nanos % 1_000_000_000L).isEqualTo(NOW.getNano());
        }
    }

    @Test
    void aRowDeleteOfOneDeleteFamilyPerFamilyIsADelete() throws Exception {
        // The shape a real row deletion arrived in (#2557): one DeleteFamily per family.
        RowData row =
                only(
                        selectedCellSchema("cluster-a", unusedFormat()),
                        mutation(
                                MutationType.USER,
                                "cluster-a",
                                new BigtableChangeStreamMutation.DeleteFamilyEntry("audit"),
                                new BigtableChangeStreamMutation.DeleteFamilyEntry(FAMILY),
                                new BigtableChangeStreamMutation.DeleteFamilyEntry("meta")));

        assertThat(row.getString(2).toString()).isEqualTo("d");
        assertThat(row.getRow(0, 3).getString(1).toString()).isEqualTo("row-1");
        assertThat(row.isNullAt(1)).as("after").isTrue();
    }

    @Test
    void aReplacementWrittenAsAZeroBoundedDeleteAndASetIsAnUpdate() throws Exception {
        // The shape a real full-column delete arrived in (#2557): CLOSED(0)..OPEN(0).
        RowData row =
                only(
                        selectedCellSchema("cluster-a", oneRow("Ada", "gold")),
                        mutation(
                                MutationType.USER,
                                "cluster-a",
                                new BigtableChangeStreamMutation.DeleteCellsEntry(
                                        FAMILY,
                                        QUALIFIER,
                                        new BigtableChangeStreamMutation.TimestampRange(
                                                BigtableChangeStreamMutation.TimestampBound.closed(
                                                        0L),
                                                BigtableChangeStreamMutation.TimestampBound.open(
                                                        0L))),
                                set("payload")));

        assertThat(row.getString(2).toString()).isEqualTo("u");
        assertThat(row.getRow(0, 3).getString(1).toString()).isEqualTo("row-1");
        assertThat(row.getRow(1, 3).getString(0).toString()).isEqualTo("Ada");
        assertThat(row.getRow(1, 3).getString(2).toString()).isEqualTo("gold");
    }

    @Test
    void anUnboundDataStreamLayoutRefusesToOpen() throws Exception {
        DebeziumRowDataDeserializationSchema unbound =
                DebeziumRowDataDeserializationSchema.envelopeDataStream();

        assertThat(unbound.isSourceBound()).isFalse();
        assertThatThrownBy(() -> unbound.open(null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("reports no table or application profile");
        DebeziumRowDataDeserializationSchema bound = unbound.bindSource(TABLE, "profile");
        assertThat(bound.isSourceBound()).isTrue();
        bound.open(null);
    }

    @Test
    void epochUnitsKeepTheLowerBoundInRangeAndRefuseOverflow() throws Exception {
        assertThat(DebeziumRowLayout.epochUnits(Instant.ofEpochSecond(-1, 500_000_000), 1_000))
                .isEqualTo(-500L);
        assertThatThrownBy(() -> DebeziumRowLayout.epochUnits(Instant.MAX, 1_000_000_000))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("exceeds the BIGINT range");
    }

    private static void assertFullSource(
            RowData source,
            String mutationType,
            String cluster,
            int tieBreaker,
            @Nullable String selectedFamily,
            @Nullable ByteString selectedQualifier) {
        assertThat(source.getString(0).toString()).isEqualTo("bigtable");
        assertThat(source.getLong(1)).isEqualTo(COMMIT.toEpochMilli());
        assertThat(source.getLong(2)).isEqualTo(1_797_728_523_123_456L);
        assertThat(source.getLong(3)).isEqualTo(1_797_728_523_123_456_789L);
        assertThat(source.getString(4).toString()).isEqualTo("false");
        assertThat(source.getString(5).toString()).isEqualTo("my-project");
        assertThat(source.getString(6).toString()).isEqualTo("my-instance");
        assertThat(source.getString(7).toString()).isEqualTo("profiles");
        assertThat(source.getString(8).toString()).isEqualTo("profile");
        assertThat(source.getString(9).toString()).isEqualTo(mutationType);
        assertThat(source.getString(10).toString()).isEqualTo(cluster);
        assertThat(source.getInt(11)).isEqualTo(tieBreaker);
        if (selectedFamily == null) {
            assertThat(source.isNullAt(12)).as("selected_cell_family").isTrue();
            assertThat(source.isNullAt(13)).as("selected_cell_qualifier").isTrue();
        } else {
            assertThat(source.getString(12).toString()).isEqualTo(selectedFamily);
            assertThat(source.getBinary(13)).isEqualTo(selectedQualifier.toByteArray());
        }
    }

    private static RowData only(
            DebeziumRowDataDeserializationSchema schema, BigtableChangeStreamMutation mutation)
            throws IOException {
        List<RowData> output = new ArrayList<>();
        schema.deserialize(mutation, collectingInto(output));
        assertThat(output).hasSize(1);
        return output.get(0);
    }

    private static DebeziumRowLayout envelopeLayout() {
        return DebeziumRowLayout.envelopeDataStream().bindSource(TABLE, "profile");
    }

    private static DebeziumRowLayout selectedCellLayout() {
        return DebeziumRowLayout.selectedCellDataStream(IMAGE, "profile_id")
                .bindSource(TABLE, "profile");
    }

    private static DebeziumRowDataDeserializationSchema envelopeSchema() {
        return new DebeziumRowDataDeserializationSchema(
                envelopeLayout(),
                null,
                null,
                new ChangeStreamReadableMetadata[0],
                TypeInformation.of(RowData.class),
                CLOCK);
    }

    private static DebeziumRowDataDeserializationSchema selectedCellSchema(
            String cluster, DeserializationSchema<RowData> format) {
        return selectedCellSchema(cluster, format, SelectedCellGarbageCollection.DELETE);
    }

    private static DebeziumRowDataDeserializationSchema selectedCellSchema(
            String cluster,
            DeserializationSchema<RowData> format,
            SelectedCellGarbageCollection garbageCollection) {
        return new DebeziumRowDataDeserializationSchema(
                selectedCellLayout(),
                new SelectedCellMutationClassifier(FAMILY, QUALIFIER, cluster, garbageCollection),
                decoder(format),
                new ChangeStreamReadableMetadata[0],
                TypeInformation.of(RowData.class),
                CLOCK);
    }

    private static SelectedCellDecoder decoder(DeserializationSchema<RowData> format) {
        return new SelectedCellDecoder(
                format,
                DataTypes.STRING().getLogicalType(),
                TrailingBytes.IGNORE,
                "row-key field",
                "'decode.trailing-bytes' = 'ignore'",
                selectedCellLayout().getImageType().getFieldCount() - 1,
                "'value.format' must decode exactly those fields.");
    }

    private static BigtableChangeStreamMutation mutation(
            MutationType type, String cluster, BigtableChangeStreamMutation.Entry... entries) {
        return new BigtableChangeStreamMutation(
                ByteString.copyFromUtf8("row-1"),
                type,
                cluster,
                COMMIT,
                -4,
                "token",
                Instant.parse("2026-12-20T00:00:00Z"),
                Arrays.asList(entries));
    }

    private static BigtableChangeStreamMutation.Entry deleteColumn() {
        return new BigtableChangeStreamMutation.DeleteCellsEntry(
                FAMILY,
                QUALIFIER,
                new BigtableChangeStreamMutation.TimestampRange(
                        BigtableChangeStreamMutation.TimestampBound.unbounded(),
                        BigtableChangeStreamMutation.TimestampBound.unbounded()));
    }

    private static BigtableChangeStreamMutation.Entry set(String value) {
        return new BigtableChangeStreamMutation.SetCellEntry(
                FAMILY, QUALIFIER, 1L, ByteString.copyFromUtf8(value));
    }

    private static DeserializationSchema<RowData> oneRow(String name, String tier) {
        return format(
                (bytes, out) ->
                        out.collect(
                                GenericRowData.of(
                                        StringData.fromString(name), StringData.fromString(tier))));
    }

    private static DeserializationSchema<RowData> unusedFormat() {
        return format(
                (bytes, out) -> {
                    throw new AssertionError("a delete must not invoke the value format");
                });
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

    /** A clock that moves on by a fixed step after every reading. */
    private static final class AdvancingClock extends Clock {
        private final Duration step;
        private Instant next;

        AdvancingClock(Instant start, Duration step) {
            this.next = start;
            this.step = step;
        }

        @Override
        public Instant instant() {
            Instant current = next;
            next = next.plus(step);
            return current;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            throw new UnsupportedOperationException();
        }
    }

    @FunctionalInterface
    private interface CollectorDeserializer {
        void deserialize(byte[] message, Collector<RowData> out) throws IOException;
    }

    private static DeserializationSchema<RowData> format(CollectorDeserializer deserializer) {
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
                        (RowType)
                                DataTypes.ROW(
                                                DataTypes.FIELD("name", DataTypes.STRING()),
                                                DataTypes.FIELD("tier", DataTypes.STRING()))
                                        .getLogicalType());
            }
        };
    }
}
