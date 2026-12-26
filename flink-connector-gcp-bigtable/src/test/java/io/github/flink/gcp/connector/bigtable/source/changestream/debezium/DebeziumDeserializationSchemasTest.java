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

package io.github.flink.gcp.connector.bigtable.source.changestream.debezium;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;
import org.apache.flink.util.InstantiationUtil;

import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamSourceDescription;
import io.github.flink.gcp.connector.bigtable.table.SelectedCellGarbageCollection;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DebeziumDeserializationSchemasTest {

    private static final TableDestination TABLE =
            TableDestination.of("my-project", "my-instance", "profiles");
    private static final ByteString QUALIFIER = ByteString.copyFromUtf8("current");

    private static final RowType IMAGE =
            (RowType)
                    DataTypes.ROW(
                                    DataTypes.FIELD("profile_id", DataTypes.STRING().notNull()),
                                    DataTypes.FIELD("name", DataTypes.STRING().notNull()),
                                    DataTypes.FIELD("tier", DataTypes.STRING()))
                            .getLogicalType();

    @Test
    void theMutationSchemaHasTheFixedLayoutAndTypeInformation() throws Exception {
        DebeziumMutationDeserializationSchema schema =
                new DebeziumMutationDeserializationSchema()
                        .forSource(
                                new BigtableChangeStreamSourceDescription(TABLE, "profile", false));

        assertThat(schema.getValueType().getFieldNames())
                .containsExactly("before", "after", "op", "source", "ts_ms", "ts_us", "ts_ns");
        assertThat(((RowType) schema.getValueType().getTypeAt(3)).getFieldNames())
                .containsExactly(
                        "connector",
                        "ts_ms",
                        "ts_us",
                        "ts_ns",
                        "snapshot",
                        "project_id",
                        "instance_id",
                        "table",
                        "app_profile_id",
                        "mutation_type",
                        "source_cluster_id",
                        "tie_breaker",
                        "selected_cell_family",
                        "selected_cell_qualifier");
        RowType source = (RowType) schema.getValueType().getTypeAt(3);
        assertThat(source.getTypeAt(12)).isEqualTo(DataTypes.STRING().getLogicalType());
        assertThat(source.getTypeAt(13)).isEqualTo(DataTypes.BYTES().getLogicalType());
        assertThat(schema.getProducedType()).isEqualTo(InternalTypeInfo.of(schema.getValueType()));

        List<RowData> output = new ArrayList<>();
        DebeziumMutationDeserializationSchema cloned = InstantiationUtil.clone(schema);
        cloned.open(null);
        cloned.deserialize(
                mutation(
                        BigtableChangeStreamMutation.MutationType.USER,
                        "cluster-a",
                        new BigtableChangeStreamMutation.DeleteFamilyEntry("state")),
                collectingInto(output));
        assertThat(output).hasSize(1);
        assertThat(output.get(0).getString(2).toString()).isEqualTo("c");
        RowData sourceRow = output.get(0).getRow(3, 14);
        assertThat(sourceRow.getString(5).toString()).isEqualTo("my-project");
        assertThat(sourceRow.getString(6).toString()).isEqualTo("my-instance");
        assertThat(sourceRow.getString(7).toString()).isEqualTo("profiles");
        assertThat(sourceRow.getString(8).toString()).isEqualTo("profile");
        assertThat(sourceRow.isNullAt(12)).as("selected_cell_family").isTrue();
        assertThat(sourceRow.isNullAt(13)).as("selected_cell_qualifier").isTrue();
    }

    @Test
    void theMutationSchemaEmitsAMutationWhoseEntriesWereAllFilteredOutWithEmptyEntries()
            throws Exception {
        // What the source hands the schema when its entry filters retain nothing and
        // skipMessagesWithoutChange is false.
        List<RowData> output = new ArrayList<>();
        new DebeziumMutationDeserializationSchema()
                .forSource(new BigtableChangeStreamSourceDescription(TABLE, "profile", false))
                .deserialize(
                        mutation(BigtableChangeStreamMutation.MutationType.USER, "cluster-a"),
                        collectingInto(output));

        assertThat(output).hasSize(1);
        assertThat(output.get(0).getString(2).toString()).isEqualTo("c");
        RowData after = output.get(0).getRow(1, 2);
        assertThat(after.getBinary(0)).isEqualTo("row-1".getBytes(StandardCharsets.UTF_8));
        assertThat(after.getArray(1).size()).isZero();
    }

    @Test
    void aSchemaNoSourceDescribedFailsWhenOpened() throws Exception {
        // What a schema wrapped in a user's deserializer that does not forward forSource meets.
        assertThatThrownBy(() -> new DebeziumMutationDeserializationSchema().open(null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(
                        "DebeziumMutationDeserializationSchema reports no table or application"
                                + " profile: pass it to"
                                + " BigtableChangeStreamSourceBuilder#deserializer, and have a"
                                + " wrapping deserializer forward forSource(...) to it.");
        AtomicBoolean opened = new AtomicBoolean();
        DebeziumSelectedCellDeserializationSchema unbound = selectedCell(value(opened)).build();
        assertThatThrownBy(() -> unbound.open(null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "DebeziumSelectedCellDeserializationSchema reports no table or"
                                + " application profile: pass it to"
                                + " BigtableChangeStreamSourceBuilder#deserializer");
        assertThat(opened).as("the value deserializer of an unbound schema").isFalse();

        // Binding returns a copy; the configured schema stays unbound.
        unbound.forSource(new BigtableChangeStreamSourceDescription(TABLE, "profile", false))
                .open(null);
        assertThat(opened).isTrue();
        assertThatThrownBy(() -> unbound.open(null)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void theSelectedCellSchemaRefusesASourceThatFiltersEntries() {
        DebeziumSelectedCellDeserializationSchema schema =
                selectedCell(value(new AtomicBoolean())).build();
        assertThatThrownBy(
                        () ->
                                schema.forSource(
                                        new BigtableChangeStreamSourceDescription(
                                                TABLE, "profile", true)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "DebeziumSelectedCellDeserializationSchema must see every entry of a"
                                + " mutation");
        assertThat(
                        new DebeziumMutationDeserializationSchema()
                                .forSource(
                                        new BigtableChangeStreamSourceDescription(
                                                TABLE, "profile", true)))
                .as("the envelope reports every entry the source passes, so filters are allowed")
                .isNotNull();
    }

    @Test
    void theSelectedCellSchemaMakesNonKeyFieldsNullableAndOpensItsValueDeserializer()
            throws Exception {
        AtomicBoolean opened = new AtomicBoolean();
        DebeziumSelectedCellDeserializationSchema schema =
                selectedCell(value(opened))
                        .garbageCollection(SelectedCellGarbageCollection.DELETE)
                        .build()
                        .forSource(
                                new BigtableChangeStreamSourceDescription(TABLE, "profile", false));

        RowType image = schema.getImageType();
        assertThat(image.isNullable()).isTrue();
        assertThat(image.getTypeAt(0).isNullable()).as("the row-key field").isFalse();
        assertThat(image.getTypeAt(1).isNullable()).isTrue();
        assertThat(image.getTypeAt(2).isNullable()).isTrue();
        assertThat(schema.getValueType().getTypeAt(0)).isEqualTo(image);
        assertThat(schema.getValueType().getTypeAt(1)).isEqualTo(image);
        assertThat(schema.getKeyType().getFieldNames()).containsExactly("profile_id");
        assertThat(schema.getKeyType().getTypeAt(0))
                .isEqualTo(DataTypes.STRING().notNull().getLogicalType());
        assertThat(schema.getProducedType()).isEqualTo(InternalTypeInfo.of(schema.getValueType()));
        assertThat(schema.getPayloadType().getFieldNames()).containsExactly("name", "tier");
        assertThat(schema.getPayloadType().getChildren())
                .allSatisfy(type -> assertThat(type.isNullable()).isTrue());

        schema.open(null);
        assertThat(opened).isTrue();

        List<RowData> output = new ArrayList<>();
        schema.deserialize(
                mutation(
                        BigtableChangeStreamMutation.MutationType.USER,
                        "cluster-a",
                        new BigtableChangeStreamMutation.DeleteFamilyEntry("state"),
                        new BigtableChangeStreamMutation.SetCellEntry(
                                "state", QUALIFIER, 1L, ByteString.copyFromUtf8("Ada|gold"))),
                collectingInto(output));
        schema.deserialize(
                mutation(
                        BigtableChangeStreamMutation.MutationType.GARBAGE_COLLECTION,
                        "",
                        new BigtableChangeStreamMutation.DeleteFamilyEntry("state")),
                collectingInto(output));

        assertThat(output).hasSize(2);
        RowData update = output.get(0);
        assertThat(update.getString(2).toString()).isEqualTo("u");
        assertThat(update.getRow(1, 3).getString(1).toString()).isEqualTo("Ada");
        RowData delete = output.get(1);
        assertThat(delete.getString(2).toString()).isEqualTo("d");
        assertThat(delete.isNullAt(1)).isTrue();
        for (RowData record : output) {
            RowData source = record.getRow(3, 14);
            assertThat(source.getString(12).toString()).isEqualTo("state");
            assertThat(source.getBinary(13)).isEqualTo(QUALIFIER.toByteArray());
        }

        // The key comes from after for an update and from the key-only before for a delete.
        List<RowData> keys = new ArrayList<>();
        DebeziumSelectedCellKeySerializationSchema keySerializer =
                schema.keySerializationSchema(
                        row -> {
                            keys.add(row);
                            return row.getString(0).toBytes();
                        });
        keySerializer.open(null);
        assertThat(new String(keySerializer.serialize(update), StandardCharsets.UTF_8))
                .isEqualTo("row-1");
        assertThat(new String(keySerializer.serialize(delete), StandardCharsets.UTF_8))
                .isEqualTo("row-1");
        assertThat(keys).allSatisfy(key -> assertThat(key.getArity()).isEqualTo(1));
    }

    @Test
    void theSelectedCellSchemaIgnoresAGarbageCollectionOfTheSelectedCellByDefault()
            throws Exception {
        DebeziumSelectedCellDeserializationSchema schema =
                selectedCell(value(new AtomicBoolean()))
                        .build()
                        .forSource(
                                new BigtableChangeStreamSourceDescription(TABLE, "profile", false));
        schema.open(null);
        List<RowData> output = new ArrayList<>();

        schema.deserialize(
                mutation(
                        BigtableChangeStreamMutation.MutationType.GARBAGE_COLLECTION,
                        "",
                        new BigtableChangeStreamMutation.DeleteFamilyEntry("state")),
                collectingInto(output));

        assertThat(output).isEmpty();
    }

    @Test
    void aKeySerializerReturningNullFailsRatherThanSkips() throws Exception {
        DebeziumSelectedCellDeserializationSchema schema =
                selectedCell(value(new AtomicBoolean()))
                        .build()
                        .forSource(
                                new BigtableChangeStreamSourceDescription(TABLE, "profile", false));
        SerializationSchema<RowData> nulls = row -> null;
        DebeziumSelectedCellKeySerializationSchema keySerializer =
                schema.keySerializationSchema(nulls);
        List<RowData> output = new ArrayList<>();
        schema.deserialize(
                mutation(
                        BigtableChangeStreamMutation.MutationType.USER,
                        "cluster-a",
                        new BigtableChangeStreamMutation.DeleteFamilyEntry("state")),
                collectingInto(output));

        assertThatThrownBy(() -> keySerializer.serialize(output.get(0)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("returned null");
    }

    @Test
    void theSelectedCellBuilderRequiresEverySettingAndADecodableKeyField() {
        assertThatThrownBy(() -> DebeziumSelectedCellDeserializationSchema.builder().build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("imageType(...)");
        assertThatThrownBy(
                        () ->
                                DebeziumSelectedCellDeserializationSchema.builder()
                                        .garbageCollection(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("garbageCollection must not be null");
        for (String missing :
                Arrays.asList(
                        "imageType",
                        "rowKeyField",
                        "family",
                        "qualifier",
                        "sourceClusterId",
                        "valueDeserializer")) {
            DebeziumSelectedCellDeserializationSchema.Builder builder =
                    DebeziumSelectedCellDeserializationSchema.builder();
            if (!missing.equals("imageType")) {
                builder.imageType(IMAGE);
            }
            if (!missing.equals("rowKeyField")) {
                builder.rowKeyField("profile_id");
            }
            if (!missing.equals("family")) {
                builder.family("state");
            }
            if (!missing.equals("qualifier")) {
                builder.qualifier(QUALIFIER);
            }
            if (!missing.equals("sourceClusterId")) {
                builder.sourceClusterId("cluster-a");
            }
            if (!missing.equals("valueDeserializer")) {
                builder.valueDeserializer(value(new AtomicBoolean()));
            }
            assertThatThrownBy(builder::build)
                    .as("without %s", missing)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(missing + "(...)");
        }

        assertThatThrownBy(
                        () ->
                                selectedCell(value(new AtomicBoolean()))
                                        .rowKeyField("missing")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rowKeyField(...) names 'missing'");
        RowType arrayKey =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("ids", DataTypes.ARRAY(DataTypes.INT())),
                                        DataTypes.FIELD("name", DataTypes.STRING()))
                                .getLogicalType();
        assertThatThrownBy(
                        () ->
                                selectedCell(value(new AtomicBoolean()))
                                        .imageType(arrayKey)
                                        .rowKeyField("ids")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rowKeyField(...) names a field the row key cannot decode");
    }

    @Test
    void theRowKeyDecodeRejectsTrailingBytesUnlessIgnoreIsChosen() throws Exception {
        RowType intKey =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("id", DataTypes.INT().notNull()),
                                        DataTypes.FIELD("name", DataTypes.STRING()),
                                        DataTypes.FIELD("tier", DataTypes.STRING()))
                                .getLogicalType();
        // The five-byte row key "row-1" is longer than an INT's four bytes.
        BigtableChangeStreamMutation delete =
                mutation(
                        BigtableChangeStreamMutation.MutationType.USER,
                        "cluster-a",
                        new BigtableChangeStreamMutation.DeleteFamilyEntry("state"));

        DebeziumSelectedCellDeserializationSchema byDefault =
                selectedCell(value(new AtomicBoolean()))
                        .imageType(intKey)
                        .rowKeyField("id")
                        .build()
                        .forSource(
                                new BigtableChangeStreamSourceDescription(TABLE, "profile", false));
        assertThatThrownBy(() -> byDefault.deserialize(delete, collectingInto(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("holds 5 byte(s)")
                .hasMessageContaining(
                        "row-key field type cannot decode under trailingBytes(REJECT).");

        List<RowData> output = new ArrayList<>();
        selectedCell(value(new AtomicBoolean()))
                .imageType(intKey)
                .rowKeyField("id")
                .trailingBytes(TrailingBytes.IGNORE)
                .build()
                .forSource(new BigtableChangeStreamSourceDescription(TABLE, "profile", false))
                .deserialize(delete, collectingInto(output));
        assertThat(output).hasSize(1);
        assertThat(output.get(0).getRow(0, 3).getInt(0))
                .isEqualTo(ByteBuffer.wrap("row-".getBytes(StandardCharsets.UTF_8)).getInt());
    }

    @Test
    void theSelectedCellBuilderRefusesAnImageOfTheRowKeyAlone() {
        RowType keyOnly =
                (RowType)
                        DataTypes.ROW(DataTypes.FIELD("profile_id", DataTypes.STRING()))
                                .getLogicalType();

        assertThatThrownBy(
                        () -> selectedCell(value(new AtomicBoolean())).imageType(keyOnly).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "imageType(...) declares only the row-key field 'profile_id'. Declare at"
                                + " least one other field for valueDeserializer(...) to decode.");
    }

    @Test
    void theBuilderNamesThePayloadTypeAndRefusesAValueDeserializerOfAnotherRow() {
        RowType payload = selectedCell(value(new AtomicBoolean())).getPayloadType();
        assertThat(payload)
                .isEqualTo(
                        DataTypes.ROW(
                                        DataTypes.FIELD("name", DataTypes.STRING()),
                                        DataTypes.FIELD("tier", DataTypes.STRING()))
                                .getLogicalType());
        assertThatThrownBy(
                        () -> DebeziumSelectedCellDeserializationSchema.builder().getPayloadType())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("imageType(...)");
        assertThatThrownBy(
                        () ->
                                selectedCell(value(new AtomicBoolean()))
                                        .rowKeyField("missing")
                                        .getPayloadType())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rowKeyField(...) names 'missing'");

        // A deserializer built over the payload type, or one that declares no row, is accepted.
        assertThat(selectedCell(typed(payload)).build().getPayloadType()).isEqualTo(payload);
        selectedCell(value(new AtomicBoolean())).build();

        // The image itself, key included, is the mistake the check exists for.
        assertThatThrownBy(() -> selectedCell(typed(IMAGE)).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("valueDeserializer(...) produces " + IMAGE.asSummaryString())
                .hasMessageContaining("is " + payload.asSummaryString());
        RowType reordered =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("tier", DataTypes.STRING()),
                                        DataTypes.FIELD("name", DataTypes.STRING()))
                                .getLogicalType();
        assertThatThrownBy(() -> selectedCell(typed(reordered)).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("valueDeserializer(...) produces");
    }

    @Test
    void aValueDeserializerOfUncheckedTypeEmittingAnotherArityFailsTheRecord() throws Exception {
        // TypeInformation.of(RowData.class) declares no row, so build() cannot compare it with the
        // payload type; the arity check at run time is what catches the extra field.
        DeserializationSchema<RowData> threeFields =
                new DeserializationSchema<RowData>() {
                    @Override
                    public RowData deserialize(byte[] message) {
                        return GenericRowData.of(
                                StringData.fromString("row-1"),
                                StringData.fromString("Ada"),
                                StringData.fromString("gold"));
                    }

                    @Override
                    public boolean isEndOfStream(RowData nextElement) {
                        return false;
                    }

                    @Override
                    public TypeInformation<RowData> getProducedType() {
                        return TypeInformation.of(RowData.class);
                    }
                };
        DebeziumSelectedCellDeserializationSchema schema =
                selectedCell(threeFields)
                        .build()
                        .forSource(
                                new BigtableChangeStreamSourceDescription(TABLE, "profile", false));
        schema.open(null);

        assertThatThrownBy(
                        () ->
                                schema.deserialize(
                                        mutation(
                                                BigtableChangeStreamMutation.MutationType.USER,
                                                "cluster-a",
                                                new BigtableChangeStreamMutation.DeleteFamilyEntry(
                                                        "state"),
                                                new BigtableChangeStreamMutation.SetCellEntry(
                                                        "state",
                                                        QUALIFIER,
                                                        1L,
                                                        ByteString.copyFromUtf8("ignored"))),
                                        collectingInto(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasMessage(
                        "The selected-cell value format emitted a row of 3 field(s), but the"
                                + " payload type declares 2. Build the value deserializer over"
                                + " DebeziumSelectedCellDeserializationSchema.Builder"
                                + "#getPayloadType().");
    }

    private static DebeziumSelectedCellDeserializationSchema.Builder selectedCell(
            DeserializationSchema<RowData> value) {
        return DebeziumSelectedCellDeserializationSchema.builder()
                .imageType(IMAGE)
                .rowKeyField("profile_id")
                .family("state")
                .qualifier(QUALIFIER)
                .sourceClusterId("cluster-a")
                .valueDeserializer(value);
    }

    /** Splits "name|tier" into the two non-key fields. */
    private static DeserializationSchema<RowData> value(AtomicBoolean opened) {
        return new DeserializationSchema<RowData>() {
            @Override
            public void open(InitializationContext context) {
                opened.set(true);
            }

            @Override
            public RowData deserialize(byte[] message) {
                String[] parts = new String(message, StandardCharsets.UTF_8).split("\\|");
                return GenericRowData.of(
                        StringData.fromString(parts[0]), StringData.fromString(parts[1]));
            }

            @Override
            public boolean isEndOfStream(RowData nextElement) {
                return false;
            }

            @Override
            public TypeInformation<RowData> getProducedType() {
                return TypeInformation.of(RowData.class);
            }
        };
    }

    /** A value deserializer that declares the given row and is never invoked. */
    private static DeserializationSchema<RowData> typed(RowType row) {
        return new DeserializationSchema<RowData>() {
            @Override
            public RowData deserialize(byte[] message) {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean isEndOfStream(RowData nextElement) {
                return false;
            }

            @Override
            public TypeInformation<RowData> getProducedType() {
                return InternalTypeInfo.of(row);
            }
        };
    }

    private static BigtableChangeStreamMutation mutation(
            BigtableChangeStreamMutation.MutationType type,
            String cluster,
            BigtableChangeStreamMutation.Entry... entries) {
        return new BigtableChangeStreamMutation(
                ByteString.copyFromUtf8("row-1"),
                type,
                cluster,
                Instant.parse("2026-12-20T00:00:00Z"),
                0,
                "token",
                Instant.parse("2026-12-20T00:00:00Z"),
                Arrays.asList(entries));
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
}
