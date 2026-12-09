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

package io.github.flink.gcp.connector.bigquery.sink.serializer.avro;

import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.testutils.LogCapture;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.AbstractMap;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link AvroSchemaOptions.Builder#dropRecursiveFields()} (#2426), against the schemas BigQuery
 * derived when a load job read Avro files of these exact schemas (measured 2026-12-07, {@code
 * source_format=AVRO}, schema detected from the file).
 *
 * <p>Derived with {@code deriveRequiredColumns()} too, because that is the option under which this
 * converter's modes are the load job's: a {@code ["null", T]} union is {@code NULLABLE} there and
 * an Avro map's {@code key} and non-union {@code value} are {@code REQUIRED}. So every expected
 * schema below is the measured one, modes included.
 */
class AvroRecursiveFieldsTest {

    private static final TableDestination DESTINATION =
            TableDestination.of("my-project", "my_dataset", "my_table");

    private static final AvroSchemaOptions DROP =
            AvroSchemaOptions.builder().dropRecursiveFields().deriveRequiredColumns().build();

    private static final Schema TREE =
            parse(
                    "{\"type\":\"record\",\"name\":\"Tree\",\"fields\":["
                            + "{\"name\":\"id\",\"type\":[\"null\",\"string\"]},"
                            + "{\"name\":\"nodes\",\"type\":{\"type\":\"array\",\"items\":"
                            + "{\"type\":\"record\",\"name\":\"Node\",\"fields\":["
                            + "{\"name\":\"node_id\",\"type\":[\"null\",\"string\"]},"
                            + "{\"name\":\"parent\",\"type\":[\"null\",\"Tree\"]},"
                            + "{\"name\":\"children\",\"type\":"
                            + "{\"type\":\"array\",\"items\":\"Node\"}},"
                            + "{\"name\":\"leaf\",\"type\":[\"null\",\"boolean\"]}]}}}]}");

    private static final Schema SELF =
            parse(
                    "{\"type\":\"record\",\"name\":\"Self\",\"fields\":["
                            + "{\"name\":\"id\",\"type\":[\"null\",\"string\"]},"
                            + "{\"name\":\"child\",\"type\":[\"null\",\"Self\"]}]}");

    private static final Schema MUTUAL =
            parse(
                    "{\"type\":\"record\",\"name\":\"Root\",\"fields\":["
                            + "{\"name\":\"a\",\"type\":[\"null\",{\"type\":\"record\","
                            + "\"name\":\"A\",\"fields\":["
                            + "{\"name\":\"x\",\"type\":[\"null\",\"long\"]},"
                            + "{\"name\":\"b\",\"type\":[\"null\",{\"type\":\"record\","
                            + "\"name\":\"B\",\"fields\":["
                            + "{\"name\":\"y\",\"type\":[\"null\",\"long\"]},"
                            + "{\"name\":\"a\",\"type\":[\"null\",\"A\"]},"
                            + "{\"name\":\"c\",\"type\":[\"null\",{\"type\":\"record\","
                            + "\"name\":\"C\",\"fields\":["
                            + "{\"name\":\"z\",\"type\":[\"null\",\"long\"]},"
                            + "{\"name\":\"b\",\"type\":[\"null\",\"B\"]}]}]}]}]}]}]}]}");

    private static final Schema TOP =
            parse(
                    "{\"type\":\"record\",\"name\":\"Top\",\"fields\":["
                            + "{\"name\":\"p\",\"type\":[\"null\",{\"type\":\"record\","
                            + "\"name\":\"P\",\"fields\":["
                            + "{\"name\":\"v\",\"type\":[\"null\",\"long\"]},"
                            + "{\"name\":\"top\",\"type\":[\"null\",\"Top\"]}]}]},"
                            + "{\"name\":\"q\",\"type\":[\"null\",\"P\"]},"
                            + "{\"name\":\"m\",\"type\":{\"type\":\"map\",\"values\":\"P\"}}]}");

    private static final Schema ONLY_SELF =
            parse(
                    "{\"type\":\"record\",\"name\":\"Root2\",\"fields\":["
                            + "{\"name\":\"id\",\"type\":[\"null\",\"string\"]},"
                            + "{\"name\":\"e\",\"type\":[\"null\",{\"type\":\"record\","
                            + "\"name\":\"E\",\"fields\":["
                            + "{\"name\":\"e\",\"type\":[\"null\",\"E\"]}]}]}]}");

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"Tree", "Self", "Root", "Top"})
    void theDefaultStillRejectsARecursiveRecord(String name) {
        Schema schema =
                Arrays.asList(TREE, SELF, MUTUAL, TOP).stream()
                        .filter(s -> s.getName().equals(name))
                        .findFirst()
                        .orElseThrow(IllegalArgumentException::new);
        assertThatThrownBy(
                        () ->
                                AvroToTableSchemaConverter.convert(
                                        schema, AvroSchemaOptions.defaults()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Recursive record types are not supported by BigQuery");
    }

    @Test
    void isOffByDefault() {
        assertThat(AvroSchemaOptions.defaults().isDropRecursiveFields()).isFalse();
        assertThat(DROP.isDropRecursiveFields()).isTrue();
    }

    @Test
    void aTreeDerivesTheSchemaBigQueryLoadsFromIt() {
        assertThat(AvroToTableSchemaConverter.convert(TREE, DROP))
                .isEqualTo(
                        schema(
                                nullable("id", "STRING"),
                                struct(
                                        "nodes",
                                        TableFieldSchema.Mode.REPEATED,
                                        nullable("node_id", "STRING"),
                                        struct(
                                                "parent",
                                                TableFieldSchema.Mode.NULLABLE,
                                                nullable("id", "STRING")),
                                        nullable("leaf", "BOOL"))));
    }

    @Test
    void aFieldOfTheRootsTypeIsExpandedOnce() {
        assertThat(AvroToTableSchemaConverter.convert(SELF, DROP))
                .isEqualTo(
                        schema(
                                nullable("id", "STRING"),
                                struct(
                                        "child",
                                        TableFieldSchema.Mode.NULLABLE,
                                        nullable("id", "STRING"))));
    }

    @Test
    void mutualRecursionBelowTheRootLeavesOutEachFieldThatLeadsBack() {
        assertThat(AvroToTableSchemaConverter.convert(MUTUAL, DROP))
                .isEqualTo(
                        schema(
                                struct(
                                        "a",
                                        TableFieldSchema.Mode.NULLABLE,
                                        nullable("x", "INT64"),
                                        struct(
                                                "b",
                                                TableFieldSchema.Mode.NULLABLE,
                                                nullable("y", "INT64"),
                                                struct(
                                                        "c",
                                                        TableFieldSchema.Mode.NULLABLE,
                                                        nullable("z", "INT64"))))));
    }

    @Test
    void aTypeReusedBySiblingsIsKeptAndAMapOfAnEnclosingTypeKeepsItsKey() {
        TableFieldSchema keyOnlyMap =
                struct("m", TableFieldSchema.Mode.REPEATED, required("key", "STRING"));
        TableFieldSchema topUnderP = struct("top", TableFieldSchema.Mode.NULLABLE, keyOnlyMap);
        assertThat(AvroToTableSchemaConverter.convert(TOP, DROP))
                .isEqualTo(
                        schema(
                                struct(
                                        "p",
                                        TableFieldSchema.Mode.NULLABLE,
                                        nullable("v", "INT64"),
                                        topUnderP),
                                struct(
                                        "q",
                                        TableFieldSchema.Mode.NULLABLE,
                                        nullable("v", "INT64"),
                                        topUnderP),
                                struct(
                                        "m",
                                        TableFieldSchema.Mode.REPEATED,
                                        required("key", "STRING"),
                                        struct(
                                                "value",
                                                TableFieldSchema.Mode.REQUIRED,
                                                nullable("v", "INT64"),
                                                topUnderP))));
    }

    @Test
    void rejectsARecordEveryFieldOfWhichIsLeftOut() {
        assertThatThrownBy(() -> AvroToTableSchemaConverter.convert(ONLY_SELF, DROP))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("STRUCT with no columns")
                .hasMessageContaining("every field of E is")
                .hasMessageContaining("(field e)");
    }

    /** A marking on a recursive record is rejected as one on any record, not left out with it. */
    @Test
    void aMarkingOnARecursiveRecordIsStillRejected() {
        AvroSchemaOptions options =
                AvroSchemaOptions.builder()
                        .dropRecursiveFields()
                        .jsonFieldPath("nodes.children")
                        .build();
        assertThatThrownBy(() -> AvroToTableSchemaConverter.convert(TREE, options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires a (possibly repeated or nullable) string field")
                .hasMessageContaining("nodes.children");
    }

    @Test
    void aPathUnderAFieldLeftOutMatchesNoField() {
        AvroSchemaOptions options =
                AvroSchemaOptions.builder()
                        .dropRecursiveFields()
                        .jsonFieldPath("nodes.children.node_id")
                        .build();
        assertThatThrownBy(() -> AvroToTableSchemaConverter.convert(TREE, options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("matching no field")
                .hasMessageContaining("nodes.children.node_id")
                .hasMessageContaining("left out: [nodes.parent.nodes, nodes.children]");
    }

    /** One INFO line per derivation names every path left out. */
    @Test
    void logsThePathsLeftOutAtInfo() {
        try (LogCapture capture =
                LogCapture.of(AvroToTableSchemaConverter.class, LogCapture.Level.INFO)) {
            AvroToTableSchemaConverter.convert(TREE, DROP);
            assertThat(capture.getMessages())
                    .containsExactly(
                            "Left out the recursive fields [nodes.parent.nodes, nodes.children] of"
                                    + " Tree, which have no column and whose values are not"
                                    + " written (dropRecursiveFields)");
        }
    }

    /**
     * The no-columns rejection is for records emptied by leaving fields out: a record declared with
     * no fields converts as it always has, with the option or without it.
     */
    @ParameterizedTest(name = "dropRecursiveFields={0}")
    @ValueSource(booleans = {false, true})
    void aRecordDeclaredWithNoFieldsConvertsAsBefore(boolean drop) {
        Schema schema =
                parse(
                        "{\"type\":\"record\",\"name\":\"Holder\",\"fields\":["
                                + "{\"name\":\"id\",\"type\":[\"null\",\"string\"]},"
                                + "{\"name\":\"nothing\",\"type\":[\"null\",{\"type\":"
                                + "\"record\",\"name\":\"Nothing\",\"fields\":[]}]}]}");
        AvroSchemaOptions.Builder options = AvroSchemaOptions.builder();
        if (drop) {
            options.dropRecursiveFields();
        }
        assertThat(AvroToTableSchemaConverter.convert(schema, options.build()))
                .isEqualTo(
                        AvroToTableSchemaConverter.convert(schema, AvroSchemaOptions.defaults()));
    }

    /**
     * An array of nullable elements is rejected whether or not its record encloses it, rather than
     * left out because it happens to.
     */
    @Test
    void anArrayOfNullableRecursiveElementsIsStillRejected() {
        Schema schema =
                parse(
                        "{\"type\":\"record\",\"name\":\"Forest\",\"fields\":["
                                + "{\"name\":\"n\",\"type\":[\"null\",{\"type\":"
                                + "\"record\",\"name\":\"Sapling\",\"fields\":["
                                + "{\"name\":\"id\",\"type\":[\"null\",\"string\"]},"
                                + "{\"name\":\"kids\",\"type\":{\"type\":\"array\","
                                + "\"items\":[\"null\",\"Sapling\"]}}]}]}]}");
        assertThatThrownBy(() -> AvroToTableSchemaConverter.convert(schema, DROP))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("n.kids has nullable elements");
    }

    /** The values of the fields left out are not written, even though the record sets them. */
    @Test
    void writesTheRowWithoutTheRecursiveValues() throws Exception {
        Schema node = TREE.getField("nodes").schema().getElementType();
        GenericRecord parent =
                record(
                        TREE,
                        "id",
                        "p",
                        "nodes",
                        Collections.singletonList(
                                record(node, "node_id", "pn", "children", List.of())));
        GenericRecord tree =
                record(
                        TREE,
                        "id",
                        "t",
                        "nodes",
                        Collections.singletonList(
                                record(
                                        node,
                                        "node_id",
                                        "n1",
                                        "parent",
                                        parent,
                                        "children",
                                        Collections.singletonList(
                                                record(
                                                        node,
                                                        "node_id",
                                                        "c",
                                                        "children",
                                                        List.of(),
                                                        "leaf",
                                                        true)),
                                        "leaf",
                                        true)));

        DynamicMessage row = row(TREE, tree);
        assertThat(field(row, "id")).isEqualTo("t");
        DynamicMessage written = (DynamicMessage) ((List<?>) field(row, "nodes")).get(0);
        assertThat(written.getDescriptorForType().getFields())
                .extracting(Descriptors.FieldDescriptor::getName)
                .containsExactly("node_id", "parent", "leaf");
        assertThat(field(written, "node_id")).isEqualTo("n1");
        assertThat(field(written, "leaf")).isEqualTo(true);
        DynamicMessage writtenParent = (DynamicMessage) field(written, "parent");
        assertThat(writtenParent.getDescriptorForType().getFields())
                .extracting(Descriptors.FieldDescriptor::getName)
                .containsExactly("id");
        assertThat(field(writtenParent, "id")).isEqualTo("p");
    }

    /** A map whose value is left out writes each entry with its key alone. */
    @Test
    void writesTheKeysOfAMapWhoseValueIsLeftOut() throws Exception {
        Schema p = TOP.getField("p").schema().getTypes().get(1);
        GenericRecord inner =
                record(
                        TOP,
                        "p",
                        record(p, "v", 2L),
                        "m",
                        Collections.singletonMap("x", record(p, "v", 9L)));
        GenericRecord top =
                record(
                        TOP,
                        "p",
                        record(p, "v", 1L, "top", inner),
                        "m",
                        Collections.singletonMap("k", record(p, "v", 4L)));

        DynamicMessage row = row(TOP, top);
        DynamicMessage writtenP = (DynamicMessage) field(row, "p");
        assertThat(field(writtenP, "v")).isEqualTo(1L);
        List<?> innerEntries = (List<?>) field((DynamicMessage) field(writtenP, "top"), "m");
        assertThat(innerEntries).hasSize(1);
        DynamicMessage innerEntry = (DynamicMessage) innerEntries.get(0);
        assertThat(innerEntry.getDescriptorForType().getFields())
                .extracting(Descriptors.FieldDescriptor::getName)
                .containsExactly("key");
        assertThat(field(innerEntry, "key")).isEqualTo("x");
        DynamicMessage entry = (DynamicMessage) ((List<?>) field(row, "m")).get(0);
        assertThat(field(entry, "key")).isEqualTo("k");
        assertThat(field((DynamicMessage) field(entry, "value"), "v")).isEqualTo(4L);
    }

    /** A value left out is not read: a map whose values cannot be read still converts. */
    @Test
    void doesNotReadAMapValueThatIsLeftOut() throws Exception {
        Schema p = TOP.getField("p").schema().getTypes().get(1);
        Map<String, Object> unreadable =
                new AbstractMap<String, Object>() {
                    @Override
                    public Set<Map.Entry<String, Object>> entrySet() {
                        return Collections.singleton(
                                new AbstractMap.SimpleImmutableEntry<String, Object>("x", null) {
                                    @Override
                                    public Object getValue() {
                                        throw new AssertionError("read the value of p.top.m");
                                    }
                                });
                    }
                };
        GenericRecord top =
                record(TOP, "p", record(p, "v", 1L, "top", record(TOP, "m", unreadable)));

        DynamicMessage writtenTop =
                (DynamicMessage) field((DynamicMessage) field(row(TOP, top), "p"), "top");
        DynamicMessage entry = (DynamicMessage) ((List<?>) field(writtenTop, "m")).get(0);
        assertThat(field(entry, "key")).isEqualTo("x");
    }

    private static Schema parse(String json) {
        return new Schema.Parser().parse(json);
    }

    private static GenericRecord record(Schema schema, Object... namesAndValues) {
        GenericData.Record record = new GenericData.Record(schema);
        for (int i = 0; i < namesAndValues.length; i += 2) {
            record.put((String) namesAndValues[i], namesAndValues[i + 1]);
        }
        // A non-union array or map must hold a value; the cases leave the ones they do not set
        // empty.
        for (Schema.Field field : schema.getFields()) {
            if (record.get(field.pos()) == null) {
                if (field.schema().getType() == Schema.Type.ARRAY) {
                    record.put(field.pos(), List.of());
                } else if (field.schema().getType() == Schema.Type.MAP) {
                    record.put(field.pos(), Collections.emptyMap());
                }
            }
        }
        return record;
    }

    private static DynamicMessage row(Schema schema, GenericRecord record) throws Exception {
        AvroRecordSerializationSchema serializer = AvroRecordSerializationSchema.of(schema, DROP);
        return DynamicMessage.parseFrom(
                serializer.getDescriptor(DESTINATION), serializer.serialize(record));
    }

    private static Object field(DynamicMessage message, String name) {
        Descriptors.FieldDescriptor field = message.getDescriptorForType().findFieldByName(name);
        assertThat(field).as("field %s", name).isNotNull();
        return message.getField(field);
    }

    private static TableSchema schema(TableFieldSchema... fields) {
        return TableSchema.newBuilder().addAllFields(Arrays.asList(fields)).build();
    }

    private static TableFieldSchema nullable(String name, String type) {
        return column(name, type, TableFieldSchema.Mode.NULLABLE);
    }

    private static TableFieldSchema required(String name, String type) {
        return column(name, type, TableFieldSchema.Mode.REQUIRED);
    }

    private static TableFieldSchema column(String name, String type, TableFieldSchema.Mode mode) {
        return TableFieldSchema.newBuilder()
                .setName(name)
                .setType(TableFieldSchema.Type.valueOf(type))
                .setMode(mode)
                .build();
    }

    private static TableFieldSchema struct(
            String name, TableFieldSchema.Mode mode, TableFieldSchema... fields) {
        return TableFieldSchema.newBuilder()
                .setName(name)
                .setType(TableFieldSchema.Type.STRUCT)
                .setMode(mode)
                .addAllFields(Arrays.asList(fields))
                .build();
    }
}
