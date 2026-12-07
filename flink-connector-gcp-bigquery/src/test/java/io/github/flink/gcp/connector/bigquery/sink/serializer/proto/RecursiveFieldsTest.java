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

package io.github.flink.gcp.connector.bigquery.sink.serializer.proto;

import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.writer.ProtoToAvroConverter;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.writer.TableSchemaToAvroConverter;
import io.github.flink.gcp.connector.bigquery.testproto.MutualA;
import io.github.flink.gcp.connector.bigquery.testproto.MutualB;
import io.github.flink.gcp.connector.bigquery.testproto.MutualC;
import io.github.flink.gcp.connector.bigquery.testproto.MutualRoot;
import io.github.flink.gcp.connector.bigquery.testproto.Node;
import io.github.flink.gcp.connector.bigquery.testproto.OnlySelfRoot;
import io.github.flink.gcp.connector.bigquery.testproto.Part;
import io.github.flink.gcp.connector.bigquery.testproto.SelfRef;
import io.github.flink.gcp.connector.bigquery.testproto.Top;
import io.github.flink.gcp.connector.bigquery.testproto.Tree;
import io.github.flink.gcp.connector.testutils.LogCapture;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ProtoSchemaOptions.Builder#dropRecursiveFields()} (#2426): the derived schema of each
 * shape in {@code recursive.proto}, the row, and the FILE_LOADS Avro staging conversion.
 *
 * <p>Each expected schema is the one a BigQuery load job derived from Avro files with the matching
 * recursive schema (measured 2026-12-07, {@code source_format=AVRO}, schema detected from the
 * file), written in the Storage Write API's type names. The names and types are the measured ones.
 * The modes are this serializer's defaults, which differ from the measurement for a map: its {@code
 * key} and {@code value} are {@code NULLABLE} here and {@code REQUIRED} in the load job's schema,
 * an Avro map's key and non-union value being mandatory. {@code AvroRecursiveFieldsTest} pins the
 * measured modes.
 */
class RecursiveFieldsTest {

    private static final TableDestination DESTINATION =
            TableDestination.of("my-project", "my_dataset", "my_table");

    private static final ProtoSchemaOptions DROP =
            ProtoSchemaOptions.builder().dropRecursiveFields().build();

    /** Sets every field the schema leaves out, so the row shows that none of them is written. */
    private static final Tree TREE =
            Tree.newBuilder()
                    .setId("t")
                    .addNodes(
                            Node.newBuilder()
                                    .setNodeId("n1")
                                    .setParent(
                                            Tree.newBuilder()
                                                    .setId("p")
                                                    .addNodes(Node.newBuilder().setNodeId("pn")))
                                    .addChildren(Node.newBuilder().setNodeId("c").setLeaf(true))
                                    .setLeaf(true))
                    .build();

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"Tree", "SelfRef", "MutualRoot", "Top"})
    void theDefaultStillRejectsARecursiveMessage(String message) {
        assertThatThrownBy(
                        () ->
                                ProtoToTableSchemaConverter.convert(
                                        descriptor(message), ProtoSchemaOptions.defaults()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Recursive message types are not supported by BigQuery");
    }

    @Test
    void isOffByDefault() {
        assertThat(ProtoSchemaOptions.defaults().isDropRecursiveFields()).isFalse();
        assertThat(ProtoSchemaOptions.builder().build().isDropRecursiveFields()).isFalse();
        assertThat(DROP.isDropRecursiveFields()).isTrue();
    }

    /** The shape from the issue: the root's type is kept once under a node, nodes in nodes not. */
    @Test
    void aTreeDerivesTheSchemaBigQueryLoadsFromAvro() {
        assertThat(ProtoToTableSchemaConverter.convert(Tree.getDescriptor(), DROP))
                .isEqualTo(
                        schema(
                                column("id", TableFieldSchema.Type.STRING),
                                repeated(
                                        struct(
                                                "nodes",
                                                column("node_id", TableFieldSchema.Type.STRING),
                                                struct(
                                                        "parent",
                                                        column("id", TableFieldSchema.Type.STRING)),
                                                column("leaf", TableFieldSchema.Type.BOOL)))));
    }

    /** The root does not count as an ancestor, so a field of the root's type is expanded once. */
    @Test
    void aFieldOfTheRootsTypeIsExpandedOnce() {
        assertThat(ProtoToTableSchemaConverter.convert(SelfRef.getDescriptor(), DROP))
                .isEqualTo(
                        schema(
                                column("id", TableFieldSchema.Type.STRING),
                                struct("child", column("id", TableFieldSchema.Type.STRING))));
    }

    @Test
    void mutualRecursionBelowTheRootLeavesOutEachFieldThatLeadsBack() {
        assertThat(ProtoToTableSchemaConverter.convert(MutualRoot.getDescriptor(), DROP))
                .isEqualTo(
                        schema(
                                struct(
                                        "a",
                                        column("x", TableFieldSchema.Type.INT64),
                                        struct(
                                                "b",
                                                column("y", TableFieldSchema.Type.INT64),
                                                struct(
                                                        "c",
                                                        column(
                                                                "z",
                                                                TableFieldSchema.Type.INT64))))));
    }

    /**
     * {@code p} and {@code q} share a type without either enclosing the other, so both are kept;
     * inside the root's expansion under each, {@code Part} encloses the fields, so {@code p} and
     * {@code q} go and the map keeps only its key, as it does in the measured load.
     */
    @Test
    void aTypeReusedBySiblingsIsKeptAndAMapOfAnEnclosingTypeKeepsItsKey() {
        TableFieldSchema keyOnlyMap = repeated(struct("m", column("key", "STRING")));
        TableFieldSchema topUnderPart = struct("top", keyOnlyMap);
        assertThat(ProtoToTableSchemaConverter.convert(Top.getDescriptor(), DROP))
                .isEqualTo(
                        schema(
                                struct("p", column("v", "INT64"), topUnderPart),
                                struct("q", column("v", "INT64"), topUnderPart),
                                repeated(
                                        struct(
                                                "m",
                                                column("key", "STRING"),
                                                struct(
                                                        "value",
                                                        column("v", "INT64"),
                                                        topUnderPart)))));
    }

    /**
     * BigQuery's Avro load adds a placeholder column to such a record; the sink rejects a STRUCT
     * with no columns, as it rejects {@code google.protobuf.Empty}.
     */
    @Test
    void rejectsAMessageEveryFieldOfWhichIsLeftOut() {
        assertThatThrownBy(
                        () ->
                                ProtoToTableSchemaConverter.convert(
                                        OnlySelfRoot.getDescriptor(), DROP))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("STRUCT with no columns")
                .hasMessageContaining("every field of recursive.OnlySelf is")
                .hasMessageContaining("(field e)");
    }

    /** A marked field is a JSON column rather than an expansion, so it keeps its value. */
    @Test
    void aRecursiveFieldMarkedAsJsonStaysAJsonColumn() throws Exception {
        ProtoSchemaOptions options =
                ProtoSchemaOptions.builder()
                        .dropRecursiveFields()
                        .jsonFieldPath("nodes.children")
                        .build();
        TableSchema schema = ProtoToTableSchemaConverter.convert(Tree.getDescriptor(), options);
        TableFieldSchema nodes = schema.getFields(1);
        assertThat(nodes.getFieldsList())
                .extracting(TableFieldSchema::getName)
                .containsExactly("node_id", "parent", "children", "leaf");
        assertThat(nodes.getFields(2).getType()).isEqualTo(TableFieldSchema.Type.JSON);

        DynamicMessage row = row(options, TREE);
        DynamicMessage node = (DynamicMessage) ((List<?>) field(row, "nodes")).get(0);
        assertThat(field(node, "children"))
                .isEqualTo(Arrays.asList("{\"nodeId\":\"c\",\"leaf\":true}"));
    }

    @Test
    void aPathUnderAFieldLeftOutMatchesNoField() {
        ProtoSchemaOptions options =
                ProtoSchemaOptions.builder()
                        .dropRecursiveFields()
                        .jsonFieldPath("nodes.children.node_id")
                        .build();
        assertThatThrownBy(() -> ProtoToTableSchemaConverter.convert(Tree.getDescriptor(), options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("matching no field")
                .hasMessageContaining("nodes.children.node_id")
                .hasMessageContaining("left out: [nodes.parent.nodes, nodes.children]");
    }

    /** One INFO line per derivation names every path left out. */
    @Test
    void logsThePathsLeftOutAtInfo() {
        try (LogCapture capture =
                LogCapture.of(ProtoToTableSchemaConverter.class, LogCapture.Level.INFO)) {
            ProtoToTableSchemaConverter.convert(Tree.getDescriptor(), DROP);
            assertThat(capture.getMessages())
                    .containsExactly(
                            "Left out the recursive fields [nodes.parent.nodes, nodes.children] of"
                                    + " recursive.Tree, which have no column and whose values are"
                                    + " not written (dropRecursiveFields)");
        }
    }

    /** The values of the fields left out are not written, even though the record sets them. */
    @Test
    void writesTheRowWithoutTheRecursiveValues() throws Exception {
        DynamicMessage row = row(DROP, TREE);

        assertThat(field(row, "id")).isEqualTo("t");
        List<?> nodes = (List<?>) field(row, "nodes");
        assertThat(nodes).hasSize(1);
        DynamicMessage node = (DynamicMessage) nodes.get(0);
        assertThat(node.getDescriptorForType().getFields())
                .extracting(Descriptors.FieldDescriptor::getName)
                .containsExactly("node_id", "parent", "leaf");
        assertThat(field(node, "node_id")).isEqualTo("n1");
        DynamicMessage parent = (DynamicMessage) field(node, "parent");
        assertThat(parent.getDescriptorForType().getFields())
                .extracting(Descriptors.FieldDescriptor::getName)
                .containsExactly("id");
        assertThat(field(parent, "id")).isEqualTo("p");
        assertThat(field(node, "leaf")).isEqualTo(true);
        assertThat(node.getUnknownFields().asMap()).isEmpty();
        assertThat(parent.getUnknownFields().asMap()).isEmpty();
    }

    @Test
    void writesTheRowOfEachShape() throws Exception {
        DynamicMessage self =
                row(
                        DROP,
                        SelfRef.newBuilder()
                                .setId("a")
                                .setChild(
                                        SelfRef.newBuilder()
                                                .setId("b")
                                                .setChild(SelfRef.newBuilder().setId("c")))
                                .build());
        assertThat(field(self, "id")).isEqualTo("a");
        assertThat(field((DynamicMessage) field(self, "child"), "id")).isEqualTo("b");

        DynamicMessage mutual =
                row(
                        DROP,
                        MutualRoot.newBuilder()
                                .setA(
                                        MutualA.newBuilder()
                                                .setX(1)
                                                .setB(
                                                        MutualB.newBuilder()
                                                                .setY(2)
                                                                .setA(MutualA.newBuilder().setX(3))
                                                                .setC(
                                                                        MutualC.newBuilder()
                                                                                .setZ(4)
                                                                                .setB(
                                                                                        MutualB
                                                                                                .newBuilder()
                                                                                                .setY(
                                                                                                        5)))))
                                .build());
        DynamicMessage a = (DynamicMessage) field(mutual, "a");
        DynamicMessage b = (DynamicMessage) field(a, "b");
        DynamicMessage c = (DynamicMessage) field(b, "c");
        assertThat(field(a, "x")).isEqualTo(1L);
        assertThat(field(b, "y")).isEqualTo(2L);
        assertThat(field(c, "z")).isEqualTo(4L);

        DynamicMessage top =
                row(
                        DROP,
                        Top.newBuilder()
                                .setP(
                                        Part.newBuilder()
                                                .setV(1)
                                                .setTop(
                                                        Top.newBuilder()
                                                                .setP(Part.newBuilder().setV(2))
                                                                .putM(
                                                                        "x",
                                                                        Part.getDefaultInstance())))
                                .putM("k", Part.newBuilder().setV(4).build())
                                .build());
        DynamicMessage p = (DynamicMessage) field(top, "p");
        assertThat(field(p, "v")).isEqualTo(1L);
        List<?> innerEntries = (List<?>) field((DynamicMessage) field(p, "top"), "m");
        assertThat(innerEntries).hasSize(1);
        assertThat(field((DynamicMessage) innerEntries.get(0), "key")).isEqualTo("x");
        List<?> entries = (List<?>) field(top, "m");
        DynamicMessage entry = (DynamicMessage) entries.get(0);
        assertThat(field(entry, "key")).isEqualTo("k");
        assertThat(field((DynamicMessage) field(entry, "value"), "v")).isEqualTo(4L);
    }

    /** FILE_LOADS stages the row the serializer produced, so the fields left out stay out. */
    @Test
    void stagesTheRowWithoutTheRecursiveValues() throws Exception {
        ProtoMessageSerializationSchema<Tree> serializer =
                ProtoMessageSerializationSchema.of(Tree.class, DROP);
        TableSchema schema = serializer.getTableSchema(DESTINATION);
        GenericRecord record =
                new ProtoToAvroConverter(
                                schema,
                                serializer.getDescriptor(DESTINATION),
                                TableSchemaToAvroConverter.convert(schema))
                        .convert(serializer.serializeToMessage(TREE));

        assertThat(record.get("id")).hasToString("t");
        GenericRecord node = (GenericRecord) ((List<?>) record.get("nodes")).get(0);
        assertThat(node.getSchema().getFields())
                .extracting(org.apache.avro.Schema.Field::name)
                .containsExactly("node_id", "parent", "leaf");
        assertThat(node.get("node_id")).hasToString("n1");
        GenericRecord parent = (GenericRecord) node.get("parent");
        assertThat(parent.getSchema().getFields())
                .extracting(org.apache.avro.Schema.Field::name)
                .containsExactly("id");
        assertThat(parent.get("id")).hasToString("p");
        assertThat(node.get("leaf")).isEqualTo(true);
    }

    @Test
    void composesWithColumnNamingByJsonName() throws Exception {
        ProtoSchemaOptions options =
                ProtoSchemaOptions.builder()
                        .dropRecursiveFields()
                        .columnNaming(ProtoSchemaOptions.ColumnNaming.JSON_NAME)
                        .build();
        TableFieldSchema nodes =
                ProtoToTableSchemaConverter.convert(Tree.getDescriptor(), options).getFields(1);
        assertThat(nodes.getFieldsList())
                .extracting(TableFieldSchema::getName)
                .containsExactly("nodeId", "parent", "leaf");

        DynamicMessage node =
                (DynamicMessage) ((List<?>) field(row(options, TREE), "nodes")).get(0);
        assertThat(field(node, "nodeid")).isEqualTo("n1");
    }

    private static Descriptors.Descriptor descriptor(String message) {
        switch (message) {
            case "Tree":
                return Tree.getDescriptor();
            case "SelfRef":
                return SelfRef.getDescriptor();
            case "MutualRoot":
                return MutualRoot.getDescriptor();
            case "Top":
                return Top.getDescriptor();
            default:
                throw new IllegalArgumentException(message);
        }
    }

    private static <T extends com.google.protobuf.Message> DynamicMessage row(
            ProtoSchemaOptions options, T record) throws Exception {
        @SuppressWarnings("unchecked")
        Class<T> type = (Class<T>) record.getClass();
        ProtoMessageSerializationSchema<T> serializer =
                ProtoMessageSerializationSchema.of(type, options);
        return DynamicMessage.parseFrom(
                serializer.getDescriptor(DESTINATION), serializer.serialize(record));
    }

    /** The row descriptor's field names are lower-cased, so a lookup takes the lower-case name. */
    private static Object field(DynamicMessage message, String name) {
        Descriptors.FieldDescriptor field = message.getDescriptorForType().findFieldByName(name);
        assertThat(field).as("field %s", name).isNotNull();
        return message.getField(field);
    }

    private static TableSchema schema(TableFieldSchema... fields) {
        return TableSchema.newBuilder().addAllFields(Arrays.asList(fields)).build();
    }

    private static TableFieldSchema column(String name, String type) {
        return column(name, TableFieldSchema.Type.valueOf(type));
    }

    private static TableFieldSchema column(String name, TableFieldSchema.Type type) {
        return TableFieldSchema.newBuilder()
                .setName(name)
                .setType(type)
                .setMode(TableFieldSchema.Mode.NULLABLE)
                .build();
    }

    private static TableFieldSchema struct(String name, TableFieldSchema... fields) {
        return TableFieldSchema.newBuilder()
                .setName(name)
                .setType(TableFieldSchema.Type.STRUCT)
                .setMode(TableFieldSchema.Mode.NULLABLE)
                .addAllFields(Arrays.asList(fields))
                .build();
    }

    private static TableFieldSchema repeated(TableFieldSchema field) {
        return field.toBuilder().setMode(TableFieldSchema.Mode.REPEATED).build();
    }
}
