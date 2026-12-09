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

package io.github.flink.gcp.connector.bigquery.sink;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.function.SerializableFunction;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import io.github.flink.gcp.connector.base.lifecycle.Closers;
import io.github.flink.gcp.connector.bigquery.RealTables;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsOptions;
import io.github.flink.gcp.connector.bigquery.sink.serializer.BigQueryProtoSerializationSchema;
import io.github.flink.gcp.connector.bigquery.sink.serializer.ProtoRowMessageProvider;
import io.github.flink.gcp.connector.bigquery.sink.serializer.proto.ProtoMessageSerializationSchema;
import io.github.flink.gcp.connector.bigquery.sink.serializer.proto.ProtoSchemaOptions;
import io.github.flink.gcp.connector.bigquery.sink.storage.BufferedStreamOptions;
import io.github.flink.gcp.connector.bigquery.testproto.Node;
import io.github.flink.gcp.connector.bigquery.testproto.Part;
import io.github.flink.gcp.connector.bigquery.testproto.Top;
import io.github.flink.gcp.connector.bigquery.testproto.Tree;
import io.github.flink.gcp.connector.testutils.TestNames;
import io.github.flink.gcp.connector.testutils.bigquery.RealBigQuery;
import io.github.flink.gcp.connector.testutils.bigquery.RealGcs;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.io.IOException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ProtoSchemaOptions.Builder#dropRecursiveFields()} against <b>real</b> BigQuery (#2426):
 * tables with the columns a BigQuery load job derived from Avro files of the recursive {@code Tree}
 * and {@code Top} schemas take rows of the matching messages from every write method with no schema
 * change, though each row sets the fields the schema leaves out. {@code Top}'s table has the load
 * job's {@code REQUIRED} map {@code key} and {@code value} columns, where the derived schema has
 * them {@code NULLABLE}. {@code RecursiveFieldsTest} pins the derived schema, the row and the Avro
 * staging conversion offline.
 *
 * <p>Real GCP because load jobs have no emulator; skipped unless {@code BQ_IT_PROJECT}, {@code
 * BQ_IT_DATASET} and {@code BQ_IT_GCS_BUCKET} are set.
 */
@Tag("gated")
@EnabledIfEnvironmentVariable(named = "BQ_IT_PROJECT", matches = ".+")
@EnabledIfEnvironmentVariable(named = "BQ_IT_DATASET", matches = ".+")
@EnabledIfEnvironmentVariable(named = "BQ_IT_GCS_BUCKET", matches = ".+")
@Timeout(value = 600, threadMode = ThreadMode.SEPARATE_THREAD)
class BigQueryRecursiveFieldsRealGcpITCase {

    private static final String RUN_ID = TestNames.runId();
    private static final String TREE_AT_LEAST_ONCE = "recursive_tree_alo_" + RUN_ID;
    private static final String TREE_EXACTLY_ONCE = "recursive_tree_eo_" + RUN_ID;
    private static final String TREE_LOAD = "recursive_tree_load_" + RUN_ID;
    private static final String TOP_AT_LEAST_ONCE = "recursive_top_alo_" + RUN_ID;
    private static final String TOP_EXACTLY_ONCE = "recursive_top_eo_" + RUN_ID;
    private static final String TOP_LOAD = "recursive_top_load_" + RUN_ID;
    private static final String STAGING_PREFIX = "flink-recursive-it/" + RUN_ID;

    private static final ProtoSchemaOptions DROP =
            ProtoSchemaOptions.builder().dropRecursiveFields().build();

    /**
     * Rows travel as a string, so the job's records need no protobuf type information; the delegate
     * is the serializer under test, and its message is handed over as the delegate hands it over,
     * so a load job converts the message rather than parsing its bytes.
     */
    private static final class ShapeSerializer<T extends Message>
            extends BigQueryProtoSerializationSchema<String>
            implements ProtoRowMessageProvider<String> {
        private static final long serialVersionUID = 1L;

        private final ProtoMessageSerializationSchema<T> delegate;
        private final SerializableFunction<String, T> records;

        ShapeSerializer(Class<T> type, SerializableFunction<String, T> records) {
            this.delegate = ProtoMessageSerializationSchema.of(type, DROP);
            this.records = records;
        }

        @Override
        public TableSchema getTableSchema(TableDestination destination) {
            return delegate.getTableSchema(destination);
        }

        @Override
        public Descriptors.Descriptor getDescriptor(TableDestination destination) {
            return delegate.getDescriptor(destination);
        }

        @Override
        public Object getSchemaFingerprint(TableDestination destination) {
            return delegate.getSchemaFingerprint(destination);
        }

        @Override
        public ByteString serialize(String element) throws IOException {
            return delegate.serialize(records.apply(element));
        }

        @Override
        public Message serializeToMessage(String element) throws IOException {
            return delegate.serializeToMessage(records.apply(element));
        }
    }

    /** Sets nodes.children and nodes.parent.nodes, which the schema leaves out. */
    private static Tree tree(String id) {
        return Tree.newBuilder()
                .setId(id)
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
    }

    /** Sets p.top.p and p.top.m's value, which the schema leaves out. */
    private static Top top(String ignored) {
        return Top.newBuilder()
                .setP(
                        Part.newBuilder()
                                .setV(1)
                                .setTop(
                                        Top.newBuilder()
                                                .setP(Part.newBuilder().setV(2))
                                                .putM("x", Part.newBuilder().setV(9).build())))
                .putM(
                        "k",
                        Part.newBuilder()
                                .setV(4)
                                .setTop(Top.newBuilder().putM("y", Part.getDefaultInstance()))
                                .build())
                .build();
    }

    @AfterAll
    static void cleanUp() throws Exception {
        Closers.closeAll(
                () ->
                        RealBigQuery.deleteTables(
                                TREE_AT_LEAST_ONCE,
                                TREE_EXACTLY_ONCE,
                                TREE_LOAD,
                                TOP_AT_LEAST_ONCE,
                                TOP_EXACTLY_ONCE,
                                TOP_LOAD),
                () -> RealGcs.deletePrefix(STAGING_PREFIX));
    }

    @Test
    void atLeastOnceWritesToTheTablesAnAvroLoadCreated() throws Exception {
        writeAndCheck(TREE_AT_LEAST_ONCE, TOP_AT_LEAST_ONCE, BigQuerySink.<String>builder());
    }

    @Test
    void exactlyOnceWritesToTheTablesAnAvroLoadCreated() throws Exception {
        writeAndCheck(
                TREE_EXACTLY_ONCE,
                TOP_EXACTLY_ONCE,
                BigQuerySink.<String>builder()
                        .writeMethod(WriteMethod.STORAGE_API_EXACTLY_ONCE)
                        .bufferedStreamOptions(BufferedStreamOptions.builder().build()));
    }

    @Test
    void aLoadJobWritesToTheTablesAnAvroLoadCreated() throws Exception {
        writeAndCheck(
                TREE_LOAD,
                TOP_LOAD,
                BigQuerySink.<String>builder()
                        .writeMethod(WriteMethod.FILE_LOADS)
                        .fileLoadsOptions(
                                FileLoadsOptions.builder()
                                        .stagingPath(RealGcs.uri(STAGING_PREFIX))
                                        .build()));
    }

    private static void writeAndCheck(
            String treeTable, String topTable, BigQuerySinkBuilder<String> sink) throws Exception {
        FieldList treeCreated = createTable(treeTable, treeColumns());
        run(
                sink.table(RealTables.destination(treeTable))
                        .serializer(
                                new ShapeSerializer<>(
                                        Tree.class, BigQueryRecursiveFieldsRealGcpITCase::tree))
                        .build());
        assertTreeRow(treeTable, treeCreated);

        FieldList topCreated = createTable(topTable, topColumns());
        run(
                sink.table(RealTables.destination(topTable))
                        .serializer(
                                new ShapeSerializer<>(
                                        Top.class, BigQueryRecursiveFieldsRealGcpITCase::top))
                        .build());
        assertTopRow(topTable, topCreated);
    }

    /** Writes the one record in a bounded job. */
    private static void run(Sink<String> sink) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        env.setParallelism(1);
        env.fromData("t").sinkTo(sink);
        env.execute("recursive-fields-it");
    }

    /**
     * Creates the table with the columns a load job derived from Avro files of the shape's schema
     * (measured 2026-12-07), written by hand rather than taken from the serializer so the test does
     * not assume what it checks, and returns its fields as BigQuery reports them.
     */
    private static FieldList createTable(String table, Schema columns) {
        RealBigQuery.createTable(table, columns);
        return RealBigQuery.tableFields(table);
    }

    private static Schema treeColumns() {
        return Schema.of(
                nullable("id", StandardSQLTypeName.STRING),
                struct(
                        "nodes",
                        Field.Mode.REPEATED,
                        nullable("node_id", StandardSQLTypeName.STRING),
                        struct(
                                "parent",
                                Field.Mode.NULLABLE,
                                nullable("id", StandardSQLTypeName.STRING)),
                        nullable("leaf", StandardSQLTypeName.BOOL)));
    }

    /** The load job's map columns: a REQUIRED key, and a REQUIRED value where one is kept. */
    private static Schema topColumns() {
        Field keyOnlyMap =
                struct("m", Field.Mode.REPEATED, required("key", StandardSQLTypeName.STRING));
        Field topUnderPart = struct("top", Field.Mode.NULLABLE, keyOnlyMap);
        return Schema.of(
                struct(
                        "p",
                        Field.Mode.NULLABLE,
                        nullable("v", StandardSQLTypeName.INT64),
                        topUnderPart),
                struct(
                        "q",
                        Field.Mode.NULLABLE,
                        nullable("v", StandardSQLTypeName.INT64),
                        topUnderPart),
                struct(
                        "m",
                        Field.Mode.REPEATED,
                        required("key", StandardSQLTypeName.STRING),
                        struct(
                                "value",
                                Field.Mode.REQUIRED,
                                nullable("v", StandardSQLTypeName.INT64),
                                topUnderPart)));
    }

    private static Field nullable(String name, StandardSQLTypeName type) {
        return Field.newBuilder(name, type).setMode(Field.Mode.NULLABLE).build();
    }

    private static Field required(String name, StandardSQLTypeName type) {
        return Field.newBuilder(name, type).setMode(Field.Mode.REQUIRED).build();
    }

    private static Field struct(String name, Field.Mode mode, Field... fields) {
        return Field.newBuilder(name, StandardSQLTypeName.STRUCT, fields).setMode(mode).build();
    }

    /** The one row carries each kept value in its column, and the table is as it was created. */
    private static void assertTreeRow(String table, FieldList created) throws Exception {
        FieldValueList row =
                onlyRow(
                        "SELECT id, ARRAY_LENGTH(nodes), nodes[OFFSET(0)].node_id,"
                                + " nodes[OFFSET(0)].parent.id, nodes[OFFSET(0)].leaf FROM "
                                + RealBigQuery.tablePath(table));
        assertThat(row.get(0).getStringValue()).as("id").isEqualTo("t");
        assertThat(row.get(1).getLongValue()).as("nodes length").isEqualTo(1L);
        assertThat(row.get(2).getStringValue()).as("nodes[0].node_id").isEqualTo("n1");
        assertThat(row.get(3).getStringValue()).as("nodes[0].parent.id").isEqualTo("p");
        assertThat(row.get(4).getBooleanValue()).as("nodes[0].leaf").isTrue();
        assertUnchanged(table, created);
    }

    private static void assertTopRow(String table, FieldList created) throws Exception {
        FieldValueList row =
                onlyRow(
                        "SELECT p.v, ARRAY_LENGTH(p.top.m), p.top.m[OFFSET(0)].key, q IS NULL,"
                                + " ARRAY_LENGTH(m), m[OFFSET(0)].key, m[OFFSET(0)].value.v,"
                                + " m[OFFSET(0)].value.top.m[OFFSET(0)].key FROM "
                                + RealBigQuery.tablePath(table));
        assertThat(row.get(0).getLongValue()).as("p.v").isEqualTo(1L);
        assertThat(row.get(1).getLongValue()).as("p.top.m length").isEqualTo(1L);
        assertThat(row.get(2).getStringValue()).as("p.top.m[0].key").isEqualTo("x");
        assertThat(row.get(3).getBooleanValue()).as("q is null").isTrue();
        assertThat(row.get(4).getLongValue()).as("m length").isEqualTo(1L);
        assertThat(row.get(5).getStringValue()).as("m[0].key").isEqualTo("k");
        assertThat(row.get(6).getLongValue()).as("m[0].value.v").isEqualTo(4L);
        assertThat(row.get(7).getStringValue()).as("m[0].value.top.m[0].key").isEqualTo("y");
        assertUnchanged(table, created);
    }

    private static FieldValueList onlyRow(String sql) throws Exception {
        List<FieldValueList> rows = RealBigQuery.queryRows(sql);
        assertThat(rows).hasSize(1);
        return rows.get(0);
    }

    /**
     * The sink changed nothing about the table it was pointed at: no column was added for a field
     * the schema leaves out, and no REQUIRED column was relaxed.
     */
    private static void assertUnchanged(String table, FieldList created) {
        assertThat(RealBigQuery.tableFields(table)).isEqualTo(created);
    }
}
