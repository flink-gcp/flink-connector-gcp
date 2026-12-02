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

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.protobuf.Any;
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
import io.github.flink.gcp.connector.bigquery.testproto.JsonNamed;
import io.github.flink.gcp.connector.bigquery.testproto.JsonNamedAddress;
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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ProtoSchemaOptions.Builder#columnNaming} against <b>real</b> BigQuery (#2422): a table
 * created beforehand with lowerCamelCase columns, as one first created from JSON or Avro data has,
 * takes rows of a lower_snake_case message from every write method with no schema change. {@code
 * ColumnNamingTest} pins the derived schema, the row and the Avro staging conversion offline.
 *
 * <p>Real GCP because load jobs have no emulator; skipped unless {@code BQ_IT_PROJECT}, {@code
 * BQ_IT_DATASET} and {@code BQ_IT_GCS_BUCKET} are set.
 */
@Tag("gated")
@EnabledIfEnvironmentVariable(named = "BQ_IT_PROJECT", matches = ".+")
@EnabledIfEnvironmentVariable(named = "BQ_IT_DATASET", matches = ".+")
@EnabledIfEnvironmentVariable(named = "BQ_IT_GCS_BUCKET", matches = ".+")
@Timeout(value = 600, threadMode = ThreadMode.SEPARATE_THREAD)
class BigQueryProtoJsonColumnNamesRealGcpITCase {

    private static final String RUN_ID = TestNames.runId();
    private static final String AT_LEAST_ONCE_TABLE = "json_names_alo_" + RUN_ID;
    private static final String EXACTLY_ONCE_TABLE = "json_names_eo_" + RUN_ID;
    private static final String LOAD_TABLE = "json_names_load_" + RUN_ID;
    private static final String STAGING_PREFIX = "flink-json-names-it/" + RUN_ID;

    private static final ProtoSchemaOptions JSON_NAMES =
            ProtoSchemaOptions.builder()
                    .columnNaming(ProtoSchemaOptions.ColumnNaming.JSON_NAME)
                    .build();

    /**
     * Rows travel as their customer id, so the job's records need no protobuf type information; the
     * delegate is the serializer under test, and its message is handed over as the delegate hands
     * it over, so a load job converts the message rather than parsing its bytes.
     */
    private static final class JsonNamedSerializer extends BigQueryProtoSerializationSchema<String>
            implements ProtoRowMessageProvider<String> {
        private static final long serialVersionUID = 1L;

        private final ProtoMessageSerializationSchema<JsonNamed> delegate =
                ProtoMessageSerializationSchema.of(JsonNamed.class, JSON_NAMES);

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
            return delegate.serialize(record(element));
        }

        @Override
        public Message serializeToMessage(String element) throws IOException {
            return delegate.serializeToMessage(record(element));
        }

        private static JsonNamed record(String customerId) {
            return JsonNamed.newBuilder()
                    .setCustomerId(customerId)
                    .setOrderCount(3L)
                    .setShippingAddress(
                            JsonNamedAddress.newBuilder()
                                    .setPostalCode("100-0001")
                                    .setCountryCode("JP"))
                    .addTagNames("new")
                    .putItemCounts("apple", 2L)
                    .setLegacyCode("L7")
                    .setExtraPayload(
                            Any.newBuilder()
                                    .setTypeUrl("type.googleapis.com/x.Y")
                                    .setValue(ByteString.copyFromUtf8("v")))
                    .setEventNotes("note")
                    .putAddressesByKind(
                            "home", JsonNamedAddress.newBuilder().setPostalCode("060-0001").build())
                    .build();
        }
    }

    @AfterAll
    static void cleanUp() throws Exception {
        Closers.closeAll(
                () ->
                        RealBigQuery.deleteTables(
                                AT_LEAST_ONCE_TABLE, EXACTLY_ONCE_TABLE, LOAD_TABLE),
                () -> RealGcs.deletePrefix(STAGING_PREFIX));
    }

    @Test
    void atLeastOnceWritesToTheLowerCamelCaseColumns() throws Exception {
        FieldList created = createTable(AT_LEAST_ONCE_TABLE);

        run(
                BigQuerySink.<String>builder()
                        .table(RealTables.destination(AT_LEAST_ONCE_TABLE))
                        .serializer(new JsonNamedSerializer())
                        .build());

        assertRow(AT_LEAST_ONCE_TABLE, created);
    }

    @Test
    void exactlyOnceWritesToTheLowerCamelCaseColumns() throws Exception {
        FieldList created = createTable(EXACTLY_ONCE_TABLE);

        run(
                BigQuerySink.<String>builder()
                        .writeMethod(WriteMethod.STORAGE_API_EXACTLY_ONCE)
                        .table(RealTables.destination(EXACTLY_ONCE_TABLE))
                        .serializer(new JsonNamedSerializer())
                        .bufferedStreamOptions(BufferedStreamOptions.builder().build())
                        .build());

        assertRow(EXACTLY_ONCE_TABLE, created);
    }

    @Test
    void aLoadJobWritesToTheLowerCamelCaseColumns() throws Exception {
        FieldList created = createTable(LOAD_TABLE);

        run(
                BigQuerySink.<String>builder()
                        .writeMethod(WriteMethod.FILE_LOADS)
                        .table(RealTables.destination(LOAD_TABLE))
                        .serializer(new JsonNamedSerializer())
                        .fileLoadsOptions(
                                FileLoadsOptions.builder()
                                        .stagingPath(RealGcs.uri(STAGING_PREFIX))
                                        .build())
                        .build());

        assertRow(LOAD_TABLE, created);
    }

    /** Writes the one record in a bounded job. */
    private static void run(Sink<String> sink) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        env.setParallelism(1);
        env.fromData("c-1").sinkTo(sink);
        env.execute("json-column-names-it");
    }

    /**
     * Creates the table another writer would have, written by hand rather than taken from the
     * serializer so the test does not assume what it checks, and returns its fields as BigQuery
     * reports them.
     */
    private static FieldList createTable(String table) {
        RealBigQuery.createTable(
                table,
                Schema.of(
                        nullable("customerId", StandardSQLTypeName.STRING),
                        nullable("orderCount", StandardSQLTypeName.INT64),
                        Field.newBuilder(
                                        "shippingAddress",
                                        StandardSQLTypeName.STRUCT,
                                        nullable("postalCode", StandardSQLTypeName.STRING),
                                        nullable("countryCode", StandardSQLTypeName.STRING))
                                .setMode(Field.Mode.NULLABLE)
                                .build(),
                        Field.newBuilder("tagNames", StandardSQLTypeName.STRING)
                                .setMode(Field.Mode.REPEATED)
                                .build(),
                        Field.newBuilder(
                                        "itemCounts",
                                        StandardSQLTypeName.STRUCT,
                                        nullable("key", StandardSQLTypeName.STRING),
                                        nullable("value", StandardSQLTypeName.INT64))
                                .setMode(Field.Mode.REPEATED)
                                .build(),
                        nullable("legacyCODE", StandardSQLTypeName.STRING),
                        Field.newBuilder(
                                        "extraPayload",
                                        StandardSQLTypeName.STRUCT,
                                        nullable("typeUrl", StandardSQLTypeName.STRING),
                                        nullable("value", StandardSQLTypeName.BYTES))
                                .setMode(Field.Mode.NULLABLE)
                                .build(),
                        nullable("eventNotes", StandardSQLTypeName.STRING),
                        Field.newBuilder(
                                        "addressesByKind",
                                        StandardSQLTypeName.STRUCT,
                                        nullable("key", StandardSQLTypeName.STRING),
                                        Field.newBuilder(
                                                        "value",
                                                        StandardSQLTypeName.STRUCT,
                                                        nullable(
                                                                "postalCode",
                                                                StandardSQLTypeName.STRING),
                                                        nullable(
                                                                "countryCode",
                                                                StandardSQLTypeName.STRING))
                                                .setMode(Field.Mode.NULLABLE)
                                                .build())
                                .setMode(Field.Mode.REPEATED)
                                .build()));
        return RealBigQuery.tableFields(table);
    }

    private static Field nullable(String name, StandardSQLTypeName type) {
        return Field.newBuilder(name, type).setMode(Field.Mode.NULLABLE).build();
    }

    /** The one row carries each value in its column, and the table is as it was created. */
    private static void assertRow(String table, FieldList created) throws Exception {
        List<FieldValueList> rows =
                RealBigQuery.queryRows(
                        "SELECT customerId, orderCount, shippingAddress.postalCode,"
                                + " shippingAddress.countryCode, tagNames[OFFSET(0)],"
                                + " itemCounts[OFFSET(0)].key, itemCounts[OFFSET(0)].value,"
                                + " legacyCODE, extraPayload.typeUrl, extraPayload.value, eventNotes,"
                                + " addressesByKind[OFFSET(0)].key,"
                                + " addressesByKind[OFFSET(0)].value.postalCode FROM "
                                + RealBigQuery.tablePath(table));
        assertThat(rows).hasSize(1);
        FieldValueList row = rows.get(0);
        assertThat(row.get(0).getStringValue()).as("customerId").isEqualTo("c-1");
        assertThat(row.get(1).getLongValue()).as("orderCount").isEqualTo(3L);
        assertThat(row.get(2).getStringValue())
                .as("shippingAddress.postalCode")
                .isEqualTo("100-0001");
        assertThat(row.get(3).getStringValue()).as("shippingAddress.countryCode").isEqualTo("JP");
        assertThat(row.get(4).getStringValue()).as("tagNames[0]").isEqualTo("new");
        assertThat(row.get(5).getStringValue()).as("itemCounts[0].key").isEqualTo("apple");
        assertThat(row.get(6).getLongValue()).as("itemCounts[0].value").isEqualTo(2L);
        assertThat(row.get(7).getStringValue()).as("legacyCODE").isEqualTo("L7");
        assertThat(row.get(8).getStringValue())
                .as("extraPayload.typeUrl")
                .isEqualTo("type.googleapis.com/x.Y");
        assertThat(row.get(9).getBytesValue())
                .as("extraPayload.value")
                .isEqualTo("v".getBytes(UTF_8));
        assertThat(row.get(10).getStringValue()).as("eventNotes").isEqualTo("note");
        assertThat(row.get(11).getStringValue()).as("addressesByKind[0].key").isEqualTo("home");
        assertThat(row.get(12).getStringValue())
                .as("addressesByKind[0].value.postalCode")
                .isEqualTo("060-0001");

        // The sink changed nothing about the table it was pointed at: no snake_case column was
        // added beside a camelCase one.
        assertThat(RealBigQuery.tableFields(table)).isEqualTo(created);
    }
}
