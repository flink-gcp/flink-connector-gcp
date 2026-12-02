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

import com.google.cloud.bigquery.storage.v1.BigQuerySchemaUtil;
import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import io.github.flink.gcp.connector.bigquery.sink.SchemaUpdateOptions;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.writer.ProtoToAvroConverter;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.writer.TableSchemaToAvroConverter;
import io.github.flink.gcp.connector.bigquery.sink.serializer.RowDescriptors;
import io.github.flink.gcp.connector.bigquery.sink.tables.SchemaUnifier;
import io.github.flink.gcp.connector.bigquery.testproto.JsonNamed;
import io.github.flink.gcp.connector.bigquery.testproto.JsonNamedAddress;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ProtoSchemaOptions.Builder#columnNaming} (#2422): the derived schema, the duplicate check,
 * the row, the FILE_LOADS Avro staging conversion, and the schema union against a table whose
 * columns are already lowerCamelCase. {@code JsonNamed} follows the style guide's lower_snake_case,
 * with one declared {@code json_name}.
 */
class ColumnNamingTest {

    private static final TableDestination DESTINATION =
            TableDestination.of("my-project", "my_dataset", "my_table");

    private static final ProtoSchemaOptions JSON_NAMES =
            ProtoSchemaOptions.builder()
                    .columnNaming(ProtoSchemaOptions.ColumnNaming.JSON_NAME)
                    .build();

    private static final JsonNamed RECORD =
            JsonNamed.newBuilder()
                    .setCustomerId("c-1")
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
                    .setEventNotes("{\"a\":1}")
                    .putAddressesByKind(
                            "home", JsonNamedAddress.newBuilder().setPostalCode("060-0001").build())
                    .build();

    // Declared before EXISTING_TABLE, which reads it while the class initializes.
    private static final TableFieldSchema[] ADDRESS = {
        column("postalcode", TableFieldSchema.Type.STRING),
        column("countrycode", TableFieldSchema.Type.STRING)
    };

    /**
     * The table another writer created, written by hand rather than derived, so a wrong spelling in
     * the derivation cannot reappear here and agree with itself. Spelled lower-case, as BigQuery
     * matches column names case-insensitively and a writer may have spelled them so.
     */
    private static final TableSchema EXISTING_TABLE =
            TableSchema.newBuilder()
                    .addFields(column("customerid", TableFieldSchema.Type.STRING))
                    .addFields(column("ordercount", TableFieldSchema.Type.INT64))
                    .addFields(struct("shippingaddress", false, ADDRESS))
                    .addFields(repeated(column("tagnames", TableFieldSchema.Type.STRING)))
                    .addFields(
                            struct(
                                    "itemcounts",
                                    true,
                                    column("key", TableFieldSchema.Type.STRING),
                                    column("value", TableFieldSchema.Type.INT64)))
                    .addFields(column("legacycode", TableFieldSchema.Type.STRING))
                    .addFields(
                            struct(
                                    "extrapayload",
                                    false,
                                    column("typeurl", TableFieldSchema.Type.STRING),
                                    column("value", TableFieldSchema.Type.BYTES)))
                    .addFields(column("eventnotes", TableFieldSchema.Type.STRING))
                    .addFields(
                            struct(
                                    "addressesbykind",
                                    true,
                                    column("key", TableFieldSchema.Type.STRING),
                                    struct("value", false, ADDRESS)))
                    .build();

    @Test
    void theDefaultNamesEachColumnByItsFieldName() {
        TableSchema schema = derived(ProtoSchemaOptions.defaults());

        assertThat(names(schema.getFieldsList()))
                .containsExactly(
                        "customer_id",
                        "order_count",
                        "shipping_address",
                        "tag_names",
                        "item_counts",
                        "legacy_code",
                        "extra_payload",
                        "event_notes",
                        "addresses_by_kind");
        assertThat(names(schema.getFields(2).getFieldsList()))
                .containsExactly("postal_code", "country_code");
        assertThat(names(schema.getFields(6).getFieldsList())).containsExactly("type_url", "value");
        assertThat(names(schema.getFields(8).getFields(1).getFieldsList()))
                .containsExactly("postal_code", "country_code");
    }

    @Test
    void jsonNameNamesEveryColumnByItsJsonName() {
        TableSchema schema = derived(JSON_NAMES);

        assertThat(names(schema.getFieldsList()))
                .containsExactly(
                        "customerId",
                        "orderCount",
                        "shippingAddress",
                        "tagNames",
                        "itemCounts",
                        "legacyCODE",
                        "extraPayload",
                        "eventNotes",
                        "addressesByKind");
        // Nested messages, a map entry's message value and the expanded Any are named the same
        // way. An entry's own key and value are already their JSON names.
        assertThat(names(schema.getFields(2).getFieldsList()))
                .containsExactly("postalCode", "countryCode");
        assertThat(names(schema.getFields(8).getFields(1).getFieldsList()))
                .containsExactly("postalCode", "countryCode");
        assertThat(names(schema.getFields(6).getFieldsList())).containsExactly("typeUrl", "value");
    }

    /** Only the names move: the option leaves every type and mode as the default derives it. */
    @Test
    void jsonNameChangesNothingButTheNames() {
        assertThat(withoutNames(derived(JSON_NAMES)))
                .isEqualTo(withoutNames(derived(ProtoSchemaOptions.defaults())));
    }

    /** A configured path names the field as the {@code .proto} declares it, under either naming. */
    @Test
    void configuredPathsNameFieldsAsDeclared() {
        TableSchema schema =
                derived(
                        ProtoSchemaOptions.builder()
                                .columnNaming(ProtoSchemaOptions.ColumnNaming.JSON_NAME)
                                .jsonFieldPath("event_notes")
                                .geographyFieldPath("shipping_address.postal_code")
                                .build());

        assertThat(schema.getFields(7).getName()).isEqualTo("eventNotes");
        assertThat(schema.getFields(7).getType()).isEqualTo(TableFieldSchema.Type.JSON);
        TableFieldSchema postalCode = schema.getFields(2).getFields(0);
        assertThat(postalCode.getName()).isEqualTo("postalCode");
        assertThat(postalCode.getType()).isEqualTo(TableFieldSchema.Type.GEOGRAPHY);
    }

    @Test
    void aPathSpelledAsTheColumnMatchesNoField() {
        assertThatThrownBy(
                        () ->
                                derived(
                                        ProtoSchemaOptions.builder()
                                                .columnNaming(
                                                        ProtoSchemaOptions.ColumnNaming.JSON_NAME)
                                                .jsonFieldPath("eventNotes")
                                                .build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "JSON or GEOGRAPHY field paths matching no field of jsonnamed.JsonNamed:"
                                + " [eventNotes]");
    }

    /** protobuf-java builds this descriptor, so the duplicate check is the only one. */
    @Test
    void rejectsTwoFieldsSharingAJsonName() {
        Descriptors.Descriptor descriptor =
                message("Equal", field("user_id", 1, null), field("userId", 2, null));
        assertThat(descriptor.getFields().get(0).getJsonName())
                .isEqualTo(descriptor.getFields().get(1).getJsonName());

        assertThatThrownBy(() -> ProtoToTableSchemaConverter.convert(descriptor, JSON_NAMES))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Fields user_id and userId of naming.Equal have JSON names userId and"
                                + " userId, which name one column to BigQuery, since it matches"
                                + " column names case-insensitively (at <root>)");
        // The same fields are two columns under the default.
        assertThat(
                        names(
                                ProtoToTableSchemaConverter.convert(
                                                descriptor, ProtoSchemaOptions.defaults())
                                        .getFieldsList()))
                .containsExactly("user_id", "userId");
    }

    @Test
    void rejectsJsonNamesDifferingOnlyByCase() {
        Descriptors.Descriptor descriptor =
                message("Cased", field("user_id", 1, null), field("userid", 2, null));

        assertThatThrownBy(() -> ProtoToTableSchemaConverter.convert(descriptor, JSON_NAMES))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Fields user_id and userid of naming.Cased have JSON names userId and"
                                + " userid, which name one column to BigQuery, since it matches"
                                + " column names case-insensitively (at <root>)");
    }

    @Test
    void rejectsADeclaredJsonNameMeetingAnotherField() {
        Descriptors.Descriptor descriptor =
                message("Declared", field("legacy", 1, "ID"), field("id", 2, null));

        assertThatThrownBy(() -> ProtoToTableSchemaConverter.convert(descriptor, JSON_NAMES))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Fields legacy and id of naming.Declared have JSON names ID and id,"
                                + " which name one column to BigQuery, since it matches column"
                                + " names case-insensitively (at <root>)");
    }

    @Test
    void rejectsANestedCollisionAtItsPath() throws Exception {
        DescriptorProtos.DescriptorProto inner =
                DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("Inner")
                        .addField(field("user_id", 1, null))
                        .addField(field("userId", 2, null))
                        .build();
        DescriptorProtos.DescriptorProto outer =
                DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("Outer")
                        .addField(
                                field("the_inner", 1, null).toBuilder()
                                        .setType(
                                                DescriptorProtos.FieldDescriptorProto.Type
                                                        .TYPE_MESSAGE)
                                        .setTypeName(".naming.Inner"))
                        .build();
        Descriptors.Descriptor descriptor =
                Descriptors.FileDescriptor.buildFrom(
                                DescriptorProtos.FileDescriptorProto.newBuilder()
                                        .setName("nested.proto")
                                        .setPackage("naming")
                                        .setSyntax("proto3")
                                        .addMessageType(inner)
                                        .addMessageType(outer)
                                        .build(),
                                new Descriptors.FileDescriptor[0])
                        .findMessageTypeByName("Outer");

        assertThatThrownBy(() -> ProtoToTableSchemaConverter.convert(descriptor, JSON_NAMES))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("Fields user_id and userId of naming.Inner")
                // The path is the fields' declared names, as configured paths are.
                .hasMessageEndingWith("(at the_inner)");
    }

    /**
     * The row plan finds a marked field by its declared path too, which shows only on an empty
     * value: a marked string without presence leaves its column unset rather than writing text that
     * is no JSON, where an unmarked one writes the empty string.
     */
    @Test
    void theRowPlanFindsAMarkedFieldByItsDeclaredPath() throws Exception {
        JsonNamed empty = RECORD.toBuilder().setEventNotes("").build();
        ProtoMessageSerializationSchema<JsonNamed> marked =
                ProtoMessageSerializationSchema.of(
                        JsonNamed.class,
                        ProtoSchemaOptions.builder()
                                .columnNaming(ProtoSchemaOptions.ColumnNaming.JSON_NAME)
                                .jsonFieldPath("event_notes")
                                .build());
        ProtoMessageSerializationSchema<JsonNamed> unmarked =
                ProtoMessageSerializationSchema.of(JsonNamed.class, JSON_NAMES);

        assertThat(hasColumn(marked, empty, "eventNotes")).isFalse();
        assertThat(hasColumn(unmarked, empty, "eventNotes")).isTrue();
    }

    /** Under the option the guard's message names the column it compared, not only the field. */
    @Test
    void aMismatchedRowDescriptorNamesTheColumn() throws Exception {
        Descriptors.Descriptor byFieldName =
                ProtoMessageSerializationSchema.of(JsonNamed.class).getDescriptor(DESTINATION);

        assertThatThrownBy(
                        () ->
                                new ProtoRowConverter(
                                        JsonNamed.getDescriptor(), byFieldName, JSON_NAMES))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(
                        "Row descriptor field customer_id does not match field customer_id"
                                + " (column customerId) of jsonnamed.JsonNamed at <root>");
    }

    /**
     * A declared {@code json_name} need not be ASCII. {@code İ} lower-cases under {@code
     * Locale.ROOT} to {@code i} plus a combining dot, one character longer, so the row descriptor's
     * name for the column {@code İD} is not {@code equalsIgnoreCase} to it; the pairing guard must
     * still accept its own descriptor and the value must reach the column.
     */
    @Test
    void aNonAsciiJsonNamePairsWithItsOwnRowDescriptor() throws Exception {
        Descriptors.Descriptor source =
                message("Dotted", field("dotted_id", 1, "İD"), field("plain", 2, null));
        TableSchema schema = ProtoToTableSchemaConverter.convert(source, JSON_NAMES);
        assertThat(names(schema.getFieldsList())).containsExactly("İD", "plain");
        Descriptors.Descriptor row = RowDescriptors.derive(schema, "naming.Dotted");

        DynamicMessage converted =
                new ProtoRowConverter(source, row, JSON_NAMES)
                        .convert(
                                DynamicMessage.newBuilder(source)
                                        .setField(source.findFieldByName("dotted_id"), "x")
                                        .build());

        assertThat(converted.getField(row.getFields().get(0))).isEqualTo("x");
    }

    @Test
    void writesEachValueToItsJsonNamedColumn() throws Exception {
        ProtoMessageSerializationSchema<JsonNamed> serializer =
                ProtoMessageSerializationSchema.of(JsonNamed.class, JSON_NAMES);
        DynamicMessage row =
                DynamicMessage.parseFrom(
                        serializer.getDescriptor(DESTINATION), serializer.serialize(RECORD));

        assertThat(column(row, "customerId")).isEqualTo("c-1");
        assertThat(column(row, "orderCount")).isEqualTo(3L);
        DynamicMessage address = (DynamicMessage) column(row, "shippingAddress");
        assertThat(column(address, "postalCode")).isEqualTo("100-0001");
        assertThat(column(address, "countryCode")).isEqualTo("JP");
        assertThat(column(row, "tagNames")).isEqualTo(Collections.singletonList("new"));
        List<?> itemCounts = (List<?>) column(row, "itemCounts");
        assertThat(itemCounts).hasSize(1);
        assertThat(column((DynamicMessage) itemCounts.get(0), "key")).isEqualTo("apple");
        assertThat(column((DynamicMessage) itemCounts.get(0), "value")).isEqualTo(2L);
        assertThat(column(row, "legacyCODE")).isEqualTo("L7");
        DynamicMessage payload = (DynamicMessage) column(row, "extraPayload");
        assertThat(column(payload, "typeUrl")).isEqualTo("type.googleapis.com/x.Y");
        assertThat(column(payload, "value")).isEqualTo(ByteString.copyFromUtf8("v"));
        assertThat(column(row, "eventNotes")).isEqualTo("{\"a\":1}");
        List<?> addresses = (List<?>) column(row, "addressesByKind");
        assertThat(addresses).hasSize(1);
        DynamicMessage home = (DynamicMessage) column((DynamicMessage) addresses.get(0), "value");
        assertThat(column(home, "postalCode")).isEqualTo("060-0001");
    }

    /** FILE_LOADS stages the row under the column names, which here are the JSON names. */
    @Test
    void stagesEachValueUnderItsJsonNamedColumn() throws Exception {
        ProtoMessageSerializationSchema<JsonNamed> serializer =
                ProtoMessageSerializationSchema.of(JsonNamed.class, JSON_NAMES);
        TableSchema schema = serializer.getTableSchema(DESTINATION);
        GenericRecord record =
                new ProtoToAvroConverter(
                                schema,
                                serializer.getDescriptor(DESTINATION),
                                TableSchemaToAvroConverter.convert(schema))
                        .convert(serializer.serializeToMessage(RECORD));

        assertThat(record.get("customerId")).hasToString("c-1");
        assertThat(record.get("orderCount")).isEqualTo(3L);
        GenericRecord address = (GenericRecord) record.get("shippingAddress");
        assertThat(address.get("postalCode")).hasToString("100-0001");
        assertThat(address.get("countryCode")).hasToString("JP");
        assertThat(record.get("legacyCODE")).hasToString("L7");
        GenericRecord payload = (GenericRecord) record.get("extraPayload");
        assertThat(payload.get("typeUrl")).hasToString("type.googleapis.com/x.Y");
        assertThat(payload.get("value")).isEqualTo(ByteBuffer.wrap("v".getBytes(UTF_8)));
        GenericRecord home =
                (GenericRecord)
                        ((GenericRecord) ((List<?>) record.get("addressesByKind")).get(0))
                                .get("value");
        assertThat(home.get("postalCode")).hasToString("060-0001");
    }

    /**
     * A table first created from JSON or Avro data, its columns lowerCamelCase, takes the derived
     * schema with no change; without the option the union would add a second set of columns.
     */
    @Test
    void anExistingLowerCamelCaseTableTakesTheDerivedSchemaUnchanged() throws Exception {
        SchemaUnifier.UnionResult union =
                SchemaUnifier.union(
                        EXISTING_TABLE,
                        derived(JSON_NAMES),
                        SchemaUpdateOptions.builder().allowNewFields().build());

        assertThat(union.isChanged()).isFalse();
        assertThat(union.getSchema()).isEqualTo(EXISTING_TABLE);

        SchemaUnifier.UnionResult byFieldName =
                SchemaUnifier.union(
                        EXISTING_TABLE,
                        derived(ProtoSchemaOptions.defaults()),
                        SchemaUpdateOptions.builder().allowNewFields().build());
        assertThat(byFieldName.isChanged()).isTrue();
        assertThat(names(byFieldName.getSchema().getFieldsList())).contains("customer_id");
    }

    private static TableSchema derived(ProtoSchemaOptions options) {
        return ProtoMessageSerializationSchema.of(JsonNamed.class, options)
                .getTableSchema(DESTINATION);
    }

    private static TableFieldSchema column(String name, TableFieldSchema.Type type) {
        return TableFieldSchema.newBuilder()
                .setName(name)
                .setType(type)
                .setMode(TableFieldSchema.Mode.NULLABLE)
                .build();
    }

    private static TableFieldSchema repeated(TableFieldSchema field) {
        return field.toBuilder().setMode(TableFieldSchema.Mode.REPEATED).build();
    }

    private static TableFieldSchema struct(
            String name, boolean repeated, TableFieldSchema... fields) {
        TableFieldSchema struct =
                TableFieldSchema.newBuilder()
                        .setName(name)
                        .setType(TableFieldSchema.Type.STRUCT)
                        .setMode(TableFieldSchema.Mode.NULLABLE)
                        .addAllFields(Arrays.asList(fields))
                        .build();
        return repeated ? repeated(struct) : struct;
    }

    private static boolean hasColumn(
            ProtoMessageSerializationSchema<JsonNamed> serializer, JsonNamed record, String column)
            throws Exception {
        DynamicMessage row =
                DynamicMessage.parseFrom(
                        serializer.getDescriptor(DESTINATION), serializer.serialize(record));
        for (Descriptors.FieldDescriptor field : row.getDescriptorForType().getFields()) {
            if (BigQuerySchemaUtil.getFieldName(field).equalsIgnoreCase(column)) {
                return row.hasField(field);
            }
        }
        throw new AssertionError("The row descriptor has no field for column " + column);
    }

    private static List<String> names(List<TableFieldSchema> fields) {
        return fields.stream().map(TableFieldSchema::getName).collect(Collectors.toList());
    }

    private static TableSchema withoutNames(TableSchema schema) {
        TableSchema.Builder builder = TableSchema.newBuilder();
        schema.getFieldsList().forEach(field -> builder.addFields(withoutNames(field)));
        return builder.build();
    }

    private static TableFieldSchema withoutNames(TableFieldSchema field) {
        TableFieldSchema.Builder builder = field.toBuilder().clearName().clearFields();
        field.getFieldsList().forEach(sub -> builder.addFields(withoutNames(sub)));
        return builder.build();
    }

    private static Object column(DynamicMessage row, String column) {
        for (Descriptors.FieldDescriptor field : row.getDescriptorForType().getFields()) {
            if (BigQuerySchemaUtil.getFieldName(field).equalsIgnoreCase(column)) {
                return row.getField(field);
            }
        }
        throw new AssertionError("The row descriptor has no field for column " + column);
    }

    /**
     * Hand-built, as {@code TestProtos.caseCollision()} is: these are descriptors a runtime source
     * or a {@code FileDescriptorSet} can carry, and the point is that protobuf-java accepts them.
     */
    private static Descriptors.Descriptor message(
            String name, DescriptorProtos.FieldDescriptorProto... fields) {
        DescriptorProtos.DescriptorProto.Builder message =
                DescriptorProtos.DescriptorProto.newBuilder().setName(name);
        for (DescriptorProtos.FieldDescriptorProto field : fields) {
            message.addField(field);
        }
        DescriptorProtos.FileDescriptorProto file =
                DescriptorProtos.FileDescriptorProto.newBuilder()
                        .setName(name + ".proto")
                        .setPackage("naming")
                        .setSyntax("proto3")
                        .addMessageType(message)
                        .build();
        try {
            return Descriptors.FileDescriptor.buildFrom(file, new Descriptors.FileDescriptor[0])
                    .findMessageTypeByName(name);
        } catch (Descriptors.DescriptorValidationException e) {
            throw new AssertionError(e);
        }
    }

    private static DescriptorProtos.FieldDescriptorProto field(
            String name, int number, String jsonName) {
        DescriptorProtos.FieldDescriptorProto.Builder field =
                DescriptorProtos.FieldDescriptorProto.newBuilder()
                        .setName(name)
                        .setNumber(number)
                        .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_STRING)
                        .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL);
        if (jsonName != null) {
            field.setJsonName(jsonName);
        }
        return field.build();
    }
}
