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

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.data.RowData;
import org.apache.flink.types.RowKind;

import com.google.cloud.ByteArray;
import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.Type;
import com.google.cloud.spanner.Value;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.github.flink.gcp.connector.spanner.SpannerTableName;
import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;
import io.github.flink.gcp.connector.spanner.source.changestream.Mod;
import io.github.flink.gcp.connector.spanner.source.changestream.ModType;
import io.github.flink.gcp.connector.spanner.source.changestream.ValueCaptureType;
import io.github.flink.gcp.connector.spanner.table.SpannerTableSchemaConverter;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;

/**
 * Converts one Spanner data-change record into an atomic batch of Flink changelog rows.
 *
 * <p><b>Atomic is the word that matters.</b> Every row is staged into a local list and the list is
 * returned only once the last mod has converted; a malformed later mod therefore emits nothing at
 * all rather than leaving the first half of a record downstream. A record is one Spanner
 * transaction's view of one table, and half of it is not a smaller truth.
 *
 * <p>The validation runs before any of that, and it is deliberately strict in one direction only: a
 * watched column the DDL does not declare is ignored, while a declared column the record omits, a
 * type that does not match, or a capture type the changelog mode cannot satisfy is a failure. The
 * asymmetry follows from what each case means — a stream may legitimately watch more than this
 * table declares, but a column the DDL promises and the record does not carry has no value to
 * produce, and inventing SQL {@code NULL} for it would be a lie about the row.
 *
 * <p>The {@code debezium} mode differs only where Spanner sends part of a row. As in Debezium, an
 * image holds the key and the values the record sends, which is why its non-key fields are always
 * nullable. Spanner leaves values out in two places, as measured in {@code docs/adr/0221}. An
 * update under {@code OLD_AND_NEW_VALUES} or {@code NEW_VALUES} lists only the key and the changed
 * columns in its column types and sends a new value for each of them, plus an old value under
 * {@code OLD_AND_NEW_VALUES}; only a declared column such an update does not list reads as null. A
 * capture type without old values sends no before values, so its before image holds the key only.
 * Every other record lists every watched column and sends every value its capture type includes, so
 * an absent declared column or value is refused as in the other modes, which keeps a misspelled or
 * unwatched column from reading as null forever; the declared key columns must always be present,
 * and every column the record lists keeps its type check.
 *
 * <p><b>A failure names the record and carries no cause.</b> {@code failure(...)} reports table,
 * commit timestamp, transaction id, record sequence and mod index — enough to find the record in
 * Spanner — and deliberately attaches no cause, because the exception underneath may hold the JSON
 * that failed to parse, which is the row's own data. When one of this class's own checks refused
 * the record, the message also carries that check's reason: those reasons are constant sentences
 * thrown as {@code RecordRefusal}, never a value from the record, so they are the one part of the
 * underlying failure safe to repeat. The mod index is tracked as the loop runs so that it survives
 * into the message.
 *
 * <p>Physical conversion lives here rather than in the deserialization schema that wraps it: that
 * class is the collector and produced-type adapter, and growing conversion branches back into it
 * would put the changelog rules in two places ({@code docs/adr/0105}).
 */
@Internal
final class DataChangeRecordToRowDataConverter implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Predicate<String> EVERY_COLUMN = column -> true;
    private static final Predicate<String> KEY_COLUMNS_ONLY = column -> false;

    private final SpannerTableSchemaConverter schema;
    private final SpannerTableName table;
    private final ChangeStreamRowLayout layout;
    private final StructToRowDataConverter rowConverter;
    private final boolean[] primaryKeyFields;
    private final Set<String> coordinateColumns;
    private final InstantSource clock;

    DataChangeRecordToRowDataConverter(
            SpannerTableSchemaConverter schema,
            SpannerTableName table,
            ChangeStreamRowLayout layout,
            InstantSource clock) {
        this.clock = clock;
        this.schema = schema;
        this.table = table;
        this.layout = layout;
        this.rowConverter = new StructToRowDataConverter(schema, null);
        this.primaryKeyFields = new boolean[schema.getColumns().size()];
        for (int index : schema.getPrimaryKeyIndexes()) {
            primaryKeyFields[index] = true;
        }
        // Refuse watched columns a coordinate would silently replace (ADR-0127).
        ChangeStreamCoordinateColumns coordinates = layout.coordinateColumns();
        this.coordinateColumns =
                coordinates == null ? Set.of() : new HashSet<>(coordinates.getColumnNames());
    }

    List<ConvertedRow> convert(DataChangeRecord record) throws IOException {
        int modIndex = -1;
        try {
            if (!table.matchesNativeApiName(record.getTableName())) {
                return Collections.emptyList();
            }
            validateCaptureType(record);
            validateSchema(record);
            Instant processingTime =
                    layout instanceof DebeziumEnvelopeLayout ? clock.instant() : null;
            List<ConvertedRow> rows = new ArrayList<>();
            for (int index = 0; index < record.getMods().size(); index++) {
                modIndex = index;
                appendRows(record, record.getMods().get(index), index, processingTime, rows);
            }
            return rows;
        } catch (RecordRefusal refusal) {
            throw failure(record, modIndex, refusal.getMessage());
        } catch (RuntimeException ignored) {
            throw failure(record, modIndex);
        }
    }

    private void validateCaptureType(DataChangeRecord record) {
        ValueCaptureType capture = record.getValueCaptureType();
        switch (layout.mode()) {
            case FULL ->
                    require(
                            capture == ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                            "full changelog mode requires NEW_ROW_AND_OLD_VALUES value capture");
            case DEBEZIUM -> {
                // Every capture type fills the images with what it sends (docs/adr/0221).
            }
            case UPSERT ->
                    require(
                            capture == ValueCaptureType.NEW_ROW
                                    || capture == ValueCaptureType.NEW_ROW_AND_OLD_VALUES,
                            "upsert changelog mode requires NEW_ROW or NEW_ROW_AND_OLD_VALUES value capture");
        }
    }

    private void validateSchema(DataChangeRecord record) {
        Map<String, DataChangeRecord.ColumnType> byName = new HashMap<>();
        for (DataChangeRecord.ColumnType column : record.getColumnTypes()) {
            require(byName.put(column.getName(), column) == null, "duplicate watched column");
            require(
                    !coordinateColumns.contains(column.getName()),
                    "the record carries a watched column the table fills with a change-stream"
                            + " coordinate");
        }
        for (SpannerTableSchemaConverter.Column expected : schema.getColumns()) {
            DataChangeRecord.ColumnType actual = byName.get(expected.getName());
            if (actual == null && layout instanceof DebeziumEnvelopeLayout) {
                // Only a partial update may leave a declared column unlisted; every other record
                // lists every watched column, so there an absent one is still refused.
                require(
                        !primaryKeyFields[expected.getIndex()],
                        "the record omits a declared primary-key column");
                require(afterMayBePartial(record), "the record omits a declared table column");
                continue;
            }
            require(actual != null, "the record omits a declared table column");
            validateType(actual.getTypeDescriptorJson(), expected.getSpannerType());
        }
        boolean verifyKey =
                switch (layout.mode()) {
                    case FULL -> false;
                    case UPSERT -> true;
                    case DEBEZIUM -> schema.hasPrimaryKey();
                };
        if (verifyKey) {
            Set<String> actualKey = new HashSet<>();
            for (DataChangeRecord.ColumnType column : record.getColumnTypes()) {
                if (column.isPrimaryKey()) {
                    actualKey.add(column.getName());
                }
            }
            Set<String> expectedKey = new HashSet<>();
            for (int index : schema.getPrimaryKeyIndexes()) {
                expectedKey.add(schema.getColumns().get(index).getName());
            }
            require(
                    actualKey.equals(expectedKey),
                    layout instanceof DebeziumEnvelopeLayout
                            ? "record primary key differs from the fields selected by the key copies in SQL or primaryKey(...) in DataStream"
                            : "record primary key differs from the table DDL");
        }
    }

    private static void validateType(String descriptorJson, Type expected) {
        JsonObject descriptor = JsonParser.parseString(descriptorJson).getAsJsonObject();
        String code = stringMember(descriptor, "code");
        if (expected.getCode() == Type.Code.ARRAY) {
            require("ARRAY".equals(code), "record column type differs from the table DDL");
            JsonElement element = descriptor.get("array_element_type");
            require(
                    element != null && element.isJsonObject(),
                    "record ARRAY type has no element type");
            validateType(element.toString(), expected.getArrayElementType());
            return;
        }
        String annotation = optionalStringMember(descriptor, "type_annotation");
        String expectedCode = expected.getCode().name();
        boolean matches = expectedCode.equals(code);
        if (expected.getCode() == Type.Code.PG_NUMERIC) {
            matches = matches || ("NUMERIC".equals(code) && "PG_NUMERIC".equals(annotation));
        } else if (expected.getCode() == Type.Code.PG_JSONB) {
            matches = matches || ("JSON".equals(code) && "PG_JSONB".equals(annotation));
        }
        require(matches, "record column type differs from the table DDL");
        if (expected.getCode() == Type.Code.PROTO || expected.getCode() == Type.Code.ENUM) {
            require(
                    expected.getProtoTypeFqn().equals(stringMember(descriptor, "proto_type_fqn")),
                    "record named type differs from the table DDL");
        }
    }

    private void appendRows(
            DataChangeRecord record,
            Mod mod,
            int modNumber,
            @Nullable Instant processingTime,
            List<ConvertedRow> rows) {
        JsonObject keys = object(mod.getKeysJson(), "keys");
        ModType type = record.getModType();
        JsonObject newValues =
                type == ModType.DELETE
                        ? null
                        : object(
                                required(mod.getNewValuesJson().orElse(null), "new_values"),
                                "new_values");
        RowData before =
                switch (layout.mode()) {
                    case UPSERT ->
                            type == ModType.DELETE ? row(keys, null, KEY_COLUMNS_ONLY) : null;
                    case FULL ->
                            type == ModType.INSERT
                                    ? null
                                    : row(keys, beforeValues(mod, newValues), EVERY_COLUMN);
                    case DEBEZIUM ->
                            type == ModType.INSERT
                                    ? null
                                    : row(
                                            keys,
                                            debeziumBeforeValues(record, mod, newValues),
                                            beforeRequired(record));
                };
        RowData after =
                newValues == null
                        ? null
                        : row(
                                keys,
                                newValues,
                                layout instanceof DebeziumEnvelopeLayout
                                                && afterMayBePartial(record)
                                        ? listedColumns(record)
                                        : EVERY_COLUMN);

        switch (layout.mode()) {
            case DEBEZIUM ->
                    rows.add(
                            new ConvertedRow(
                                    ((DebeziumEnvelopeLayout) layout)
                                            .project(
                                                    record,
                                                    modNumber,
                                                    processingTime,
                                                    before,
                                                    after),
                                    modNumber));
            case FULL, UPSERT -> {
                if (before != null) {
                    before.setRowKind(
                            type == ModType.DELETE ? RowKind.DELETE : RowKind.UPDATE_BEFORE);
                    rows.add(new ConvertedRow(before, modNumber));
                }
                if (after != null) {
                    after.setRowKind(
                            type == ModType.INSERT ? RowKind.INSERT : RowKind.UPDATE_AFTER);
                    rows.add(new ConvertedRow(after, modNumber));
                }
            }
        }
    }

    private static JsonObject beforeValues(Mod mod, @Nullable JsonObject newValues) {
        JsonObject old =
                object(required(mod.getOldValuesJson().orElse(null), "old_values"), "old_values");
        if (newValues == null) {
            return old;
        }
        // On an update Spanner reports old values only for the columns that changed.
        JsonObject before = newValues.deepCopy();
        for (Map.Entry<String, JsonElement> entry : old.entrySet()) {
            before.add(entry.getKey(), entry.getValue());
        }
        return before;
    }

    /**
     * Whether the after image may lack declared values: an update under {@code OLD_AND_NEW_VALUES}
     * or {@code NEW_VALUES}, which lists only the key and the changed columns.
     */
    private static boolean afterMayBePartial(DataChangeRecord record) {
        ValueCaptureType capture = record.getValueCaptureType();
        return record.getModType() == ModType.UPDATE
                && (capture == ValueCaptureType.OLD_AND_NEW_VALUES
                        || capture == ValueCaptureType.NEW_VALUES);
    }

    /**
     * Whether the before image may lack declared values: a partial update, or any record under a
     * capture type without old values.
     */
    private static boolean beforeMayBePartial(DataChangeRecord record) {
        ValueCaptureType capture = record.getValueCaptureType();
        return afterMayBePartial(record)
                || capture == ValueCaptureType.NEW_ROW
                || capture == ValueCaptureType.NEW_VALUES;
    }

    /** Which columns must have a value in the before image of a debezium envelope. */
    private static Predicate<String> beforeRequired(DataChangeRecord record) {
        if (!beforeMayBePartial(record)) {
            return EVERY_COLUMN;
        }
        // A partial OLD_AND_NEW_VALUES update sends an old value for every column it lists.
        return record.getValueCaptureType() == ValueCaptureType.OLD_AND_NEW_VALUES
                ? listedColumns(record)
                : KEY_COLUMNS_ONLY;
    }

    /** The columns a record lists; a partial record must send a value for each of them. */
    private static Predicate<String> listedColumns(DataChangeRecord record) {
        Set<String> listed = new HashSet<>();
        for (DataChangeRecord.ColumnType column : record.getColumnTypes()) {
            listed.add(column.getName());
        }
        return listed::contains;
    }

    private static JsonObject debeziumBeforeValues(
            DataChangeRecord record, Mod mod, @Nullable JsonObject newValues) {
        if (record.getValueCaptureType() == ValueCaptureType.NEW_ROW_AND_OLD_VALUES) {
            // The complete new row is available, so the before image of an update is complete.
            return beforeValues(mod, newValues);
        }
        // As Debezium does: the old values the record sends, keys only when it sends none.
        String old = mod.getOldValuesJson().orElse(null);
        return old == null ? new JsonObject() : object(old, "old_values");
    }

    /** One staged changelog row and the position of the mod that produced it. */
    static final class ConvertedRow {
        private final RowData row;
        private final int modNumber;

        private ConvertedRow(RowData row, int modNumber) {
            this.row = row;
            this.modNumber = modNumber;
        }

        RowData getRow() {
            return row;
        }

        int getModNumber() {
            return modNumber;
        }
    }

    /** Builds a row in which every key column and every {@code required} column has a value. */
    private RowData row(JsonObject keys, @Nullable JsonObject values, Predicate<String> required) {
        Struct.Builder builder = Struct.newBuilder();
        for (SpannerTableSchemaConverter.Column column : schema.getColumns()) {
            JsonElement encoded = keys.get(column.getName());
            boolean key = primaryKeyFields[column.getIndex()];
            if (encoded == null && values != null) {
                encoded = values.get(column.getName());
            }
            if (encoded == null) {
                require(!key && !required.test(column.getName()), "a required row value is absent");
                encoded = com.google.gson.JsonNull.INSTANCE;
            }
            builder.set(column.getName()).to(value(encoded, column.getSpannerType()));
        }
        return rowConverter.convert(builder.build());
    }

    private static Value value(JsonElement json, Type type) {
        if (type.getCode() == Type.Code.ARRAY) {
            return arrayValue(json, type.getArrayElementType());
        }
        if (json.isJsonNull()) {
            return nullValue(type);
        }
        switch (type.getCode()) {
            case BOOL:
                return Value.bool(json.getAsBoolean());
            case INT64:
                return Value.int64(Long.parseLong(json.getAsString()));
            case FLOAT32:
                return Value.float32(Float.parseFloat(json.getAsString()));
            case FLOAT64:
                return Value.float64(Double.parseDouble(json.getAsString()));
            case NUMERIC:
                return Value.numeric(new BigDecimal(json.getAsString()));
            case PG_NUMERIC:
                return Value.pgNumeric(json.getAsString());
            case STRING:
                return Value.string(json.getAsString());
            case JSON:
                return Value.json(json.getAsString());
            case PG_JSONB:
                return Value.pgJsonb(json.getAsString());
            case UUID:
                return Value.uuid(UUID.fromString(json.getAsString()));
            case BYTES:
                return Value.bytesFromBase64(json.getAsString());
            case PROTO:
                return Value.protoMessage(
                        ByteArray.fromBase64(json.getAsString()), type.getProtoTypeFqn());
            case ENUM:
                return Value.protoEnum(Long.parseLong(json.getAsString()), type.getProtoTypeFqn());
            case TIMESTAMP:
                return Value.timestamp(Timestamp.parseTimestamp(json.getAsString()));
            case DATE:
                return Value.date(Date.parseDate(json.getAsString()));
            default:
                throw new RecordRefusal("unsupported change-stream value type");
        }
    }

    private static Value arrayValue(JsonElement json, Type elementType) {
        if (json.isJsonNull()) {
            return nullArrayValue(elementType);
        }
        JsonArray array = json.getAsJsonArray();
        switch (elementType.getCode()) {
            case BOOL:
                return Value.boolArray(
                        list(array, item -> item.isJsonNull() ? null : item.getAsBoolean()));
            case INT64:
                return Value.int64Array(
                        list(
                                array,
                                item ->
                                        item.isJsonNull()
                                                ? null
                                                : Long.parseLong(item.getAsString())));
            case FLOAT32:
                return Value.float32Array(
                        list(
                                array,
                                item ->
                                        item.isJsonNull()
                                                ? null
                                                : Float.parseFloat(item.getAsString())));
            case FLOAT64:
                return Value.float64Array(
                        list(
                                array,
                                item ->
                                        item.isJsonNull()
                                                ? null
                                                : Double.parseDouble(item.getAsString())));
            case NUMERIC:
                return Value.numericArray(
                        list(
                                array,
                                item ->
                                        item.isJsonNull()
                                                ? null
                                                : new BigDecimal(item.getAsString())));
            case PG_NUMERIC:
                return Value.pgNumericArray(
                        list(array, item -> item.isJsonNull() ? null : item.getAsString()));
            case STRING:
                return Value.stringArray(
                        list(array, item -> item.isJsonNull() ? null : item.getAsString()));
            case JSON:
                return Value.jsonArray(
                        list(array, item -> item.isJsonNull() ? null : item.getAsString()));
            case PG_JSONB:
                return Value.pgJsonbArray(
                        list(array, item -> item.isJsonNull() ? null : item.getAsString()));
            case UUID:
                return Value.uuidArray(
                        list(
                                array,
                                item ->
                                        item.isJsonNull()
                                                ? null
                                                : UUID.fromString(item.getAsString())));
            case BYTES:
                return Value.bytesArrayFromBase64(
                        list(array, item -> item.isJsonNull() ? null : item.getAsString()));
            case PROTO:
                return Value.protoMessageArray(
                        list(
                                array,
                                item ->
                                        item.isJsonNull()
                                                ? null
                                                : ByteArray.fromBase64(item.getAsString())),
                        elementType.getProtoTypeFqn());
            case ENUM:
                return Value.protoEnumArray(
                        list(
                                array,
                                item ->
                                        item.isJsonNull()
                                                ? null
                                                : Long.parseLong(item.getAsString())),
                        elementType.getProtoTypeFqn());
            case TIMESTAMP:
                return Value.timestampArray(
                        list(
                                array,
                                item ->
                                        item.isJsonNull()
                                                ? null
                                                : Timestamp.parseTimestamp(item.getAsString())));
            case DATE:
                return Value.dateArray(
                        list(
                                array,
                                item ->
                                        item.isJsonNull()
                                                ? null
                                                : Date.parseDate(item.getAsString())));
            default:
                throw new RecordRefusal("unsupported change-stream ARRAY element type");
        }
    }

    private static Value nullValue(Type type) {
        switch (type.getCode()) {
            case BOOL:
                return Value.bool((Boolean) null);
            case INT64:
                return Value.int64((Long) null);
            case FLOAT32:
                return Value.float32((Float) null);
            case FLOAT64:
                return Value.float64((Double) null);
            case NUMERIC:
                return Value.numeric(null);
            case PG_NUMERIC:
                return Value.pgNumeric(null);
            case STRING:
                return Value.string(null);
            case JSON:
                return Value.json(null);
            case PG_JSONB:
                return Value.pgJsonb(null);
            case UUID:
                return Value.uuid(null);
            case BYTES:
                return Value.bytes(null);
            case PROTO:
                return Value.protoMessage((ByteArray) null, type.getProtoTypeFqn());
            case ENUM:
                return Value.protoEnum((Long) null, type.getProtoTypeFqn());
            case TIMESTAMP:
                return Value.timestamp(null);
            case DATE:
                return Value.date(null);
            default:
                throw new RecordRefusal("unsupported null value type");
        }
    }

    private static Value nullArrayValue(Type type) {
        switch (type.getCode()) {
            case BOOL:
                return Value.boolArray((Iterable<Boolean>) null);
            case INT64:
                return Value.int64Array((Iterable<Long>) null);
            case FLOAT32:
                return Value.float32Array((Iterable<Float>) null);
            case FLOAT64:
                return Value.float64Array((Iterable<Double>) null);
            case NUMERIC:
                return Value.numericArray(null);
            case PG_NUMERIC:
                return Value.pgNumericArray(null);
            case STRING:
                return Value.stringArray(null);
            case JSON:
                return Value.jsonArray(null);
            case PG_JSONB:
                return Value.pgJsonbArray(null);
            case UUID:
                return Value.uuidArray(null);
            case BYTES:
                return Value.bytesArray(null);
            case PROTO:
                return Value.protoMessageArray((Iterable<ByteArray>) null, type.getProtoTypeFqn());
            case ENUM:
                return Value.protoEnumArray((Iterable<Long>) null, type.getProtoTypeFqn());
            case TIMESTAMP:
                return Value.timestampArray(null);
            case DATE:
                return Value.dateArray(null);
            default:
                throw new RecordRefusal("unsupported null ARRAY element type");
        }
    }

    private static <T> List<T> list(JsonArray array, JsonDecoder<T> decoder) {
        List<T> values = new ArrayList<>(array.size());
        for (JsonElement item : array) {
            values.add(decoder.decode(item));
        }
        return values;
    }

    private static JsonObject object(String json, String member) {
        JsonElement value = JsonParser.parseString(json);
        require(value.isJsonObject(), member + " must be a JSON object");
        return value.getAsJsonObject();
    }

    private static String required(@Nullable String value, String member) {
        require(value != null, member + " is absent");
        return value;
    }

    private static String stringMember(JsonObject object, String member) {
        String value = optionalStringMember(object, member);
        require(value != null, "type descriptor has no " + member);
        return value;
    }

    @Nullable
    private static String optionalStringMember(JsonObject object, String member) {
        JsonElement value = object.get(member);
        return value != null && value.isJsonPrimitive() ? value.getAsString() : null;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new RecordRefusal(message);
        }
    }

    static IOException failure(DataChangeRecord record, int modIndex) {
        return failure(record, modIndex, null);
    }

    private static IOException failure(
            DataChangeRecord record, int modIndex, @Nullable String reason) {
        return new IOException(
                "Could not convert Spanner change-stream record"
                        + (reason == null ? "" : ": " + reason)
                        + " (table="
                        + record.getTableName()
                        + ", commitTimestamp="
                        + record.getCommitTimestamp()
                        + ", transaction="
                        + record.getServerTransactionId()
                        + ", sequence="
                        + record.getRecordSequence()
                        + ", modIndex="
                        + modIndex
                        + ").");
    }

    /**
     * A record this converter's own checks refuse. Its message is a constant sentence, never a
     * value from the record, which is what lets {@code failure(...)} repeat it.
     */
    static final class RecordRefusal extends RuntimeException {
        private static final long serialVersionUID = 1L;

        RecordRefusal(String reason) {
            super(reason, null, false, false);
        }
    }

    @FunctionalInterface
    private interface JsonDecoder<T> {
        T decode(JsonElement value);
    }
}
