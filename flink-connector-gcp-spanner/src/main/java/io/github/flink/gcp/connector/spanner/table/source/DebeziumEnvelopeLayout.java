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
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerTableName;
import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.spanner.table.ChangeStreamChangelogMode;
import io.github.flink.gcp.connector.spanner.table.SpannerConnectorOptions;
import io.github.flink.gcp.connector.spanner.table.SpannerTableSchemaConverter;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/** A validated physical envelope projection. Metadata appended by the planner is outside it. */
@Internal
public final class DebeziumEnvelopeLayout implements ChangeStreamRowLayout {
    private static final long serialVersionUID = 1L;
    private static final String KEY_PREFIX_OPTION =
            SpannerConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX.key();
    private static final List<String> FIXED_COLUMNS =
            List.of("before", "after", "op", "source", "ts_ms", "ts_us", "ts_ns");
    private static final LogicalType STRING = DataTypes.STRING().getLogicalType();
    private static final LogicalType BIGINT = DataTypes.BIGINT().getLogicalType();

    private static final StringData OP_CREATE = StringData.fromString("c");
    private static final StringData OP_UPDATE = StringData.fromString("u");
    private static final StringData OP_DELETE = StringData.fromString("d");
    private static final StringData CONNECTOR_NAME = StringData.fromString("spanner");
    private static final StringData NO_SNAPSHOT = StringData.fromString("false");

    private enum Field {
        BEFORE,
        AFTER,
        OP,
        SOURCE,
        TS_MS,
        TS_US,
        TS_NS,
        KEY
    }

    private final RowType valueType;
    private final RowType imageType;
    private final DatabaseDestination database;
    private final String stream;
    private final String keyPrefix;
    private final List<Integer> keyIndexes = new ArrayList<>();
    private final List<SourceField> sourceFields = new ArrayList<>();
    private final RowData.FieldGetter[] keyGetters;
    private final Field[] fields;

    // Flink's StringData is not Java-serializable.
    private transient StringData projectId;
    private transient StringData instanceId;
    private transient StringData databaseId;
    private transient StringData streamName;

    /** Resolves a layout whose key copies, if it declares any, take the option's default prefix. */
    public DebeziumEnvelopeLayout(RowType valueType, DatabaseDestination database, String stream) {
        this(
                valueType,
                database,
                stream,
                SpannerConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX.defaultValue());
    }

    /**
     * Resolves the declared names once, before any record reaches a reader.
     *
     * @param keyPrefix the prefix that marks a column as the copy of the image field named after it
     */
    public DebeziumEnvelopeLayout(
            RowType valueType, DatabaseDestination database, String stream, String keyPrefix) {
        this.valueType = valueType;
        this.database = database;
        this.stream = stream;
        this.keyPrefix = keyPrefix;
        cacheIdentifiers();
        List<String> names = valueType.getFieldNames();
        imageType = requiredRow("before");
        if (!imageType.isNullable() || !imageType.equals(requiredRow("after"))) {
            throw invalid("before and after must be identical nullable ROW types");
        }
        if (!names.contains("op")) {
            throw invalid("missing required op STRING");
        }
        fields = new Field[names.size()];
        keyGetters = new RowData.FieldGetter[names.size()];
        for (int i = 0; i < names.size(); i++) {
            String name = names.get(i);
            LogicalType type = valueType.getTypeAt(i);
            // -1 when the name does not carry the prefix or names no image field after it.
            int key =
                    name.startsWith(keyPrefix)
                            ? imageType.getFieldIndex(name.substring(keyPrefix.length()))
                            : -1;
            if (key >= 0 && FIXED_COLUMNS.contains(name)) {
                throw invalid(
                        KEY_PREFIX_OPTION
                                + "="
                                + keyPrefix
                                + " makes column '"
                                + name
                                + "' both the envelope column and the copy of image field '"
                                + imageType.getFieldNames().get(key)
                                + "'. Set another prefix");
            }
            fields[i] =
                    switch (name) {
                        case "before" -> Field.BEFORE;
                        case "after" -> Field.AFTER;
                        case "op" -> {
                            checkType(name, type, STRING);
                            yield Field.OP;
                        }
                        case "ts_ms", "ts_us", "ts_ns" -> {
                            checkType(name, type, BIGINT);
                            yield Field.valueOf(name.toUpperCase(Locale.ROOT));
                        }
                        case "source" -> {
                            for (RowType.RowField field : requiredRow(name).getFields()) {
                                SourceField selected = SourceField.lookup(field.getName());
                                checkType(
                                        "source." + field.getName(),
                                        field.getType(),
                                        selected.type);
                                sourceFields.add(selected);
                            }
                            yield Field.SOURCE;
                        }
                        default -> {
                            if (!name.startsWith(keyPrefix)) {
                                throw invalid(
                                        "unexpected column '"
                                                + name
                                                + "'. Allowed columns are before, after, op, source, ts_ms, ts_us, ts_ns and "
                                                + keyPrefix
                                                + "<column>, whose prefix "
                                                + KEY_PREFIX_OPTION
                                                + " sets");
                            }
                            if (key < 0 || !type.equals(imageType.getTypeAt(key))) {
                                throw invalid(
                                        name
                                                + " must copy an image field of the same type and nullability");
                            }
                            keyIndexes.add(key);
                            keyGetters[i] = RowData.createFieldGetter(type, key);
                            yield Field.KEY;
                        }
                    };
        }
    }

    @Override
    public ChangeStreamChangelogMode mode() {
        return ChangeStreamChangelogMode.DEBEZIUM;
    }

    private void cacheIdentifiers() {
        projectId = StringData.fromString(database.getProject());
        instanceId = StringData.fromString(database.getInstance());
        databaseId = StringData.fromString(database.getDatabase());
        streamName = StringData.fromString(stream);
    }

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
        in.defaultReadObject();
        cacheIdentifiers();
    }

    private RowType requiredRow(String name) {
        int index = valueType.getFieldIndex(name);
        if (index < 0 || !(valueType.getTypeAt(index) instanceof RowType row)) {
            throw invalid(name + " must be a ROW");
        }
        return row;
    }

    private static void checkType(String name, LogicalType actual, LogicalType expected) {
        if (!expected.equals(actual.copy(true))) {
            throw invalid(name + " must be " + expected.asSummaryString());
        }
    }

    private static ValidationException invalid(String detail) {
        return new ValidationException(
                "scan.change-stream.changelog-mode=debezium: " + detail + ".");
    }

    /** The fixed DataStream value layout, with all source fields and no duplicated keys. */
    public static RowType valueType(RowType image) {
        RowType source =
                new RowType(
                        Arrays.stream(SourceField.values())
                                .map(field -> new RowType.RowField(field.fieldName(), field.type))
                                .toList());
        return RowType.of(
                new LogicalType[] {image, image, STRING, source, BIGINT, BIGINT, BIGINT},
                FIXED_COLUMNS.toArray(new String[0]));
    }

    /** The watched fields for physical conversion. */
    public RowType getImageType() {
        return imageType;
    }

    /** Image positions of the requested key copies, verified against each record. */
    public int[] getKeyIndexes() {
        return keyIndexes.stream().mapToInt(Integer::intValue).toArray();
    }

    /** Binds a DataStream adapter to the same staged conversion as the table source. */
    public SpannerChangeStreamDeserializationSchema<RowData> deserializer(
            SpannerTableSchemaConverter schema,
            SpannerTableName table,
            TypeInformation<RowData> producedType) {
        return new SpannerChangeStreamRowDataDeserializationSchema(
                schema, table, this, new ReadableMetadata[0], producedType);
    }

    RowData project(
            DataChangeRecord record,
            int mod,
            Instant processingTime,
            @Nullable RowData before,
            @Nullable RowData after) {
        GenericRowData result = new GenericRowData(fields.length);
        for (int i = 0; i < fields.length; i++) {
            Object value =
                    switch (fields[i]) {
                        case BEFORE -> before;
                        case AFTER -> after;
                        case OP ->
                                switch (record.getModType()) {
                                    case INSERT -> OP_CREATE;
                                    case UPDATE -> OP_UPDATE;
                                    case DELETE -> OP_DELETE;
                                };
                        case TS_MS -> epochUnits(processingTime, 1_000);
                        case TS_US -> epochUnits(processingTime, 1_000_000);
                        case TS_NS -> epochUnits(processingTime, 1_000_000_000);
                        case SOURCE -> source(record, mod);
                        case KEY -> keyGetters[i].getFieldOrNull(after == null ? before : after);
                    };
            result.setField(i, value);
        }
        return result;
    }

    private GenericRowData source(DataChangeRecord record, int mod) {
        GenericRowData result = new GenericRowData(sourceFields.size());
        for (int i = 0; i < sourceFields.size(); i++) {
            SourceField field = sourceFields.get(i);
            result.setField(i, field.reader.read(this, record, mod));
        }
        return result;
    }

    private static long epochUnits(Instant instant, int units) {
        try {
            return checkedEpochUnits(instant, units);
        } catch (ArithmeticException overflow) {
            throw new DataChangeRecordToRowDataConverter.RecordRefusal(
                    "envelope timestamp exceeds BIGINT range");
        }
    }

    private static long checkedEpochUnits(Instant instant, int units) {
        long seconds = instant.getEpochSecond();
        long fraction = instant.getNano() / (1_000_000_000 / units);
        // Keep the intermediate product in range at the lower bound, as Instant.toEpochMilli does.
        if (seconds < 0 && fraction > 0) {
            return Math.addExact(Math.multiplyExact(seconds + 1, units), fraction - units);
        }
        return Math.addExact(Math.multiplyExact(seconds, units), fraction);
    }

    @FunctionalInterface
    private interface Reader {
        Object read(DebeziumEnvelopeLayout envelope, DataChangeRecord record, int mod);
    }

    /** One catalogue drives validation, the DataStream type and both projections. */
    private enum SourceField {
        CONNECTOR(DataTypes.STRING(), (e, r, m) -> CONNECTOR_NAME),
        TS_MS(DataTypes.BIGINT(), (e, r, m) -> epochUnits(r.getCommitTimestamp(), 1_000)),
        TS_US(DataTypes.BIGINT(), (e, r, m) -> epochUnits(r.getCommitTimestamp(), 1_000_000)),
        TS_NS(DataTypes.BIGINT(), (e, r, m) -> epochUnits(r.getCommitTimestamp(), 1_000_000_000)),
        SNAPSHOT(DataTypes.STRING(), (e, r, m) -> NO_SNAPSHOT),
        DB(DataTypes.STRING(), (e, r, m) -> e.databaseId),
        SEQUENCE(ReadableMetadata.SEQUENCE),
        PROJECT_ID(DataTypes.STRING(), (e, r, m) -> e.projectId),
        INSTANCE_ID(DataTypes.STRING(), (e, r, m) -> e.instanceId),
        DATABASE_ID(DataTypes.STRING(), (e, r, m) -> e.databaseId),
        CHANGE_STREAM_NAME(DataTypes.STRING(), (e, r, m) -> e.streamName),
        TABLE(ReadableMetadata.TABLE),
        SERVER_TRANSACTION_ID(ReadableMetadata.SERVER_TRANSACTION_ID),
        NUMBER_RECORDS_IN_TRANSACTION(ReadableMetadata.NUMBER_OF_RECORDS_IN_TRANSACTION),
        NUMBER_OF_PARTITIONS_IN_TRANSACTION(ReadableMetadata.NUMBER_OF_PARTITIONS_IN_TRANSACTION),
        TRANSACTION_TAG(ReadableMetadata.TRANSACTION_TAG),
        SYSTEM_TRANSACTION(ReadableMetadata.SYSTEM_TRANSACTION),
        VALUE_CAPTURE_TYPE(ReadableMetadata.VALUE_CAPTURE_TYPE),
        MOD_NUMBER(ReadableMetadata.MOD_NUMBER),
        IS_LAST_RECORD_IN_TRANSACTION_IN_PARTITION(
                ReadableMetadata.IS_LAST_RECORD_IN_TRANSACTION_IN_PARTITION);

        private final LogicalType type;
        private final Reader reader;

        SourceField(DataType type, Reader reader) {
            this.type = type.getLogicalType().copy(true);
            this.reader = reader;
        }

        SourceField(ReadableMetadata metadata) {
            this(metadata.getDataType(), (e, r, m) -> metadata.getConverter().read(r, m));
        }

        String fieldName() {
            return name().toLowerCase(Locale.ROOT);
        }

        static SourceField lookup(String name) {
            for (SourceField field : values()) {
                if (field.fieldName().equals(name)) {
                    return field;
                }
            }
            throw invalid(
                    "unknown source field '"
                            + name
                            + "'. Allowed source fields are "
                            + Arrays.stream(values()).map(SourceField::fieldName).toList());
        }
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof DebeziumEnvelopeLayout that
                && valueType.equals(that.valueType)
                && database.equals(that.database)
                && stream.equals(that.stream)
                && keyPrefix.equals(that.keyPrefix);
    }

    @Override
    public int hashCode() {
        return Objects.hash(valueType, database, stream, keyPrefix);
    }
}
