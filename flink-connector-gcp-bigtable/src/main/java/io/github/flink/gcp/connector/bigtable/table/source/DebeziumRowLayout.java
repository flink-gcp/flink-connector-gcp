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

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Preconditions;

import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.table.BigtableConnectorOptions;
import io.github.flink.gcp.connector.bigtable.table.CellValueCodec;
import io.github.flink.gcp.connector.bigtable.table.ChangeStreamChangelogMode;
import io.github.flink.gcp.connector.bigtable.table.ChangeStreamDebeziumInputMode;
import io.github.flink.gcp.connector.bigtable.table.SelectedCellGarbageCollection;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * A validated Debezium-compatible value row: where each declared column sits and what fills it.
 *
 * <p>The table source resolves a declared physical row through {@link #of}; the DataStream
 * deserialization schemas build a fixed value row through the same constructor, so both APIs fill
 * each field by the same rule, while a table chooses the order and subset of its columns. Metadata
 * the planner appends is outside the layout.
 *
 * <p>A DataStream layout starts without the table and application profile its {@code source} row
 * reports; {@code bindSource} adds the ones the source reads.
 */
@Internal
public final class DebeziumRowLayout implements Serializable {

    private static final long serialVersionUID = 1L;

    /** What the fixed DataStream layouts carry; they declare no key copy for it to mark. */
    private static final String DEFAULT_KEY_PREFIX =
            BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX.defaultValue();

    private static final LogicalType STRING = DataTypes.STRING().getLogicalType();
    private static final LogicalType BIGINT = DataTypes.BIGINT().getLogicalType();
    private static final List<String> FIXED_COLUMNS =
            Arrays.asList("before", "after", "op", "source", "ts_ms", "ts_us", "ts_ns");

    static final StringData OP_CREATE = StringData.fromString("c");
    static final StringData OP_UPDATE = StringData.fromString("u");
    static final StringData OP_DELETE = StringData.fromString("d");
    private static final StringData CONNECTOR_NAME = StringData.fromString("bigtable");
    private static final StringData NO_SNAPSHOT = StringData.fromString("false");

    /**
     * Which API configured the layout, which decides what a refusal names: the SQL options and
     * columns, or the DataStream builder's setters.
     */
    private enum Api {
        TABLE,
        DATA_STREAM
    }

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

    private final Api api;
    private final ChangeStreamDebeziumInputMode input;
    private final RowType valueType;
    private final RowType imageType;
    private final String keyPrefix;
    @Nullable private final TableDestination table;
    @Nullable private final String appProfileId;
    private final Field[] fields;
    private final SourceField[] sourceFields;
    private final int keyIndex;

    // Flink's StringData is not Java-serializable.
    private transient StringData projectId;
    private transient StringData instanceId;
    private transient StringData tableId;
    private transient StringData appProfile;

    /**
     * @param keyField the image field that receives the row key when the value row declares no key
     *     copy, as the fixed DataStream layout does; {@code null} to take it from the one key copy
     *     a declared table row carries
     * @param keyPrefix the prefix that marks a column as the copy of the image field named after it
     * @param table the table the {@code source} row reports, or {@code null} until {@link
     *     #bindSource} supplies it
     * @param appProfileId the application profile the {@code source} row reports, or {@code null}
     *     until {@link #bindSource} supplies it
     */
    private DebeziumRowLayout(
            Api api,
            ChangeStreamDebeziumInputMode input,
            RowType valueType,
            @Nullable String keyField,
            String keyPrefix,
            @Nullable TableDestination table,
            @Nullable String appProfileId) {
        this.api = api;
        this.keyPrefix = Preconditions.checkNotNull(keyPrefix, "keyPrefix must not be null");
        this.input = Preconditions.checkNotNull(input, "input must not be null");
        this.valueType = Preconditions.checkNotNull(valueType, "valueType must not be null");
        Preconditions.checkArgument(
                (table == null) == (appProfileId == null),
                "table and appProfileId are bound together");
        this.table = table;
        this.appProfileId = appProfileId;
        cacheIdentifiers();

        List<String> names = valueType.getFieldNames();
        imageType = requiredRow("before");
        if (!imageType.isNullable() || !imageType.equals(requiredRow("after"))) {
            throw invalid("'before' and 'after' must be identical nullable ROW types");
        }
        if (!names.contains("op")) {
            throw invalid("the required column 'op' STRING is missing");
        }
        fields = new Field[names.size()];
        List<SourceField> selectedSource = new ArrayList<>();
        int key = -1;
        int keyColumns = 0;
        for (int i = 0; i < names.size(); i++) {
            String name = names.get(i);
            LogicalType type = valueType.getTypeAt(i);
            if (input == ChangeStreamDebeziumInputMode.SELECTED_CELL
                    && FIXED_COLUMNS.contains(name)) {
                checkNotAKeyCopyToo(name);
            }
            switch (name) {
                case "before":
                    fields[i] = Field.BEFORE;
                    break;
                case "after":
                    fields[i] = Field.AFTER;
                    break;
                case "op":
                    checkType("op", type, STRING);
                    fields[i] = Field.OP;
                    break;
                case "ts_ms":
                case "ts_us":
                case "ts_ns":
                    checkType(name, type, BIGINT);
                    fields[i] = Field.valueOf(name.toUpperCase(Locale.ROOT));
                    break;
                case "source":
                    for (RowType.RowField field : requiredRow(name).getFields()) {
                        SourceField selected = SourceField.lookup(field.getName());
                        if (selected == null) {
                            throw invalid(
                                    "unknown source field '"
                                            + field.getName()
                                            + "'. Allowed source fields are "
                                            + Arrays.stream(SourceField.values())
                                                    .map(SourceField::fieldName)
                                                    .collect(Collectors.joining(", ")));
                        }
                        String problem = selected.problem(field.getType(), input);
                        if (problem != null) {
                            throw invalid(problem);
                        }
                        selectedSource.add(selected);
                    }
                    fields[i] = Field.SOURCE;
                    break;
                default:
                    if (input == ChangeStreamDebeziumInputMode.ENVELOPE
                            || !name.startsWith(keyPrefix)) {
                        throw unexpectedColumn(name);
                    }
                    String copied = name.substring(keyPrefix.length());
                    key = imageType.getFieldIndex(copied);
                    if (key < 0 || !type.equals(imageType.getTypeAt(key))) {
                        throw invalid(
                                "'"
                                        + name
                                        + "' must copy the image field '"
                                        + copied
                                        + "' with the same type and nullability");
                    }
                    keyColumns++;
                    fields[i] = Field.KEY;
            }
        }
        sourceFields = selectedSource.toArray(new SourceField[0]);
        if (input == ChangeStreamDebeziumInputMode.ENVELOPE) {
            if (!imageType.equals(envelopeImageType())) {
                throw invalid(
                        "'before' and 'after' must each be exactly the envelope image "
                                + envelopeImageType().asSummaryString());
            }
            keyIndex = -1;
        } else if (keyField != null) {
            // selectedCellDataStream has checked that the image declares it.
            keyIndex = imageType.getFieldIndex(keyField);
            Preconditions.checkState(keyIndex >= 0, "unknown key field '%s'", keyField);
        } else {
            if (keyColumns != 1) {
                throw invalid(
                        "declare exactly one "
                                + keyPrefix
                                + "<field> column naming the image field that"
                                + " receives the row key, but "
                                + keyColumns
                                + " were declared");
            }
            keyIndex = key;
        }
        if (keyIndex >= 0) {
            String keyName = imageType.getFieldNames().get(keyIndex);
            if (imageType.getFieldCount() == 1) {
                // The rule the keyed selected-cell mode applies to its physical row.
                throw api == Api.TABLE
                        ? invalid(
                                "'before' and 'after' declare only the row-key field '"
                                        + keyName
                                        + "'. Declare at least one other image field for"
                                        + " 'value.format' to decode")
                        : new IllegalArgumentException(
                                "imageType(...) declares only the row-key field '"
                                        + keyName
                                        + "'. Declare at least one other field for"
                                        + " valueDeserializer(...) to decode.");
            }
            try {
                CellValueCodec.checkSupported(keyName, imageType.getTypeAt(keyIndex));
            } catch (ValidationException e) {
                throw api == Api.TABLE
                        ? invalid(
                                "the row-key field '"
                                        + keyName
                                        + "' cannot be decoded: "
                                        + e.getMessage())
                        : new IllegalArgumentException(
                                "rowKeyField(...) names a field the row key cannot decode into: "
                                        + e.getMessage(),
                                e);
            }
            for (int i = 0; i < imageType.getFieldCount(); i++) {
                if (i != keyIndex && !imageType.getTypeAt(i).isNullable()) {
                    throw invalid(
                            "the image field '"
                                    + imageType.getFieldNames().get(i)
                                    + "' is declared NOT NULL, but a non-key image field is null"
                                    + " whenever the record does not carry it, as in a key-only"
                                    + " 'before'. Declare it nullable");
                }
            }
        }
    }

    /**
     * Resolves a declared physical row, refusing any column the layout does not define.
     *
     * @param input what the records are built from
     * @param valueType the declared physical row, without metadata columns
     * @param keyPrefix the prefix that marks a column as the copy of the image field named after
     *     it; the envelope input takes no such copy
     * @param table the table whose identifiers the {@code source} row reports
     * @param appProfileId the application profile the {@code source} row reports
     * @throws ValidationException naming the option and the column when the row is not a layout
     */
    public static DebeziumRowLayout of(
            ChangeStreamDebeziumInputMode input,
            RowType valueType,
            String keyPrefix,
            TableDestination table,
            String appProfileId) {
        // Flink marks the planner-owned physical root NOT NULL; the columns keep their own bits.
        return new DebeziumRowLayout(
                Api.TABLE,
                input,
                (RowType) valueType.copy(true),
                null,
                keyPrefix,
                Preconditions.checkNotNull(table, "table must not be null"),
                Preconditions.checkNotNull(appProfileId, "appProfileId must not be null"));
    }

    /** The fixed DataStream layout of the envelope input, not yet bound to a source. */
    static DebeziumRowLayout envelopeDataStream() {
        return new DebeziumRowLayout(
                Api.DATA_STREAM,
                ChangeStreamDebeziumInputMode.ENVELOPE,
                valueType(envelopeImageType()),
                null,
                DEFAULT_KEY_PREFIX,
                null,
                null);
    }

    /**
     * The fixed DataStream layout of the selected-cell input, not yet bound to a source.
     *
     * @param image the image as configured; every field but the row-key field is made nullable
     * @param rowKeyField the image field that receives the row key
     * @throws IllegalArgumentException naming the builder setters when the image does not declare
     *     the row-key field, declares nothing else, or declares a row-key field the row key cannot
     *     be decoded into
     */
    static DebeziumRowLayout selectedCellDataStream(RowType image, String rowKeyField) {
        return new DebeziumRowLayout(
                Api.DATA_STREAM,
                ChangeStreamDebeziumInputMode.SELECTED_CELL,
                valueType(selectedCellImage(image, rowKeyField)),
                rowKeyField,
                DEFAULT_KEY_PREFIX,
                null,
                null);
    }

    /**
     * The image a DataStream selected-cell layout carries: the configured image with every field
     * but the row-key field nullable.
     *
     * @throws IllegalArgumentException naming the builder setters when the image does not declare
     *     the row-key field
     */
    static RowType selectedCellImage(RowType image, String rowKeyField) {
        int keyIndex = image.getFieldIndex(rowKeyField);
        if (keyIndex < 0) {
            throw new IllegalArgumentException(
                    "rowKeyField(...) names '"
                            + rowKeyField
                            + "', which imageType(...) does not declare.");
        }
        List<RowType.RowField> fields = new ArrayList<>();
        for (int i = 0; i < image.getFieldCount(); i++) {
            RowType.RowField field = image.getFields().get(i);
            fields.add(
                    i == keyIndex
                            ? field
                            : new RowType.RowField(field.getName(), field.getType().copy(true)));
        }
        return new RowType(true, fields);
    }

    /** The generic mutation envelope, the image of the envelope input, as a nullable row. */
    static RowType envelopeImageType() {
        return (RowType) BigtableChangeStreamEnvelopeSchema.DATA_TYPE.getLogicalType().copy(true);
    }

    /**
     * The fixed DataStream value layout: {@code before}, {@code after}, {@code op}, the complete
     * {@code source} row, {@code ts_ms}, {@code ts_us} and {@code ts_ns}.
     */
    private static RowType valueType(RowType image) {
        RowType nullableImage = (RowType) image.copy(true);
        RowType source =
                new RowType(
                        Arrays.stream(SourceField.values())
                                .map(field -> new RowType.RowField(field.fieldName(), field.type))
                                .collect(Collectors.toList()));
        return RowType.of(
                new LogicalType[] {
                    nullableImage, nullableImage, STRING, source, BIGINT, BIGINT, BIGINT
                },
                FIXED_COLUMNS.toArray(new String[0]));
    }

    /**
     * Returns a copy that reports the given table and application profile.
     *
     * @param table the table the source reads
     * @param appProfileId the application profile the source reads through
     */
    DebeziumRowLayout bindSource(TableDestination table, String appProfileId) {
        return new DebeziumRowLayout(
                this,
                Preconditions.checkNotNull(table, "table must not be null"),
                Preconditions.checkNotNull(appProfileId, "appProfileId must not be null"));
    }

    /** Whether the table and application profile the {@code source} row reports are bound. */
    boolean isSourceBound() {
        return table != null;
    }

    /** What the records are built from. */
    ChangeStreamDebeziumInputMode getInput() {
        return input;
    }

    /** The value row the layout fills, without metadata columns. */
    RowType getValueType() {
        return valueType;
    }

    /** The image type of {@code before} and {@code after}. */
    RowType getImageType() {
        return imageType;
    }

    /** The image position of the field that receives the row key, or -1 for the envelope input. */
    int getKeyIndex() {
        return keyIndex;
    }

    /** The image fields the value format decodes, in image order: every field but the key. */
    RowType payloadType() {
        Preconditions.checkState(keyIndex >= 0, "the envelope input decodes no payload");
        List<RowType.RowField> payload = new ArrayList<>(imageType.getFields());
        payload.remove(keyIndex);
        return new RowType(payload);
    }

    /**
     * The declared data type of the image fields the value format decodes, taken from the declared
     * physical row so that each field keeps its declared conversion class.
     */
    DataType payloadDataType(DataType physicalDataType) {
        DataType image = physicalDataType.getChildren().get(valueType.getFieldIndex("before"));
        List<String> names = imageType.getFieldNames();
        List<DataTypes.Field> payload = new ArrayList<>();
        for (int i = 0; i < names.size(); i++) {
            if (i != keyIndex) {
                payload.add(DataTypes.FIELD(names.get(i), image.getChildren().get(i)));
            }
        }
        return DataTypes.ROW(payload.toArray(new DataTypes.Field[0]));
    }

    /**
     * Binds the envelope input to a deserialization schema producing exactly this layout.
     *
     * @param metadata the metadata columns appended after the layout
     * @param producedType the type information of the produced rows
     */
    DebeziumRowDataDeserializationSchema envelopeDeserializer(
            ChangeStreamReadableMetadata[] metadata, TypeInformation<RowData> producedType) {
        Preconditions.checkState(
                input == ChangeStreamDebeziumInputMode.ENVELOPE, "not an envelope layout");
        return new DebeziumRowDataDeserializationSchema(this, null, null, metadata, producedType);
    }

    /**
     * Binds the selected-cell input to a deserialization schema producing exactly this layout.
     *
     * @param valueDeserializer decodes the selected cell into {@link #payloadType()}
     * @param family the family holding the selected cell
     * @param qualifier the selected cell's qualifier
     * @param sourceClusterId the only cluster whose user writes are accepted
     * @param garbageCollection what a garbage collection of the selected cell emits
     * @param trailingBytes what the row-key decode does with bytes past the declared layout
     * @param metadata the metadata columns appended after the layout
     * @param producedType the type information of the produced rows
     */
    DebeziumRowDataDeserializationSchema selectedCellDeserializer(
            DeserializationSchema<RowData> valueDeserializer,
            String family,
            ByteString qualifier,
            String sourceClusterId,
            SelectedCellGarbageCollection garbageCollection,
            TrailingBytes trailingBytes,
            ChangeStreamReadableMetadata[] metadata,
            TypeInformation<RowData> producedType) {
        Preconditions.checkState(
                input == ChangeStreamDebeziumInputMode.SELECTED_CELL, "not a selected-cell layout");
        return new DebeziumRowDataDeserializationSchema(
                this,
                new SelectedCellMutationClassifier(
                        family, qualifier, sourceClusterId, garbageCollection),
                new SelectedCellDecoder(
                        valueDeserializer,
                        imageType.getTypeAt(keyIndex),
                        trailingBytes,
                        "row-key field",
                        api == Api.TABLE
                                ? "'decode.trailing-bytes' = '" + trailingBytes + "'"
                                : "trailingBytes(" + trailingBytes.name() + ")",
                        imageType.getFieldCount() - 1,
                        api == Api.TABLE
                                ? "'value.format' must decode exactly those fields."
                                : "Build the value deserializer over"
                                        + " DebeziumSelectedCellDeserializationSchema.Builder"
                                        + "#getPayloadType()."),
                metadata,
                producedType);
    }

    /**
     * Projects one record.
     *
     * @param processingTime the instant the outer timestamps report, sampled once per mutation
     * @param key the decoded row key for the selected-cell input, or null for the envelope input
     * @param selectedCell the selected cell the record was built from, or null for the envelope
     *     input
     */
    RowData project(
            BigtableChangeStreamMutation mutation,
            Instant processingTime,
            StringData op,
            @Nullable RowData before,
            @Nullable RowData after,
            @Nullable Object key,
            @Nullable SelectedCellMutationClassifier selectedCell)
            throws IOException {
        GenericRowData result = new GenericRowData(fields.length);
        for (int i = 0; i < fields.length; i++) {
            Object value;
            switch (fields[i]) {
                case BEFORE:
                    value = before;
                    break;
                case AFTER:
                    value = after;
                    break;
                case OP:
                    value = op;
                    break;
                case SOURCE:
                    value = source(mutation, selectedCell);
                    break;
                case TS_MS:
                    value = epochUnits(processingTime, 1_000);
                    break;
                case TS_US:
                    value = epochUnits(processingTime, 1_000_000);
                    break;
                case TS_NS:
                    value = epochUnits(processingTime, 1_000_000_000);
                    break;
                case KEY:
                    value = key;
                    break;
                default:
                    throw new IllegalStateException("Unknown Debezium column " + fields[i]);
            }
            result.setField(i, value);
        }
        return result;
    }

    /** The image arity, for a key-only or full image row. */
    int imageArity() {
        return imageType.getFieldCount();
    }

    private GenericRowData source(
            BigtableChangeStreamMutation mutation,
            @Nullable SelectedCellMutationClassifier selectedCell)
            throws IOException {
        GenericRowData result = new GenericRowData(sourceFields.length);
        for (int i = 0; i < sourceFields.length; i++) {
            result.setField(i, sourceFields[i].read(this, mutation, selectedCell));
        }
        return result;
    }

    private DebeziumRowLayout(
            DebeziumRowLayout unbound, TableDestination table, String appProfileId) {
        this.api = unbound.api;
        this.input = unbound.input;
        this.valueType = unbound.valueType;
        this.imageType = unbound.imageType;
        this.keyPrefix = unbound.keyPrefix;
        this.fields = unbound.fields;
        this.sourceFields = unbound.sourceFields;
        this.keyIndex = unbound.keyIndex;
        this.table = table;
        this.appProfileId = appProfileId;
        cacheIdentifiers();
    }

    private void cacheIdentifiers() {
        if (table == null) {
            return;
        }
        projectId = StringData.fromString(table.getProject());
        instanceId = StringData.fromString(table.getInstance());
        tableId = StringData.fromString(table.getTable());
        appProfile = StringData.fromString(appProfileId);
    }

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
        in.defaultReadObject();
        cacheIdentifiers();
    }

    private RowType requiredRow(String name) {
        int index = valueType.getFieldIndex(name);
        if (index < 0 || !(valueType.getTypeAt(index) instanceof RowType)) {
            throw invalid("the column '" + name + "' must be a ROW");
        }
        return (RowType) valueType.getTypeAt(index);
    }

    private void checkType(String name, LogicalType actual, LogicalType expected) {
        if (!expected.equals(actual.copy(true))) {
            throw invalid("the column '" + name + "' must be " + expected.asSummaryString());
        }
    }

    /** Refuses a prefix under which one declared column has two meanings. */
    private void checkNotAKeyCopyToo(String name) {
        if (!name.startsWith(keyPrefix)) {
            return;
        }
        String copied = name.substring(keyPrefix.length());
        if (imageType.getFieldIndex(copied) >= 0) {
            throw invalid(
                    String.format(
                            "'%s' = '%s' makes the column '%s' both the envelope column and the"
                                    + " copy of the image field '%s'. Set another prefix",
                            BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX.key(),
                            keyPrefix,
                            name,
                            copied));
        }
    }

    private ValidationException unexpectedColumn(String name) {
        String allowed =
                input == ChangeStreamDebeziumInputMode.ENVELOPE
                        ? "before, after, op, source, ts_ms, ts_us and ts_ns; the envelope output"
                                + " takes no key copy, since a row-key message key would let"
                                + " compaction or an upsert sink discard earlier mutations"
                        : "before, after, op, source, ts_ms, ts_us, ts_ns and one "
                                + keyPrefix
                                + "<field>, whose prefix '"
                                + BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX
                                        .key()
                                + "' sets";
        return invalid("unexpected column '" + name + "'. Allowed columns are " + allowed);
    }

    private ValidationException invalid(String detail) {
        return invalid(input, detail);
    }

    private static ValidationException invalid(ChangeStreamDebeziumInputMode input, String detail) {
        return new ValidationException(
                String.format(
                        "'%s' = '%s' with '%s' = '%s': %s.",
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE.key(),
                        ChangeStreamChangelogMode.DEBEZIUM,
                        BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_INPUT_MODE.key(),
                        input,
                        detail));
    }

    static long epochUnits(Instant instant, int units) throws IOException {
        try {
            long seconds = instant.getEpochSecond();
            long fraction = instant.getNano() / (1_000_000_000 / units);
            // Keep the intermediate product in range at the lower bound, as Instant.toEpochMilli
            // does.
            if (seconds < 0 && fraction > 0) {
                return Math.addExact(Math.multiplyExact(seconds + 1, units), fraction - units);
            }
            return Math.addExact(Math.multiplyExact(seconds, units), fraction);
        } catch (ArithmeticException overflow) {
            throw new IOException(
                    "The Debezium timestamp " + instant + " exceeds the BIGINT range.", overflow);
        }
    }

    @FunctionalInterface
    private interface Reader {
        @Nullable
        Object read(
                DebeziumRowLayout layout,
                BigtableChangeStreamMutation mutation,
                @Nullable SelectedCellMutationClassifier selectedCell)
                throws IOException;
    }

    /** When a source field can be null, which decides whether it may be declared NOT NULL. */
    private enum Absence {
        /** Filled on every record. */
        NEVER,
        /** Null for a garbage-collection mutation. */
        GARBAGE_COLLECTION,
        /** Null on every record of the envelope input. */
        ENVELOPE_INPUT
    }

    /** One closed catalogue drives validation, the DataStream type and both projections. */
    private enum SourceField {
        CONNECTOR(DataTypes.STRING(), Absence.NEVER, (l, m, c) -> CONNECTOR_NAME),
        TS_MS(DataTypes.BIGINT(), Absence.NEVER, (l, m, c) -> epochUnits(m.getCommitTime(), 1_000)),
        TS_US(
                DataTypes.BIGINT(),
                Absence.NEVER,
                (l, m, c) -> epochUnits(m.getCommitTime(), 1_000_000)),
        TS_NS(
                DataTypes.BIGINT(),
                Absence.NEVER,
                (l, m, c) -> epochUnits(m.getCommitTime(), 1_000_000_000)),
        SNAPSHOT(DataTypes.STRING(), Absence.NEVER, (l, m, c) -> NO_SNAPSHOT),
        PROJECT_ID(DataTypes.STRING(), Absence.NEVER, (l, m, c) -> l.projectId),
        INSTANCE_ID(DataTypes.STRING(), Absence.NEVER, (l, m, c) -> l.instanceId),
        TABLE(DataTypes.STRING(), Absence.NEVER, (l, m, c) -> l.tableId),
        APP_PROFILE_ID(DataTypes.STRING(), Absence.NEVER, (l, m, c) -> l.appProfile),
        MUTATION_TYPE(
                DataTypes.STRING(),
                Absence.NEVER,
                (l, m, c) -> ChangeStreamReadableMetadata.MUTATION_TYPE.read(m)),
        SOURCE_CLUSTER_ID(
                DataTypes.STRING(),
                Absence.GARBAGE_COLLECTION,
                (l, m, c) -> ChangeStreamReadableMetadata.SOURCE_CLUSTER_ID.read(m)),
        TIE_BREAKER(
                DataTypes.INT(),
                Absence.NEVER,
                (l, m, c) -> ChangeStreamReadableMetadata.TIE_BREAKER.read(m)),
        SELECTED_CELL_FAMILY(
                DataTypes.STRING(),
                Absence.ENVELOPE_INPUT,
                (l, m, c) -> c == null ? null : StringData.fromString(c.getFamily())),
        /** The decoded qualifier; an empty qualifier is an empty array, not null. */
        SELECTED_CELL_QUALIFIER(
                DataTypes.BYTES(),
                Absence.ENVELOPE_INPUT,
                (l, m, c) -> c == null ? null : c.getQualifier().toByteArray());

        private final LogicalType type;
        private final Absence absence;
        private final Reader reader;

        SourceField(DataType type, Absence absence, Reader reader) {
            this.type = type.getLogicalType().copy(true);
            this.absence = absence;
            this.reader = reader;
        }

        String fieldName() {
            return name().toLowerCase(Locale.ROOT);
        }

        @Nullable
        Object read(
                DebeziumRowLayout layout,
                BigtableChangeStreamMutation mutation,
                @Nullable SelectedCellMutationClassifier selectedCell)
                throws IOException {
            return reader.read(layout, mutation, selectedCell);
        }

        /**
         * Returns why a declared type does not fit the input, or null when it does. A field filled
         * on every record of the input accepts either nullability; one that can be null there, such
         * as a garbage-collection mutation's source cluster, must be declared nullable.
         */
        @Nullable
        String problem(LogicalType actual, ChangeStreamDebeziumInputMode input) {
            if (!type.equals(actual.copy(true))) {
                return "the field 'source." + fieldName() + "' must be " + type.asSummaryString();
            }
            if (actual.isNullable()) {
                return null;
            }
            switch (absence) {
                case GARBAGE_COLLECTION:
                    return "the field 'source."
                            + fieldName()
                            + "' is null for a garbage-collection mutation and must be declared"
                            + " nullable";
                case ENVELOPE_INPUT:
                    return input == ChangeStreamDebeziumInputMode.ENVELOPE
                            ? "the field 'source."
                                    + fieldName()
                                    + "' is null under the envelope input and must be declared"
                                    + " nullable"
                            : null;
                default:
                    return null;
            }
        }

        @Nullable
        static SourceField lookup(String name) {
            for (SourceField field : values()) {
                if (field.fieldName().equals(name)) {
                    return field;
                }
            }
            return null;
        }
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof DebeziumRowLayout)) {
            return false;
        }
        DebeziumRowLayout that = (DebeziumRowLayout) other;
        return input == that.input
                && valueType.equals(that.valueType)
                && keyPrefix.equals(that.keyPrefix)
                && Objects.equals(table, that.table)
                && Objects.equals(appProfileId, that.appProfileId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(input, valueType, keyPrefix, table, appProfileId);
    }
}
