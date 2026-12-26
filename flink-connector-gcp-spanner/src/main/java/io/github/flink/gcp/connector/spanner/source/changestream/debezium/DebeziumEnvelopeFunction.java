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

package io.github.flink.gcp.connector.spanner.source.changestream.debezium;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;
import org.apache.flink.util.Preconditions;

import com.google.cloud.spanner.Dialect;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerTableName;
import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;
import io.github.flink.gcp.connector.spanner.source.changestream.ValueCaptureType;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.spanner.table.SpannerTableSchemaConverter;
import io.github.flink.gcp.connector.spanner.table.source.DebeziumEnvelopeLayout;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Emits one Debezium-shaped insert per modification of a single watched table. Apply one adapter
 * per table to a stream from {@link SpannerChangeStreamDeserializationSchema#identity()}.
 *
 * <p>Matching records may use any {@link ValueCaptureType} and must carry the configured primary
 * key. The images hold the key and the values the record sends, so what an update or delete carries
 * depends on the capture type; under {@link ValueCaptureType#NEW_ROW_AND_OLD_VALUES} an update's
 * images are complete. A null field outside the key can mean that the record did not send the
 * value, so the adapter makes those image fields nullable. The source timestamps record commit
 * time, while the outer timestamps record processing time and may change on replay.
 */
@PublicEvolving
public final class DebeziumEnvelopeFunction
        implements FlatMapFunction<DataChangeRecord, RowData>, ResultTypeQueryable<RowData> {
    private static final long serialVersionUID = 1L;

    private final RowType imageType;
    private final RowType valueType;
    private final RowType keyType;
    private final SpannerChangeStreamDeserializationSchema<RowData> deserializer;

    private DebeziumEnvelopeFunction(Builder builder) {
        int[] keys =
                builder.primaryKey.stream()
                        .mapToInt(
                                name -> {
                                    int index = builder.imageType.getFieldIndex(name);
                                    Preconditions.checkArgument(
                                            index >= 0,
                                            "primaryKey(...) names unknown imageType field '%s'.",
                                            name);
                                    return index;
                                })
                        .toArray();
        imageType = nullableOutsideKey(builder.imageType, keys);
        SpannerTableSchemaConverter schema =
                SpannerTableSchemaConverter.of(
                        imageType,
                        keys,
                        builder.dialect,
                        builder.jsonFieldPaths,
                        builder.uuidFieldPaths,
                        builder.generatedColumns,
                        builder.protoTypeNames,
                        builder.enumTypeNames,
                        SpannerTableSchemaConverter.Declaration.DATA_STREAM);
        List<String> unwatched = schema.unwatchedGeneratedColumns();
        Preconditions.checkArgument(
                unwatched.isEmpty(),
                "generatedColumns(...) fields must be part of primaryKey(...). Unwatched columns: %s",
                unwatched);
        keyType = new RowType(Arrays.stream(keys).mapToObj(imageType.getFields()::get).toList());
        valueType = DebeziumEnvelopeLayout.valueType(imageType);
        deserializer =
                new DebeziumEnvelopeLayout(valueType, builder.database, builder.changeStreamName)
                        .deserializer(
                                schema,
                                SpannerTableName.ofApiName(builder.table, builder.dialect),
                                InternalTypeInfo.of(valueType));
    }

    // A null non-key field means the change did not send that value, so it must be nullable.
    private static RowType nullableOutsideKey(RowType image, int[] keys) {
        boolean[] key = new boolean[image.getFieldCount()];
        for (int index : keys) {
            key[index] = true;
        }
        List<RowType.RowField> fields = new ArrayList<>(image.getFieldCount());
        for (int i = 0; i < image.getFieldCount(); i++) {
            RowType.RowField field = image.getFields().get(i);
            fields.add(
                    key[i]
                            ? field
                            : new RowType.RowField(
                                    field.getName(),
                                    field.getType().copy(true),
                                    field.getDescription().orElse(null)));
        }
        return new RowType(image.isNullable(), fields);
    }

    /** Starts the configuration for one watched table and its key. */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns the value fields in order (before, after, op, source, ts_ms, ts_us, ts_ns). */
    public RowType getValueType() {
        return valueType;
    }

    /** Returns the unprefixed image fields in the configured primary-key order. */
    public RowType getKeyType() {
        return keyType;
    }

    /**
     * Projects the after image's key for creates and updates and the before image's key for
     * deletes. The delegate must serialize {@link #getKeyType()} and return non-null bytes.
     */
    public DebeziumEnvelopeKeySerializationSchema keySerializationSchema(
            SerializationSchema<RowData> delegate) {
        return new DebeziumEnvelopeKeySerializationSchema(imageType, keyType, delegate);
    }

    @Override
    public void flatMap(DataChangeRecord record, Collector<RowData> out) throws IOException {
        deserializer.deserialize(record, out);
    }

    @Override
    public TypeInformation<RowData> getProducedType() {
        return deserializer.getProducedType();
    }

    /** Configures the record identity, image schema and key for one adapter. */
    public static final class Builder {
        private DatabaseDestination database;
        private String changeStreamName;
        private String table;
        private Dialect dialect = Dialect.GOOGLE_STANDARD_SQL;
        private RowType imageType;
        private List<String> primaryKey = List.of();
        private List<String> jsonFieldPaths = List.of();
        private List<String> uuidFieldPaths = List.of();
        private List<String> generatedColumns = List.of();
        private Map<String, String> protoTypeNames = Map.of();
        private Map<String, String> enumTypeNames = Map.of();

        private Builder() {}

        /** Sets the project, instance and database identifiers to write into source. */
        public Builder database(DatabaseDestination database) {
            this.database = Preconditions.checkNotNull(database, "database");
            return this;
        }

        /** Sets the change stream name reported in source. */
        public Builder changeStreamName(String changeStreamName) {
            Preconditions.checkArgument(
                    changeStreamName != null
                            && !changeStreamName.isBlank()
                            && changeStreamName.equals(changeStreamName.trim()),
                    "changeStreamName must be nonblank without surrounding whitespace");
            this.changeStreamName = changeStreamName;
            return this;
        }

        /** Selects the native API table name, including its schema when applicable. */
        public Builder table(String table) {
            this.table = Preconditions.checkNotNull(table, "table");
            return this;
        }

        /** Selects the dialect for table matching and type mapping. Defaults to GoogleSQL. */
        public Builder dialect(Dialect dialect) {
            this.dialect = Preconditions.checkNotNull(dialect, "dialect");
            return this;
        }

        /**
         * Sets the watched columns. Both image rows are made nullable, and so is every field
         * outside {@link #primaryKey(String...)}; key fields keep their nullability.
         */
        public Builder imageType(RowType imageType) {
            this.imageType =
                    (RowType) Preconditions.checkNotNull(imageType, "imageType").copy(true);
            return this;
        }

        /** Names all primary-key columns in serialization order. */
        public Builder primaryKey(String... columns) {
            this.primaryKey = List.of(Preconditions.checkNotNull(columns, "columns"));
            return this;
        }

        /** Marks STRING fields or array elements as JSON or PostgreSQL JSONB. */
        public Builder jsonFieldPaths(List<String> paths) {
            this.jsonFieldPaths = List.copyOf(Preconditions.checkNotNull(paths, "paths"));
            return this;
        }

        /** Marks STRING fields or array elements as native UUIDs. */
        public Builder uuidFieldPaths(List<String> paths) {
            this.uuidFieldPaths = List.copyOf(Preconditions.checkNotNull(paths, "paths"));
            return this;
        }

        /** Names generated image columns. Only generated key columns are watched. */
        public Builder generatedColumns(List<String> columns) {
            this.generatedColumns = List.copyOf(Preconditions.checkNotNull(columns, "columns"));
            return this;
        }

        /** Maps BYTES image paths to fully qualified Spanner PROTO names. */
        public Builder protoTypeNames(Map<String, String> types) {
            this.protoTypeNames = Map.copyOf(Preconditions.checkNotNull(types, "types"));
            return this;
        }

        /** Maps BIGINT image paths to fully qualified Spanner ENUM names. */
        public Builder enumTypeNames(Map<String, String> types) {
            this.enumTypeNames = Map.copyOf(Preconditions.checkNotNull(types, "types"));
            return this;
        }

        /** Validates the schema and builds an adapter independent of later builder changes. */
        public DebeziumEnvelopeFunction build() {
            Preconditions.checkState(database != null, "database is required");
            Preconditions.checkState(changeStreamName != null, "changeStreamName is required");
            Preconditions.checkState(table != null, "table is required");
            Preconditions.checkState(imageType != null, "imageType is required");
            Preconditions.checkState(!primaryKey.isEmpty(), "primaryKey is required");
            return new DebeziumEnvelopeFunction(this);
        }
    }
}
