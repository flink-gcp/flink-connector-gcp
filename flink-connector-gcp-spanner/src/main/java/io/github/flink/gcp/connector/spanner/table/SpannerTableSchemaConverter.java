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

package io.github.flink.gcp.connector.spanner.table;

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;

import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Type;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** The physical DDL schema and its corresponding native Spanner types. */
@Internal
public final class SpannerTableSchemaConverter implements Serializable {

    private static final long serialVersionUID = 1L;

    private final List<Column> columns;
    private final int[] primaryKeyIndexes;

    private SpannerTableSchemaConverter(List<Column> columns, int[] primaryKeyIndexes) {
        this.columns = Collections.unmodifiableList(columns);
        this.primaryKeyIndexes = primaryKeyIndexes;
    }

    /** Parses and validates one physical table schema. */
    public static SpannerTableSchemaConverter of(
            RowType rowType,
            int[] primaryKeyIndexes,
            Dialect dialect,
            List<String> jsonPaths,
            Map<String, String> protoTypes,
            Map<String, String> enumTypes) {
        return of(
                rowType,
                primaryKeyIndexes,
                dialect,
                jsonPaths,
                Collections.emptyList(),
                protoTypes,
                enumTypes);
    }

    /** Parses and validates one physical table schema, including native UUID markers. */
    public static SpannerTableSchemaConverter of(
            RowType rowType,
            int[] primaryKeyIndexes,
            Dialect dialect,
            List<String> jsonPaths,
            List<String> uuidPaths,
            Map<String, String> protoTypes,
            Map<String, String> enumTypes) {
        return of(
                rowType,
                primaryKeyIndexes,
                dialect,
                jsonPaths,
                uuidPaths,
                Collections.emptyList(),
                protoTypes,
                enumTypes);
    }

    /**
     * Parses and validates one physical table schema, including the columns Spanner generates.
     * Those are read like any column and left out of written mutations, since Spanner refuses a
     * value for a generated column; a generated key column still keys a delete.
     */
    public static SpannerTableSchemaConverter of(
            RowType rowType,
            int[] primaryKeyIndexes,
            Dialect dialect,
            List<String> jsonPaths,
            List<String> uuidPaths,
            List<String> generatedColumns,
            Map<String, String> protoTypes,
            Map<String, String> enumTypes) {
        return of(
                rowType,
                primaryKeyIndexes,
                dialect,
                jsonPaths,
                uuidPaths,
                generatedColumns,
                protoTypes,
                enumTypes,
                Declaration.TABLE);
    }

    /** How the caller declared the watched fields and their key. */
    public enum Declaration {
        TABLE,
        KEY_COPIES,
        DATA_STREAM
    }

    /** Validates the schema using the names the caller used to declare it. */
    public static SpannerTableSchemaConverter of(
            RowType rowType,
            int[] primaryKeyIndexes,
            Dialect dialect,
            List<String> jsonPaths,
            List<String> uuidPaths,
            List<String> generatedColumns,
            Map<String, String> protoTypes,
            Map<String, String> enumTypes,
            Declaration declaration) {
        Markers markers =
                new Markers(jsonPaths, uuidPaths, generatedColumns, protoTypes, enumTypes);
        List<Column> columns = new ArrayList<>(rowType.getFieldCount());
        for (int i = 0; i < rowType.getFieldCount(); i++) {
            String name = rowType.getFieldNames().get(i);
            LogicalType logicalType = rowType.getTypeAt(i);
            columns.add(
                    new Column(
                            name,
                            i,
                            logicalType,
                            toSpannerType(name, logicalType, dialect, markers),
                            markers.generated(name)));
        }
        markers.checkAllConsumed(declaration);
        checkPrimaryKey(primaryKeyIndexes, columns, declaration);
        return new SpannerTableSchemaConverter(
                columns, Arrays.copyOf(primaryKeyIndexes, primaryKeyIndexes.length));
    }

    /** Spanner watches generated columns only when they are part of the primary key. */
    public List<String> unwatchedGeneratedColumns() {
        Set<Integer> key = new HashSet<>();
        for (int index : primaryKeyIndexes) {
            key.add(index);
        }
        List<String> unwatched = new ArrayList<>();
        for (Column column : columns) {
            if (column.isGenerated() && !key.contains(column.getIndex())) {
                unwatched.add(column.getName());
            }
        }
        return unwatched;
    }

    private static Type toSpannerType(
            String path, LogicalType logicalType, Dialect dialect, Markers markers) {
        String proto = markers.proto(path);
        String enumType = markers.enumType(path);
        boolean json = markers.json(path);
        boolean uuid = markers.uuid(path);
        int specialCount =
                (proto != null ? 1 : 0)
                        + (enumType != null ? 1 : 0)
                        + (json ? 1 : 0)
                        + (uuid ? 1 : 0);
        if (specialCount > 1) {
            throw new ValidationException(
                    "Field path '" + path + "' has more than one special Spanner type marker.");
        }
        if (dialect == Dialect.POSTGRESQL && (proto != null || enumType != null)) {
            throw new ValidationException(
                    "Field path '"
                            + path
                            + "' uses a PROTO or ENUM marker, but those named types require the GOOGLE_STANDARD_SQL dialect.");
        }
        if (proto != null) {
            return markedScalarOrArray(path, logicalType, Type.proto(proto), "PROTO", "BYTES");
        }
        if (enumType != null) {
            return markedScalarOrArray(
                    path, logicalType, Type.protoEnum(enumType), "ENUM", "BIGINT");
        }
        if (json) {
            Type jsonType = dialect == Dialect.POSTGRESQL ? Type.pgJsonb() : Type.json();
            return markedScalarOrArray(path, logicalType, jsonType, "JSON", "STRING");
        }
        if (uuid) {
            return markedScalarOrArray(path, logicalType, Type.uuid(), "UUID", "STRING");
        }

        switch (logicalType.getTypeRoot()) {
            case BOOLEAN:
                return Type.bool();
            case BIGINT:
                return Type.int64();
            case FLOAT:
                return Type.float32();
            case DOUBLE:
                return Type.float64();
            case DECIMAL:
                DecimalType decimal = (DecimalType) logicalType;
                if (dialect == Dialect.GOOGLE_STANDARD_SQL
                        && (decimal.getPrecision() != 38 || decimal.getScale() != 9)) {
                    throw unsupported(
                            path,
                            logicalType,
                            "The connector supports only DECIMAL(38, 9) for GoogleSQL NUMERIC.");
                }
                return dialect == Dialect.POSTGRESQL ? Type.pgNumeric() : Type.numeric();
            case CHAR:
            case VARCHAR:
                return Type.string();
            case BINARY:
            case VARBINARY:
                return Type.bytes();
            case DATE:
                return Type.date();
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                int precision = ((LocalZonedTimestampType) logicalType).getPrecision();
                if (precision > 9) {
                    throw unsupported(
                            path,
                            logicalType,
                            "Spanner TIMESTAMP supports at most nanosecond precision.");
                }
                return Type.timestamp();
            case ARRAY:
                if (((ArrayType) logicalType).getElementType().is(LogicalTypeRoot.ARRAY)) {
                    throw unsupported(
                            path, logicalType, "Spanner ARRAY elements cannot be another ARRAY.");
                }
                return Type.array(
                        toSpannerType(
                                path + "[]",
                                ((ArrayType) logicalType).getElementType(),
                                dialect,
                                markers));
            default:
                throw unsupported(
                        path, logicalType, "The type has no lossless Spanner table mapping.");
        }
    }

    private static Type markedScalarOrArray(
            String path,
            LogicalType logicalType,
            Type markedType,
            String spannerName,
            String flinkName) {
        LogicalType candidate = logicalType;
        boolean array = candidate.getTypeRoot() == LogicalTypeRoot.ARRAY;
        if (array) {
            candidate = ((ArrayType) candidate).getElementType();
        }
        boolean compatible;
        if ("BYTES".equals(flinkName)) {
            compatible = candidate.isAnyOf(LogicalTypeRoot.BINARY, LogicalTypeRoot.VARBINARY);
        } else if ("BIGINT".equals(flinkName)) {
            compatible = candidate.is(LogicalTypeRoot.BIGINT);
        } else {
            compatible = candidate.isAnyOf(LogicalTypeRoot.CHAR, LogicalTypeRoot.VARCHAR);
        }
        if (!compatible) {
            throw unsupported(
                    path,
                    logicalType,
                    spannerName
                            + " must be declared as "
                            + flinkName
                            + (array ? " elements." : "."));
        }
        return array ? Type.array(markedType) : markedType;
    }

    private static ValidationException unsupported(String path, LogicalType type, String reason) {
        return new ValidationException(
                "Column '"
                        + path
                        + "' has unsupported type "
                        + type.asSummaryString()
                        + ". "
                        + reason);
    }

    private static void checkPrimaryKey(
            int[] indexes, List<Column> columns, Declaration declaration) {
        Set<Integer> seen = new HashSet<>();
        for (int index : indexes) {
            if (index < 0 || index >= columns.size() || !seen.add(index)) {
                throw new ValidationException(
                        switch (declaration) {
                            case TABLE ->
                                    "The declared PRIMARY KEY contains an invalid physical column index.";
                            case KEY_COPIES ->
                                    "The Debezium key copies must name distinct image fields.";
                            case DATA_STREAM -> "primaryKey(...) must name distinct image fields.";
                        });
            }
            Type.Code code = columns.get(index).spannerType.getCode();
            if (!(code == Type.Code.BOOL
                    || code == Type.Code.INT64
                    || code == Type.Code.FLOAT64
                    || code == Type.Code.NUMERIC
                    || code == Type.Code.STRING
                    || code == Type.Code.BYTES
                    || code == Type.Code.TIMESTAMP
                    || code == Type.Code.DATE
                    || code == Type.Code.UUID)) {
                String name = columns.get(index).name;
                String field =
                        switch (declaration) {
                            case TABLE -> "PRIMARY KEY column '" + name + "'";
                            case KEY_COPIES ->
                                    "The Debezium key copy of image field '" + name + "'";
                            case DATA_STREAM -> "primaryKey(...) field '" + name + "'";
                        };
                throw new ValidationException(
                        field + " maps to " + code + ", which cannot be a Spanner key part.");
            }
        }
    }

    public List<Column> getColumns() {
        return columns;
    }

    public int[] getPrimaryKeyIndexes() {
        return Arrays.copyOf(primaryKeyIndexes, primaryKeyIndexes.length);
    }

    public boolean hasPrimaryKey() {
        return primaryKeyIndexes.length > 0;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        SpannerTableSchemaConverter that = (SpannerTableSchemaConverter) o;
        return columns.equals(that.columns)
                && Arrays.equals(primaryKeyIndexes, that.primaryKeyIndexes);
    }

    @Override
    public int hashCode() {
        return Objects.hash(columns, Arrays.hashCode(primaryKeyIndexes));
    }

    /** One physical column. */
    @Internal
    public static final class Column implements Serializable {
        private static final long serialVersionUID = 1L;

        private final String name;
        private final int index;
        private final LogicalType logicalType;
        private final Type spannerType;
        private final boolean generated;

        private Column(
                String name,
                int index,
                LogicalType logicalType,
                Type spannerType,
                boolean generated) {
            this.name = name;
            this.index = index;
            this.logicalType = logicalType;
            this.spannerType = spannerType;
            this.generated = generated;
        }

        public String getName() {
            return name;
        }

        public int getIndex() {
            return index;
        }

        public LogicalType getLogicalType() {
            return logicalType;
        }

        public Type getSpannerType() {
            return spannerType;
        }

        /** Returns whether Spanner generates this column, so a write leaves it out. */
        public boolean isGenerated() {
            return generated;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            Column column = (Column) o;
            return index == column.index
                    && generated == column.generated
                    && name.equals(column.name)
                    && logicalType.equals(column.logicalType)
                    && spannerType.equals(column.spannerType);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, index, logicalType, spannerType, generated);
        }
    }

    private static final class Markers {
        private final Set<String> json;
        private final Set<String> uuid;
        private final Set<String> generated;
        private final Map<String, String> proto;
        private final Map<String, String> enumTypes;
        private final Set<String> consumed = new LinkedHashSet<>();

        /**
         * Kept apart from {@code consumed}: a type marker's recursion consumes an element path such
         * as {@code tags[]}, which must not make the same path count as a generated column.
         */
        private final Set<String> generatedConsumed = new LinkedHashSet<>();

        private Markers(
                List<String> json,
                List<String> uuid,
                List<String> generated,
                Map<String, String> proto,
                Map<String, String> enumTypes) {
            this.json = new LinkedHashSet<>(json);
            this.uuid = new LinkedHashSet<>(uuid);
            this.generated = new LinkedHashSet<>(generated);
            this.proto = new LinkedHashMap<>(proto);
            this.enumTypes = new LinkedHashMap<>(enumTypes);
        }

        private boolean json(String path) {
            if (json.contains(path)) {
                consumed.add(path);
            }
            return json.contains(path);
        }

        private String proto(String path) {
            if (proto.containsKey(path)) {
                consumed.add(path);
            }
            return proto.get(path);
        }

        private boolean uuid(String path) {
            if (uuid.contains(path)) {
                consumed.add(path);
            }
            return uuid.contains(path);
        }

        /**
         * Asked of top-level fields only: a generated column is a whole column, so an element path
         * such as {@code tags[]} names nothing and is reported as unknown.
         */
        private boolean generated(String path) {
            if (generated.contains(path)) {
                generatedConsumed.add(path);
            }
            return generated.contains(path);
        }

        private String enumType(String path) {
            if (enumTypes.containsKey(path)) {
                consumed.add(path);
            }
            return enumTypes.get(path);
        }

        private void checkAllConsumed(Declaration declaration) {
            if (declaration != Declaration.TABLE) {
                checkImageFields(
                        json,
                        consumed,
                        declaration,
                        SpannerConnectorOptions.JSON_FIELD_PATHS.key(),
                        "jsonFieldPaths");
                checkImageFields(
                        uuid,
                        consumed,
                        declaration,
                        SpannerConnectorOptions.UUID_FIELD_PATHS.key(),
                        "uuidFieldPaths");
                checkImageFields(
                        proto.keySet(),
                        consumed,
                        declaration,
                        SpannerConnectorOptions.PROTO_TYPE_NAMES.key(),
                        "protoTypeNames");
                checkImageFields(
                        enumTypes.keySet(),
                        consumed,
                        declaration,
                        SpannerConnectorOptions.ENUM_TYPE_NAMES.key(),
                        "enumTypeNames");
                checkImageFields(
                        generated,
                        generatedConsumed,
                        declaration,
                        SpannerConnectorOptions.GENERATED_COLUMNS.key(),
                        "generatedColumns");
                return;
            }
            Set<String> declared = new LinkedHashSet<>(json);
            declared.addAll(uuid);
            declared.addAll(proto.keySet());
            declared.addAll(enumTypes.keySet());
            declared.removeAll(consumed);
            if (!declared.isEmpty()) {
                throw new ValidationException(
                        "Special Spanner type markers name unknown field paths: " + declared + ".");
            }
            Set<String> unknownGenerated = new LinkedHashSet<>(generated);
            unknownGenerated.removeAll(generatedConsumed);
            if (!unknownGenerated.isEmpty()) {
                throw new ValidationException(
                        SpannerConnectorOptions.GENERATED_COLUMNS.key()
                                + " names "
                                + unknownGenerated
                                + ", which are not top-level physical fields of the table.");
            }
        }

        private static void checkImageFields(
                Set<String> declared,
                Set<String> consumed,
                Declaration declaration,
                String option,
                String method) {
            if (consumed.containsAll(declared)) {
                return;
            }
            Set<String> unknown = new LinkedHashSet<>(declared);
            unknown.removeAll(consumed);
            String setting = declaration == Declaration.DATA_STREAM ? method + "(...)" : option;
            throw new ValidationException(
                    setting
                            + " names unknown image fields "
                            + unknown
                            + ". Use image field names without the 'before.' or 'after.' prefix.");
        }
    }
}
