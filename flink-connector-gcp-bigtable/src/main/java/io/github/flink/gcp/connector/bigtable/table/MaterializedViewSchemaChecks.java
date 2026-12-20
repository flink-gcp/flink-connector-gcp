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

package io.github.flink.gcp.connector.bigtable.table;

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.table.types.logical.LogicalTypeRoot;

/** Checks the columns of a table that reads a materialized view ({@code docs/adr/0223}). */
@Internal
public final class MaterializedViewSchemaChecks {
    private MaterializedViewSchemaChecks() {}

    /**
     * Refuses a column a materialized view's cells cannot decode into. A view stores each output
     * column in a fixed encoding (a BOOL as one byte, an INT64 or a FLOAT64 as eight big-endian
     * bytes, a STRING as UTF-8, a BYTES unchanged, and a TIMESTAMP as eight big-endian bytes of
     * microseconds since the epoch), and the connector cannot read which output type a column has.
     * Any other declaration would decode some of those bytes under a different layout, without
     * failing under the default {@code 'decode.trailing-bytes' = 'ignore'}: an INT the high half of
     * an INT64, a TIMESTAMP(3) microseconds as milliseconds. The row key is the view's {@code _key}
     * bytes or a structured key, so it reads as bytes, or as a character string when {@code _key}
     * holds UTF-8 text.
     *
     * @param schema the parsed physical schema
     */
    public static void validate(BigtableTableSchema schema) {
        LogicalType rowKeyType = schema.getRowKeyType();
        if (!isStringOrBinary(rowKeyType)) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' reads a materialized view, whose row key is the bytes of"
                                    + " its '_key' column or a structured key, so the row-key"
                                    + " column '%s' cannot be %s. Declare it BYTES, or STRING when"
                                    + " '_key' holds UTF-8 text.",
                            BigtableConnectorOptions.MATERIALIZED_VIEW_ID.key(),
                            schema.getRowKeyName(),
                            rowKeyType.asSummaryString()));
        }
        for (BigtableTableSchema.Family family : schema.getFamilies()) {
            if (family.isMap()) {
                checkCellType(family.getName(), family.getMapValueType());
                continue;
            }
            for (BigtableTableSchema.Qualifier qualifier : family.getQualifiers()) {
                checkCellType(family.getName() + "." + qualifier.getName(), qualifier.getType());
            }
        }
    }

    private static void checkCellType(String column, LogicalType type) {
        if (isStringOrBinary(type)
                || type.is(LogicalTypeRoot.BOOLEAN)
                || type.is(LogicalTypeRoot.BIGINT)
                || type.is(LogicalTypeRoot.DOUBLE)) {
            return;
        }
        throw new ValidationException(
                String.format(
                        "Option '%s' reads a materialized view, whose cells hold BOOL, INT64,"
                                + " FLOAT64, STRING or BYTES values, so the column '%s' cannot be"
                                + " %s. Declare it BOOLEAN, BIGINT, DOUBLE, STRING or BYTES; a"
                                + " TIMESTAMP output of the view is a BIGINT of microseconds since"
                                + " the epoch.",
                        BigtableConnectorOptions.MATERIALIZED_VIEW_ID.key(),
                        column,
                        type.asSummaryString()));
    }

    private static boolean isStringOrBinary(LogicalType type) {
        return type.is(LogicalTypeFamily.CHARACTER_STRING)
                || type.is(LogicalTypeFamily.BINARY_STRING);
    }
}
