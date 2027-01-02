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

package io.github.flink.gcp.connector.spanner.table.sink;

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeFamily;

import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Type;
import com.google.cloud.spanner.Value;
import io.github.flink.gcp.connector.spanner.SpannerTableName;
import io.github.flink.gcp.connector.spanner.table.SpannerTableSchemaConverter;

import javax.annotation.Nullable;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The condition of a {@code DELETE} as SQL that Spanner evaluates in place of Flink.
 *
 * <p>Flink does not evaluate it again, so a condition is translated only as a whole, and only from
 * forms that select the same rows in Flink and in both dialects. Everything else has no translation
 * and is left to a scan. What is left out on purpose:
 *
 * <ul>
 *   <li>floating-point columns, whose {@code NaN} compares differently in Java, GoogleSQL and
 *       PostgreSQL, and floating-point literals, for which Flink rounds a {@code BIGINT} column;
 *   <li>{@code NUMERIC}, of which a PostgreSQL column can hold a value that does not fit the
 *       declared type and fails a scan;
 *   <li>the order of strings, which are compared with {@code =} and {@code <>} only;
 *   <li>a {@code TIMESTAMP_LTZ} below precision 9, where Flink compares a truncated value, and a
 *       PostgreSQL comparison with a value finer than the microseconds of a {@code timestamptz}.
 * </ul>
 */
@Internal
final class SpannerDeleteCondition {

    /** Each comparison with the one that holds when its operands change sides. */
    private static final Map<FunctionDefinition, String[]> COMPARISONS =
            Map.of(
                    BuiltInFunctionDefinitions.EQUALS, new String[] {"=", "="},
                    BuiltInFunctionDefinitions.NOT_EQUALS, new String[] {"<>", "<>"},
                    BuiltInFunctionDefinitions.LESS_THAN, new String[] {"<", ">"},
                    BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL, new String[] {"<=", ">="},
                    BuiltInFunctionDefinitions.GREATER_THAN, new String[] {">", "<"},
                    BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL, new String[] {">=", "<="});

    private final String sql;
    private final List<Value> parameters;
    private final Set<SpannerTableSchemaConverter.Column> evaluatedColumns;

    private SpannerDeleteCondition(
            String sql,
            List<Value> parameters,
            Set<SpannerTableSchemaConverter.Column> evaluatedColumns) {
        this.sql = sql;
        this.parameters = parameters;
        this.evaluatedColumns = evaluatedColumns;
    }

    /** Selects every row. */
    static SpannerDeleteCondition everyRow() {
        return new SpannerDeleteCondition("true", List.of(), Set.of());
    }

    /**
     * Translates filters that all have to hold, or returns empty if any part has no translation.
     */
    static Optional<SpannerDeleteCondition> of(
            SpannerTableSchemaConverter schema, Dialect dialect, List<ResolvedExpression> filters) {
        if (filters.isEmpty()) {
            return Optional.of(everyRow());
        }
        Translation translation = new Translation(schema, dialect);
        String condition = translation.allOf(filters);
        return condition == null
                ? Optional.empty()
                : Optional.of(
                        new SpannerDeleteCondition(
                                condition,
                                List.copyOf(translation.parameters),
                                Set.copyOf(translation.evaluatedColumns)));
    }

    /**
     * Returns the columns whose value the condition evaluates. Spanner converts a parameter to the
     * type of its column, so the condition means the same only if that is the declared type.
     */
    Set<SpannerTableSchemaConverter.Column> evaluatedColumns() {
        return evaluatedColumns;
    }

    /** Returns the statement that deletes the selected rows of a table. */
    Statement deleteFrom(SpannerTableName table) {
        Statement.Builder statement =
                Statement.newBuilder("DELETE FROM " + table.sqlName() + " WHERE " + sql);
        for (int i = 0; i < parameters.size(); i++) {
            statement.bind("p" + (i + 1)).to(parameters.get(i));
        }
        return statement.build();
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof SpannerDeleteCondition that
                && sql.equals(that.sql)
                && parameters.equals(that.parameters);
    }

    @Override
    public int hashCode() {
        return Objects.hash(sql, parameters);
    }

    private static final class Translation {
        private final Map<String, SpannerTableSchemaConverter.Column> columns;
        private final Dialect dialect;
        private final List<Value> parameters = new ArrayList<>();
        private final Set<SpannerTableSchemaConverter.Column> evaluatedColumns = new HashSet<>();

        private Translation(SpannerTableSchemaConverter schema, Dialect dialect) {
            // By name: the row Flink filters also holds the computed columns, so its indexes are
            // not the schema's.
            this.columns =
                    schema.getColumns().stream()
                            .collect(
                                    Collectors.toMap(
                                            SpannerTableSchemaConverter.Column::getName,
                                            column -> column));
            this.dialect = dialect;
        }

        @Nullable
        private String allOf(List<ResolvedExpression> expressions) {
            List<String> conditions = new ArrayList<>();
            for (ResolvedExpression expression : expressions) {
                String condition = condition(expression);
                if (condition == null) {
                    return null;
                }
                conditions.add(condition);
            }
            return String.join(" AND ", conditions);
        }

        @Nullable
        private String condition(ResolvedExpression expression) {
            if (expression instanceof FieldReferenceExpression) {
                return booleanColumn(expression);
            }
            if (!(expression instanceof CallExpression call)) {
                return null;
            }
            FunctionDefinition function = call.getFunctionDefinition();
            List<ResolvedExpression> operands = call.getResolvedChildren();
            if (function.equals(BuiltInFunctionDefinitions.AND)) {
                return allOf(operands);
            }
            if (function.equals(BuiltInFunctionDefinitions.NOT)) {
                String column = booleanColumn(operands.get(0));
                return column == null ? null : "NOT " + column;
            }
            boolean isNull = function.equals(BuiltInFunctionDefinitions.IS_NULL);
            if (isNull || function.equals(BuiltInFunctionDefinitions.IS_NOT_NULL)) {
                SpannerTableSchemaConverter.Column column = column(operands.get(0));
                return column == null
                        ? null
                        : quoted(column) + (isNull ? " IS NULL" : " IS NOT NULL");
            }
            String[] operators = COMPARISONS.get(function);
            if (operators == null || operands.size() != 2) {
                return null;
            }
            String condition = comparison(operands.get(0), operators[0], operands.get(1));
            return condition != null
                    ? condition
                    : comparison(operands.get(1), operators[1], operands.get(0));
        }

        @Nullable
        private String comparison(
                ResolvedExpression left, String operator, ResolvedExpression right) {
            SpannerTableSchemaConverter.Column column = column(left);
            if (column == null || !(right instanceof ValueLiteralExpression literal)) {
                return null;
            }
            boolean ordered = !operator.equals("=") && !operator.equals("<>");
            Value value = value(column, literal, ordered);
            if (value == null) {
                return null;
            }
            parameters.add(value);
            evaluatedColumns.add(column);
            return quoted(column)
                    + " "
                    + operator
                    + (dialect == Dialect.POSTGRESQL ? " $" : " @p")
                    + parameters.size();
        }

        @Nullable
        private Value value(
                SpannerTableSchemaConverter.Column column,
                ValueLiteralExpression literal,
                boolean ordered) {
            if (literal.isNull()) {
                return null;
            }
            try {
                switch (column.getSpannerType().getCode()) {
                    case BOOL:
                        return ordered
                                ? null
                                : literal.getValueAs(Boolean.class).map(Value::bool).orElse(null);
                    case INT64:
                        LogicalType literalType = literal.getOutputDataType().getLogicalType();
                        if (!literalType.is(LogicalTypeFamily.EXACT_NUMERIC)) {
                            return null;
                        }
                        return literal.getValueAs(BigDecimal.class)
                                .map(number -> Value.int64(number.longValueExact()))
                                .orElse(null);
                    case STRING:
                        return ordered
                                ? null
                                : literal.getValueAs(String.class).map(Value::string).orElse(null);
                    case DATE:
                        return literal.getValueAs(LocalDate.class)
                                .map(
                                        date ->
                                                Value.date(
                                                        Date.fromYearMonthDay(
                                                                date.getYear(),
                                                                date.getMonthValue(),
                                                                date.getDayOfMonth())))
                                .orElse(null);
                    case TIMESTAMP:
                        if (((LocalZonedTimestampType) column.getLogicalType()).getPrecision()
                                < LocalZonedTimestampType.MAX_PRECISION) {
                            return null;
                        }
                        return literal.getValueAs(Instant.class)
                                .filter(
                                        instant ->
                                                dialect != Dialect.POSTGRESQL
                                                        || instant.getNano() % 1_000 == 0)
                                .map(
                                        instant ->
                                                Value.timestamp(
                                                        Timestamp.ofTimeSecondsAndNanos(
                                                                instant.getEpochSecond(),
                                                                instant.getNano())))
                                .orElse(null);
                    default:
                        return null;
                }
            } catch (ArithmeticException | IllegalArgumentException e) {
                // A literal outside the range of the Spanner type.
                return null;
            }
        }

        @Nullable
        private String booleanColumn(ResolvedExpression expression) {
            SpannerTableSchemaConverter.Column column = column(expression);
            if (column == null || column.getSpannerType().getCode() != Type.Code.BOOL) {
                return null;
            }
            evaluatedColumns.add(column);
            return quoted(column);
        }

        @Nullable
        private SpannerTableSchemaConverter.Column column(ResolvedExpression expression) {
            return expression instanceof FieldReferenceExpression field
                    ? columns.get(field.getName())
                    : null;
        }

        private String quoted(SpannerTableSchemaConverter.Column column) {
            return SpannerTableName.sqlColumnName(column.getName(), dialect);
        }
    }
}
