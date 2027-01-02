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

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinition;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;

import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Statement;
import io.github.flink.gcp.connector.spanner.SpannerTableName;
import io.github.flink.gcp.connector.spanner.table.SpannerTableSchemaConverter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** The rows a condition selects are compared with Flink's in the emulator integration test. */
class SpannerDeleteConditionTest {

    private static final DataType ROW =
            DataTypes.ROW(
                    DataTypes.FIELD("id", DataTypes.BIGINT().notNull()),
                    DataTypes.FIELD("order", DataTypes.STRING()),
                    DataTypes.FIELD("ratio", DataTypes.DOUBLE()),
                    DataTypes.FIELD("amount", DataTypes.DECIMAL(38, 9)),
                    DataTypes.FIELD("millis", DataTypes.TIMESTAMP_LTZ(3)),
                    DataTypes.FIELD("nanos", DataTypes.TIMESTAMP_LTZ(9)),
                    DataTypes.FIELD("code", DataTypes.STRING()),
                    DataTypes.FIELD("flag", DataTypes.BOOLEAN()));

    private static Optional<Statement> delete(Dialect dialect, ResolvedExpression... filters) {
        SpannerTableSchemaConverter schema =
                SpannerTableSchemaConverter.of(
                        (RowType) ROW.getLogicalType(),
                        new int[] {0},
                        dialect,
                        List.of(),
                        List.of("code"),
                        Map.of(),
                        Map.of());
        SpannerTableName table = SpannerTableName.ofApiName("t", dialect);
        return SpannerDeleteCondition.of(schema, dialect, List.of(filters))
                .map(condition -> condition.deleteFrom(table));
    }

    @Test
    void valuesAreBoundAndNamesAreQuotedInTheDialectsSpelling() {
        ResolvedExpression[] filters = {
            call(BuiltInFunctionDefinitions.EQUALS, field("order"), literal("x' OR true")),
            call(BuiltInFunctionDefinitions.LESS_THAN, literal(3), field("id"))
        };

        Statement googleSql = delete(Dialect.GOOGLE_STANDARD_SQL, filters).orElseThrow();
        assertThat(googleSql.getSql())
                .isEqualTo("DELETE FROM `t` WHERE `order` = @p1 AND `id` > @p2");
        assertThat(googleSql.getParameters().get("p1").getString()).isEqualTo("x' OR true");
        assertThat(googleSql.getParameters().get("p2").getInt64()).isEqualTo(3L);

        assertThat(delete(Dialect.POSTGRESQL, filters).orElseThrow().getSql())
                .isEqualTo("DELETE FROM \"public\".\"t\" WHERE \"order\" = $1 AND \"id\" > $2");
    }

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void oneUntranslatedPartLeavesTheWholeStatementToAScan(Dialect dialect) {
        ResolvedExpression translated =
                call(BuiltInFunctionDefinitions.EQUALS, field("id"), literal(1));
        assertThat(delete(dialect, translated)).isPresent();

        Instant time = Instant.parse("2026-01-01T00:00:00Z");
        DataType timeType = DataTypes.TIMESTAMP_LTZ(9).notNull();
        ValueLiteralExpression timeLiteral = new ValueLiteralExpression(time, timeType);
        assertThat(
                        delete(
                                dialect,
                                call(
                                        BuiltInFunctionDefinitions.EQUALS,
                                        field("nanos"),
                                        timeLiteral)))
                .isPresent();
        for (ResolvedExpression untranslated :
                List.of(
                        call(BuiltInFunctionDefinitions.OR, translated, translated),
                        call(BuiltInFunctionDefinitions.EQUALS, field("ratio"), literal(1.0d)),
                        call(
                                BuiltInFunctionDefinitions.EQUALS,
                                field("amount"),
                                literal(new BigDecimal("1.5"))),
                        call(BuiltInFunctionDefinitions.EQUALS, field("millis"), timeLiteral),
                        call(BuiltInFunctionDefinitions.LESS_THAN, field("order"), literal("x")),
                        call(BuiltInFunctionDefinitions.EQUALS, field("code"), literal("x")),
                        call(
                                BuiltInFunctionDefinitions.EQUALS,
                                field("id"),
                                literal(new BigDecimal("9223372036854775808"))),
                        call(
                                BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
                                field("id"),
                                literal(new BigDecimal("1.5"))),
                        // Flink compares it with the BIGINT rounded to a double.
                        call(BuiltInFunctionDefinitions.LESS_THAN, field("id"), literal(1e16)),
                        call(
                                BuiltInFunctionDefinitions.EQUALS,
                                field("id"),
                                new ValueLiteralExpression(null, DataTypes.BIGINT())),
                        call(BuiltInFunctionDefinitions.EQUALS, field("id"), field("id")),
                        call(BuiltInFunctionDefinitions.NOT, translated),
                        new FieldReferenceExpression("computed", DataTypes.BOOLEAN(), 0, 0),
                        literal(true))) {
            assertThat(delete(dialect, translated, untranslated))
                    .as(untranslated.asSummaryString())
                    .isEmpty();
            assertThat(
                            delete(
                                    dialect,
                                    call(BuiltInFunctionDefinitions.AND, translated, untranslated)))
                    .as(untranslated.asSummaryString())
                    .isEmpty();
        }
    }

    private static FieldReferenceExpression field(String name) {
        int index = DataType.getFieldNames(ROW).indexOf(name);
        return new FieldReferenceExpression(name, ROW.getChildren().get(index), 0, index);
    }

    private static ValueLiteralExpression literal(Object value) {
        return new ValueLiteralExpression(value);
    }

    private static CallExpression call(
            BuiltInFunctionDefinition function, ResolvedExpression... operands) {
        return CallExpression.permanent(function, List.of(operands), DataTypes.BOOLEAN());
    }
}
