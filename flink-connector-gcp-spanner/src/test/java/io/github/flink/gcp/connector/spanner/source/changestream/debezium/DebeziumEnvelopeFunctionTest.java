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

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.types.logical.RowType;

import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DebeziumEnvelopeFunctionTest {
    private static final DatabaseDestination DATABASE =
            DatabaseDestination.of("project", "instance", "database");
    private static final RowType IMAGE =
            (RowType)
                    DataTypes.ROW(
                                    DataTypes.FIELD("id", DataTypes.BIGINT()),
                                    DataTypes.FIELD("name", DataTypes.STRING()))
                            .getLogicalType();

    @ParameterizedTest
    @ValueSource(strings = {"database", "changeStreamName", "table", "imageType", "primaryKey"})
    void namesTheMissingRequiredSetter(String missing) {
        var builder = DebeziumEnvelopeFunction.builder();
        if (!missing.equals("database")) {
            builder.database(DATABASE);
        }
        if (!missing.equals("changeStreamName")) {
            builder.changeStreamName("changes");
        }
        if (!missing.equals("table")) {
            builder.table("people");
        }
        if (!missing.equals("imageType")) {
            builder.imageType(IMAGE);
        }
        if (!missing.equals("primaryKey")) {
            builder.primaryKey("id");
        }
        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(missing + " is required");
    }

    @Test
    void namesNullCollectionParameters() {
        var builder = DebeziumEnvelopeFunction.builder();
        assertThatThrownBy(() -> builder.primaryKey((String[]) null)).hasMessage("columns");
        assertThatThrownBy(() -> builder.generatedColumns(null)).hasMessage("columns");
        assertThatThrownBy(() -> builder.jsonFieldPaths(null)).hasMessage("paths");
        assertThatThrownBy(() -> builder.uuidFieldPaths(null)).hasMessage("paths");
        assertThatThrownBy(() -> builder.enumTypeNames(null)).hasMessage("types");
        assertThatThrownBy(() -> builder.protoTypeNames(null)).hasMessage("types");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "  ", " changes", "changes "})
    void rejectsBlankOrPaddedStreamNames(String stream) {
        assertThatThrownBy(() -> DebeziumEnvelopeFunction.builder().changeStreamName(stream))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("changeStreamName must be nonblank without surrounding whitespace");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "jsonFieldPaths",
                "uuidFieldPaths",
                "protoTypeNames",
                "enumTypeNames",
                "generatedColumns"
            })
    void namesTheBuilderMethodThatDeclaresAnUnknownImageField(String method) {
        var builder =
                DebeziumEnvelopeFunction.builder()
                        .database(DATABASE)
                        .changeStreamName("changes")
                        .table("people")
                        .imageType(IMAGE)
                        .primaryKey("id");
        switch (method) {
            case "jsonFieldPaths" -> builder.jsonFieldPaths(List.of("after.name"));
            case "uuidFieldPaths" -> builder.uuidFieldPaths(List.of("after.name"));
            case "protoTypeNames" -> builder.protoTypeNames(Map.of("after.name", "example.Name"));
            case "enumTypeNames" -> builder.enumTypeNames(Map.of("after.name", "example.Name"));
            case "generatedColumns" -> builder.generatedColumns(List.of("after.name"));
            default -> throw new AssertionError(method);
        }
        assertThatThrownBy(builder::build)
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(method + "(...) names unknown image fields [after.name]")
                .hasMessageContaining("without the 'before.' or 'after.' prefix");
    }

    @Test
    void makesEveryImageFieldOutsideThePrimaryKeyNullable() {
        RowType declared =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("id", DataTypes.BIGINT().notNull()),
                                        DataTypes.FIELD("name", DataTypes.STRING().notNull()),
                                        DataTypes.FIELD("city", DataTypes.STRING()))
                                .notNull()
                                .getLogicalType();
        var adapter =
                DebeziumEnvelopeFunction.builder()
                        .database(DATABASE)
                        .changeStreamName("changes")
                        .table("people")
                        .imageType(declared)
                        .primaryKey("id")
                        .build();
        RowType expected =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("id", DataTypes.BIGINT().notNull()),
                                        DataTypes.FIELD("name", DataTypes.STRING()),
                                        DataTypes.FIELD("city", DataTypes.STRING()))
                                .getLogicalType();
        RowType value = adapter.getValueType();
        assertThat(value.getTypeAt(value.getFieldIndex("before"))).isEqualTo(expected);
        assertThat(value.getTypeAt(value.getFieldIndex("after"))).isEqualTo(expected);
        assertThat(adapter.getKeyType())
                .isEqualTo(
                        DataTypes.ROW(DataTypes.FIELD("id", DataTypes.BIGINT().notNull()))
                                .getLogicalType());
    }

    @Test
    void identifiesInvalidKeysAndGeneratedFieldsByBuilderMethod() {
        var builder =
                DebeziumEnvelopeFunction.builder()
                        .database(DATABASE)
                        .changeStreamName("changes")
                        .table("people")
                        .imageType(IMAGE);
        assertThatThrownBy(() -> builder.primaryKey().build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("primaryKey is required");
        assertThatThrownBy(() -> builder.primaryKey("missing").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("primaryKey(...) names unknown imageType field 'missing'.");
        assertThatThrownBy(() -> builder.primaryKey("id", "id").build())
                .isInstanceOf(ValidationException.class)
                .hasMessage("primaryKey(...) must name distinct image fields.");
        assertThatThrownBy(() -> builder.primaryKey("name").jsonFieldPaths(List.of("name")).build())
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("primaryKey(...) field 'name' maps to JSON");
        builder.primaryKey("id");
        assertThatThrownBy(() -> builder.generatedColumns(List.of("name")).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "generatedColumns(...) fields must be part of primaryKey(...). Unwatched columns: [name]");
    }
}
