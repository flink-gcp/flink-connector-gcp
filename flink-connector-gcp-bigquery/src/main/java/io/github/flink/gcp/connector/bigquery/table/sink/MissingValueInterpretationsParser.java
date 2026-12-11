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

package io.github.flink.gcp.connector.bigquery.table.sink;

import org.apache.flink.annotation.Internal;

import io.github.flink.gcp.connector.bigquery.sink.MissingValueInterpretation;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Parses the {@code sink.default-stream.missing-value-interpretations} and {@code
 * sink.buffered-stream.missing-value-interpretations} maps for {@link DefaultStreamOptionsMapper}
 * and {@link BufferedStreamOptionsMapper}.
 */
@Internal
final class MissingValueInterpretationsParser {

    private MissingValueInterpretationsParser() {}

    /**
     * Parses a map whose values are spelled as the {@code *.missing-value-interpretation} option
     * spells its enum: by {@link MissingValueInterpretation#toString()}, ignoring case, as Flink
     * parses an enum option.
     *
     * @param overrides the map from column name to interpretation spelling
     * @return the map from column name to interpretation
     * @throws IllegalArgumentException when a value names no interpretation
     */
    static Map<String, MissingValueInterpretation> parse(Map<String, String> overrides) {
        Map<String, MissingValueInterpretation> parsed = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : overrides.entrySet()) {
            parsed.put(entry.getKey(), interpretation(entry.getKey(), entry.getValue()));
        }
        return parsed;
    }

    private static MissingValueInterpretation interpretation(String column, String value) {
        for (MissingValueInterpretation interpretation : MissingValueInterpretation.values()) {
            if (interpretation.toString().equalsIgnoreCase(value)) {
                return interpretation;
            }
        }
        throw new IllegalArgumentException(
                "column "
                        + column
                        + " names the interpretation '"
                        + value
                        + "', which is not one of "
                        + Arrays.toString(MissingValueInterpretation.values()));
    }
}
