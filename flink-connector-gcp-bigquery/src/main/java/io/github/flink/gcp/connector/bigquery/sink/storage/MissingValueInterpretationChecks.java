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

package io.github.flink.gcp.connector.bigquery.sink.storage;

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.options.ResourceNames;
import io.github.flink.gcp.connector.bigquery.sink.MissingValueInterpretation;
import io.github.flink.gcp.connector.bigquery.sink.serializer.RowDescriptors;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Checks the per-column map that {@link DefaultStreamOptions} and {@link BufferedStreamOptions}
 * take, so both refuse the same names.
 */
@Internal
final class MissingValueInterpretationChecks {

    private MissingValueInterpretationChecks() {}

    /**
     * Returns an unmodifiable, serializable copy of the map, keeping its iteration order.
     *
     * <p>A column name is checked for presence and blankness, and two names that name one column by
     * {@link RowDescriptors#sameColumn(String, String)} are refused, since which of their
     * interpretations it took would depend on the map's order. Whether a name matches a field of
     * the row schema is checked where the stream writer is built, because the row schema belongs to
     * a destination and is not known here (ADR-0127).
     *
     * @param overrides the per-column interpretations
     * @return the copy
     * @throws IllegalArgumentException when a column name is {@code null} or blank, or two names
     *     name one column
     * @throws NullPointerException when the map or an interpretation is {@code null}
     */
    static Map<String, MissingValueInterpretation> checkOverrides(
            Map<String, MissingValueInterpretation> overrides) {
        Preconditions.checkNotNull(overrides, "missingValueInterpretations must not be null");
        LinkedHashMap<String, MissingValueInterpretation> copy = new LinkedHashMap<>();
        for (Map.Entry<String, MissingValueInterpretation> entry : overrides.entrySet()) {
            String column =
                    ResourceNames.checkNotBlank(
                            entry.getKey(), "a missingValueInterpretations column name");
            for (String other : copy.keySet()) {
                Preconditions.checkArgument(
                        !RowDescriptors.sameColumn(other, column),
                        "missingValueInterpretations names the columns %s and %s, which BigQuery"
                                + " reads as one column",
                        other,
                        column);
            }
            MissingValueInterpretation interpretation =
                    Preconditions.checkNotNull(
                            entry.getValue(),
                            "the missingValueInterpretations entry for column %s must not be"
                                    + " null",
                            column);
            copy.put(column, interpretation);
        }
        return Collections.unmodifiableMap(copy);
    }
}
