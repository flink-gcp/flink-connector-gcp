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

package io.github.flink.gcp.connector.bigquery.sink;

import org.apache.flink.annotation.Public;

import io.github.flink.gcp.connector.bigquery.sink.storage.BufferedStreamOptions;
import io.github.flink.gcp.connector.bigquery.sink.storage.DefaultStreamOptions;

/**
 * What BigQuery writes into a column whose field is in the row schema but has no value in the row,
 * on the two Storage Write API write methods.
 *
 * <p>A serialized row cannot tell an explicit {@code NULL} from an omitted value: a serializer
 * writes neither, so both reach BigQuery as a missing value. A column absent from the row schema
 * altogether is not a missing value, and BigQuery fills it with the column's default expression
 * under either constant.
 *
 * @see DefaultStreamOptions.Builder#missingValueInterpretation(MissingValueInterpretation)
 * @see BufferedStreamOptions.Builder#missingValueInterpretation(MissingValueInterpretation)
 */
@Public
public enum MissingValueInterpretation {

    /** A missing value is written as {@code NULL}, or as no elements in a repeated column. */
    NULL_VALUE("null-value"),

    /**
     * A missing value is written as the column's default expression, which BigQuery evaluates for
     * the row, or as {@link #NULL_VALUE} writes it when the column declares no default.
     */
    DEFAULT_VALUE("default-value");

    private final String value;

    MissingValueInterpretation(String value) {
        this.value = value;
    }

    /** Returns the spelling a {@code WITH} clause uses. */
    @Override
    public String toString() {
        return value;
    }
}
