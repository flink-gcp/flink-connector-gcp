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

import org.apache.flink.annotation.PublicEvolving;

/** The physical changelog representation emitted by a Bigtable Change Streams table source. */
@PublicEvolving
public enum ChangeStreamChangelogMode {

    /** Emit one insert-only generic mutation envelope per Bigtable mutation. */
    ENVELOPE("envelope"),

    /** Decode a complete logical row from one selected cell and emit keyed upserts. */
    SELECTED_CELL("selected-cell"),

    /**
     * Emit insert-only Debezium-compatible records built from the input that {@link
     * ChangeStreamDebeziumInputMode} selects.
     */
    DEBEZIUM("debezium");

    private final String value;

    ChangeStreamChangelogMode(String value) {
        this.value = value;
    }

    @Override
    public String toString() {
        return value;
    }
}
