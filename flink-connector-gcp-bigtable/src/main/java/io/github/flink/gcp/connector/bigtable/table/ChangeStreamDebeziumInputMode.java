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

/**
 * What a Bigtable Change Streams table in {@link ChangeStreamChangelogMode#DEBEZIUM} mode builds
 * its Debezium-compatible records from.
 */
@PublicEvolving
public enum ChangeStreamDebeziumInputMode {

    /**
     * Wrap every mutation's generic envelope, its row key and ordered entries, as the after image
     * of a create record.
     */
    ENVELOPE("envelope"),

    /**
     * Read the selected-cell producer protocol: a replacement becomes an update record and a full
     * delete a delete record, each with a key-only before image.
     */
    SELECTED_CELL("selected-cell");

    private final String value;

    ChangeStreamDebeziumInputMode(String value) {
        this.value = value;
    }

    @Override
    public String toString() {
        return value;
    }
}
