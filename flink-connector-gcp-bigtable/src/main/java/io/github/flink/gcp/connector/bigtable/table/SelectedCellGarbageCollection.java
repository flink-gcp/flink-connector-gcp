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
 * What a selected-cell source emits for a garbage-collection mutation that deletes the selected
 * column or family.
 *
 * <p>Such a mutation does not say whether the selected column still holds a version. Garbage
 * collection deletes each collected column over the timestamps up to just past the newest version
 * it collects, so removing the column's only version and removing an older version below a version
 * that stays produce the same mutation.
 */
@PublicEvolving
public enum SelectedCellGarbageCollection {

    /**
     * Emit nothing, for a downstream that does not follow garbage collection. A row whose selected
     * cell garbage collection removed stays downstream until a later write or delete of its key.
     */
    IGNORE("ignore"),

    /**
     * Emit a delete, for a downstream that follows garbage collection. Every such collection
     * deletes the row downstream, including one that removes an older version below a version that
     * stays, which deletes a row the table still holds until a later write of its key.
     */
    DELETE("delete");

    private final String value;

    SelectedCellGarbageCollection(String value) {
        this.value = value;
    }

    @Override
    public String toString() {
        return value;
    }
}
