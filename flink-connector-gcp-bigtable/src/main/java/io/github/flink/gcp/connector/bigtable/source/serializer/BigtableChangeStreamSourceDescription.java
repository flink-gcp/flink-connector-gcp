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

package io.github.flink.gcp.connector.bigtable.source.serializer;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.BigtableChangeStreamSourceBuilder;

import java.io.Serializable;

/**
 * What a change-stream source reads, as {@link BigtableChangeStreamSourceBuilder#build()} hands it
 * to {@link
 * BigtableChangeStreamDeserializationSchema#forSource(BigtableChangeStreamSourceDescription)}.
 *
 * <p>It is serializable, so a deserializer may keep it in a field and still ship with the job.
 */
@PublicEvolving
public final class BigtableChangeStreamSourceDescription implements Serializable {

    private static final long serialVersionUID = 1L;

    private final TableDestination table;
    private final String appProfileId;
    private final boolean filtersEntries;

    /**
     * Describes a source.
     *
     * @param table the table the source reads
     * @param appProfileId the application profile the source reads through
     * @param filtersEntries whether a family or qualifier include or exclude list removes entries
     *     from a mutation before it reaches the deserializer
     */
    public BigtableChangeStreamSourceDescription(
            TableDestination table, String appProfileId, boolean filtersEntries) {
        this.table = Preconditions.checkNotNull(table, "table must not be null");
        this.appProfileId =
                Preconditions.checkNotNull(appProfileId, "appProfileId must not be null");
        this.filtersEntries = filtersEntries;
    }

    /**
     * Returns the table the source reads.
     *
     * @return the table
     */
    public TableDestination getTable() {
        return table;
    }

    /**
     * Returns the application profile the source reads through.
     *
     * @return the application profile id
     */
    public String getAppProfileId() {
        return appProfileId;
    }

    /**
     * Returns whether a family or qualifier include or exclude list removes entries from a mutation
     * before it reaches the deserializer.
     *
     * @return whether the source filters entries
     */
    public boolean filtersEntries() {
        return filtersEntries;
    }
}
