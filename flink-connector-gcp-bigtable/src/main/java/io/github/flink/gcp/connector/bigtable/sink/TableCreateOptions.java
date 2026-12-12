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

package io.github.flink.gcp.connector.bigtable.sink;

import org.apache.flink.annotation.Public;
import org.apache.flink.util.Preconditions;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * The settings for the table the sink creates under {@link CreateDisposition#CREATE_IF_NEEDED}: its
 * column families, their {@link ColumnFamilyType value types}, optional {@link GcRule
 * garbage-collection rules}, and an optional {@link TimestampGranularity cell-timestamp
 * granularity}.
 *
 * <p>Unlike the Pub/Sub sink's topic settings, this object is <em>required</em> beside {@code
 * CREATE_IF_NEEDED} rather than additive: a topic can meaningfully be created with defaults, but a
 * Bigtable table's schema is its column families, which the sink cannot guess — a table created
 * without them rejects every mutation and is a table someone has to fix later. Combining options
 * with {@link CreateDisposition#CREATE_NEVER} is rejected at {@code build()}, and so is {@code
 * CREATE_IF_NEEDED} without options.
 *
 * <p><b>Add-only, per family.</b> Missing declared families are added with their types and rules.
 * Options containing aggregate types require every existing declared type to match and inspect them
 * before a destination first receives data, requiring {@code bigtable.tables.get}. Raw-only options
 * retain name-only reconciliation of existing families. An existing family's garbage-collection
 * rule is neither compared nor updated. A family declared without a rule keeps Bigtable's default
 * of collecting nothing; see {@link GcRule} for why that choice matters for an at-least-once sink.
 *
 * <p><b>Granularity is a property of the table the sink creates.</b> It is sent only on creation,
 * and an existing table's granularity is neither compared nor changed: Bigtable fixes it at
 * creation. The sink's own writer-clock timestamps are stored at whatever granularity the table
 * has, so a table of the other granularity is still written correctly.
 *
 * <p>Validation stops at what would otherwise fail obscurely (a blank name, an empty family set);
 * Bigtable's own name grammar and limits are left to the service, whose rejection names the field
 * and the limit. Instances are immutable and serializable.
 */
@Public
public final class TableCreateOptions implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Family name to garbage-collection rule; a {@code null} value is a family without one. */
    private final LinkedHashMap<String, GcRule> columnFamilies;

    /** Family name to value type, with the same keys in the same order as the families. */
    private final LinkedHashMap<String, ColumnFamilyType> columnFamilyTypes;

    /** The granularity to create the table with, or {@code null} to leave it to Bigtable. */
    @Nullable private final TimestampGranularity timestampGranularity;

    private TableCreateOptions(Builder builder) {
        this.columnFamilies = new LinkedHashMap<>(builder.columnFamilies);
        this.columnFamilyTypes = new LinkedHashMap<>(builder.columnFamilyTypes);
        this.timestampGranularity = builder.timestampGranularity;
    }

    /**
     * Creates a new {@link Builder}.
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Returns the column families to create, in declaration order, each mapped to its
     * garbage-collection rule or to {@code null} for none.
     */
    public Map<String, GcRule> getColumnFamilies() {
        return Collections.unmodifiableMap(columnFamilies);
    }

    /**
     * Returns the value type of every declared family, in declaration order.
     *
     * @return an immutable family-to-type map
     */
    public Map<String, ColumnFamilyType> getColumnFamilyTypes() {
        return Collections.unmodifiableMap(columnFamilyTypes);
    }

    /**
     * Returns the cell-timestamp granularity to create the table with.
     *
     * @return the granularity, or {@code null} when the table is created without one and Bigtable
     *     chooses
     */
    @Nullable
    public TimestampGranularity getTimestampGranularity() {
        return timestampGranularity;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        TableCreateOptions that = (TableCreateOptions) o;
        return columnFamilies.equals(that.columnFamilies)
                && columnFamilyTypes.equals(that.columnFamilyTypes)
                && timestampGranularity == that.timestampGranularity;
    }

    @Override
    public int hashCode() {
        return Objects.hash(columnFamilies, columnFamilyTypes, timestampGranularity);
    }

    @Override
    public String toString() {
        return "TableCreateOptions{columnFamilies="
                + columnFamilies
                + ", columnFamilyTypes="
                + columnFamilyTypes
                + ", timestampGranularity="
                + timestampGranularity
                + "}";
    }

    /** Builder for {@link TableCreateOptions}. */
    @Public
    public static final class Builder {

        private final LinkedHashMap<String, GcRule> columnFamilies = new LinkedHashMap<>();
        private final Map<String, ColumnFamilyType> columnFamilyTypes = new LinkedHashMap<>();
        @Nullable private TimestampGranularity timestampGranularity;

        private Builder() {}

        /**
         * Sets the cell-timestamp granularity the table is created with. Without it the table is
         * created without one, and Bigtable gives it {@link TimestampGranularity#MILLIS}.
         *
         * <p>Only creation reads it: an existing table keeps the granularity it was created with,
         * and the sink does not compare the two.
         *
         * @param granularity the granularity, not null
         * @return this builder
         */
        public Builder timestampGranularity(TimestampGranularity granularity) {
            this.timestampGranularity =
                    Preconditions.checkNotNull(granularity, "granularity must not be null");
            return this;
        }

        /**
         * Declares a column family without a garbage-collection rule, keeping Bigtable's default of
         * collecting nothing.
         *
         * @param name the family name, non-blank
         * @return this builder
         */
        public Builder columnFamily(String name) {
            return put(name, ColumnFamilyType.RAW, null);
        }

        /**
         * Declares a column family with the given garbage-collection rule.
         *
         * @param name the family name, non-blank
         * @param rule the rule to create the family with
         * @return this builder
         */
        public Builder columnFamily(String name, GcRule rule) {
            Preconditions.checkNotNull(rule, "rule must not be null");
            return put(name, ColumnFamilyType.RAW, rule);
        }

        /**
         * Declares a column family with an explicit value type and optional retention rule.
         * Repeating a family name replaces both its type and rule.
         *
         * @param name the family name, non-blank
         * @param valueType the value type, not null
         * @param rule the garbage-collection rule, or null for no automatic collection
         * @return this builder
         */
        public Builder columnFamily(
                String name, ColumnFamilyType valueType, @Nullable GcRule rule) {
            return put(name, valueType, rule);
        }

        private Builder put(String name, ColumnFamilyType valueType, @Nullable GcRule rule) {
            Preconditions.checkNotNull(name, "name must not be null");
            Preconditions.checkArgument(!name.isBlank(), "name must not be blank");
            // Last writer wins on a repeated name, as this project's builders do by design.
            Preconditions.checkNotNull(valueType, "valueType must not be null");
            columnFamilies.put(name, rule);
            columnFamilyTypes.put(name, valueType);
            return this;
        }

        /**
         * Builds the options.
         *
         * @return the options
         * @throws IllegalStateException if no column family was declared
         */
        public TableCreateOptions build() {
            Preconditions.checkState(
                    !columnFamilies.isEmpty(),
                    "At least one columnFamily(...) is required: a Bigtable table's schema is its"
                            + " column families, and one created without any rejects every"
                            + " mutation.");
            return new TableCreateOptions(this);
        }
    }
}
