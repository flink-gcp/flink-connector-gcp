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

package io.github.flink.gcp.connector.bigtable.table.sink;

import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;

import io.github.flink.gcp.connector.base.table.OptionSetters;
import io.github.flink.gcp.connector.bigtable.sink.ColumnFamilyType;
import io.github.flink.gcp.connector.bigtable.sink.CreateDisposition;
import io.github.flink.gcp.connector.bigtable.sink.GcRule;
import io.github.flink.gcp.connector.bigtable.sink.TableCreateOptions;
import io.github.flink.gcp.connector.bigtable.table.BigtableConnectorOptions;
import io.github.flink.gcp.connector.bigtable.table.BigtableTableSchema;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Builds {@link TableCreateOptions} from the table options and the DDL's column families.
 *
 * <p>The physical DDL determines which families are created. Aggregate mode also names those
 * families in its value-type map; {@link AggregateOptionsMapper} checks that the map matches the
 * DDL before this mapper applies the types.
 *
 * <p><b>The garbage-collection rule does not.</b> {@link GcRule} is a tree — unions and
 * intersections of version and age limits, to any depth — and a flat {@code WITH} namespace cannot
 * carry one. So the DDL surface is the contraction: at most a version limit and an age limit,
 * unioned when both are given, and the same rule for every family. A family that needs anything
 * else is created out of band, which is what {@code create-never} is for; nothing about the
 * DataStream API's {@code GcRule} changes.
 *
 * <p><b>At least one of the two rule keys is required</b>, which the DataStream API does not
 * require. A family without a rule has no automatic version or age retention. The requirement
 * applies to every write mode: keep-latest replaces only the cells it writes and does not establish
 * retention for other writers or untouched cells. A user who wants no automatic retention creates
 * the family out of band.
 *
 * <p>The table's timestamp granularity is the one setting that is not per family. It is optional,
 * and it does not stand in for a rule: a {@code WITH} clause that sets it still needs one of the
 * two rule keys.
 */
@Internal
public final class TableCreateOptionsMapper {

    /**
     * Every {@code sink.table-create.*} key: what a disposition that creates nothing rejects here,
     * and what {@link WriteModeOptionChecks} rejects for a write mode that creates no table. One
     * list, so a new creation key cannot be refused in one place and silently ignored in the other.
     */
    static final List<ConfigOption<?>> CREATION_KEYS =
            List.of(
                    BigtableConnectorOptions.SINK_TABLE_CREATE_GC_RULE_MAX_VERSIONS,
                    BigtableConnectorOptions.SINK_TABLE_CREATE_GC_RULE_MAX_AGE,
                    BigtableConnectorOptions.SINK_TABLE_CREATE_TIMESTAMP_GRANULARITY);

    private TableCreateOptionsMapper() {}

    /**
     * Maps the table options and the DDL's families onto creation settings.
     *
     * @param config the table options
     * @param schema the parsed DDL model, which is where the families come from
     * @return the creation settings, or {@code null} when the table is not created by the sink
     */
    @Nullable
    public static TableCreateOptions map(ReadableConfig config, BigtableTableSchema schema) {
        return map(config, schema, Collections.emptyMap());
    }

    /** Maps creation settings with the aggregate mode's independently declared value types. */
    @Nullable
    public static TableCreateOptions map(
            ReadableConfig config,
            BigtableTableSchema schema,
            Map<String, ColumnFamilyType> types) {
        if (config.getOptional(BigtableConnectorOptions.SINK_CREATE_DISPOSITION).orElse(null)
                != CreateDisposition.CREATE_IF_NEEDED) {
            rejectUnusedCreationKeys(config);
            return null;
        }
        GcRule rule = gcRule(config);
        TableCreateOptions.Builder builder = TableCreateOptions.builder();
        for (BigtableTableSchema.Family family : schema.getFamilies()) {
            builder.columnFamily(
                    family.getName(),
                    types.getOrDefault(family.getName(), ColumnFamilyType.RAW),
                    rule);
        }
        OptionSetters.apply(
                config,
                BigtableConnectorOptions.SINK_TABLE_CREATE_TIMESTAMP_GRANULARITY,
                builder::timestampGranularity);
        return builder.build();
    }

    /**
     * Rejects {@code sink.table-create.*} keys under a disposition that creates nothing.
     *
     * <p>The builder rejects the pair too — {@code tableCreateOptions} without {@code
     * CREATE_IF_NEEDED} — but its message names those setters, which appear nowhere in a {@code
     * WITH} clause. This says the same thing in keys, and it also covers the case the builder
     * cannot see: the disposition left out entirely, where the connector's own default decides.
     */
    private static void rejectUnusedCreationKeys(ReadableConfig config) {
        List<String> present = new ArrayList<>(CREATION_KEYS.size());
        for (ConfigOption<?> option : CREATION_KEYS) {
            if (config.getOptional(option).isPresent()) {
                // Quoted and joined by hand rather than interpolating the list: the factory's two
                // equivalent messages render a key list as 'a', 'b', and a bare %s over a List
                // would put Java's brackets in front of a SQL user instead.
                present.add("'" + option.key() + "'");
            }
        }
        if (present.isEmpty()) {
            return;
        }
        // The key is named in the remedy rather than blamed for the mismatch: it may be absent,
        // in which case the connector's default is what selected the disposition and a message
        // pointing at a key the DDL never wrote would send the reader looking for it.
        throw new ValidationException(
                String.format(
                        "Options %s describe the table the sink would create, but this table is not"
                                + " created by the sink. Remove them, or set '%s' = '%s'.",
                        String.join(", ", present),
                        BigtableConnectorOptions.SINK_CREATE_DISPOSITION.key(),
                        CreateDisposition.CREATE_IF_NEEDED));
    }

    private static GcRule gcRule(ReadableConfig config) {
        Optional<Integer> maxVersions =
                config.getOptional(BigtableConnectorOptions.SINK_TABLE_CREATE_GC_RULE_MAX_VERSIONS);
        Optional<Duration> maxAge =
                config.getOptional(BigtableConnectorOptions.SINK_TABLE_CREATE_GC_RULE_MAX_AGE);
        if (maxVersions.isPresent() && maxAge.isPresent()) {
            // A union, not an intersection: a cell goes when it is either too old or too far down
            // the version list, which is the shape Bigtable's own documentation recommends for a
            // family holding a bounded history.
            return GcRule.union(maxVersionsRule(maxVersions.get()), maxAgeRule(maxAge.get()));
        }
        if (maxVersions.isPresent()) {
            return maxVersionsRule(maxVersions.get());
        }
        if (maxAge.isPresent()) {
            return maxAgeRule(maxAge.get());
        }
        throw new ValidationException(
                String.format(
                        "'%s' = '%s' needs a garbage-collection rule for the families it creates:"
                                + " set '%s', '%s', or both. This requirement applies to every"
                                + " write mode because a family without a rule has no automatic"
                                + " version or age retention.",
                        BigtableConnectorOptions.SINK_CREATE_DISPOSITION.key(),
                        CreateDisposition.CREATE_IF_NEEDED,
                        BigtableConnectorOptions.SINK_TABLE_CREATE_GC_RULE_MAX_VERSIONS.key(),
                        BigtableConnectorOptions.SINK_TABLE_CREATE_GC_RULE_MAX_AGE.key()));
    }

    private static GcRule maxVersionsRule(int maxVersions) {
        return OptionSetters.convert(
                BigtableConnectorOptions.SINK_TABLE_CREATE_GC_RULE_MAX_VERSIONS.key(),
                maxVersions,
                GcRule::maxVersions);
    }

    private static GcRule maxAgeRule(Duration maxAge) {
        return OptionSetters.convert(
                BigtableConnectorOptions.SINK_TABLE_CREATE_GC_RULE_MAX_AGE.key(),
                maxAge,
                GcRule::maxAge);
    }
}
