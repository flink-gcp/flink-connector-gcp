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

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;

import io.github.flink.gcp.connector.bigtable.sink.BigtableDeliveryGuarantee;
import io.github.flink.gcp.connector.bigtable.sink.CreateDisposition;
import io.github.flink.gcp.connector.bigtable.sink.OrderingMode;
import io.github.flink.gcp.connector.bigtable.sink.TimestampGranularity;
import io.github.flink.gcp.connector.bigtable.sink.conditional.EmptyBranchPolicy;
import io.github.flink.gcp.connector.bigtable.source.PartitionHandoff;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins the DDL spelling of the connector enums a Bigtable table or catalog {@code ConfigOption}
 * resolves.
 *
 * <p>Flink's {@code ConfigurationUtils.convertToEnum} matches on {@code toString()},
 * case-insensitively, and normalizes nothing else, so an enum's {@code toString()} is the value a
 * {@code WITH} clause writes. {@link RowKeyEncoding} keeps the default {@code toString()}, and its
 * spelling is the constant name.
 */
class ConnectorEnumOptionSpellingTest {

    @Test
    void enumsSpellThemselvesTheWayADdlIsWritten() {
        assertSpellings(BigtableDeliveryGuarantee.class, "at-least-once", "exactly-once");
        assertSpellings(CatalogKeyType.class, "bytes", "string");
        assertSpellings(TrailingBytes.class, "ignore", "reject");
        assertSpellings(SelectedCellGarbageCollection.class, "ignore", "delete");
        assertSpellings(ScanMode.class, "bounded", "change-stream");
        assertSpellings(RowKeyEncoding.class, "UTF8", "BASE64");
        assertSpellings(ChangeStreamChangelogMode.class, "envelope", "selected-cell", "debezium");
        assertSpellings(ChangeStreamDebeziumInputMode.class, "envelope", "selected-cell");
        assertSpellings(ChangeStreamStartMode.class, "earliest", "latest", "timestamp");
        assertSpellings(
                WriteMode.class,
                "upsert",
                "insert-if-absent",
                "conditional",
                "keep-latest",
                "append",
                "increment",
                "aggregate");
        assertSpellings(EmptyBranchPolicy.class, "ignore", "fail");
        assertSpellings(CreateDisposition.class, "create-if-needed", "create-never");
        assertSpellings(InsertOnlyInputMode.class, "upsert", "insert-only");
        assertSpellings(MapFamilyUpdateMode.class, "merge", "replace");
        assertSpellings(OrderingMode.class, "none", "per-key");
        assertSpellings(PartitionHandoff.class, "after-checkpoint", "immediate");
        assertSpellings(TimestampGranularity.class, "millis", "micros");
    }

    @Test
    void everyConstantOfEveryEnumParsesBackFromItsOwnSpelling() {
        assertRoundTrips(BigtableDeliveryGuarantee.class);
        assertRoundTrips(CatalogKeyType.class);
        assertRoundTrips(TrailingBytes.class);
        assertRoundTrips(SelectedCellGarbageCollection.class);
        assertRoundTrips(ScanMode.class);
        assertRoundTrips(RowKeyEncoding.class);
        assertRoundTrips(ChangeStreamDebeziumInputMode.class);
        assertRoundTrips(ChangeStreamChangelogMode.class);
        assertRoundTrips(ChangeStreamStartMode.class);
        assertRoundTrips(WriteMode.class);
        assertRoundTrips(EmptyBranchPolicy.class);
        assertRoundTrips(CreateDisposition.class);
        assertRoundTrips(InsertOnlyInputMode.class);
        assertRoundTrips(MapFamilyUpdateMode.class);
        assertRoundTrips(TimestampGranularity.class);
        assertRoundTrips(OrderingMode.class);
        assertRoundTrips(PartitionHandoff.class);
    }

    private static <E extends Enum<E>> void assertRoundTrips(Class<E> enumClass) {
        ConfigOption<E> option = ConfigOptions.key("k").enumType(enumClass).noDefaultValue();
        for (E constant : enumClass.getEnumConstants()) {
            assertThat(parse(option, constant.toString())).isEqualTo(constant);
            assertThat(parse(option, constant.toString().toLowerCase(Locale.ROOT)))
                    .isEqualTo(constant);
            assertThat(parse(option, constant.toString().toUpperCase(Locale.ROOT)))
                    .isEqualTo(constant);
        }
    }

    private static <E extends Enum<E>> void assertSpellings(
            Class<E> enumClass, String... expectedSpellings) {
        assertThat(enumClass.getEnumConstants())
                .extracting(Object::toString)
                .as("%s", enumClass.getSimpleName())
                .containsExactly(expectedSpellings);
    }

    private static <E extends Enum<E>> E parse(ConfigOption<E> option, String value) {
        return Configuration.fromMap(Collections.singletonMap(option.key(), value)).get(option);
    }
}
