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

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.table.api.ValidationException;

import io.github.flink.gcp.connector.bigtable.table.BigtableDynamicTableFactory;
import io.github.flink.gcp.connector.bigtable.table.WriteMode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for where {@code sink.ordering-mode} is accepted, per write mode and delivery. */
class WriteModeOptionChecksTest {

    private static final Map<String, String> PER_KEY = Map.of("sink.ordering-mode", "per-key");

    @ParameterizedTest
    @EnumSource(value = WriteMode.class, names = "AGGREGATE", mode = EnumSource.Mode.EXCLUDE)
    void everyOrderableWriteModeAcceptsTheOrderingMode(WriteMode mode) {
        assertThatCode(() -> WriteModeOptionChecks.validate(PER_KEY, mode))
                .doesNotThrowAnyException();
    }

    @ParameterizedTest
    @EnumSource(value = WriteMode.class, names = "AGGREGATE")
    void theAggregateModeRefusesTheOrderingModeEvenAtItsDefault(WriteMode mode) {
        // AddToCell contributions commute, so an order changes no result. An explicit 'none' is
        // refused too, as every explicit key the mode cannot use is.
        for (String value : new String[] {"per-key", "none"}) {
            assertThatThrownBy(
                            () ->
                                    WriteModeOptionChecks.validate(
                                            Map.of("sink.ordering-mode", value), mode))
                    .isInstanceOf(ValidationException.class)
                    .hasMessage(
                            "Option 'sink.ordering-mode' cannot be used with"
                                    + " 'sink.write-mode' = 'aggregate'.");
        }
    }

    /** The write modes that create no table, named here rather than read from the validator. */
    private static final Set<WriteMode> CREATE_NO_TABLE =
            EnumSet.of(
                    WriteMode.INSERT_IF_ABSENT,
                    WriteMode.CONDITIONAL,
                    WriteMode.APPEND,
                    WriteMode.INCREMENT);

    /**
     * The {@code sink.table-create.*} keys the factory registers, independent of the shared list.
     */
    private static List<ConfigOption<?>> creationKeys() {
        return new BigtableDynamicTableFactory()
                .optionalOptions().stream()
                        .filter(option -> option.key().startsWith("sink.table-create."))
                        .collect(Collectors.toList());
    }

    @Test
    void theSharedListHoldsEveryRegisteredCreationKey() {
        assertThat(creationKeys())
                .containsExactlyInAnyOrderElementsOf(TableCreateOptionsMapper.CREATION_KEYS);
    }

    @ParameterizedTest
    @EnumSource(WriteMode.class)
    void everyCreationKeyIsRefusedExactlyWhereNoTableIsCreated(WriteMode mode) {
        // A creation key describes the table the sink would create, so a write mode that creates
        // no table refuses each one by its own key, and one that does accepts each one. Both the
        // keys and the modes come from outside the validator: a key missing from its list, or a
        // mode moved to the wrong side of it, fails here.
        for (ConfigOption<?> key : creationKeys()) {
            Map<String, String> options = Map.of(key.key(), sampleValue(key));
            if (CREATE_NO_TABLE.contains(mode)) {
                assertThatThrownBy(() -> WriteModeOptionChecks.validate(options, mode))
                        .as(key.key())
                        .isInstanceOf(ValidationException.class)
                        .hasMessageContaining("Option '" + key.key() + "' cannot be used with");
            } else {
                assertThatCode(() -> WriteModeOptionChecks.validate(options, mode))
                        .as(key.key())
                        .doesNotThrowAnyException();
            }
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = WriteMode.class,
            names = {"UPSERT", "KEEP_LATEST", "AGGREGATE"})
    void theStagedSinkRefusesEveryCreationKey(WriteMode mode) {
        for (ConfigOption<?> key : creationKeys()) {
            assertThatThrownBy(
                            () ->
                                    WriteModeOptionChecks.validate(
                                            Map.of(key.key(), sampleValue(key)), mode, true))
                    .as(key.key())
                    .isInstanceOf(ValidationException.class)
                    .hasMessage(
                            "Option '"
                                    + key.key()
                                    + "' cannot be used with 'sink.write-mode' = '"
                                    + mode
                                    + "' and 'sink.delivery-guarantee' = 'exactly-once'.");
        }
    }

    /** A value each creation key parses, so a refusal is the mode's rather than the value's. */
    private static String sampleValue(ConfigOption<?> key) {
        switch (key.key()) {
            case "sink.table-create.gc-rule.max-versions":
                return "1";
            case "sink.table-create.gc-rule.max-age":
                return "1h";
            case "sink.table-create.timestamp-granularity":
                return "micros";
            default:
                throw new AssertionError("No sample value for the creation key " + key.key());
        }
    }

    @Test
    void aRefusalStillNamesACreationKeyBeforeTheWriterKnobs() {
        // The first refused key present is the one a rejection names; every creation key keeps
        // its place ahead of the batching writer's knobs.
        for (ConfigOption<?> key : creationKeys()) {
            assertThatThrownBy(
                            () ->
                                    WriteModeOptionChecks.validate(
                                            Map.of(
                                                    key.key(),
                                                    sampleValue(key),
                                                    "sink.in-flight.max-entries",
                                                    "1"),
                                            WriteMode.APPEND))
                    .as(key.key())
                    .isInstanceOf(ValidationException.class)
                    .hasMessage(
                            "Option '"
                                    + key.key()
                                    + "' cannot be used with 'sink.write-mode' = 'append'.");
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = WriteMode.class,
            names = {"UPSERT", "KEEP_LATEST"})
    void theStagedSinkRefusesTheOrderingMode(WriteMode mode) {
        assertThatThrownBy(() -> WriteModeOptionChecks.validate(PER_KEY, mode, true))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'sink.ordering-mode' cannot be used with")
                .hasMessageContaining("'sink.delivery-guarantee' = 'exactly-once'");
    }
}
