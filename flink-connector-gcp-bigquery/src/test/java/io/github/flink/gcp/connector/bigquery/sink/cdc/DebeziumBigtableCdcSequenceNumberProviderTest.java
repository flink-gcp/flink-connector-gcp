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

package io.github.flink.gcp.connector.bigquery.sink.cdc;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DebeziumBigtableCdcSequenceNumberProviderTest {

    private final DebeziumBigtableCdcSequenceNumberProvider provider =
            new DebeziumBigtableCdcSequenceNumberProvider();

    @Test
    void encodesMinutesSecondsNanosecondsAndAnUnsignedTieBreaker() {
        assertThat(provider.getSequenceNumber(sourceProperties("1797728523123456789", "-4")))
                .isEqualTo("0000000001C92F9E/0000000000000003/00000000075BCD15/000000007FFFFFFC");
    }

    /** The tie breaker is a signed INT; adding 2^31 keeps its order as an unsigned section. */
    @Test
    void ordersTheSignedTieBreakerExtremes() {
        String lowest = provider.getSequenceNumber(sourceProperties("0", "-2147483648"));
        String negative = provider.getSequenceNumber(sourceProperties("0", "-1"));
        String zero = provider.getSequenceNumber(sourceProperties("0", "0"));
        String highest = provider.getSequenceNumber(sourceProperties("0", "2147483647"));

        assertThat(lowest).endsWith("/0000000000000000");
        assertThat(negative).endsWith("/000000007FFFFFFF");
        assertThat(zero).endsWith("/0000000080000000");
        assertThat(highest).endsWith("/00000000FFFFFFFF");
        assertThat(lowest).isLessThan(negative).isLessThan(zero).isLessThan(highest);
    }

    /** The record's processing-time {@code ts_ms} beside {@code source} must not order it. */
    @Test
    void readsTheCommitTimestampRatherThanAProcessingTimestamp() {
        Map<String, String> properties = sourceProperties("1797728523123456789", "-4");
        properties.put("ts_ms", "1797743167987");

        assertThat(provider.getSequenceNumber(properties))
                .isEqualTo("0000000001C92F9E/0000000000000003/00000000075BCD15/000000007FFFFFFC");
    }

    @Test
    void rejectsMissingMalformedAndOutOfRangeCoordinates() {
        Map<String, String> noTimestamp = sourceProperties(null, "0");
        assertThatThrownBy(() -> provider.getSequenceNumber(noTimestamp))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'ts_ns'");
        assertThatThrownBy(() -> provider.getSequenceNumber(sourceProperties("-1", "0")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'ts_ns' must be an unsigned decimal");
        assertThatThrownBy(
                        () ->
                                provider.getSequenceNumber(
                                        sourceProperties("9223372036854775808", "0")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'ts_ns' must not exceed");
        assertThatThrownBy(() -> provider.getSequenceNumber(sourceProperties("0", null)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'tie_breaker' must be a decimal integer");
        assertThatThrownBy(() -> provider.getSequenceNumber(sourceProperties("0", "2147483648")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'tie_breaker' must be a 32-bit signed integer");
        assertThatThrownBy(() -> provider.getSequenceNumber(sourceProperties("0", "-2147483649")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'tie_breaker' must be a 32-bit signed integer");
        for (String overflow :
                Arrays.asList(
                        "18446744073709551615", "9223372036854775808", "-9223372036854775809")) {
            assertThatThrownBy(() -> provider.getSequenceNumber(sourceProperties("0", overflow)))
                    .as("tie breaker %s", overflow)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("'tie_breaker' must be a 32-bit signed integer")
                    .hasMessageContaining(overflow)
                    .hasCauseInstanceOf(NumberFormatException.class);
        }
    }

    @Test
    void rejectsAnEnvelopeFromAnotherConnector() {
        Map<String, String> properties = sourceProperties("0", "0");
        properties.put("connector", "spanner");

        assertThatThrownBy(() -> provider.getSequenceNumber(properties))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Expected Debezium connector 'bigtable' but found 'spanner'");
    }

    private static Map<String, String> sourceProperties(String timestampNs, String tieBreaker) {
        Map<String, String> properties = new LinkedHashMap<>();
        properties.put("connector", "bigtable");
        properties.put("ts_ns", timestampNs);
        properties.put("tie_breaker", tieBreaker);
        return properties;
    }
}
