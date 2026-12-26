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

import org.apache.flink.annotation.Experimental;

import java.util.Map;

import static java.util.Objects.requireNonNull;

/**
 * Derives BigQuery CDC sequence numbers from the source properties of this repository's
 * Debezium-compatible Bigtable change-stream records.
 *
 * <p>The source properties must contain {@code connector=bigtable} together with {@code ts_ns} and
 * {@code tie_breaker}. The provider encodes four fixed-width unsigned 64-bit hexadecimal sections:
 * minutes since the epoch, the second within the minute, the nanosecond within the second, and the
 * tie breaker plus 2^31. They are the sections the documented native Bigtable Change Streams SQL
 * builds from the {@code commit-timestamp} and {@code tie-breaker} values, so one mutation's
 * coordinates produce the same sequence on either route. On Flink 1.20 the native route's {@code
 * ChangelogNormalize} gives a key-only delete the coordinates of the change it deletes, while this
 * provider reads the delete's own.
 *
 * <p>{@code source.ts_ns} is the mutation's commit time. The record also carries {@code ts_ns}
 * beside {@code source}, where it means processing time; a source-properties map never carries that
 * sibling.
 *
 * <p>Replaying the same mutation returns the same sequence. The sections order mutations by commit
 * timestamp, and mutations committed at the same time by the service's tie breaker.
 *
 * @see <a href="https://cloud.google.com/bigtable/docs/change-streams-overview">Bigtable change
 *     streams overview</a>
 * @see <a href="https://cloud.google.com/bigquery/docs/change-data-capture">BigQuery change data
 *     capture ordering</a>
 */
@Experimental
public final class DebeziumBigtableCdcSequenceNumberProvider
        implements CdcSequenceNumberProvider<Map<String, String>> {

    private static final long serialVersionUID = 1L;

    /** Creates a Bigtable source-properties provider. */
    public DebeziumBigtableCdcSequenceNumberProvider() {}

    @Override
    public String getSequenceNumber(Map<String, String> sourceProperties) {
        requireNonNull(sourceProperties, "sourceProperties must not be null");
        return BigtableCdcSequenceNumberEncoder.debeziumSequenceNumber(
                sourceProperties.get("connector"),
                sourceProperties.get("ts_ns"),
                sourceProperties.get("tie_breaker"));
    }
}
