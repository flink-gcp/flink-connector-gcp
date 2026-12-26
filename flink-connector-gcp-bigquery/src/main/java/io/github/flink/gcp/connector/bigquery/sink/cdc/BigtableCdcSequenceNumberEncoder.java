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

import org.apache.flink.annotation.Internal;

import javax.annotation.Nullable;

/**
 * Transcodes Bigtable change-stream coordinates into BigQuery CDC hexadecimal sections.
 *
 * <p>The four sections are the sequence the documented native Change Streams SQL builds from the
 * commit timestamp and tie breaker: minutes since the epoch, the second within the minute, the
 * nanosecond within the second, and the tie breaker shifted by 2^31 so that it is unsigned. One
 * mutation's coordinates therefore produce the same sequence on the Debezium-compatible route and
 * through that SQL.
 */
@Internal
public final class BigtableCdcSequenceNumberEncoder {

    private static final String CONNECTOR = "bigtable";

    private static final long NANOS_PER_SECOND = 1_000_000_000L;

    private static final long SECONDS_PER_MINUTE = 60L;

    private static final long TIE_BREAKER_OFFSET = 1L << 31;

    private BigtableCdcSequenceNumberEncoder() {}

    /**
     * Encodes the commit timestamp and tie breaker of one Bigtable mutation.
     *
     * @param commitTimestampNanos nanoseconds since the epoch at which Bigtable committed the
     *     mutation
     * @param tieBreaker the service's tie breaker among mutations committed at the same time
     */
    public static String sequenceNumber(long commitTimestampNanos, int tieBreaker) {
        if (commitTimestampNanos < 0) {
            throw new IllegalArgumentException(
                    "A Bigtable commit timestamp must not precede 1970-01-01T00:00:00Z");
        }
        long seconds = commitTimestampNanos / NANOS_PER_SECOND;
        return CdcSequenceNumberSections.format(
                seconds / SECONDS_PER_MINUTE,
                seconds % SECONDS_PER_MINUTE,
                commitTimestampNanos % NANOS_PER_SECOND,
                tieBreaker + TIE_BREAKER_OFFSET);
    }

    /**
     * Encodes the three relevant Debezium-compatible Bigtable source properties.
     *
     * <p>The timestamp is read from {@code source.ts_ns}, the commit time. The sibling {@code
     * ts_ns} beside {@code source} carries processing time and never reaches a source-properties
     * map.
     */
    public static String debeziumSequenceNumber(
            @Nullable String connector,
            @Nullable String commitTimestampNanos,
            @Nullable String tieBreaker) {
        if (connector == null || connector.isEmpty()) {
            throw new IllegalArgumentException(
                    "The Debezium source properties must contain a non-empty 'connector' property");
        }
        if (!CONNECTOR.equals(connector)) {
            throw new IllegalArgumentException(
                    "Expected Debezium connector '"
                            + CONNECTOR
                            + "' but found '"
                            + connector
                            + "'");
        }
        return sequenceNumber(
                parseCommitTimestampNanos(commitTimestampNanos), parseTieBreaker(tieBreaker));
    }

    private static long parseCommitTimestampNanos(@Nullable String value) {
        long nanos;
        try {
            nanos = CdcSequenceNumberSections.parseUnsignedDecimal(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "Debezium Bigtable 'ts_ns' must be an unsigned decimal number of nanoseconds"
                            + " since the epoch but found '"
                            + value
                            + "'");
        }
        if (nanos < 0) {
            throw new IllegalArgumentException(
                    "Debezium Bigtable 'ts_ns' must not exceed "
                            + Long.MAX_VALUE
                            + " nanoseconds since the epoch but found '"
                            + value
                            + "'");
        }
        return nanos;
    }

    private static int parseTieBreaker(@Nullable String value) {
        if (!CdcSequenceNumberSections.isSignedDecimal(value)) {
            throw new IllegalArgumentException(
                    "Debezium Bigtable 'tie_breaker' must be a decimal integer but found '"
                            + value
                            + "'");
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            // The value is an optionally signed run of digits, so only its range can fail here.
            throw new IllegalArgumentException(
                    "Debezium Bigtable 'tie_breaker' must be a 32-bit signed integer but found '"
                            + value
                            + "'",
                    e);
        }
    }
}
