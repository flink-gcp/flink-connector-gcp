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

package io.github.flink.gcp.connector.spanner.table;

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.connector.RowLevelModificationScanContext;

import javax.annotation.Nullable;

import java.util.List;
import java.util.stream.Stream;

/**
 * Tells the sink of a {@code DELETE} or an {@code UPDATE} that runs as a job which Spanner tables
 * the statement scans. Flink applies an {@code OPTIONS} hint to a scan only, so the scan of the
 * table to change can read another table than the sink writes.
 *
 * <p>All scans are kept, because nothing marks the one of the table to change, and Flink can
 * convert the scan of a subquery before it.
 */
@Internal
public final class ScannedTables implements RowLevelModificationScanContext {

    private final List<Scan> scans;

    private ScannedTables(List<Scan> scans) {
        this.scans = scans;
    }

    /** Returns the context after one more scan. The context of another connector stays its own. */
    public static RowLevelModificationScanContext after(
            @Nullable RowLevelModificationScanContext previous,
            SpannerTableLineage table,
            @Nullable String emulatorEndpoint) {
        Scan scan = new Scan(table, emulatorEndpoint);
        if (previous == null) {
            return new ScannedTables(List.of(scan));
        }
        return previous instanceof ScannedTables scanned
                ? new ScannedTables(Stream.concat(scanned.scans.stream(), Stream.of(scan)).toList())
                : previous;
    }

    /** Returns whether the Flink table that the sink writes is among the scans. */
    public boolean include(SpannerTableLineage table) {
        return scans.stream().anyMatch(scan -> scan.table.hasLogicalNameOf(table));
    }

    /** Returns whether a scan of the Flink table that the sink writes reads another table. */
    public boolean readAnotherTableThan(
            SpannerTableLineage table, @Nullable String emulatorEndpoint) {
        Scan written = new Scan(table, emulatorEndpoint);
        return scans.stream()
                .anyMatch(scan -> scan.table.hasLogicalNameOf(table) && !scan.equals(written));
    }

    /** A table, and the emulator that holds it in place of the service. */
    private record Scan(SpannerTableLineage table, @Nullable String emulatorEndpoint) {}
}
