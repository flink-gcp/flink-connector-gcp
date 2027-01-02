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

import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerTableName;

import javax.annotation.Nullable;

/**
 * Tells the sink of a {@code DELETE} which table the statement's scan reads at its current state.
 *
 * <p>Flink applies an {@code OPTIONS} hint of the statement to the scan only, and offers the sink
 * the filters without saying that there was one. A hint that sets a timestamp bound selects the
 * rows of another snapshot than partitioned DML would, so the sink has to know. Flink's own channel
 * from a scan to its sink, {@code RowLevelModificationScanContext}, does not reach a delete that is
 * pushed down. Flink converts the statement's scan and then offers the filters in one call on one
 * thread (1.20.6 and 2.4.0), which is what this relies on; where it does not hold, nothing is
 * recorded and the sink leaves the statement to the scan.
 *
 * <p>The value is a {@code String}, and not a type of this connector, because a planning thread can
 * outlive the class loader the connector was loaded by. Flink's channel holds such a type only
 * until the thread converts its next statement.
 */
@Internal
public final class CurrentDeleteScan {

    private static final ThreadLocal<String> SCANNED = new ThreadLocal<>();

    private CurrentDeleteScan() {}

    /** Records that a {@code DELETE} scans the table without a timestamp bound. */
    public static void record(
            DatabaseDestination database,
            SpannerTableName table,
            @Nullable String emulatorEndpoint) {
        SCANNED.set(key(database, table.apiName(), emulatorEndpoint));
    }

    /** Forgets the scan of an earlier statement. */
    public static void clear() {
        SCANNED.remove();
    }

    /** Returns whether the last recorded scan is of this table, and forgets it. */
    public static boolean consume(
            DatabaseDestination database, String apiName, @Nullable String emulatorEndpoint) {
        @Nullable String scanned = SCANNED.get();
        SCANNED.remove();
        return key(database, apiName, emulatorEndpoint).equals(scanned);
    }

    private static String key(
            DatabaseDestination database, String apiName, @Nullable String emulatorEndpoint) {
        return database + "\u0000" + apiName + "\u0000" + emulatorEndpoint;
    }
}
