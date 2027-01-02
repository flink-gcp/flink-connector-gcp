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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.connector.RowLevelModificationScanContext;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ScannedTablesTest {

    private static final SpannerTableLineage CHANGED = table("records", "orders");

    /** Flink 2.4 converts the scan of a subquery first for some {@code UPDATE} statements. */
    @Test
    void theOrderOfTheScansDoesNotMatter() {
        SpannerTableLineage hinted = table("records", "archive");
        SpannerTableLineage other = table("other", "archive");

        assertThat(readAnotherTable(hinted, CHANGED)).isTrue();
        assertThat(readAnotherTable(CHANGED, hinted)).isTrue();
        assertThat(readAnotherTable(other, hinted, other)).isTrue();
        assertThat(readAnotherTable(other, CHANGED)).isFalse();
        assertThat(readAnotherTable(CHANGED, other)).isFalse();
    }

    private static boolean readAnotherTable(SpannerTableLineage... scans) {
        RowLevelModificationScanContext context = null;
        for (SpannerTableLineage scan : scans) {
            context = ScannedTables.after(context, scan, null);
        }
        return ((ScannedTables) context).readAnotherTableThan(CHANGED, null);
    }

    private static SpannerTableLineage table(String flinkTable, String spannerTable) {
        return SpannerTableLineage.from(
                flinkTable,
                Configuration.fromMap(
                        Map.of(
                                "project",
                                "p",
                                "instance",
                                "i",
                                "database",
                                "d",
                                "table",
                                spannerTable)));
    }
}
