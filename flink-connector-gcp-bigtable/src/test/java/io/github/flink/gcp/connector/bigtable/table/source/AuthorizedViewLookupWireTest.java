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

package io.github.flink.gcp.connector.bigtable.table.source;

import org.apache.flink.core.io.GenericInputSplit;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.types.logical.RowType;

import com.google.bigtable.v2.ReadRowsRequest;
import com.google.cloud.bigtable.data.v2.models.Filters;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;
import io.github.flink.gcp.connector.bigtable.RecordingBigtableService;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.table.BigtableTableSchema;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The lookup's point reads and the full cache's load address an authorized view on the wire when
 * one is configured, and the table when none is. See {@code AuthorizedViewWireTest} for why this
 * runs against a recording service rather than the emulator.
 */
class AuthorizedViewLookupWireTest {

    private static final TableDestination TABLE = TableDestination.of("p", "i", "t");
    private static final String TABLE_NAME = "projects/p/instances/i/tables/t";
    private static final String VIEW_NAME = TABLE_NAME + "/authorizedViews/v";

    private static final BigtableTableSchema SCHEMA =
            BigtableTableSchema.of(
                    (RowType)
                            DataTypes.ROW(
                                            DataTypes.FIELD("rowkey", DataTypes.STRING()),
                                            DataTypes.FIELD(
                                                    "cf1",
                                                    DataTypes.ROW(
                                                            DataTypes.FIELD(
                                                                    "q", DataTypes.STRING()))))
                                    .getLogicalType());

    @Test
    void bothPointReadsGoThroughTheView() throws Exception {
        assertThat(pointReads("v")).containsExactly(List.of("", VIEW_NAME), List.of("", VIEW_NAME));
        assertThat(pointReads(null))
                .containsExactly(List.of(TABLE_NAME, ""), List.of(TABLE_NAME, ""));
    }

    @Test
    void theFullCacheLoadsThroughTheView() throws Exception {
        assertThat(fullLoad("v")).containsExactly(List.of("", VIEW_NAME));
        assertThat(fullLoad(null)).containsExactly(List.of(TABLE_NAME, ""));
    }

    /** Returns each read request's table name and authorized view name, in arrival order. */
    private static List<List<String>> pointReads(@Nullable String view) throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            BigtableDataClientRowLookup lookup =
                    new BigtableDataClientRowLookup(
                            BigtableReadTarget.table(TABLE, view),
                            Filters.FILTERS.pass(),
                            Collections.singletonList(ByteStringRange.unbounded()),
                            null,
                            null,
                            null,
                            service.endpointText(),
                            false,
                            false,
                            null);
            lookup.open(new UnregisteredMetricsGroup());
            try {
                assertThat(lookup.read(ByteString.copyFromUtf8("k"))).isNull();
                assertThat(lookup.readAsync(ByteString.copyFromUtf8("k")).get(30, TimeUnit.SECONDS))
                        .isNull();
            } finally {
                lookup.close();
            }
            return names(service);
        }
    }

    /** Returns each read request's table name and authorized view name, in arrival order. */
    private static List<List<String>> fullLoad(@Nullable String view) throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            BigtableFullCacheInputFormat format =
                    new BigtableFullCacheInputFormat(
                            BigtableReadTarget.table(TABLE, view),
                            SCHEMA,
                            null,
                            "null",
                            TrailingBytes.IGNORE,
                            Filters.FILTERS.pass(),
                            Collections.singletonList(ByteStringRange.unbounded()),
                            null,
                            null,
                            null,
                            service.endpointText(),
                            null,
                            false,
                            null);
            format.open(new GenericInputSplit(0, 1));
            try {
                assertThat(format.reachedEnd()).isTrue();
            } finally {
                format.close();
            }
            return names(service);
        }
    }

    private static List<List<String>> names(RecordingBigtableService service) {
        return service.requests(ReadRowsRequest.class).stream()
                .map(request -> List.of(request.getTableName(), request.getAuthorizedViewName()))
                .toList();
    }
}
