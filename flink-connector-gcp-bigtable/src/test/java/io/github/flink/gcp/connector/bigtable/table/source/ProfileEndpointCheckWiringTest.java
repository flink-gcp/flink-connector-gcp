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

import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.bigtable.data.v2.models.Filters;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;
import io.github.flink.gcp.connector.bigtable.ProfileEndpointChecks;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.table.BigtableTableSchema;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The lookup and the FULL cache run the profile check before they open a client, with their own
 * endpoint and profile (#2496). The calls are scripted: the decision is {@code
 * ProfileEndpointChecksTest}'s, and the real calls are the gated suite's.
 */
class ProfileEndpointCheckWiringTest {

    private static final TableDestination TABLE = TableDestination.of("p", "i", "t");
    private static final String REGIONAL = "bigtable.us-central1.rep.googleapis.com";

    private static final BigtableTableSchema SCHEMA =
            BigtableTableSchema.of(
                    (RowType)
                            DataTypes.ROW(
                                            DataTypes.FIELD("rowkey", DataTypes.STRING()),
                                            DataTypes.FIELD(
                                                    "cf1",
                                                    DataTypes.ROW(
                                                            DataTypes.FIELD(
                                                                    "name", DataTypes.STRING()))))
                                    .getLogicalType());

    /** Answers unavailable, served, unavailable: the refused shape, recording each profile. */
    private static ProfileEndpointChecks.Probe refusing(List<String> profiles) {
        Iterator<StatusCode.Code> answers =
                Arrays.asList(StatusCode.Code.UNAVAILABLE, null, StatusCode.Code.UNAVAILABLE)
                        .iterator();
        return profile -> {
            profiles.add(profile);
            return answers.next();
        };
    }

    @Test
    void aLookupChecksItsProfileBeforeItOpensItsClient() {
        BigtableDataClientRowLookup lookup =
                new BigtableDataClientRowLookup(
                        BigtableReadTarget.table(TABLE, null),
                        Filters.FILTERS.pass(),
                        Collections.singletonList(ByteStringRange.unbounded()),
                        "boost",
                        null,
                        REGIONAL,
                        null,
                        false,
                        false);
        List<String> profiles = new ArrayList<>();
        lookup.useProbe(refusing(profiles));

        assertThatThrownBy(() -> lookup.open(new UnregisteredMetricsGroup()))
                .isInstanceOf(IOException.class)
                .hasMessageStartingWith("The Bigtable lookup cannot start");
        assertThat(profiles).containsExactly("boost", null, "boost");
        // No client was opened: a read finds the lookup unopened.
        assertThatThrownBy(() -> lookup.read(ByteString.copyFromUtf8("a")))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void aFullCacheChecksItsProfileBeforeItsFirstLoad() {
        BigtableFullCacheInputFormat format =
                new BigtableFullCacheInputFormat(
                        BigtableReadTarget.table(TABLE, null),
                        SCHEMA,
                        null,
                        "null",
                        TrailingBytes.IGNORE,
                        Filters.FILTERS.pass(),
                        Collections.singletonList(ByteStringRange.unbounded()),
                        "boost",
                        null,
                        REGIONAL,
                        null,
                        null,
                        false);
        List<String> profiles = new ArrayList<>();
        format.useProbe(refusing(profiles));

        assertThatThrownBy(() -> format.open(new GenericInputSplit(0, 1)))
                .isInstanceOf(IOException.class)
                .hasMessageStartingWith("The Bigtable FULL lookup cache cannot start");
        assertThat(profiles).containsExactly("boost", null, "boost");
    }
}
