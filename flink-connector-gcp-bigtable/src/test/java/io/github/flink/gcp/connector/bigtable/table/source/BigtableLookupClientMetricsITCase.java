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

import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.testutils.MetricListener;

import com.google.cloud.bigtable.data.v2.models.Filters;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.bigtable.AbstractBigtableEmulatorITCase;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.testutils.LogCapture;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;

import static io.github.flink.gcp.connector.testutils.Awaits.await;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The method name a point lookup registers, held against what the real client records into it
 * against the emulator, which serves {@code ReadRow} on the classic path: the emulator builder
 * turns the session path off.
 */
class BigtableLookupClientMetricsITCase extends AbstractBigtableEmulatorITCase {

    @Test
    void aPointLookupRecordsReadRow() throws Exception {
        TableDestination table = createTable("client-metrics-lookup");
        seedRows(table, "present");
        MetricListener listener = new MetricListener();
        BigtableDataClientRowLookup lookup =
                new BigtableDataClientRowLookup(
                        BigtableReadTarget.table(table, null),
                        Filters.FILTERS.pass(),
                        Collections.singletonList(ByteStringRange.unbounded()),
                        null,
                        null,
                        null,
                        emulatorEndpoint(),
                        true,
                        true,
                        null);

        try (LogCapture capture = LogCapture.of(ClientMetrics.class)) {
            lookup.open(listener.getMetricGroup());
            try {
                Counter operations =
                        listener.getCounter("rpcMethod", "ReadRow", "operations").orElseThrow();
                assertThat(lookup.read(ByteString.copyFromUtf8("present"))).isNotNull();
                assertThat(lookup.read(ByteString.copyFromUtf8("absent"))).isNull();
                assertThat(lookup.readAsync(ByteString.copyFromUtf8("present")).get()).isNotNull();
                // The client completes a point read's future before its tracer records the
                // operation on the gRPC thread, so a lookup can return before it is counted.
                await(
                        "three ReadRow operations to be recorded",
                        Duration.ofSeconds(10),
                        () -> operations.getCount() >= 3,
                        () ->
                                "operations="
                                        + operations.getCount()
                                        + " warnings="
                                        + capture.getMessages());
                assertThat(operations.getCount()).isEqualTo(3);
            } finally {
                lookup.close();
            }

            assertThat(capture.getMessages()).isEmpty();
        }
    }
}
