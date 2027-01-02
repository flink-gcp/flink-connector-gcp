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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.AsyncLookupFunction;
import org.apache.flink.table.functions.FunctionContext;

import com.google.cloud.bigtable.data.v2.models.Filters;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.table.AsyncLookupRetries;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;
import io.github.flink.gcp.connector.bigtable.table.BigtableTableSchema;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** An asynchronous Bigtable row-key point lookup producing the table source's projected row. */
@Internal
public final class BigtableRowDataAsyncLookupFunction extends AsyncLookupFunction {

    private static final long serialVersionUID = 1L;

    private final BigtableRowDataLookup lookup;
    private final int maxRetries;

    BigtableRowDataAsyncLookupFunction(
            BigtableReadTarget target,
            BigtableTableSchema schema,
            @Nullable int[] projectedFields,
            @Nullable String nullStringLiteral,
            TrailingBytes trailingBytes,
            Filters.Filter filter,
            List<ByteStringRange> ranges,
            @Nullable String appProfileId,
            @Nullable String serviceAccountKeyFile,
            @Nullable String endpoint,
            @Nullable String emulatorEndpoint,
            boolean exportClientMetricsToFlink,
            boolean exportClientMetricsToCloudMonitoring,
            @Nullable OpenTelemetrySupplier openTelemetrySupplier,
            int maxRetries) {
        this.lookup =
                new BigtableRowDataLookup(
                        target,
                        schema,
                        projectedFields,
                        nullStringLiteral,
                        trailingBytes,
                        filter,
                        ranges,
                        appProfileId,
                        serviceAccountKeyFile,
                        endpoint,
                        emulatorEndpoint,
                        exportClientMetricsToFlink,
                        exportClientMetricsToCloudMonitoring,
                        openTelemetrySupplier);
        this.maxRetries = maxRetries;
    }

    @VisibleForTesting
    BigtableRowDataAsyncLookupFunction(
            BigtableTableSchema schema,
            @Nullable int[] projectedFields,
            @Nullable String nullStringLiteral,
            TrailingBytes trailingBytes,
            int maxRetries,
            BigtableRowLookup lookup) {
        this.lookup =
                new BigtableRowDataLookup(
                        schema, projectedFields, nullStringLiteral, trailingBytes, lookup);
        this.maxRetries = maxRetries;
    }

    /** Returns the lookup support, for the module's tests. */
    @VisibleForTesting
    BigtableRowDataLookup support() {
        return lookup;
    }

    @Override
    public void open(FunctionContext context) throws Exception {
        lookup.open(context.getMetricGroup());
    }

    @Override
    public CompletableFuture<Collection<RowData>> asyncLookup(RowData keyRow) {
        if (keyRow.isNullAt(0)) {
            return CompletableFuture.completedFuture(Collections.emptyList());
        }
        ByteString rowKey = lookup.rowKey(keyRow);
        return AsyncLookupRetries.lookup(
                () -> lookup.readAsync(rowKey),
                lookup::convert,
                BigtableLookupErrorClassifier::isTransient,
                maxRetries);
    }

    @Override
    public void close() throws Exception {
        lookup.close();
    }
}
