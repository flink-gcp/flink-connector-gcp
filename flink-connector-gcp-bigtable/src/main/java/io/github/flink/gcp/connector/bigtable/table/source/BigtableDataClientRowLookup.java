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
import org.apache.flink.metrics.MetricGroup;

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutures;
import com.google.api.gax.core.CredentialsProvider;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import com.google.cloud.bigtable.data.v2.models.Filters;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.cloud.bigtable.data.v2.models.Row;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigtable.BigtableClientMetrics;
import io.github.flink.gcp.connector.bigtable.BigtableClients;
import io.github.flink.gcp.connector.bigtable.BigtableCredentials;
import io.github.flink.gcp.connector.bigtable.BigtableDataClients;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;
import io.github.flink.gcp.connector.bigtable.BigtableTracing;
import io.github.flink.gcp.connector.bigtable.ProfileEndpointChecks;
import io.github.flink.gcp.connector.bigtable.RowRanges;
import io.github.flink.gcp.connector.bigtable.table.TableEndpoints;
import io.opentelemetry.api.OpenTelemetry;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.List;

/**
 * Point reads through a {@link BigtableDataClient}, owned by one lookup function instance.
 *
 * <p>The client calls {@code ReadRow}, the one RPC whose client metrics the lookup registers when
 * they are exported to Flink. They are not closed: the group ends with the function ({@code
 * docs/adr/0186}).
 */
@Internal
final class BigtableDataClientRowLookup implements BigtableRowLookup {

    private static final long serialVersionUID = 1L;

    /** The one RPC the lookup's client calls. */
    private static final String READ_ROW = "ReadRow";

    private final BigtableReadTarget target;
    private final Filters.Filter filter;
    private final List<ByteStringRange> ranges;
    @Nullable private final String appProfileId;
    @Nullable private final String serviceAccountKeyFile;
    @Nullable private final String endpoint;
    @Nullable private final String emulatorEndpoint;
    private final boolean exportClientMetricsToFlink;
    private final boolean exportClientMetricsToCloudMonitoring;
    @Nullable private final OpenTelemetrySupplier openTelemetrySupplier;

    /** Creates the profile check's calls, which a test scripts; {@code null} sends real ones. */
    @Nullable private transient ProfileEndpointChecks.ProbeFactory probes;

    /** The client and its event-loop lease (ADR-0208), from {@link #open} to {@link #close}. */
    @Nullable private transient GrpcEventLoops.LeasedClient<BigtableDataClient> client;

    BigtableDataClientRowLookup(
            BigtableReadTarget target,
            Filters.Filter filter,
            List<ByteStringRange> ranges,
            @Nullable String appProfileId,
            @Nullable String serviceAccountKeyFile,
            @Nullable String endpoint,
            @Nullable String emulatorEndpoint,
            boolean exportClientMetricsToFlink,
            boolean exportClientMetricsToCloudMonitoring,
            @Nullable OpenTelemetrySupplier openTelemetrySupplier) {
        this.target = target;
        this.filter = filter;
        this.ranges = ranges;
        this.appProfileId = appProfileId;
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.endpoint = endpoint;
        this.emulatorEndpoint = emulatorEndpoint;
        this.exportClientMetricsToFlink = exportClientMetricsToFlink;
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
        this.openTelemetrySupplier = openTelemetrySupplier;
    }

    /** Scripts the profile check's calls, for the module's tests. */
    @VisibleForTesting
    void useProbes(ProfileEndpointChecks.ProbeFactory probes) {
        this.probes = probes;
    }

    @Override
    public void open(MetricGroup metricGroup) throws Exception {
        OpenTelemetry openTelemetry = BigtableTracing.TRACING.resolve(openTelemetrySupplier);
        ClientMetrics clientMetrics =
                exportClientMetricsToFlink
                        ? BigtableClientMetrics.register(metricGroup, READ_ROW)
                        : null;
        // Before the client whose point reads would each retry for ten minutes when a regional
        // endpoint answers a Data Boost profile UNAVAILABLE (#2496).
        ClientEndpoint dataEndpoint = TableEndpoints.data(endpoint, emulatorEndpoint);
        // Loaded once and shared, so the check and the reads present the same identity (ADR-0086).
        CredentialsProvider credentials = BigtableCredentials.loadData(serviceAccountKeyFile);
        ProfileEndpointChecks.checkServed(
                "The Bigtable lookup",
                target,
                appProfileId,
                dataEndpoint,
                () -> credentials,
                openTelemetry,
                probes);
        client =
                BigtableClients.openData(
                        settingsBuilder(clientMetrics, credentials, openTelemetry));
    }

    /**
     * Builds the client settings. Visible to the module's tests, which see each client-metrics
     * choice reach them.
     */
    @VisibleForTesting
    BigtableDataSettings settings(@Nullable ClientMetrics clientMetrics) throws IOException {
        return settingsBuilder(
                        clientMetrics,
                        BigtableCredentials.loadData(serviceAccountKeyFile),
                        BigtableTracing.TRACING.resolve(openTelemetrySupplier))
                .build();
    }

    private BigtableDataSettings.Builder settingsBuilder(
            @Nullable ClientMetrics clientMetrics,
            @Nullable CredentialsProvider credentials,
            @Nullable OpenTelemetry openTelemetry) {
        BigtableDataSettings.Builder settings =
                BigtableDataClients.settings(
                        target,
                        appProfileId,
                        TableEndpoints.data(endpoint, emulatorEndpoint),
                        credentials);
        BigtableDataClients.applyClientMetrics(
                settings, clientMetrics, exportClientMetricsToCloudMonitoring);
        BigtableDataClients.applyTracing(settings, openTelemetry);
        return settings;
    }

    @Override
    @Nullable
    public Row read(ByteString rowKey) {
        if (!isInRange(rowKey)) {
            return null;
        }
        return client().readRow(target.toTargetId(), rowKey, filter);
    }

    @Override
    public ApiFuture<Row> readAsync(ByteString rowKey) {
        if (!isInRange(rowKey)) {
            return ApiFutures.immediateFuture(null);
        }
        return client().readRowAsync(target.toTargetId(), rowKey, filter);
    }

    @Override
    public void close() {
        if (client != null) {
            client.close();
            client = null;
        }
    }

    private BigtableDataClient client() {
        if (client == null) {
            throw new IllegalStateException("The Bigtable row lookup has not been opened.");
        }
        return client.client();
    }

    private boolean isInRange(ByteString rowKey) {
        return ranges.stream().anyMatch(range -> RowRanges.contains(range, rowKey));
    }
}
