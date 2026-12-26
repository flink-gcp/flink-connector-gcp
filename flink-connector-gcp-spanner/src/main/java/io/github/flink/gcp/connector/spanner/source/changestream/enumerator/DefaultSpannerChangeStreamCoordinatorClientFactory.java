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

package io.github.flink.gcp.connector.spanner.source.changestream.enumerator;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.Preconditions;

import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import com.google.spanner.v1.DirectedReadOptions;
import io.github.flink.gcp.connector.base.lifecycle.Closers;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerClients;
import io.github.flink.gcp.connector.spanner.SpannerCredentials;
import io.github.flink.gcp.connector.spanner.SpannerTracing;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;

/** Opens the Spanner service handle used for change-stream metadata discovery. */
@Internal
public final class DefaultSpannerChangeStreamCoordinatorClientFactory
        implements SpannerChangeStreamCoordinatorClientFactory {

    private static final long serialVersionUID = 1L;

    private final DatabaseDestination database;
    private final String changeStreamName;
    private final Duration absentRetentionFallback;
    private final ClientEndpoint endpoint;
    @Nullable private final String serviceAccountKeyFile;
    private final boolean exportClientMetricsToCloudMonitoring;
    @Nullable private final DirectedReadOptions directedReadOptions;

    public DefaultSpannerChangeStreamCoordinatorClientFactory(
            DatabaseDestination database,
            String changeStreamName,
            Duration absentRetentionFallback,
            ClientEndpoint endpoint,
            @Nullable String serviceAccountKeyFile,
            boolean exportClientMetricsToCloudMonitoring,
            @Nullable DirectedReadOptions directedReadOptions) {
        this.database = Preconditions.checkNotNull(database, "database must not be null");
        this.changeStreamName =
                Preconditions.checkNotNull(changeStreamName, "changeStreamName must not be null");
        Preconditions.checkArgument(
                !changeStreamName.isEmpty(), "changeStreamName must not be empty");
        this.absentRetentionFallback =
                Preconditions.checkNotNull(
                        absentRetentionFallback, "absentRetentionFallback must not be null");
        Preconditions.checkArgument(
                !absentRetentionFallback.isZero() && !absentRetentionFallback.isNegative(),
                "absentRetentionFallback must be positive, but was %s",
                absentRetentionFallback);
        this.endpoint = endpoint;
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
        this.directedReadOptions = directedReadOptions;
    }

    @Override
    public SpannerChangeStreamCoordinatorClient create(@Nullable ClientMetrics clientMetrics)
            throws Exception {
        // The client records into the source's client metrics and never closes them.
        return create(SpannerClients.open(database, settings(clientMetrics)));
    }

    /** Builds the coordinator's client settings, exposed for verifying its runtime choices. */
    @VisibleForTesting
    SpannerOptions settings(@Nullable ClientMetrics clientMetrics) throws IOException {
        return SpannerClients.settings(
                database,
                endpoint,
                SpannerCredentials.load(serviceAccountKeyFile),
                clientMetrics,
                exportClientMetricsToCloudMonitoring,
                directedReadOptions,
                // The coordinator runs on the JobManager, which records no spans (ADR-0228).
                null);
    }

    @VisibleForTesting
    SpannerChangeStreamCoordinatorClient create(GrpcEventLoops.LeasedClient<Spanner> spanner) {
        try {
            DatabaseClient client =
                    spanner.client()
                            .getDatabaseClient(
                                    DatabaseId.of(
                                            database.getProject(),
                                            database.getInstance(),
                                            database.getDatabase()));
            return new SpannerChangeStreamMetadataAdapter(
                    database.toString(),
                    changeStreamName,
                    absentRetentionFallback,
                    () -> SpannerTracing.dialect(client),
                    statement -> client.singleUse().executeQuery(statement),
                    spanner::close);
        } catch (Throwable e) {
            Closers.closeAllSuppressing(e, spanner::close);
            throw e;
        }
    }
}
