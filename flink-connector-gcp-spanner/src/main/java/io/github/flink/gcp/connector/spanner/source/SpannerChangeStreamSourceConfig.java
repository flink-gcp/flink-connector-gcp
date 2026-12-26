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

package io.github.flink.gcp.connector.spanner.source;

import org.apache.flink.annotation.Internal;

import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerRpcPriority;
import io.github.flink.gcp.connector.spanner.source.changestream.SpannerChangeStreamRecordFilter;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.SpannerChangeStreamCoordinatorClientFactory;
import io.github.flink.gcp.connector.spanner.source.changestream.reader.SpannerChangeStreamQueryClientFactory;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerChangeStreamDeserializationSchema;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;

/** Immutable configuration assembled by {@link SpannerChangeStreamSourceBuilder}. */
@Internal
public final class SpannerChangeStreamSourceConfig<T> implements Serializable {

    private static final long serialVersionUID = 1L;

    private final DatabaseDestination database;
    private final String changeStreamName;
    private final SpannerChangeStreamDeserializationSchema<T> deserializer;
    private final StartPosition startPosition;
    @Nullable private final StartPosition resumeFallback;
    private final Duration absentRetentionFallback;
    private final long heartbeatMillis;
    private final SpannerRpcPriority rpcPriority;
    private final int maxConcurrentQueriesPerSubtask;
    private final PartitionHandoff partitionHandoff;
    private final Duration firstCheckpointTimeout;
    @Nullable private final String serviceAccountKeyFile;
    private final SpannerChangeStreamRecordFilter recordFilter;
    @Nullable private final Instant endTimestamp;
    private final SpannerChangeStreamCoordinatorClientFactory coordinatorClientFactory;
    private final SpannerChangeStreamQueryClientFactory queryClientFactory;
    private final boolean exportClientMetricsToFlink;
    @Nullable private final OpenTelemetrySupplier openTelemetrySupplier;

    SpannerChangeStreamSourceConfig(
            DatabaseDestination database,
            String changeStreamName,
            SpannerChangeStreamDeserializationSchema<T> deserializer,
            StartPosition startPosition,
            @Nullable StartPosition resumeFallback,
            Duration absentRetentionFallback,
            long heartbeatMillis,
            SpannerRpcPriority rpcPriority,
            int maxConcurrentQueriesPerSubtask,
            PartitionHandoff partitionHandoff,
            Duration firstCheckpointTimeout,
            @Nullable String serviceAccountKeyFile,
            SpannerChangeStreamRecordFilter recordFilter,
            @Nullable Instant endTimestamp,
            SpannerChangeStreamCoordinatorClientFactory coordinatorClientFactory,
            SpannerChangeStreamQueryClientFactory queryClientFactory,
            boolean exportClientMetricsToFlink,
            @Nullable OpenTelemetrySupplier openTelemetrySupplier) {
        this.database = database;
        this.changeStreamName = changeStreamName;
        this.deserializer = deserializer;
        this.startPosition = startPosition;
        this.resumeFallback = resumeFallback;
        this.absentRetentionFallback = absentRetentionFallback;
        this.heartbeatMillis = heartbeatMillis;
        this.rpcPriority = rpcPriority;
        this.maxConcurrentQueriesPerSubtask = maxConcurrentQueriesPerSubtask;
        this.partitionHandoff = partitionHandoff;
        this.firstCheckpointTimeout = firstCheckpointTimeout;
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.recordFilter = recordFilter;
        this.endTimestamp = endTimestamp;
        this.coordinatorClientFactory = coordinatorClientFactory;
        this.queryClientFactory = queryClientFactory;
        this.exportClientMetricsToFlink = exportClientMetricsToFlink;
        this.openTelemetrySupplier = openTelemetrySupplier;
    }

    public DatabaseDestination getDatabase() {
        return database;
    }

    public SpannerChangeStreamDeserializationSchema<T> getDeserializer() {
        return deserializer;
    }

    public String getChangeStreamName() {
        return changeStreamName;
    }

    public StartPosition getStartPosition() {
        return startPosition;
    }

    @Nullable
    public StartPosition getResumeFallback() {
        return resumeFallback;
    }

    public Duration getAbsentRetentionFallback() {
        return absentRetentionFallback;
    }

    public long getHeartbeatMillis() {
        return heartbeatMillis;
    }

    public SpannerRpcPriority getRpcPriority() {
        return rpcPriority;
    }

    public int getMaxConcurrentQueriesPerSubtask() {
        return maxConcurrentQueriesPerSubtask;
    }

    public PartitionHandoff getPartitionHandoff() {
        return partitionHandoff;
    }

    public Duration getFirstCheckpointTimeout() {
        return firstCheckpointTimeout;
    }

    @Nullable
    public String getServiceAccountKeyFile() {
        return serviceAccountKeyFile;
    }

    public SpannerChangeStreamRecordFilter getRecordFilter() {
        return recordFilter;
    }

    @Nullable
    public Instant getEndTimestamp() {
        return endTimestamp;
    }

    public SpannerChangeStreamQueryClientFactory getQueryClientFactory() {
        return queryClientFactory;
    }

    public SpannerChangeStreamCoordinatorClientFactory getCoordinatorClientFactory() {
        return coordinatorClientFactory;
    }

    /**
     * Returns whether the coordinator and the readers export their clients' own metrics through
     * Flink's metric system. The Cloud Monitoring choice is the client factories', which build the
     * clients.
     */
    public boolean isExportClientMetricsToFlink() {
        return exportClientMetricsToFlink;
    }

    /**
     * Returns the supplier of the instance the readers record their clients' spans into, or {@code
     * null} when tracing is off.
     */
    @Nullable
    public OpenTelemetrySupplier getOpenTelemetrySupplier() {
        return openTelemetrySupplier;
    }
}
