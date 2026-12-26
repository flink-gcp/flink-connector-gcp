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

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.streaming.api.lineage.LineageVertexProvider;
import org.apache.flink.streaming.api.lineage.SourceLineageVertex;
import org.apache.flink.util.UserCodeClassLoader;

import io.github.flink.gcp.connector.base.lineage.internal.Lineage;
import io.github.flink.gcp.connector.base.lineage.internal.LineageIdentifiers;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerClientMetrics;
import io.github.flink.gcp.connector.spanner.SpannerTracing;
import io.github.flink.gcp.connector.spanner.source.changestream.ChangeStreamPartitionSplit;
import io.github.flink.gcp.connector.spanner.source.changestream.ChangeStreamPartitionSplitSerializer;
import io.github.flink.gcp.connector.spanner.source.changestream.SpannerChangeStreamEnumeratorState;
import io.github.flink.gcp.connector.spanner.source.changestream.SpannerChangeStreamEnumeratorStateSerializer;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.SpannerChangeStreamSplitEnumerator;
import io.github.flink.gcp.connector.spanner.source.changestream.reader.SpannerChangeStreamReader;
import io.opentelemetry.api.OpenTelemetry;

import java.util.List;

/**
 * FLIP-27 source for Cloud Spanner Change Streams.
 *
 * <p>Lineage identifies the configured Change Stream in namespace {@code
 * spanner://project:instance}, with name {@code database/changeStreams/stream} and resource kind
 * {@code spanner-change-stream} in the {@code gcp} facet. It does not infer watched tables from
 * filters or discover them at runtime. Extraction retains this source's boundedness and does not
 * open clients, resolve credentials, or invoke the deserializer. Flink 2.x extracts the metadata
 * automatically; Flink 1.20 supports direct inspection but not native listener delivery.
 *
 * @param <T> the record type produced
 */
@PublicEvolving
public final class SpannerChangeStreamSource<T>
        implements Source<T, ChangeStreamPartitionSplit, SpannerChangeStreamEnumeratorState>,
                ResultTypeQueryable<T>,
                LineageVertexProvider {

    private static final long serialVersionUID = 1L;

    private final SpannerChangeStreamSourceConfig<T> config;

    /**
     * The RPC methods the coordinator's client calls: its database handle creates a session, and
     * every dialect and metadata read is a query.
     */
    private static final String[] ENUMERATOR_METHODS = {
        SpannerClientMetrics.CREATE_SESSION, SpannerClientMetrics.EXECUTE_STREAMING_SQL
    };

    SpannerChangeStreamSource(SpannerChangeStreamSourceConfig<T> config) {
        this.config = config;
    }

    /**
     * Returns a builder for a Cloud Spanner Change Streams source.
     *
     * @param <T> the record type produced
     * @return the builder
     */
    public static <T> SpannerChangeStreamSourceBuilder<T> builder() {
        return new SpannerChangeStreamSourceBuilder<>();
    }

    @VisibleForTesting
    SpannerChangeStreamSourceConfig<T> getConfig() {
        return config;
    }

    @Override
    public Boundedness getBoundedness() {
        return config.getEndTimestamp() == null
                ? Boundedness.CONTINUOUS_UNBOUNDED
                : Boundedness.BOUNDED;
    }

    @Override
    public SourceLineageVertex getLineageVertex() {
        DatabaseDestination database = config.getDatabase();
        return Lineage.source(
                getBoundedness(),
                List.of(
                        LineageIdentifiers.spannerChangeStream(
                                database.getProject(),
                                database.getInstance(),
                                database.getDatabase(),
                                config.getChangeStreamName())));
    }

    @Override
    public SourceReader<T, ChangeStreamPartitionSplit> createReader(SourceReaderContext context)
            throws Exception {
        // Before the deserializer opens: a refused instance then leaves nothing open, and a
        // deserializer that builds SpannerOptions of its own cannot choose OpenCensus first.
        OpenTelemetry openTelemetry = SpannerTracing.resolve(config.getOpenTelemetrySupplier());
        config.getDeserializer().open(new ReaderInitializationContext(context));
        return new SpannerChangeStreamReader<>(context, config, openTelemetry);
    }

    @Override
    public SplitEnumerator<ChangeStreamPartitionSplit, SpannerChangeStreamEnumeratorState>
            createEnumerator(SplitEnumeratorContext<ChangeStreamPartitionSplit> context) {
        return enumerator(context, null);
    }

    @Override
    public SplitEnumerator<ChangeStreamPartitionSplit, SpannerChangeStreamEnumeratorState>
            restoreEnumerator(
                    SplitEnumeratorContext<ChangeStreamPartitionSplit> context,
                    SpannerChangeStreamEnumeratorState checkpoint) {
        return enumerator(context, checkpoint);
    }

    private SpannerChangeStreamSplitEnumerator enumerator(
            SplitEnumeratorContext<ChangeStreamPartitionSplit> context,
            SpannerChangeStreamEnumeratorState restored) {
        return new SpannerChangeStreamSplitEnumerator(
                context,
                config.getCoordinatorClientFactory(),
                config.getStartPosition(),
                config.getResumeFallback(),
                config.getEndTimestamp(),
                config.getHeartbeatMillis(),
                holdsChildrenUntilCheckpoint(config.getPartitionHandoff()),
                config.getFirstCheckpointTimeout(),
                restored,
                config.isExportClientMetricsToFlink()
                        ? SpannerClientMetrics.registerForEnumerators(
                                context.metricGroup(), ENUMERATOR_METHODS)
                        : null);
    }

    // Every constant is named, so a new one fails here rather than meaning "no hold" by default.
    private static boolean holdsChildrenUntilCheckpoint(PartitionHandoff handoff) {
        switch (handoff) {
            case AFTER_CHECKPOINT:
                return true;
            case IMMEDIATE:
                return false;
            default:
                throw new IllegalArgumentException(
                        "Unsupported partition hand-off " + handoff + ".");
        }
    }

    @Override
    public SimpleVersionedSerializer<ChangeStreamPartitionSplit> getSplitSerializer() {
        return new ChangeStreamPartitionSplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<SpannerChangeStreamEnumeratorState>
            getEnumeratorCheckpointSerializer() {
        return new SpannerChangeStreamEnumeratorStateSerializer();
    }

    @Override
    public TypeInformation<T> getProducedType() {
        return config.getDeserializer().getProducedType();
    }

    private static final class ReaderInitializationContext
            implements DeserializationSchema.InitializationContext {

        private final SourceReaderContext context;

        private ReaderInitializationContext(SourceReaderContext context) {
            this.context = context;
        }

        @Override
        public MetricGroup getMetricGroup() {
            return context.metricGroup();
        }

        @Override
        public UserCodeClassLoader getUserCodeClassLoader() {
            return context.getUserCodeClassLoader();
        }
    }
}
