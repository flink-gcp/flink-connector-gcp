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

package io.github.flink.gcp.connector.spanner.source.batch;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.streaming.api.lineage.LineageVertexProvider;
import org.apache.flink.streaming.api.lineage.SourceLineageVertex;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.UserCodeClassLoader;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.spanner.Struct;
import io.github.flink.gcp.connector.base.lifecycle.Closers;
import io.github.flink.gcp.connector.base.lineage.internal.Lineage;
import io.github.flink.gcp.connector.base.lineage.internal.LineageIdentifiers;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerClientMetrics;
import io.github.flink.gcp.connector.spanner.SpannerCredentials;
import io.github.flink.gcp.connector.spanner.SpannerTracing;
import io.github.flink.gcp.connector.spanner.source.SpannerSourceConfig;
import io.github.flink.gcp.connector.spanner.source.batch.enumerator.PartitionPlanner;
import io.github.flink.gcp.connector.spanner.source.batch.enumerator.SpannerBatchReadSplitEnumerator;
import io.github.flink.gcp.connector.spanner.source.batch.reader.SpannerRecordEmitter;
import io.github.flink.gcp.connector.spanner.source.batch.reader.SpannerSourceReader;
import io.github.flink.gcp.connector.spanner.source.batch.reader.SpannerSourceReaderMetrics;
import io.github.flink.gcp.connector.spanner.source.batch.reader.SpannerSplitReader;
import io.github.flink.gcp.connector.spanner.source.batch.reader.StructStreamOpener;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerStructDeserializationSchema;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.List;
import java.util.function.Supplier;

/**
 * The bounded batch source over Spanner's partitioned reads.
 *
 * <p>Bounded, and only bounded: the read is planned at one snapshot, its partitions are read once,
 * and the source finishes. A change stream is a different API with different semantics and is a
 * source of its own.
 *
 * @param <T> the record type produced
 */
@Internal
public class SpannerBatchReadSource<T>
        implements Source<T, BatchReadSplit, SpannerBatchReadEnumeratorState>,
                ResultTypeQueryable<T>,
                LineageVertexProvider {

    private static final long serialVersionUID = 1L;

    private final SpannerSourceConfig<T> config;

    /**
     * The RPC methods the enumerators' client calls: the planner's database handle creates a
     * session, the batch transaction begins on the service, and a Table index scan resolves its
     * index and key columns with a query before it partitions the read.
     */
    private static final String[] ENUMERATOR_METHODS = {
        SpannerClientMetrics.CREATE_SESSION,
        SpannerClientMetrics.BEGIN_TRANSACTION,
        SpannerClientMetrics.EXECUTE_STREAMING_SQL,
        SpannerClientMetrics.PARTITION_QUERY,
        SpannerClientMetrics.PARTITION_READ
    };

    /**
     * Creates the source.
     *
     * @param config the configuration the builder assembled
     */
    public SpannerBatchReadSource(SpannerSourceConfig<T> config) {
        this.config = Preconditions.checkNotNull(config, "config must not be null");
    }

    /**
     * Returns the configuration. The Table API's full lookup cache loads through it, so a load
     * reads what this source would.
     *
     * @return the configuration
     */
    public SpannerSourceConfig<T> getConfig() {
        return config;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    @Override
    public SourceLineageVertex getLineageVertex() {
        String table = config.getReadOperation().getTable();
        DatabaseDestination database = config.getDatabase();
        return Lineage.source(
                getBoundedness(),
                table == null
                        ? List.of()
                        : List.of(
                                LineageIdentifiers.spannerTable(
                                        database.getProject(),
                                        database.getInstance(),
                                        database.getDatabase(),
                                        null,
                                        table,
                                        null,
                                        table)));
    }

    @Override
    public SourceReader<T, BatchReadSplit> createReader(SourceReaderContext context)
            throws Exception {
        StructStreamOpener opener = config.getOpener();
        opener.useCredentials(credentials());
        // Resolved before anything opens: a supplier that fails or returns a no-op instance fails
        // the reader with nothing to release. The enumerator never resolves it (ADR-0228).
        opener.useOpenTelemetry(SpannerTracing.resolve(config.getOpenTelemetrySupplier()));
        // A reader's client rejoins the snapshot by id, with no session or transaction RPC of its
        // own: it only reads partitions, by query or by table read.
        opener.useClientMetrics(
                clientMetrics(
                        context.metricGroup(),
                        SpannerClientMetrics.EXECUTE_STREAMING_SQL,
                        SpannerClientMetrics.STREAMING_READ));
        SpannerStructDeserializationSchema<T> deserializer = config.getDeserializer();
        deserializer.open(new ReaderInitializationContext(context));

        SpannerSourceReaderMetrics metrics = new SpannerSourceReaderMetrics(context.metricGroup());
        Supplier<SplitReader<Struct, BatchReadSplit>> splitReaderSupplier =
                () ->
                        new SpannerSplitReader(
                                config.getDatabase(),
                                opener,
                                config.getMaxRowsPerFetch(),
                                config.getMaxBytesPerFetch(),
                                metrics);
        return new SpannerSourceReader<>(
                splitReaderSupplier,
                new SpannerRecordEmitter<>(deserializer, metrics),
                context.getConfiguration(),
                context,
                opener);
    }

    @Override
    public SplitEnumerator<BatchReadSplit, SpannerBatchReadEnumeratorState> createEnumerator(
            SplitEnumeratorContext<BatchReadSplit> context) throws Exception {
        return enumerator(context, null);
    }

    @Override
    public SplitEnumerator<BatchReadSplit, SpannerBatchReadEnumeratorState> restoreEnumerator(
            SplitEnumeratorContext<BatchReadSplit> context,
            SpannerBatchReadEnumeratorState checkpoint)
            throws Exception {
        return enumerator(context, checkpoint);
    }

    /**
     * Builds one enumerator and the one planner it owns.
     *
     * <p>A planner per enumerator, minted here rather than carried on the configuration: this
     * object is what the JobManager keeps across every coordinator reset under the default
     * scheduler, and a coordinator reset builds the next enumerator from it. A shared planner would
     * already be closed by then, and would refuse this enumerator and every retry after it ({@code
     * docs/adr/0128}).
     *
     * <p>The credentials are loaded <em>before</em> the planner is minted, so a key file that
     * cannot be read still fails here with nothing built to release.
     *
     * @param context the enumerator context
     * @param checkpoint the state to restore, or {@code null} for a fresh enumerator
     * @return the enumerator
     * @throws Exception if the credentials cannot be loaded or the planner cannot be created
     */
    private SpannerBatchReadSplitEnumerator enumerator(
            SplitEnumeratorContext<BatchReadSplit> context,
            @Nullable SpannerBatchReadEnumeratorState checkpoint)
            throws Exception {
        GoogleCredentials credentials = credentials();
        PartitionPlanner planner = config.getPlannerFactory().create();
        try {
            planner.useCredentials(credentials);
            planner.useClientMetrics(
                    config.isExportClientMetricsToFlink()
                            ? SpannerClientMetrics.registerForEnumerators(
                                    context.metricGroup(), ENUMERATOR_METHODS)
                            : null);
            planner.useOpenTelemetry(null);
            return new SpannerBatchReadSplitEnumerator(context, config, planner, checkpoint);
        } catch (Throwable e) {
            // The enumerator never took ownership, so nothing else will close what was just minted.
            Closers.closeAllSuppressing(e, planner);
            throw e;
        }
    }

    /**
     * Registers the client metrics of one runtime component on its metric group, when they are
     * exported to Flink. A context without a metric group, as some test contexts are, registers
     * nothing.
     *
     * @param group the component's metric group, or {@code null}
     * @param methods the RPC methods the component's client calls
     * @return the client metrics, or {@code null} when nothing is exported to Flink
     */
    @Nullable
    private ClientMetrics clientMetrics(@Nullable MetricGroup group, String... methods) {
        return config.isExportClientMetricsToFlink() && group != null
                ? SpannerClientMetrics.register(group, methods)
                : null;
    }

    /**
     * Loads the key this component was configured with.
     *
     * <p>Called once per runtime component rather than once per source: the reader runs on a
     * TaskManager and the enumerator on the JobManager, so each loads the mounted path itself. The
     * seams are handed the result rather than the path, so none of them loads a second one and no
     * caller reaches one by downcast.
     *
     * @return the loaded credentials, or {@code null} when no key file is configured
     * @throws IOException if the configured key file cannot be read
     */
    @Nullable
    private GoogleCredentials credentials() throws IOException {
        return SpannerCredentials.load(config.getServiceAccountKeyFile());
    }

    @Override
    public SimpleVersionedSerializer<BatchReadSplit> getSplitSerializer() {
        return new BatchReadSplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<SpannerBatchReadEnumeratorState>
            getEnumeratorCheckpointSerializer() {
        return new SpannerBatchReadEnumeratorStateSerializer();
    }

    @Override
    public TypeInformation<T> getProducedType() {
        return config.getDeserializer().getProducedType();
    }

    /**
     * Adapts a {@link SourceReaderContext} to the context a {@link DeserializationSchema} expects.
     *
     * <p>Flink offers no adapter of its own, and every FLIP-27 source that opens a deserialization
     * schema writes this one.
     */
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
