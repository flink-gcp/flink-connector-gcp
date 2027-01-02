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

package io.github.flink.gcp.connector.bigtable.source.readrows;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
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
import org.apache.flink.streaming.api.lineage.LineageVertexProvider;
import org.apache.flink.streaming.api.lineage.SourceLineageVertex;

import com.google.api.gax.core.CredentialsProvider;
import com.google.cloud.bigtable.data.v2.models.Row;
import io.github.flink.gcp.connector.base.lifecycle.Closers;
import io.github.flink.gcp.connector.base.lineage.internal.LineageMetadata;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.source.ReaderInitializationContext;
import io.github.flink.gcp.connector.bigtable.BigtableClientMetrics;
import io.github.flink.gcp.connector.bigtable.BigtableCredentials;
import io.github.flink.gcp.connector.bigtable.BigtableLineage;
import io.github.flink.gcp.connector.bigtable.BigtableTracing;
import io.github.flink.gcp.connector.bigtable.source.BigtableSourceConfig;
import io.github.flink.gcp.connector.bigtable.source.readrows.enumerator.BigtableScanSplitEnumerator;
import io.github.flink.gcp.connector.bigtable.source.readrows.enumerator.RowKeySampler;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.BigtableRecordEmitter;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.BigtableSourceReader;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.BigtableSourceReaderMetrics;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.BigtableSplitReader;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.RowStreamOpener;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableRowDeserializationSchema;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * The bounded scan source over Bigtable's {@code ReadRows}.
 *
 * <p>Bounded, and only bounded: the configured ranges are read once and the source finishes. A
 * changelog read is a different RPC with different semantics and is a source of its own.
 *
 * @param <T> the record type produced
 */
@Internal
public final class BigtableScanSource<T>
        implements Source<T, RowRangeSplit, BigtableScanEnumeratorState>,
                ResultTypeQueryable<T>,
                LineageVertexProvider {

    private static final long serialVersionUID = 1L;

    /** The one RPC a reader's client calls. */
    private static final String READ_ROWS = "ReadRows";

    /** The one RPC the enumerator's client calls, to plan its splits. */
    private static final String SAMPLE_ROW_KEYS = "SampleRowKeys";

    private final BigtableSourceConfig<T> config;
    private final LineageMetadata lineage;

    /**
     * Creates the source.
     *
     * @param config the configuration the builder assembled
     */
    public BigtableScanSource(BigtableSourceConfig<T> config) {
        this(config, null);
    }

    private BigtableScanSource(BigtableSourceConfig<T> config, @Nullable String lineageTableName) {
        this.config = Objects.requireNonNull(config, "config");
        this.lineage = LineageMetadata.of(lineageTableName);
    }

    /** Returns a copy carrying the logical Table identity with the same source configuration. */
    @Internal
    public BigtableScanSource<T> withTableLineage(String logicalName) {
        return new BigtableScanSource<>(config, Objects.requireNonNull(logicalName, "logicalName"));
    }

    @Override
    public SourceLineageVertex getLineageVertex() {
        return BigtableLineage.source(config.getTarget(), getBoundedness(), lineage);
    }

    /** Returns the configuration, for the source's own tests. */
    @VisibleForTesting
    public BigtableSourceConfig<T> getConfig() {
        return config;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    @Override
    public SourceReader<T, RowRangeSplit> createReader(SourceReaderContext context)
            throws Exception {
        RowStreamOpener opener = config.getOpener();
        opener.useCredentials(dataCredentials());
        opener.useOpenTelemetry(BigtableTracing.TRACING.resolve(config.getOpenTelemetrySupplier()));
        // Registered as the reader opens, before any reporter reads its group. Not closed: the
        // group ends with the reader (docs/adr/0186).
        ClientMetrics clientMetrics =
                config.isExportClientMetricsToFlink()
                        ? BigtableClientMetrics.register(context.metricGroup(), READ_ROWS)
                        : null;
        opener.useClientMetrics(clientMetrics);
        BigtableRowDeserializationSchema<T> deserializer = config.getDeserializer();
        deserializer.open(new ReaderInitializationContext(context));

        BigtableSourceReaderMetrics metrics =
                new BigtableSourceReaderMetrics(context.metricGroup());
        Supplier<SplitReader<Row, RowRangeSplit>> splitReaderSupplier =
                () ->
                        new BigtableSplitReader(
                                config.getTarget(),
                                opener,
                                config.getFilter(),
                                config.getMaxRowsPerFetch(),
                                config.getMaxBytesPerFetch(),
                                metrics);
        return new BigtableSourceReader<>(
                splitReaderSupplier,
                new BigtableRecordEmitter<>(deserializer, metrics),
                context.getConfiguration(),
                context,
                opener);
    }

    @Override
    public SplitEnumerator<RowRangeSplit, BigtableScanEnumeratorState> createEnumerator(
            SplitEnumeratorContext<RowRangeSplit> context) throws Exception {
        return enumerator(context, null);
    }

    @Override
    public SplitEnumerator<RowRangeSplit, BigtableScanEnumeratorState> restoreEnumerator(
            SplitEnumeratorContext<RowRangeSplit> context, BigtableScanEnumeratorState checkpoint)
            throws Exception {
        return enumerator(context, checkpoint);
    }

    /**
     * Builds one enumerator and the one sampler it owns.
     *
     * <p>A sampler per enumerator, minted here rather than carried on the configuration: this
     * object is what the JobManager keeps across every coordinator reset under the default
     * scheduler, and a coordinator reset builds the next enumerator from it. A shared sampler would
     * already be closed by then, and would refuse this enumerator and every retry after it ({@code
     * docs/adr/0128}).
     *
     * <p>The provider is loaded <em>before</em> the sampler is minted, so a key file that cannot be
     * read still fails here with nothing built to release.
     *
     * @param context the enumerator context
     * @param checkpoint the state to restore, or {@code null} for a fresh enumerator
     * @return the enumerator
     * @throws Exception if the provider cannot be loaded or the sampler cannot be created
     */
    private BigtableScanSplitEnumerator enumerator(
            SplitEnumeratorContext<RowRangeSplit> context,
            @Nullable BigtableScanEnumeratorState checkpoint)
            throws Exception {
        CredentialsProvider credentials = dataCredentials();
        RowKeySampler sampler = config.getSamplerFactory().create();
        try {
            sampler.useCredentials(credentials);
            if (config.isExportClientMetricsToFlink()) {
                sampler.useClientMetrics(
                        BigtableClientMetrics.registerForEnumerators(
                                context.metricGroup(), SAMPLE_ROW_KEYS));
            }
            return new BigtableScanSplitEnumerator(context, config, sampler, checkpoint);
        } catch (Throwable e) {
            // The enumerator never took ownership, so nothing else will close what was just minted.
            Closers.closeAllSuppressing(e, sampler);
            throw e;
        }
    }

    /**
     * Loads the provider for this component's one client family.
     *
     * <p>Called once per runtime component rather than once per source: the reader and the
     * enumerator run in different processes, so each loads the key it was configured with.
     */
    @Nullable
    private CredentialsProvider dataCredentials() throws IOException {
        return BigtableCredentials.loadData(config.getServiceAccountKeyFile());
    }

    @Override
    public SimpleVersionedSerializer<RowRangeSplit> getSplitSerializer() {
        return new RowRangeSplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<BigtableScanEnumeratorState>
            getEnumeratorCheckpointSerializer() {
        return new BigtableScanEnumeratorStateSerializer();
    }

    @Override
    public TypeInformation<T> getProducedType() {
        return config.getDeserializer().getProducedType();
    }
}
