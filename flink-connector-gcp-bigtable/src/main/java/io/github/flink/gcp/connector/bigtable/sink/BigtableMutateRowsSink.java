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

package io.github.flink.gcp.connector.bigtable.sink;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.apache.flink.streaming.api.lineage.LineageVertex;
import org.apache.flink.streaming.api.lineage.LineageVertexProvider;
import org.apache.flink.util.Preconditions;

import com.google.api.gax.core.CredentialsProvider;
import io.github.flink.gcp.connector.base.failure.DefaultFailureHandlerContext;
import io.github.flink.gcp.connector.base.lifecycle.Closers;
import io.github.flink.gcp.connector.base.lineage.internal.LineageMetadata;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.bigtable.BigtableClientMetrics;
import io.github.flink.gcp.connector.bigtable.BigtableCredentials;
import io.github.flink.gcp.connector.bigtable.BigtableLineage;
import io.github.flink.gcp.connector.bigtable.BigtableTracing;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.sink.mutaterows.writer.BigtableWriter;
import io.github.flink.gcp.connector.bigtable.sink.mutaterows.writer.DefaultMutationBatcherFactory;
import io.github.flink.gcp.connector.bigtable.sink.mutaterows.writer.MutationBatcherFactory;
import io.github.flink.gcp.connector.bigtable.sink.tables.BigtableTableAdmin;
import io.github.flink.gcp.connector.bigtable.sink.tables.TableAdmin;
import io.opentelemetry.api.OpenTelemetry;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Objects;

/**
 * At-least-once sink applying one row mutation per record through the {@code MutateRows} bulk
 * batcher of {@code google-cloud-bigtable}.
 *
 * @param <T> type of the records written by the sink
 */
@Internal
public class BigtableMutateRowsSink<T> implements CrossVersionSink<T>, LineageVertexProvider {

    private static final long serialVersionUID = 1L;

    /** The one RPC the writer's clients call: its batchers send {@code MutateRows}. */
    private static final String MUTATE_ROWS = "MutateRows";

    private final BigtableSinkConfig<T> config;
    private final LineageMetadata lineage;
    @Nullable private final TableDestination initialDestination;
    @Nullable private final TableCreateOptions expectedFamilies;

    /**
     * Creates the sink; called by {@link BigtableSinkBuilder}.
     *
     * @param config the sink configuration
     */
    public BigtableMutateRowsSink(BigtableSinkConfig<T> config) {
        this(config, null, null);
    }

    /**
     * Creates a Table sink that validates its fixed destination when its writer starts. The
     * destination and expected families must either both be supplied or both be absent.
     */
    public BigtableMutateRowsSink(
            BigtableSinkConfig<T> config,
            @Nullable TableDestination initialDestination,
            @Nullable TableCreateOptions expectedFamilies) {
        this(config, initialDestination, expectedFamilies, null);
    }

    private BigtableMutateRowsSink(
            BigtableSinkConfig<T> config,
            @Nullable TableDestination initialDestination,
            @Nullable TableCreateOptions expectedFamilies,
            @Nullable String lineageTableName) {
        Preconditions.checkArgument(
                (initialDestination == null) == (expectedFamilies == null),
                "initialDestination and expectedFamilies must both be supplied or both be absent");
        // The startup validation reads the table's schema, which a principal granted only a view
        // cannot; the Table factory refuses the aggregate mode that supplies these (docs/adr/0217).
        Preconditions.checkArgument(
                initialDestination == null || config.getAuthorizedViewId() == null,
                "a validated initialDestination cannot be combined with an authorized view");
        this.config = config;
        this.initialDestination = initialDestination;
        this.expectedFamilies = expectedFamilies;
        this.lineage = LineageMetadata.of(lineageTableName);
    }

    /** Returns a copy retaining the writer configuration and startup family validation. */
    public BigtableMutateRowsSink<T> withTableLineage(String logicalName) {
        return new BigtableMutateRowsSink<>(
                config,
                initialDestination,
                expectedFamilies,
                Objects.requireNonNull(logicalName, "logicalName"));
    }

    @Override
    public LineageVertex getLineageVertex() {
        return BigtableLineage.sink(
                config.getDestinationResolver(), config.getAuthorizedViewId(), lineage);
    }

    /** Returns the sink configuration. */
    public BigtableSinkConfig<T> getConfig() {
        return config;
    }

    @Override
    public SinkWriter<T> createWriter(WriterInitContext context) throws IOException {
        CredentialsProvider credentials =
                BigtableCredentials.loadDataAndTableAdmin(config.getServiceAccountKeyFile());
        OpenTelemetry openTelemetry =
                BigtableTracing.TRACING.resolve(config.getOpenTelemetrySupplier());
        // Registered here, as the writer opens and before any reporter reads its group. The
        // factory owns the client metrics from now on and closes them after its clients, on every
        // path that
        // closes the factory, including a failed creation below.
        ClientMetrics clientMetrics =
                config.isExportClientMetricsToFlink()
                        ? BigtableClientMetrics.register(context.metricGroup(), MUTATE_ROWS)
                        : null;
        return createWriter(
                context,
                batcherFactory(config, credentials, clientMetrics, openTelemetry),
                credentials);
    }

    /**
     * Builds the production batch factory from the sink configuration. Separate so that a test can
     * see each client-metrics choice reach the client's settings: neither is observable through a
     * job against the emulator, whose client builder already disables the Cloud Monitoring export.
     */
    @VisibleForTesting
    static DefaultMutationBatcherFactory batcherFactory(
            BigtableSinkConfig<?> config,
            @Nullable CredentialsProvider credentials,
            @Nullable ClientMetrics clientMetrics,
            @Nullable OpenTelemetry openTelemetry) {
        return new DefaultMutationBatcherFactory(
                config.getAppProfileId(),
                config.getAuthorizedViewId(),
                config.getWriterOptions(),
                config.getDataEndpoint(),
                credentials,
                config.isExportClientMetricsToCloudMonitoring(),
                clientMetrics,
                openTelemetry);
    }

    /**
     * Builds the admin that creates a missing table and checks its families, at the sink's Admin
     * API endpoint. Separate so that a test can see that endpoint reach it.
     */
    @VisibleForTesting
    static BigtableTableAdmin tableAdmin(
            BigtableSinkConfig<?> config, @Nullable CredentialsProvider credentials) {
        return new BigtableTableAdmin(config.getAdminEndpoint(), credentials);
    }

    /**
     * The production path, against an injectable factory.
     *
     * <p>The seam exists for one assertion the sink cannot otherwise make observable: that a failed
     * creation releases the {@link MutationBatcherFactory} it had already built, and not only the
     * failure handler. The production overload above is what a job calls, and it is one call, so
     * the two cannot drift.
     */
    @VisibleForTesting
    SinkWriter<T> createWriter(WriterInitContext context, MutationBatcherFactory factory)
            throws IOException {
        return createWriter(context, factory, null);
    }

    private SinkWriter<T> createWriter(
            WriterInitContext context,
            MutationBatcherFactory factory,
            @Nullable CredentialsProvider credentials)
            throws IOException {
        // The factory exists already and may own the writer's client metrics, so a failure before
        // the
        // writer's own guard below closes it too.
        TableAdmin tableAdmin;
        try {
            openSerializer(context);
            config.getFailedMutationHandler().open(DefaultFailureHandlerContext.of(context));
            // Constructed unconditionally, and opening no connection: the admin's client is
            // per-call, built for schema validation or a creation repair, as the factory builds a
            // client per instance on the first record routed there.
            tableAdmin = tableAdmin(config, credentials);
        } catch (Throwable e) {
            Closers.closeAllSuppressing(e, factory);
            throw e;
        }
        try {
            BigtableWriter<T> writer =
                    (BigtableWriter<T>)
                            createWriter(
                                    factory,
                                    tableAdmin,
                                    context.getMailboxExecutor(),
                                    context.metricGroup());
            if (initialDestination != null) {
                writer.prepareTable(initialDestination, expectedFamilies);
            }
            return writer;
        } catch (Throwable e) {
            // No writer is returned to Flink when construction or startup validation fails, so
            // this path releases its resources. The failure handler's contract promises a close
            // here too — a restart would otherwise open one more per attempt. This also covers
            // constructor preconditions on deserialized options.
            //
            // Throwable, not Exception: a client's first classload can fail with a
            // NoClassDefFoundError, which repeats on every attempt and would otherwise walk past
            // this guard. Precise rethrow keeps the declared throws clause honest, and it also
            // means a checked exception added to anything above stays covered.
            Closers.closeAllSuppressing(
                    e, factory, tableAdmin, config.getFailedMutationHandler()::close);
            throw e;
        }
    }

    private void openSerializer(WriterInitContext context) throws IOException {
        try {
            config.getSerializer().open(context.asSerializationSchemaInitializationContext());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(
                    "Interrupted while opening the Bigtable serialization schema.", e);
        } catch (Exception e) {
            throw new IOException("Failed to open the Bigtable serialization schema.", e);
        }
    }

    /**
     * Creates the writer against an injected batcher factory and table admin. Deliberately does
     * <b>not</b> open the failure handler — that belongs to the production path above, so writer
     * tests injecting fakes need no {@link WriterInitContext}. Table-specific startup validation
     * also belongs to the production lifecycle above; writer tests may call {@link
     * BigtableWriter#prepareTable(TableDestination, TableCreateOptions)} explicitly.
     */
    @VisibleForTesting
    public SinkWriter<T> createWriter(
            MutationBatcherFactory factory,
            TableAdmin tableAdmin,
            MailboxExecutor mailboxExecutor,
            SinkWriterMetricGroup metricGroup) {
        return new BigtableWriter<>(config, factory, tableAdmin, mailboxExecutor, metricGroup);
    }
}
