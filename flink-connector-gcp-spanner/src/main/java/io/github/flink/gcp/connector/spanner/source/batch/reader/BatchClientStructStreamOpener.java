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

package io.github.flink.gcp.connector.spanner.source.batch.reader;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.spanner.BatchClient;
import com.google.cloud.spanner.BatchReadOnlyTransaction;
import com.google.cloud.spanner.BatchTransactionId;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Partition;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import com.google.cloud.spanner.Struct;
import com.google.spanner.v1.DirectedReadOptions;
import io.github.flink.gcp.connector.base.lifecycle.Closers;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerClients;
import io.github.flink.gcp.connector.spanner.SpannerTracing;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.context.Scope;

import javax.annotation.Nullable;

import java.io.IOException;

/**
 * Reads partitions through a {@code google-cloud-spanner} {@link BatchClient}.
 *
 * <p>Named after the client its {@link #close()} releases, which is the connector's convention for
 * the real implementation of a seam.
 *
 * <p>One service handle per reader, built on first use and shared by every partition that reader is
 * assigned. Rejoining a snapshot costs no round trip — the client builds the transaction handle
 * from the id alone — so a transaction is opened per partition rather than cached, which is what
 * keeps a partition's teardown from touching another's.
 */
@Internal
public final class BatchClientStructStreamOpener implements StructStreamOpener {

    private static final long serialVersionUID = 1L;

    private final DatabaseDestination database;
    private final ClientEndpoint endpoint;
    private final boolean exportClientMetricsToCloudMonitoring;
    @Nullable private final DirectedReadOptions directedReadOptions;

    /**
     * The client, built on first use.
     *
     * <p>Transient because this opener is serialized into the job graph. Built under the monitor
     * because a reader's split fetchers open reads from their own threads while {@link #close()}
     * runs on the task thread once those fetchers are down.
     */
    @Nullable private transient volatile GrpcEventLoops.LeasedClient<Spanner> spanner;

    /**
     * What the reader loaded and handed over, or {@code null} for application default credentials.
     *
     * <p>Transient for the same reason as the client above, and {@code volatile} because {@link
     * #useCredentials} runs on the task thread that creates the reader while the client is built
     * from a split fetcher's thread.
     */
    @Nullable private transient volatile GoogleCredentials credentials;

    /**
     * The client metrics the reader registered and handed over, or {@code null} when nothing is
     * exported to Flink. Transient and {@code volatile} for the reasons {@code credentials} is;
     * closed by {@link #close()} after the client.
     */
    @Nullable private transient volatile ClientMetrics clientMetrics;

    /** The instance the client records its spans into, or {@code null} for no spans. */
    @Nullable private transient volatile OpenTelemetry openTelemetry;

    private transient volatile boolean closed;

    /**
     * Creates the opener with the Cloud Monitoring choice and the directed-read options.
     *
     * <p>The options are the client's default rather than an option of each partition's read, so
     * that a reader restored with different options reads its restored partitions by the new ones:
     * the partitions themselves were planned without directed-read options and carry none.
     *
     * @param database the database to read
     * @param endpoint the endpoint the client reaches: the default, a configured one, or an
     *     emulator
     * @param exportClientMetricsToCloudMonitoring whether the client keeps its built-in Cloud
     *     Monitoring export
     * @param directedReadOptions the replicas or regions the partitions' reads go to, or {@code
     *     null} to leave the routing to Spanner
     */
    public BatchClientStructStreamOpener(
            DatabaseDestination database,
            ClientEndpoint endpoint,
            boolean exportClientMetricsToCloudMonitoring,
            @Nullable DirectedReadOptions directedReadOptions) {
        this.database = database;
        this.endpoint = endpoint;
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
        this.directedReadOptions = directedReadOptions;
    }

    @Override
    public StructStream open(BatchTransactionId batchTransactionId, Partition partition)
            throws IOException {
        BatchClient batchClient =
                client().getBatchClient(
                                DatabaseId.of(
                                        database.getProject(),
                                        database.getInstance(),
                                        database.getDatabase()));
        BatchReadOnlyTransaction transaction;
        try (Scope ignored = SpannerTracing.leaveCallersSpan()) {
            transaction = batchClient.batchReadOnlyTransaction(batchTransactionId);
        }
        try {
            return new ResultSetStructStream(transaction, transaction.execute(partition));
        } catch (Throwable e) {
            // The handle is this method's until the stream takes it over; nothing else would ever
            // close it. Throwable rather than Exception for the reason every creation guard in
            // this project uses it: a first classload can fail with an Error.
            Closers.closeAllSuppressing(e, transaction);
            throw e;
        }
    }

    @Override
    public void close() throws IOException {
        GrpcEventLoops.LeasedClient<Spanner> toClose;
        ClientMetrics metrics;
        synchronized (this) {
            closed = true;
            toClose = spanner;
            spanner = null;
            metrics = clientMetrics;
            clientMetrics = null;
        }
        try {
            if (toClose != null) {
                toClose.close();
            }
        } finally {
            // After the client, whatever its close did: closed client metrics drop what they are
            // given, and a client still closing would lose whatever it recorded meanwhile.
            if (metrics != null) {
                metrics.close();
            }
        }
    }

    /**
     * Returns the client, building it on first use.
     *
     * <p>The monitor is this object rather than a lock field, because a lock field would have to
     * travel in the job graph.
     */
    private Spanner client() throws IOException {
        GrpcEventLoops.LeasedClient<Spanner> existing = spanner;
        if (existing != null) {
            return existing.client();
        }
        synchronized (this) {
            if (closed) {
                throw new IOException(
                        "The Spanner partition reader for "
                                + database
                                + " was closed before it was used.");
            }
            if (spanner == null) {
                spanner = SpannerClients.open(database, settings());
            }
            return spanner.client();
        }
    }

    @Override
    public void useCredentials(@Nullable GoogleCredentials credentials) {
        this.credentials = credentials;
    }

    @Override
    public void useClientMetrics(@Nullable ClientMetrics clientMetrics) {
        this.clientMetrics = clientMetrics;
    }

    @Override
    public void useOpenTelemetry(@Nullable OpenTelemetry openTelemetry) {
        this.openTelemetry = openTelemetry;
    }

    /**
     * Builds settings exposed for verifying that the reader injects its runtime credentials,
     * client-metrics choices, directed-read options and tracing instance.
     */
    @VisibleForTesting
    SpannerOptions settings() throws IOException {
        return SpannerClients.settings(
                database,
                endpoint,
                credentials,
                clientMetrics,
                exportClientMetricsToCloudMonitoring,
                directedReadOptions,
                openTelemetry);
    }

    /**
     * One partition's rows, over the client's {@code ResultSet}.
     *
     * <p>The transaction handle is closed with the stream, and {@code cleanup()} is deliberately
     * not called: it would release the session the whole batch read shares, which nothing releases
     * (see {@code BatchClientPartitionPlanner}).
     */
    private static final class ResultSetStructStream implements StructStream {

        private final BatchReadOnlyTransaction transaction;
        private final ResultSet resultSet;

        private ResultSetStructStream(BatchReadOnlyTransaction transaction, ResultSet resultSet) {
            this.transaction = transaction;
            this.resultSet = resultSet;
        }

        @Override
        public Struct next() {
            return resultSet.next() ? resultSet.getCurrentRowAsStruct() : null;
        }

        @Override
        public void close() {
            // Both closes are unchecked, so nothing here can throw a checked exception the
            // interface does not declare. The result set first: closing it is what cancels a read
            // that was not consumed to its end.
            try (BatchReadOnlyTransaction toClose = transaction) {
                resultSet.close();
            }
        }
    }
}
