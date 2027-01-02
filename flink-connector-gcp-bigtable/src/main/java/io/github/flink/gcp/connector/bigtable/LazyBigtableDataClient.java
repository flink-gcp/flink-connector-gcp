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

package io.github.flink.gcp.connector.bigtable;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.Preconditions;

import com.google.api.gax.core.CredentialsProvider;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.rpc.PerCallClientRunner;
import io.opentelemetry.api.OpenTelemetry;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;

/**
 * A {@link BigtableDataClient} built on first use and closed once, held by a seam implementation
 * that travels in the job graph.
 *
 * <p>The seams that read through the data client on a TaskManager — the scan source's row-stream
 * opener and the change-stream source's opener — differ in the one call they make and share
 * everything around it: the settings they build, the provider their owner hands them, the lazy
 * construction and the close. That shared half lives here so that no seam owns a private copy of
 * client lifecycle code. The scan enumerator's row-key sampler does not hold a client here: on the
 * JobManager a client closes when its call returns ({@link PerCallClientRunner}, ADR-0208).
 *
 * <p>The client runs on the connector's gRPC event-loop group, holding a lease from its creation
 * until {@link #close()} (ADR-0208); each reader closes its seam from its own {@code close()},
 * which Flink runs before it releases the job's class loader.
 *
 * <p>No key-file path travels here. The runtime component that owns the seam loads one provider for
 * every client family it owns and pushes it in, so this holder never loads a second one.
 *
 * <p>The client is {@code transient} because the holders, {@code DataClientRowStreamOpener} and
 * {@code DataClientChangeStreamOpener}, are serialized into the job graph. It is {@code volatile}
 * because the thread that builds it may not be the thread that closes it, and built under this
 * object's monitor rather than a lock field, because a lock field would have to travel in the job
 * graph too. Which threads those are depends on the seam: a scan reader's split fetchers open
 * streams from their own threads while {@code close()} runs on the task thread once the fetchers
 * are down; the change-stream reader has no fetcher pool and opens and closes on its one task
 * thread, inheriting the guarding rather than needing it.
 *
 * <p>The holder does not lease a client returned by {@link #get(TableDestination)}. Synchronizing
 * the return would still let {@code close()} run before the caller starts its operation, while
 * holding the monitor for an operation would make a teardown wait for a service round trip. Each
 * owner therefore supplies the operation lifecycle: the scan reader stops its fetchers before
 * closing the opener, and the change-stream reader cancels its active reads first.
 *
 * <p>The client metrics the owner pushes in, through {@link #useClientMetrics(ClientMetrics)}, are
 * the owner's: this holder records into them and does not close them ({@code docs/adr/0186}).
 */
@Internal
public final class LazyBigtableDataClient implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String owner;
    @Nullable private final String appProfileId;
    private final ClientEndpoint endpoint;
    private final boolean exportClientMetricsToCloudMonitoring;

    /** The client with the event-loop lease covering its channels (ADR-0208). */
    @Nullable private transient volatile GrpcEventLoops.LeasedClient<BigtableDataClient> client;

    /**
     * What the owning component loaded and pushed in.
     *
     * <p>Production injection, client construction and clearing all take this object's monitor.
     * {@code volatile} also makes the value visible to the direct test-only {@link
     * #settings(TableDestination)} accessor, which deliberately does not acquire that monitor.
     */
    @Nullable private transient volatile CredentialsProvider credentials;

    /** What the owning component registered and pushed in, under the same monitor as above. */
    @Nullable private transient volatile ClientMetrics clientMetrics;

    /** What the owning component resolved and pushed in, under the same monitor as above. */
    @Nullable private transient volatile OpenTelemetry openTelemetry;

    private transient volatile boolean closed;

    /**
     * Creates the holder.
     *
     * @param owner how the holder names its seam in the closed-before-use failure, for example
     *     {@code "row stream opener"}
     * @param appProfileId the application profile to route through, or {@code null} for the
     *     instance's default
     * @param endpoint the Data API endpoint
     * @param exportClientMetricsToCloudMonitoring whether the client keeps its built-in Cloud
     *     Monitoring export
     */
    public LazyBigtableDataClient(
            String owner,
            @Nullable String appProfileId,
            ClientEndpoint endpoint,
            boolean exportClientMetricsToCloudMonitoring) {
        this.owner = Preconditions.checkNotNull(owner, "owner must not be null");
        this.appProfileId = appProfileId;
        this.endpoint = Preconditions.checkNotNull(endpoint, "endpoint must not be null");
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
    }

    /** Returns the client, building it on first use. */
    public BigtableDataClient get(TableDestination table) throws IOException {
        return get(BigtableReadTarget.table(table, null));
    }

    /** Returns the client for a read target's instance, building it on first use. */
    public BigtableDataClient get(BigtableReadTarget target) throws IOException {
        return get(target, BigtableClients::openData);
    }

    /**
     * Returns the client through an injected creator that is neither retained nor serialized.
     *
     * <p>This seam lets the lifecycle test hold construction inside this object's monitor while a
     * concurrent close tries to acquire it.
     */
    @VisibleForTesting
    BigtableDataClient get(TableDestination table, DataClientCreator creator) throws IOException {
        return get(BigtableReadTarget.table(table, null), creator);
    }

    private BigtableDataClient get(BigtableReadTarget target, DataClientCreator creator)
            throws IOException {
        GrpcEventLoops.LeasedClient<BigtableDataClient> existing = client;
        if (existing != null) {
            return existing.client();
        }
        synchronized (this) {
            if (closed) {
                throw new IOException(
                        "The Bigtable "
                                + owner
                                + " for "
                                + target
                                + " was closed before it was"
                                + " used.");
            }
            if (client == null) {
                client = creator.create(settingsBuilder(target));
            }
            return client.client();
        }
    }

    /**
     * Builds the client settings.
     *
     * <p>The method is public so module tests can inspect the mapping directly. That direct test
     * access deliberately performs no lifecycle check: holder tests use it after close to observe
     * credential clearing without constructing a client. Production operations reach the method
     * only through {@link #get(TableDestination)}, which refuses use after close.
     */
    @VisibleForTesting
    public BigtableDataSettings settings(TableDestination table) throws IOException {
        return settings(BigtableReadTarget.table(table, null));
    }

    /**
     * Builds the client settings for a read target, under the same test-only contract as {@link
     * #settings(TableDestination)}.
     */
    @VisibleForTesting
    public BigtableDataSettings settings(BigtableReadTarget target) throws IOException {
        return settingsBuilder(target).build();
    }

    private BigtableDataSettings.Builder settingsBuilder(BigtableReadTarget target) {
        BigtableDataSettings.Builder settings =
                BigtableDataClients.settings(target, appProfileId, endpoint, credentials);
        BigtableDataClients.applyClientMetrics(
                settings, clientMetrics, exportClientMetricsToCloudMonitoring);
        BigtableDataClients.applyTracing(settings, openTelemetry);
        return settings;
    }

    /**
     * Takes the provider the seam's owner loaded, or {@code null} to keep ADC.
     *
     * <p>The owner supplies credentials before first use and before close. Injection waits for any
     * client construction already holding this object's monitor.
     *
     * @throws IllegalStateException if the holder is already closed
     */
    public synchronized void useCredentials(@Nullable CredentialsProvider credentials) {
        Preconditions.checkState(
                !closed, "The Bigtable %s was closed before credentials were supplied.", owner);
        this.credentials = credentials;
    }

    /**
     * Takes the client metrics the owning component registered, or {@code null} to export nothing
     * to Flink. The owner supplies them before first use, and keeps them: this holder does not
     * close them.
     *
     * @throws IllegalStateException if the holder is already closed
     */
    public synchronized void useClientMetrics(@Nullable ClientMetrics clientMetrics) {
        Preconditions.checkState(
                !closed, "The Bigtable %s was closed before client metrics were supplied.", owner);
        this.clientMetrics = clientMetrics;
    }

    /**
     * Takes the OpenTelemetry instance the owning component resolved, or {@code null} to record no
     * spans. The owner supplies it before first use; this holder never closes it.
     *
     * @throws IllegalStateException if the holder is already closed
     */
    public synchronized void useOpenTelemetry(@Nullable OpenTelemetry openTelemetry) {
        Preconditions.checkState(
                !closed,
                "The Bigtable %s was closed before its OpenTelemetry instance was supplied.",
                owner);
        this.openTelemetry = openTelemetry;
    }

    /**
     * Closes the client if one was built and releases its event-loop lease, clears credentials, and
     * refuses later use.
     */
    public void close() throws IOException {
        GrpcEventLoops.LeasedClient<BigtableDataClient> toClose;
        synchronized (this) {
            closed = true;
            toClose = client;
            client = null;
            credentials = null;
            clientMetrics = null;
            openTelemetry = null;
        }
        if (toClose != null) {
            toClose.close();
        }
    }

    /** Creates a data client, on the event-loop group, from settings prepared by this holder. */
    @FunctionalInterface
    interface DataClientCreator {

        GrpcEventLoops.LeasedClient<BigtableDataClient> create(
                BigtableDataSettings.Builder settings) throws IOException;
    }
}
