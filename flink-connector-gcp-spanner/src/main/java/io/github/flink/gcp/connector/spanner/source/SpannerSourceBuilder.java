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

import org.apache.flink.annotation.Public;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.util.Preconditions;

import com.google.cloud.spanner.PartitionOptions;
import com.google.cloud.spanner.TimestampBound;
import com.google.spanner.v1.DirectedReadOptions;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.DirectedReadOptionsChecks;
import io.github.flink.gcp.connector.spanner.SpannerClients;
import io.github.flink.gcp.connector.spanner.SpannerRpcPriority;
import io.github.flink.gcp.connector.spanner.SpannerTracing;
import io.github.flink.gcp.connector.spanner.source.batch.BatchReadSplit;
import io.github.flink.gcp.connector.spanner.source.batch.SpannerBatchReadEnumeratorState;
import io.github.flink.gcp.connector.spanner.source.batch.SpannerBatchReadSource;
import io.github.flink.gcp.connector.spanner.source.batch.enumerator.DefaultPartitionPlannerFactory;
import io.github.flink.gcp.connector.spanner.source.batch.enumerator.PartitionPlannerFactory;
import io.github.flink.gcp.connector.spanner.source.batch.reader.BatchClientStructStreamOpener;
import io.github.flink.gcp.connector.spanner.source.batch.reader.StructStreamOpener;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerStructDeserializationSchema;

import javax.annotation.Nullable;

/**
 * Builds a {@link SpannerSource}.
 *
 * <p>Everything is validated at {@link #build()} or at the setter that took it, so a configuration
 * mistake fails where the job is assembled rather than on a JobManager once the read is planned.
 *
 * @param <T> the record type produced
 */
@Public
public class SpannerSourceBuilder<T> {

    /** The default maximum rows one fetch hands to the task thread. */
    public static final int DEFAULT_MAX_ROWS_PER_FETCH = 1000;

    /** The default target maximum decoded input bytes one fetch hands to the task thread. */
    public static final long DEFAULT_MAX_BYTES_PER_FETCH = 12L * 1024 * 1024;

    private @Nullable DatabaseDestination database;
    private @Nullable SpannerReadOperation readOperation;
    private @Nullable SpannerStructDeserializationSchema<T> deserializer;
    private TimestampBound timestampBound = TimestampBound.strong();
    private @Nullable Long maxPartitions;
    private @Nullable Long partitionSizeBytes;
    private boolean dataBoostEnabled;
    private @Nullable SpannerRpcPriority rpcPriority;
    private @Nullable DirectedReadOptions directedReadOptions;
    private @Nullable String serviceAccountKeyFile;
    private @Nullable ServiceEndpoint endpoint;
    private @Nullable EmulatorEndpoint emulatorEndpoint;
    private @Nullable PartitionPlannerFactory plannerFactory;
    private @Nullable StructStreamOpener opener;
    private int maxRowsPerFetch = DEFAULT_MAX_ROWS_PER_FETCH;
    private long maxBytesPerFetch = DEFAULT_MAX_BYTES_PER_FETCH;
    private boolean exportClientMetricsToFlink =
            SpannerClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK;
    private boolean exportClientMetricsToCloudMonitoring =
            SpannerClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_CLOUD_MONITORING;
    @Nullable private OpenTelemetrySupplier openTelemetrySupplier;

    SpannerSourceBuilder() {}

    /**
     * Sets the database to read. Required.
     *
     * @param database the database
     * @return this builder
     */
    public SpannerSourceBuilder<T> database(DatabaseDestination database) {
        this.database = Preconditions.checkNotNull(database, "database must not be null");
        return this;
    }

    /**
     * Sets what to read: a query, or a table with its columns and key set. Required.
     *
     * @param readOperation the read operation
     * @return this builder
     */
    public SpannerSourceBuilder<T> readOperation(SpannerReadOperation readOperation) {
        this.readOperation =
                Preconditions.checkNotNull(readOperation, "readOperation must not be null");
        return this;
    }

    /**
     * Sets the deserializer turning rows into records. Required.
     *
     * @param deserializer the deserializer
     * @return this builder
     */
    public SpannerSourceBuilder<T> deserializer(
            SpannerStructDeserializationSchema<T> deserializer) {
        this.deserializer =
                Preconditions.checkNotNull(deserializer, "deserializer must not be null");
        return this;
    }

    /**
     * Sets the snapshot to read at. Optional; the default is {@link TimestampBound#strong()}, the
     * latest committed data.
     *
     * <p>Only {@code strong()}, {@code ofReadTimestamp} and {@code ofExactStaleness} can bound a
     * batch read. The other two modes are refused here rather than on a JobManager: Spanner
     * restricts them to single-use transactions, and a batch read is by construction a multi-use
     * one — every partition rejoins the same transaction.
     *
     * <p>A stale read is cheaper for the service to serve and can be answered by any replica; a
     * strong one may have to reach the leader. Nothing about the source changes either way — every
     * partition is read at the one timestamp the plan fixed.
     *
     * @param timestampBound the bound
     * @return this builder
     * @throws IllegalArgumentException if the bound is one a batch read cannot take
     */
    public SpannerSourceBuilder<T> timestampBound(TimestampBound timestampBound) {
        Preconditions.checkNotNull(timestampBound, "timestampBound must not be null");
        TimestampBound.Mode mode = timestampBound.getMode();
        Preconditions.checkArgument(
                mode != TimestampBound.Mode.MAX_STALENESS
                        && mode != TimestampBound.Mode.MIN_READ_TIMESTAMP,
                "The timestamp bound mode %s cannot bound a batch read: Spanner allows it only on"
                        + " a single-use transaction, and every partition of a batch read rejoins"
                        + " one shared transaction. Use strong(), ofReadTimestamp(...) or"
                        + " ofExactStaleness(...).",
                mode);
        this.timestampBound = timestampBound;
        return this;
    }

    /**
     * Hints how many partitions the read should be divided into. Optional; unset leaves the choice
     * entirely to the service.
     *
     * <p>A hint, and Spanner documents it as one: it may return more or fewer. Setting it to the
     * job's parallelism is the reasonable thing to ask for, not something to rely on having got.
     *
     * @param maxPartitions the desired maximum number of partitions
     * @return this builder
     * @throws IllegalArgumentException if the value is not positive
     */
    public SpannerSourceBuilder<T> maxPartitions(long maxPartitions) {
        Preconditions.checkArgument(
                maxPartitions > 0, "maxPartitions must be positive, but was %s", maxPartitions);
        this.maxPartitions = maxPartitions;
        return this;
    }

    /**
     * Hints how much data each partition should cover. Optional; unset leaves the choice entirely
     * to the service.
     *
     * <p>A hint, like {@link #maxPartitions(long)}, and the two are asked for together at the
     * discretion rather than combined by this connector.
     *
     * @param partitionSizeBytes the desired size of one partition, in bytes
     * @return this builder
     * @throws IllegalArgumentException if the value is not positive
     */
    public SpannerSourceBuilder<T> partitionSizeBytes(long partitionSizeBytes) {
        Preconditions.checkArgument(
                partitionSizeBytes > 0,
                "partitionSizeBytes must be positive, but was %s",
                partitionSizeBytes);
        this.partitionSizeBytes = partitionSizeBytes;
        return this;
    }

    /**
     * Runs the read on Data Boost's independent compute. Optional; off by default.
     *
     * <p>Data Boost serves a partitioned read from compute that is not the instance's, so a large
     * scan does not contend with the workload the instance is serving. Three things come with it:
     * the caller needs {@code spanner.databases.useDataBoost} on the database, the read is billed
     * separately, and its concurrency has a quota of its own — so {@code RESOURCE_EXHAUSTED} is a
     * shape a boosted read can meet that an ordinary one does not.
     *
     * @param dataBoostEnabled whether to enable Data Boost
     * @return this builder
     */
    public SpannerSourceBuilder<T> dataBoostEnabled(boolean dataBoostEnabled) {
        this.dataBoostEnabled = dataBoostEnabled;
        return this;
    }

    /**
     * Sets the priority Spanner schedules the reads at. Optional; unset leaves the service's own
     * handling in place, which is the same as {@code HIGH}.
     *
     * <p>{@code LOW} is what a backfill of a large table wants: Spanner sheds low-priority work
     * first when an instance is at capacity, so the read yields to the traffic the instance is
     * serving rather than competing with it. {@code MEDIUM} is a step down from the default rather
     * than a restatement of it, since Spanner treats an unspecified priority as {@code HIGH}.
     *
     * <p>The priority applies to the reads that move the rows, which is where a job's load on the
     * instance actually is. It does not apply to the one call that plans the partitions.
     *
     * <p>Not a substitute for {@link #dataBoostEnabled(boolean)}: a low-priority read still runs on
     * the instance's own compute and still competes for it, while Data Boost does not use it at
     * all. Lowering the priority costs nothing extra; Data Boost is billed separately.
     *
     * @param rpcPriority the priority
     * @return this builder
     */
    public SpannerSourceBuilder<T> rpcPriority(SpannerRpcPriority rpcPriority) {
        this.rpcPriority = Preconditions.checkNotNull(rpcPriority, "rpcPriority must not be null");
        return this;
    }

    /**
     * Routes the source's reads to chosen replicas or regions. Optional; unset leaves the routing
     * to Spanner.
     *
     * <p>Directed reads keep a large read off the replicas that serve a database's transactional
     * work, or send it to the region the job runs in. They need a dual-region or multi-region
     * instance configuration, or a regional one with read-only replicas. {@code includeReplicas}
     * lists the replicas to try, in order, and {@code excludeReplicas} the ones never to use.
     *
     * <p>When every included replica is unavailable, Spanner serves the read from another replica,
     * unless {@code autoFailoverDisabled} is set, in which case the read waits for an included
     * replica and fails if none returns in time, which fails the job. A location or replica type
     * the database's instance configuration does not have is not rejected, even with {@code
     * autoFailoverDisabled}: Spanner serves the read from another replica without an error, which
     * the connector cannot detect, so check each region against the instance configuration.
     *
     * <p>The options apply to every read the enumerator and the readers make: the reads that move
     * the rows, and the queries a Table API scan resolves its index or key order through. They do
     * not apply to the call that plans the partitions, which has no field for them. They are the
     * clients' default rather than part of each partition, so a job restored from a checkpoint or
     * savepoint reads its remaining partitions by the options it is restored with.
     *
     * <p>Spanner accepts the options on a partition's read, with or without {@link
     * #dataBoostEnabled(boolean)}; the connector's documentation says what has been measured of
     * where it serves one.
     *
     * @param directedReadOptions the replicas or regions to read from
     * @return this builder
     * @throws IllegalArgumentException if the options select no replica: neither list is set, or
     *     the set one is empty
     */
    public SpannerSourceBuilder<T> directedReadOptions(DirectedReadOptions directedReadOptions) {
        this.directedReadOptions =
                DirectedReadOptionsChecks.checkRoutes(directedReadOptions, "directedReadOptions");
        return this;
    }

    /**
     * Authenticates the source with the service-account JSON key at the given path instead of
     * application-default credentials. The JobManager reads the file when it creates or restores
     * the enumerator, and each TaskManager reads it when it creates a reader. Every eligible
     * process must therefore see the same path. Optional; when unset the real-service path uses
     * application-default credentials.
     *
     * <p>Service-account keys are long-lived secrets. Prefer an attached service account or
     * Workload Identity where the deployment supports one. This setting cannot be combined with
     * {@link #emulatorEndpoint(String)}, whose plaintext channel carries no credentials.
     *
     * @param serviceAccountKeyFile the service-account JSON key-file path
     * @return this builder
     */
    public SpannerSourceBuilder<T> serviceAccountKeyFile(String serviceAccountKeyFile) {
        String checked =
                Preconditions.checkNotNull(
                        serviceAccountKeyFile, "serviceAccountKeyFile must not be null");
        Preconditions.checkArgument(!checked.isBlank(), "serviceAccountKeyFile must not be blank");
        this.serviceAccountKeyFile = checked;
        return this;
    }

    /**
     * Sends the source's calls to the given Spanner endpoint instead of the default {@code
     * spanner.googleapis.com}, over TLS with the source's credentials: a regional endpoint such as
     * {@code spanner.us-central1.rep.googleapis.com}, or a Private Service Connect endpoint.
     * Optional. Every client the source opens follows it: the planner on the JobManager and the
     * readers on the TaskManagers.
     *
     * <p>The endpoint is written as {@code host}, {@code host:port}, {@code https://host} or {@code
     * https://host:port}, with an IPv6 address in brackets; a value without a port takes 443. This
     * setting cannot be combined with {@link #emulatorEndpoint(String)}.
     *
     * @param endpoint the endpoint
     * @return this builder
     * @throws IllegalArgumentException if the endpoint has none of those forms, uses another
     *     scheme, or its port is not in 1..65535
     */
    public SpannerSourceBuilder<T> endpoint(String endpoint) {
        this.endpoint = ServiceEndpoint.parse(endpoint, "endpoint");
        return this;
    }

    /**
     * Points the source at an emulator, over a plaintext channel with no credentials. Never
     * production.
     *
     * <p>This setting cannot be combined with {@link #endpoint(String)}.
     *
     * @param emulatorEndpoint the emulator endpoint as {@code host:port}
     * @return this builder
     * @throws IllegalArgumentException if the endpoint is not {@code host:port} with a port in
     *     1..65535
     */
    public SpannerSourceBuilder<T> emulatorEndpoint(String emulatorEndpoint) {
        this.emulatorEndpoint = EmulatorEndpoint.parse(emulatorEndpoint, "emulatorEndpoint");
        return this;
    }

    /**
     * Replaces the factory the source mints the enumerator's planner from. For tests that must not
     * reach a service.
     */
    @VisibleForTesting
    SpannerSourceBuilder<T> plannerFactory(PartitionPlannerFactory plannerFactory) {
        this.plannerFactory = plannerFactory;
        return this;
    }

    /** Replaces the opener the readers read through. For tests that must not reach a service. */
    @VisibleForTesting
    SpannerSourceBuilder<T> opener(StructStreamOpener opener) {
        this.opener = opener;
        return this;
    }

    /**
     * Sets the maximum input rows one fetch hands to Flink's element queue. Optional; defaults to
     * {@value #DEFAULT_MAX_ROWS_PER_FETCH}.
     *
     * <p>The fetch returns when either this row limit or {@link #maxBytesPerFetch(long)} is
     * reached. Lower values can reduce the source reader's queued memory and the delay before a
     * checkpoint or cancellation can be observed, at the cost of more fetch hand-offs. This is a
     * TaskManager hand-off bound, not a hint for how Spanner plans read partitions.
     *
     * @param maxRowsPerFetch the positive maximum number of rows per fetch
     * @return this builder
     * @throws IllegalArgumentException if the value is not positive
     */
    public SpannerSourceBuilder<T> maxRowsPerFetch(int maxRowsPerFetch) {
        Preconditions.checkArgument(
                maxRowsPerFetch > 0, "maxRowsPerFetch must be positive: %s", maxRowsPerFetch);
        this.maxRowsPerFetch = maxRowsPerFetch;
        return this;
    }

    /**
     * Sets the target maximum decoded input bytes one fetch hands to Flink's element queue.
     * Optional; defaults to {@value #DEFAULT_MAX_BYTES_PER_FETCH} bytes.
     *
     * <p>The estimate counts logical field content rather than JVM object overhead. A fetch stops
     * before a row would take a non-empty batch over the target, while one oversized row is handed
     * over alone so the source always makes progress. Lower values can reduce the source reader's
     * queued memory for multi-row batches, while higher values can reduce fetch hand-offs for wide
     * rows. This is a TaskManager hand-off bound, not a Spanner transport or partition-planning
     * setting.
     *
     * @param maxBytesPerFetch the positive target maximum estimated bytes per fetch
     * @return this builder
     * @throws IllegalArgumentException if the value is not positive
     */
    public SpannerSourceBuilder<T> maxBytesPerFetch(long maxBytesPerFetch) {
        Preconditions.checkArgument(
                maxBytesPerFetch > 0, "maxBytesPerFetch must be positive: %s", maxBytesPerFetch);
        this.maxBytesPerFetch = maxBytesPerFetch;
        return this;
    }

    /**
     * Exports the Spanner client's own metrics through Flink's metric system, so that every
     * configured Flink metric reporter sees them. Optional; off by default.
     *
     * <p>The split enumerator and each reader register them under their own metric group as {@code
     * rpcMethod.METHOD.leaf}, for the RPC methods their clients call: per method, the client's
     * operation and attempt counts and latencies, and per attempt the Google front end's and the
     * Spanner API front end's timing and the attempts that arrived without it. Latencies are
     * reported as a count and a millisecond sum, so a backend divides their rates for the mean over
     * any window; no percentile is reported. Against an emulator the client records nothing, so the
     * series stay at zero.
     *
     * <p>This does not stop the client's built-in export of the same metrics to Cloud Monitoring;
     * {@link #exportClientMetricsToCloudMonitoring(boolean)} does.
     *
     * @param exportClientMetricsToFlink whether to export the client's metrics to Flink
     * @return this builder
     */
    public SpannerSourceBuilder<T> exportClientMetricsToFlink(boolean exportClientMetricsToFlink) {
        this.exportClientMetricsToFlink = exportClientMetricsToFlink;
        return this;
    }

    /**
     * Sets whether the Spanner clients of the split enumerator and the readers take part in the
     * client's built-in export of client-side metrics to Cloud Monitoring. Optional; on by default,
     * unless the {@code SPANNER_DISABLE_BUILTIN_METRICS} environment variable turns the export off.
     *
     * <p>Each client that takes part exports through an exporter of its own, which closing the
     * client stops after a final export, waiting at most ten seconds for it. Off, this source's
     * clients take no part in the export. It is independent of {@link
     * #exportClientMetricsToFlink(boolean)}, which neither needs nor stops this export.
     *
     * @param exportClientMetricsToCloudMonitoring whether the clients export to Cloud Monitoring
     * @return this builder
     */
    public SpannerSourceBuilder<T> exportClientMetricsToCloudMonitoring(
            boolean exportClientMetricsToCloudMonitoring) {
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
        return this;
    }

    /**
     * Enables OpenTelemetry tracing of the Spanner client's calls, recording into the global
     * OpenTelemetry instance of each TaskManager; see {@link
     * #enableOpenTelemetryTracing(OpenTelemetrySupplier)}.
     *
     * @return this builder
     */
    public SpannerSourceBuilder<T> enableOpenTelemetryTracing() {
        return enableOpenTelemetryTracing(OpenTelemetrySupplier.global());
    }

    /**
     * Enables OpenTelemetry tracing of the Spanner client's calls, recording into the instance the
     * supplier returns. Optional; when unset the connector hands its client the no-op instance, so
     * the client records into no OpenTelemetry instance of the application and does not read the
     * global one.
     *
     * <p>Each reader calls the supplier once, on the TaskManager, and fails to start if the
     * instance it returns has a no-op tracer provider. Planning on the JobManager is not traced and
     * never calls it.
     *
     * <p>The client library sends its spans to OpenCensus or to OpenTelemetry, a choice it makes
     * once per class loader. The connector chooses OpenTelemetry before it builds a client, but
     * cannot undo a choice of OpenCensus, which other code makes by building {@code SpannerOptions}
     * first. Each reader then fails to start without calling the supplier; have that code call
     * {@code SpannerOptions.enableOpenTelemetryTraces()} first.
     *
     * @param openTelemetrySupplier supplies the instance the client records into
     * @return this builder
     */
    public SpannerSourceBuilder<T> enableOpenTelemetryTracing(
            OpenTelemetrySupplier openTelemetrySupplier) {
        this.openTelemetrySupplier =
                Preconditions.checkNotNull(
                        openTelemetrySupplier, "openTelemetrySupplier must not be null");
        return this;
    }

    /**
     * Builds the source.
     *
     * @return the source
     * @throws IllegalStateException if a required option was not set, or if a service-account key
     *     file or an endpoint was combined with an emulator endpoint, or if tracing is enabled in
     *     the {@code flink-sql-connector-gcp-spanner} jar
     */
    public Source<T, BatchReadSplit, SpannerBatchReadEnumeratorState> build() {
        Preconditions.checkState(database != null, "A database is required: set database(...).");
        Preconditions.checkState(
                readOperation != null, "A read operation is required: set readOperation(...).");
        Preconditions.checkState(
                deserializer != null, "A deserializer is required: set deserializer(...).");
        Preconditions.checkState(
                endpoint == null || emulatorEndpoint == null,
                "endpoint(...) cannot be combined with emulatorEndpoint(...): the first reaches the"
                        + " service over TLS with credentials, the second an emulator over plaintext"
                        + " without them. Remove one of the two settings.");
        Preconditions.checkState(
                serviceAccountKeyFile == null || emulatorEndpoint == null,
                "serviceAccountKeyFile(...) cannot be combined with emulatorEndpoint(...): an"
                        + " emulator uses a plaintext channel with no credentials. Remove one of"
                        + " the two settings.");
        SpannerTracing.checkAvailable(openTelemetrySupplier);
        ClientEndpoint clientEndpoint = ClientEndpoint.of(endpoint, emulatorEndpoint);
        return new SpannerBatchReadSource<>(
                new SpannerSourceConfig<>(
                        database,
                        readOperation,
                        deserializer,
                        timestampBound,
                        partitionOptions(),
                        dataBoostEnabled,
                        rpcPriority,
                        serviceAccountKeyFile,
                        plannerFactory != null
                                ? plannerFactory
                                : new DefaultPartitionPlannerFactory(
                                        database,
                                        clientEndpoint,
                                        exportClientMetricsToCloudMonitoring,
                                        directedReadOptions),
                        opener != null
                                ? opener
                                : new BatchClientStructStreamOpener(
                                        database,
                                        clientEndpoint,
                                        exportClientMetricsToCloudMonitoring,
                                        directedReadOptions),
                        maxRowsPerFetch,
                        maxBytesPerFetch,
                        exportClientMetricsToFlink,
                        openTelemetrySupplier));
    }

    /**
     * Assembles the partition hints.
     *
     * <p>A hint that was not set is not passed at all. The client's builder rejects a non-positive
     * value, and its default instance leaves both fields at zero, which is the wire form for "no
     * preference" — so passing a zero explicitly would say the same thing in a way the next reader
     * of this code would have to check.
     */
    private PartitionOptions partitionOptions() {
        if (maxPartitions == null && partitionSizeBytes == null) {
            return PartitionOptions.getDefaultInstance();
        }
        PartitionOptions.Builder options = PartitionOptions.newBuilder();
        if (maxPartitions != null) {
            options.setMaxPartitions(maxPartitions);
        }
        if (partitionSizeBytes != null) {
            options.setPartitionSizeBytes(partitionSizeBytes);
        }
        return options.build();
    }
}
