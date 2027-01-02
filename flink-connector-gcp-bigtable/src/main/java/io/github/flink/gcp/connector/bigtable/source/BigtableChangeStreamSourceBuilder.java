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

package io.github.flink.gcp.connector.bigtable.source;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.options.OptionChecks;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigtable.BigtableDataClients;
import io.github.flink.gcp.connector.bigtable.BigtableEndpoints;
import io.github.flink.gcp.connector.bigtable.BigtableTracing;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutationFilter;
import io.github.flink.gcp.connector.bigtable.source.changestream.debezium.DebeziumMutationDeserializationSchema;
import io.github.flink.gcp.connector.bigtable.source.changestream.debezium.DebeziumSelectedCellDeserializationSchema;
import io.github.flink.gcp.connector.bigtable.source.changestream.enumerator.ChangeStreamCoordinatorClientFactory;
import io.github.flink.gcp.connector.bigtable.source.changestream.enumerator.DefaultChangeStreamCoordinatorClientFactory;
import io.github.flink.gcp.connector.bigtable.source.changestream.reader.ChangeStreamOpener;
import io.github.flink.gcp.connector.bigtable.source.changestream.reader.ChangeStreamRestoreResolver;
import io.github.flink.gcp.connector.bigtable.source.changestream.reader.DataClientChangeStreamOpener;
import io.github.flink.gcp.connector.bigtable.source.changestream.reader.DefaultChangeStreamRestoreResolver;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamSourceDescription;

import javax.annotation.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Builds a {@link BigtableChangeStreamSource}.
 *
 * @param <T> the record type produced
 */
@PublicEvolving
public final class BigtableChangeStreamSourceBuilder<T> {

    /** Default maximum number of open partition streams in one source subtask. */
    public static final int DEFAULT_MAX_CONCURRENT_STREAMS_PER_SUBTASK = 2;

    private static final Duration DEFAULT_FIRST_CHECKPOINT_TIMEOUT = Duration.ofMinutes(10);

    private static final PartitionHandoff DEFAULT_PARTITION_HANDOFF =
            PartitionHandoff.AFTER_CHECKPOINT;

    @Nullable private TableDestination table;
    @Nullable private BigtableChangeStreamDeserializationSchema<T> deserializer;
    @Nullable private String appProfileId;
    @Nullable private String serviceAccountKeyFile;
    @Nullable private ServiceEndpoint endpoint;
    @Nullable private ServiceEndpoint adminEndpoint;
    private StartPosition startPosition = StartPosition.latest();
    @Nullable private StartPosition resumeFallback;
    @Nullable private Instant boundedTimestamp;
    private int maxConcurrentStreamsPerSubtask = DEFAULT_MAX_CONCURRENT_STREAMS_PER_SUBTASK;
    private Duration firstCheckpointTimeout = DEFAULT_FIRST_CHECKPOINT_TIMEOUT;
    private PartitionHandoff partitionHandoff = DEFAULT_PARTITION_HANDOFF;
    private List<Pattern> familyIncludeList = Collections.emptyList();
    private List<Pattern> familyExcludeList = Collections.emptyList();
    private List<Pattern> qualifierIncludeList = Collections.emptyList();
    private List<Pattern> qualifierExcludeList = Collections.emptyList();
    private boolean skipMessagesWithoutChange;
    @Nullable private ChangeStreamOpener opener;
    @Nullable private ChangeStreamRestoreResolver restoreResolver;
    @Nullable private ChangeStreamCoordinatorClientFactory coordinatorClientFactory;
    @Nullable private OpenTelemetrySupplier openTelemetrySupplier;
    private boolean exportClientMetricsToFlink =
            BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK;
    private boolean exportClientMetricsToCloudMonitoring =
            BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_CLOUD_MONITORING;

    BigtableChangeStreamSourceBuilder() {}

    /**
     * Sets the table whose change stream is read. Required.
     *
     * @param table the table
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> table(TableDestination table) {
        this.table = Preconditions.checkNotNull(table, "table must not be null");
        return this;
    }

    /**
     * Sets the deserializer that turns each change-stream mutation into user records. Required.
     *
     * <p>{@link #build()} runs the deserializer that {@link
     * BigtableChangeStreamDeserializationSchema#forSource(BigtableChangeStreamSourceDescription)}
     * returns for this builder's table, application profile and entry filters. A {@link
     * DebeziumMutationDeserializationSchema} or {@link DebeziumSelectedCellDeserializationSchema}
     * returns a copy that reports the table and profile in its {@code source} row, and the
     * selected-cell one refuses family and qualifier filters. A deserializer that wraps one of them
     * must forward that call, or the wrapped schema fails when it is opened.
     *
     * @param deserializer the deserializer
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> deserializer(
            BigtableChangeStreamDeserializationSchema<T> deserializer) {
        this.deserializer =
                Preconditions.checkNotNull(deserializer, "deserializer must not be null");
        return this;
    }

    /**
     * Sets the application profile the change stream is read through. Required, and the profile
     * must route to a single cluster; the source rejects a visibly multi-cluster profile before
     * reading.
     *
     * @param appProfileId the application profile id
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> appProfileId(String appProfileId) {
        Preconditions.checkNotNull(appProfileId, "appProfileId must not be null");
        Preconditions.checkArgument(!appProfileId.isBlank(), "appProfileId must not be blank");
        this.appProfileId = appProfileId;
        return this;
    }

    /**
     * Authenticates Change Streams with the service-account JSON key at the given path instead of
     * application-default credentials. The JobManager reads it when a fresh or restored coordinator
     * starts. Each TaskManager reads it when its reader is created, before any partition is
     * assigned to it. Every eligible process must therefore see the same path.
     *
     * <p>Service-account keys are long-lived secrets. Prefer an attached service account or
     * Workload Identity where the deployment supports one.
     *
     * @param serviceAccountKeyFile the service-account JSON key-file path
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> serviceAccountKeyFile(
            String serviceAccountKeyFile) {
        String checked =
                Preconditions.checkNotNull(
                        serviceAccountKeyFile, "serviceAccountKeyFile must not be null");
        Preconditions.checkArgument(!checked.isBlank(), "serviceAccountKeyFile must not be blank");
        this.serviceAccountKeyFile = checked;
        return this;
    }

    /**
     * Sends the source's Data API calls, the readers' change streams and the coordinator's
     * partition listing, to the given endpoint instead of the default {@code
     * bigtable.googleapis.com}, over TLS with the source's credentials: a regional endpoint such as
     * {@code bigtable.us-central1.rep.googleapis.com}, or a Private Service Connect endpoint.
     * Optional; when unset they go to the default endpoint. A regional endpoint serves only an
     * application profile that routes to a cluster in its region.
     *
     * <p>The source also calls the Admin API, to check the application profile and to read the
     * table's change stream retention, so this setting requires {@link #adminEndpoint(String)} and
     * is refused without it in {@link #build()}. Google offers regional endpoints for the Data API
     * only, so beside a regional endpoint the admin endpoint is the global {@code
     * bigtableadmin.googleapis.com}, written out.
     *
     * <p>The endpoint is written as {@code host}, {@code host:port}, {@code https://host} or {@code
     * https://host:port}, with an IPv6 address in brackets; a value without a port takes 443.
     *
     * @param endpoint the Data API endpoint
     * @return this builder
     * @throws IllegalArgumentException if the endpoint has none of those forms, uses another
     *     scheme, or its port is not in 1..65535
     */
    public BigtableChangeStreamSourceBuilder<T> endpoint(String endpoint) {
        this.endpoint = ServiceEndpoint.parse(endpoint, "endpoint");
        return this;
    }

    /**
     * Sends the source's Admin API calls, the application profile check and the change stream
     * retention read, to the given endpoint instead of the default {@code
     * bigtableadmin.googleapis.com}, over TLS with the source's credentials: a Private Service
     * Connect endpoint, or the global host written out beside a regional {@link #endpoint(String)}.
     * Required with {@link #endpoint(String)}, and refused without it, in {@link #build()}; written
     * in the forms that method takes.
     *
     * @param adminEndpoint the Admin API endpoint
     * @return this builder
     * @throws IllegalArgumentException if the endpoint has none of the accepted forms, uses another
     *     scheme, or its port is not in 1..65535
     */
    public BigtableChangeStreamSourceBuilder<T> adminEndpoint(String adminEndpoint) {
        this.adminEndpoint = ServiceEndpoint.parse(adminEndpoint, "adminEndpoint");
        return this;
    }

    /**
     * Exports the Bigtable client's own metrics through Flink's metric system, so that every
     * configured Flink metric reporter sees them. Optional; off by default.
     *
     * <p>Each reader registers them under its metric group as {@code rpcMethod.ReadChangeStream.*},
     * and the enumerator, which discovers the stream's partitions, as {@code
     * rpcMethod.GenerateInitialChangeStreamPartitions.*}: the client's operation and attempt counts
     * and latencies, its retries, its connectivity errors, and its server, first-response and
     * application time. Latencies are reported as a count and a millisecond sum; no percentile is
     * reported. A {@code ReadChangeStream} operation is one partition's stream, so it ends, and
     * counts, only when that stream closes.
     *
     * <p>This does not stop the client's built-in export of the same metrics to Cloud Monitoring;
     * {@link #exportClientMetricsToCloudMonitoring(boolean)} does.
     *
     * @param exportClientMetricsToFlink whether to export the client's metrics to Flink
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> exportClientMetricsToFlink(
            boolean exportClientMetricsToFlink) {
        this.exportClientMetricsToFlink = exportClientMetricsToFlink;
        return this;
    }

    /**
     * Sets whether the readers' Bigtable data clients keep exporting their built-in client-side
     * metrics to Cloud Monitoring. Optional; on by default.
     *
     * <p>The enumerator's data client never exports, whatever this says: it is opened for each
     * partition listing on the JobManager, including the reconciliation scan every ten seconds,
     * where the export's own channel would run on gRPC's event-loop group rather than the
     * connector's and each client would report under a client id of its own (ADR-0208).
     *
     * <p>Off, the client creates no Cloud Monitoring exporter at all. Besides the export, that
     * removes the exporter's platform detection when a client closes: off Google Cloud, where
     * nothing answers on the metadata server's address, each close otherwise waits for that
     * connection attempt to time out. It is independent of {@link
     * #exportClientMetricsToFlink(boolean)}, which neither needs nor stops this export.
     *
     * @param exportClientMetricsToCloudMonitoring whether the client exports to Cloud Monitoring
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> exportClientMetricsToCloudMonitoring(
            boolean exportClientMetricsToCloudMonitoring) {
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
        return this;
    }

    /**
     * Enables OpenTelemetry tracing of the readers' Bigtable data client calls, recording into the
     * global OpenTelemetry instance of each TaskManager; see {@link
     * #enableOpenTelemetryTracing(OpenTelemetrySupplier)}.
     *
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> enableOpenTelemetryTracing() {
        return enableOpenTelemetryTracing(OpenTelemetrySupplier.global());
    }

    /**
     * Enables OpenTelemetry tracing of the readers' Bigtable data client calls, recording into the
     * instance the supplier returns. Optional; when unset the client records no spans.
     *
     * <p>The client records a span for each operation and one for each attempt of it, a retry
     * included, for every {@code ReadChangeStream} stream a reader opens; a span ends when its
     * stream does. Partition discovery is not traced: the enumerator runs on the JobManager, where
     * the instance the job configures for its TaskManagers need not exist. Admin API calls are not
     * traced either.
     *
     * <p>The names and attributes of the spans are the client library's, which can change them in
     * any release. A failure of the instance, such as an exception a {@code SpanProcessor} throws,
     * is logged and does not fail the client's calls.
     *
     * <p>Each reader calls the supplier once, on the TaskManager, and fails to start if the
     * instance it returns has a no-op tracer provider. The enumerator never calls it.
     *
     * @param openTelemetrySupplier supplies the instance the client records into
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> enableOpenTelemetryTracing(
            OpenTelemetrySupplier openTelemetrySupplier) {
        this.openTelemetrySupplier =
                Preconditions.checkNotNull(
                        openTelemetrySupplier, "openTelemetrySupplier must not be null");
        return this;
    }

    /**
     * Sets where a fresh run starts reading the stream. Optional; defaults to {@link
     * StartPosition#latest()}. A restored run resumes from its checkpointed positions instead;
     * {@link #resumeFallback(StartPosition)} governs a restored position that has expired.
     *
     * @param startPosition the start position
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> startPosition(StartPosition startPosition) {
        this.startPosition =
                Preconditions.checkNotNull(startPosition, "startPosition must not be null");
        return this;
    }

    /**
     * Sets where a partition restarts when its restored position has fallen outside the table's
     * change-stream retention. Optional; unset means such a restore <em>fails</em> the job rather
     * than advancing over records that can no longer be read.
     *
     * <p>It applies per partition, not to the whole restore: only the partitions whose checkpointed
     * position expired restart from here, while the others resume from their continuation tokens.
     * Setting it is a decision to lose the unavailable interval of those partitions rather than to
     * stop, and a position older than the retained window is moved forward to the earliest readable
     * instant.
     *
     * @param resumeFallback the fallback start position
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> resumeFallback(StartPosition resumeFallback) {
        this.resumeFallback =
                Preconditions.checkNotNull(resumeFallback, "resumeFallback must not be null");
        return this;
    }

    /**
     * Makes the source bounded at a change-stream timestamp.
     *
     * @param boundedTimestamp the timestamp at which the source stops
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> boundedTimestamp(Instant boundedTimestamp) {
        this.boundedTimestamp =
                Preconditions.checkNotNull(boundedTimestamp, "boundedTimestamp must not be null");
        return this;
    }

    /**
     * Bounds the open {@code ReadChangeStream} RPCs in each source subtask. Source parallelism
     * multiplied by this value is the job's configured read capacity, not a Bigtable quota. The
     * default is {@value #DEFAULT_MAX_CONCURRENT_STREAMS_PER_SUBTASK}.
     *
     * @param maximum positive per-subtask stream limit
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> maxConcurrentStreamsPerSubtask(int maximum) {
        Preconditions.checkArgument(maximum > 0, "maxConcurrentStreamsPerSubtask must be positive");
        this.maxConcurrentStreamsPerSubtask = maximum;
        return this;
    }

    /**
     * Sets when a partition's successors start after it closes. Optional; defaults to {@link
     * PartitionHandoff#AFTER_CHECKPOINT}.
     *
     * <p>{@link PartitionHandoff#AFTER_CHECKPOINT} keeps one row key's changes in commit order at a
     * keyed operator or a sink when source parallelism is above 1, at the cost of delaying the
     * successors of each partition split or merge until the next checkpoint completes. {@link
     * PartitionHandoff#IMMEDIATE} starts them at once, for consumers that order each row key's
     * changes by their commit timestamp and tie breaker.
     *
     * @param partitionHandoff when a partition's successors start
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> partitionHandoff(
            PartitionHandoff partitionHandoff) {
        this.partitionHandoff =
                Preconditions.checkNotNull(partitionHandoff, "partitionHandoff must not be null");
        return this;
    }

    /**
     * Sets how long the source waits for a completed checkpoint before it logs a warning, makes
     * every close final at once and starts every held successor, until a checkpoint completes.
     * Optional; defaults to 10 min. {@link Duration#ZERO} waits however long that takes, so a job
     * without checkpointing then never starts a held successor.
     *
     * <p>Two waits use it. A partition's close is final only once a completed checkpoint covers it,
     * so that a region failover reads a partition that closed after the restored checkpoint again;
     * reading never waits for that, only the coordinator's record of the close does. And with
     * {@link PartitionHandoff#AFTER_CHECKPOINT} a partition's successors start only once its close
     * is final. A job without checkpointing never completes a checkpoint, so its closes would stay
     * pending and its successors held for good. The source cannot read the job's checkpoint
     * configuration, so it measures instead: once a close or a held successor has waited this long
     * with no checkpoint completed, every close is final at once, its successors start at once, and
     * a region failover does not read it again, until a checkpoint completes. A savepoint taken
     * while the job runs does not count, because Flink reports completion to the source only for a
     * checkpoint or a savepoint that stops the job. Raise this above the time a job's first
     * checkpoint takes to complete.
     *
     * @param firstCheckpointTimeout the wait, zero or from 1 ms to {@code
     *     Duration.ofNanos(Long.MAX_VALUE)}; zero waits indefinitely
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> firstCheckpointTimeout(
            Duration firstCheckpointTimeout) {
        Preconditions.checkNotNull(
                firstCheckpointTimeout, "firstCheckpointTimeout must not be null");
        Preconditions.checkArgument(
                !firstCheckpointTimeout.isNegative(),
                "firstCheckpointTimeout must not be negative, but was %s",
                firstCheckpointTimeout);
        // The coordinator checks the wait at most once a second, and a positive value under a
        // millisecond reads as "wait indefinitely" to anything that converts it to millis.
        OptionChecks.checkAtLeastOneMilliOrZero(firstCheckpointTimeout, "firstCheckpointTimeout");
        this.firstCheckpointTimeout =
                OptionChecks.checkExpressibleInNanos(
                        firstCheckpointTimeout, "firstCheckpointTimeout");
        return this;
    }

    /**
     * Includes entries whose column-family names fully match at least one Java regular expression.
     *
     * <p>An empty collection disables this filter. It is mutually exclusive with {@link
     * #familyExcludeList(Collection)}.
     *
     * @param patterns the family-name patterns
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> familyIncludeList(Collection<String> patterns) {
        this.familyIncludeList = compilePatterns(patterns, "familyIncludeList");
        return this;
    }

    /**
     * Excludes entries whose column-family names fully match at least one Java regular expression.
     *
     * <p>An empty collection disables this filter. It is mutually exclusive with {@link
     * #familyIncludeList(Collection)}.
     *
     * @param patterns the family-name patterns
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> familyExcludeList(Collection<String> patterns) {
        this.familyExcludeList = compilePatterns(patterns, "familyExcludeList");
        return this;
    }

    /**
     * Includes qualified columns that fully match at least one Java regular expression.
     *
     * <p>The matched identifier is {@code family:qualifierBase64}, where the qualifier is canonical
     * padded RFC 4648 standard Base64. An empty qualifier therefore produces {@code family:}.
     * Family-delete entries have no qualifier and are governed only by the family filter. An empty
     * collection disables this filter. It is mutually exclusive with {@link
     * #qualifierExcludeList(Collection)}.
     *
     * @param patterns the qualified-column patterns
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> qualifierIncludeList(Collection<String> patterns) {
        this.qualifierIncludeList = compilePatterns(patterns, "qualifierIncludeList");
        return this;
    }

    /**
     * Excludes qualified columns that fully match at least one Java regular expression.
     *
     * <p>The matched identifier uses the same {@code family:qualifierBase64} representation as
     * {@link #qualifierIncludeList(Collection)}. Family-delete entries have no qualifier and are
     * governed only by the family filter. An empty collection disables this filter. It is mutually
     * exclusive with {@link #qualifierIncludeList(Collection)}.
     *
     * @param patterns the qualified-column patterns
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> qualifierExcludeList(Collection<String> patterns) {
        this.qualifierExcludeList = compilePatterns(patterns, "qualifierExcludeList");
        return this;
    }

    /**
     * Skips a mutation when entry filtering removes every entry it reported.
     *
     * <p>The default is {@code false}, which delivers the mutation with an empty entry list so that
     * the atomic row mutation remains visible.
     *
     * @param skip whether to skip fully filtered mutations
     * @return this builder
     */
    public BigtableChangeStreamSourceBuilder<T> skipMessagesWithoutChange(boolean skip) {
        this.skipMessagesWithoutChange = skip;
        return this;
    }

    @VisibleForTesting
    BigtableChangeStreamSourceBuilder<T> opener(ChangeStreamOpener opener) {
        this.opener = opener;
        return this;
    }

    @VisibleForTesting
    BigtableChangeStreamSourceBuilder<T> restoreResolver(
            ChangeStreamRestoreResolver restoreResolver) {
        this.restoreResolver = restoreResolver;
        return this;
    }

    /**
     * Replaces the factory the source mints the enumerator's coordinator client from. For tests
     * that must not reach a service.
     */
    @VisibleForTesting
    BigtableChangeStreamSourceBuilder<T> coordinatorClientFactory(
            ChangeStreamCoordinatorClientFactory coordinatorClientFactory) {
        this.coordinatorClientFactory = coordinatorClientFactory;
        return this;
    }

    /**
     * Builds the source.
     *
     * @return the source
     * @throws IllegalStateException if a required option was not set, if both sides of a mutually
     *     exclusive filter pair were set, if the deserializer refuses this source, as a {@link
     *     DebeziumSelectedCellDeserializationSchema} refuses entry filters, or if OpenTelemetry
     *     tracing is enabled in the SQL connector jar, whose relocated OpenTelemetry API nothing
     *     outside the jar can supply
     */
    public BigtableChangeStreamSource<T> build() {
        Preconditions.checkState(table != null, "A table is required: set table(...).");
        Preconditions.checkState(
                deserializer != null, "A deserializer is required: set deserializer(...).");
        Preconditions.checkState(
                appProfileId != null, "An app profile is required: set appProfileId(...).");
        Preconditions.checkState(
                familyIncludeList.isEmpty() || familyExcludeList.isEmpty(),
                "familyIncludeList(...) and familyExcludeList(...) must not both be set.");
        Preconditions.checkState(
                qualifierIncludeList.isEmpty() || qualifierExcludeList.isEmpty(),
                "qualifierIncludeList(...) and qualifierExcludeList(...) must not both be set.");
        BigtableChangeStreamDeserializationSchema<T> sourceDeserializer =
                Preconditions.checkNotNull(
                        deserializer.forSource(
                                new BigtableChangeStreamSourceDescription(
                                        table,
                                        appProfileId,
                                        !familyIncludeList.isEmpty()
                                                || !familyExcludeList.isEmpty()
                                                || !qualifierIncludeList.isEmpty()
                                                || !qualifierExcludeList.isEmpty())),
                        "The deserializer's forSource(...) returned null");
        BigtableEndpoints.checkPaired(
                "The Change Streams source",
                "its application profile check and retention read",
                endpoint,
                adminEndpoint,
                null);
        ClientEndpoint dataEndpoint = ClientEndpoint.of(endpoint, null);
        ClientEndpoint adminClientEndpoint = ClientEndpoint.of(adminEndpoint, null);
        BigtableTracing.TRACING.checkAvailable(openTelemetrySupplier);
        return new BigtableChangeStreamSource<>(
                new BigtableChangeStreamSourceConfig<>(
                        table,
                        sourceDeserializer,
                        appProfileId,
                        serviceAccountKeyFile,
                        startPosition,
                        resumeFallback,
                        boundedTimestamp,
                        maxConcurrentStreamsPerSubtask,
                        new BigtableChangeStreamMutationFilter(
                                familyIncludeList,
                                familyExcludeList,
                                qualifierIncludeList,
                                qualifierExcludeList,
                                skipMessagesWithoutChange),
                        opener != null
                                ? opener
                                : new DataClientChangeStreamOpener(
                                        appProfileId,
                                        dataEndpoint,
                                        exportClientMetricsToCloudMonitoring),
                        restoreResolver != null
                                ? restoreResolver
                                : new DefaultChangeStreamRestoreResolver(
                                        table, appProfileId, dataEndpoint, adminClientEndpoint),
                        coordinatorClientFactory != null
                                ? coordinatorClientFactory
                                : new DefaultChangeStreamCoordinatorClientFactory(
                                        table,
                                        appProfileId,
                                        dataEndpoint,
                                        adminClientEndpoint,
                                        serviceAccountKeyFile),
                        exportClientMetricsToFlink,
                        firstCheckpointTimeout,
                        partitionHandoff,
                        openTelemetrySupplier));
    }

    private static List<Pattern> compilePatterns(Collection<String> patterns, String option) {
        Preconditions.checkNotNull(patterns, option + " must not be null");
        List<Pattern> compiled = new ArrayList<>(patterns.size());
        int index = 0;
        for (String pattern : patterns) {
            Preconditions.checkNotNull(pattern, option + " must not contain null");
            try {
                compiled.add(Pattern.compile(pattern));
            } catch (PatternSyntaxException e) {
                throw new IllegalArgumentException(
                        option
                                + " pattern at index "
                                + index
                                + " is invalid: "
                                + e.getDescription(),
                        e);
            }
            index++;
        }
        return Collections.unmodifiableList(compiled);
    }
}
