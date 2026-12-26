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
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.StringUtils;

import com.google.spanner.v1.DirectedReadOptions;
import io.github.flink.gcp.connector.base.options.OptionChecks;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.base.source.StartPositionResolver;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.DirectedReadOptionsChecks;
import io.github.flink.gcp.connector.spanner.SpannerClients;
import io.github.flink.gcp.connector.spanner.SpannerRpcPriority;
import io.github.flink.gcp.connector.spanner.SpannerTracing;
import io.github.flink.gcp.connector.spanner.source.changestream.SpannerChangeStreamRecordFilter;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.DefaultSpannerChangeStreamCoordinatorClientFactory;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.SpannerChangeStreamCoordinatorClientFactory;
import io.github.flink.gcp.connector.spanner.source.changestream.reader.DefaultSpannerChangeStreamQueryClientFactory;
import io.github.flink.gcp.connector.spanner.source.changestream.reader.SpannerChangeStreamQueryClientFactory;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerChangeStreamDeserializationSchema;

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
 * Builds a {@link SpannerChangeStreamSource}.
 *
 * @param <T> the record type produced
 */
@PublicEvolving
public final class SpannerChangeStreamSourceBuilder<T> {

    /**
     * Default heartbeat interval. Heartbeats are what advance a quiet partition's watermark; see
     * {@link #heartbeatInterval(Duration)}.
     */
    public static final Duration DEFAULT_HEARTBEAT_INTERVAL = Duration.ofSeconds(2);

    /**
     * Default retention assumed when the change stream declares no explicit retention; see {@link
     * #absentRetentionFallback(Duration)}.
     */
    public static final Duration DEFAULT_ABSENT_RETENTION_FALLBACK = Duration.ofDays(7);

    /**
     * Default bound on the open change-stream queries in one source subtask; see {@link
     * #maxConcurrentQueriesPerSubtask(int)}.
     */
    public static final int DEFAULT_MAX_CONCURRENT_QUERIES_PER_SUBTASK = 8;

    private static final PartitionHandoff DEFAULT_PARTITION_HANDOFF =
            PartitionHandoff.AFTER_CHECKPOINT;
    private static final Duration DEFAULT_FIRST_CHECKPOINT_TIMEOUT = Duration.ofMinutes(10);

    private static final Duration MIN_HEARTBEAT_INTERVAL = Duration.ofSeconds(1);
    private static final Instant MIN_SPANNER_TIMESTAMP = Instant.parse("0001-01-01T00:00:00Z");
    private static final Instant MAX_SPANNER_TIMESTAMP =
            Instant.parse("9999-12-31T23:59:59.999999999Z");
    private static final Duration MAX_HEARTBEAT_INTERVAL = Duration.ofMinutes(5);

    @Nullable private DatabaseDestination database;
    @Nullable private String changeStreamName;
    @Nullable private SpannerChangeStreamDeserializationSchema<T> deserializer;
    private StartPosition startPosition = StartPosition.latest();
    @Nullable private StartPosition resumeFallback;
    private Duration absentRetentionFallback = DEFAULT_ABSENT_RETENTION_FALLBACK;
    private Duration heartbeatInterval = DEFAULT_HEARTBEAT_INTERVAL;
    private SpannerRpcPriority rpcPriority = SpannerRpcPriority.HIGH;
    @Nullable private DirectedReadOptions directedReadOptions;
    private int maxConcurrentQueriesPerSubtask = DEFAULT_MAX_CONCURRENT_QUERIES_PER_SUBTASK;
    private PartitionHandoff partitionHandoff = DEFAULT_PARTITION_HANDOFF;
    private Duration firstCheckpointTimeout = DEFAULT_FIRST_CHECKPOINT_TIMEOUT;
    private List<Pattern> tableIncludeList = Collections.emptyList();
    private List<Pattern> tableExcludeList = Collections.emptyList();
    private List<Pattern> columnIncludeList = Collections.emptyList();
    private List<Pattern> columnExcludeList = Collections.emptyList();
    private boolean skipMessagesWithoutChange;
    @Nullable private String serviceAccountKeyFile;
    @Nullable private Instant boundedTimestamp;
    @Nullable private ServiceEndpoint endpoint;
    @Nullable private EmulatorEndpoint emulatorEndpoint;
    @Nullable private SpannerChangeStreamCoordinatorClientFactory coordinatorClientFactory;
    @Nullable private SpannerChangeStreamQueryClientFactory queryClientFactory;
    private boolean exportClientMetricsToFlink =
            SpannerClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK;
    private boolean exportClientMetricsToCloudMonitoring =
            SpannerClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_CLOUD_MONITORING;
    @Nullable private OpenTelemetrySupplier openTelemetrySupplier;

    SpannerChangeStreamSourceBuilder() {}

    /**
     * Sets the database holding the change stream. Required.
     *
     * @param database the database
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> database(DatabaseDestination database) {
        this.database = Preconditions.checkNotNull(database, "database must not be null");
        return this;
    }

    /**
     * Sets the change stream to read. Required.
     *
     * <p>The name is the one the {@code CREATE CHANGE STREAM} statement gave it; the source calls
     * the read function Spanner generates for it.
     *
     * @param changeStreamName the change stream name, not blank and without surrounding whitespace
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> changeStreamName(String changeStreamName) {
        Preconditions.checkNotNull(changeStreamName, "changeStreamName must not be null");
        Preconditions.checkArgument(
                !StringUtils.isNullOrWhitespaceOnly(changeStreamName),
                "changeStreamName must not be blank");
        Preconditions.checkArgument(
                changeStreamName.equals(changeStreamName.trim()),
                "changeStreamName must not have leading or trailing whitespace");
        this.changeStreamName = changeStreamName;
        return this;
    }

    /**
     * Sets the schema turning each data-change record into output records. Required.
     *
     * <p>Zero or more outputs per record, collected synchronously; see the schema's own
     * documentation for what emitting nothing means.
     *
     * @param deserializer the deserialization schema
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> deserializer(
            SpannerChangeStreamDeserializationSchema<T> deserializer) {
        this.deserializer =
                Preconditions.checkNotNull(deserializer, "deserializer must not be null");
        return this;
    }

    /**
     * Sets where a fresh stream begins. Optional; defaults to {@link StartPosition#latest()}.
     *
     * <p>Resolved once, on the coordinator. It is ignored on a restore, where the checkpointed
     * partition ledger decides — see {@link #resumeFallback(StartPosition)} for what happens when
     * that ledger has expired.
     *
     * @param startPosition the start position
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> startPosition(StartPosition startPosition) {
        this.startPosition =
                Preconditions.checkNotNull(startPosition, "startPosition must not be null");
        return this;
    }

    /**
     * Sets where to restart when a restored partition position has fallen outside the stream's
     * retention. Optional; unset means such a restore <em>fails</em>.
     *
     * <p>Setting it is a decision to lose data rather than stop: the coordinator discards the whole
     * checkpointed ledger and starts one new query from here, so the unavailable interval is never
     * read and records at or after this position can be delivered again.
     *
     * @param resumeFallback the fallback start position
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> resumeFallback(StartPosition resumeFallback) {
        this.resumeFallback =
                Preconditions.checkNotNull(resumeFallback, "resumeFallback must not be null");
        return this;
    }

    /**
     * Makes the source bounded at a commit timestamp. Optional; unset means the source is
     * unbounded.
     *
     * <p>The bound is inclusive: every partition query, including those of the child partitions the
     * service reports before the bound, reads the records committed at or before it and then
     * finishes, and the source finishes once every partition has. A fresh start position, or a
     * {@link #resumeFallback(StartPosition)}, that resolves to an instant after the bound fails the
     * source when its coordinator starts.
     *
     * <p>The bound belongs to the checkpointed partition ledger: a restore must configure the same
     * bound, or none for a ledger checkpointed without one, and otherwise fails rather than read to
     * a bound other than the one configured. A restore whose expired ledger the resume fallback
     * replaces starts under the configured bound.
     *
     * @param boundedTimestamp the last commit timestamp the source reads, within Spanner's {@code
     *     TIMESTAMP} range of 0001-01-01T00:00:00Z through 9999-12-31T23:59:59.999999999Z
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> boundedTimestamp(Instant boundedTimestamp) {
        Preconditions.checkNotNull(boundedTimestamp, "boundedTimestamp must not be null");
        // Out of range, every partition query would fail on a TaskManager naming neither this
        // setter nor its Table option.
        Preconditions.checkArgument(
                !boundedTimestamp.isBefore(MIN_SPANNER_TIMESTAMP)
                        && !boundedTimestamp.isAfter(MAX_SPANNER_TIMESTAMP),
                "boundedTimestamp must lie within Spanner's TIMESTAMP range, %s through %s, but was %s",
                MIN_SPANNER_TIMESTAMP,
                MAX_SPANNER_TIMESTAMP,
                boundedTimestamp);
        this.boundedTimestamp = boundedTimestamp;
        return this;
    }

    /**
     * Sets the retention used when {@code INFORMATION_SCHEMA.CHANGE_STREAM_OPTIONS} has no explicit
     * retention row. The default is seven days. It must be longer than the one-minute retention
     * safety margin used when resolving the earliest readable timestamp.
     *
     * @param fallback the retention to assume
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> absentRetentionFallback(Duration fallback) {
        Preconditions.checkNotNull(fallback, "absentRetentionFallback must not be null");
        StartPositionResolver.validateRetention(fallback, "absentRetentionFallback");
        this.absentRetentionFallback = fallback;
        return this;
    }

    /**
     * Sets the service heartbeat interval. Optional; defaults to two seconds.
     *
     * <p>Heartbeats are what advance a quiet partition's watermark, so this is the upper bound on
     * how long the source's event time can stand still while the stream is idle.
     *
     * @param interval the heartbeat interval, from one second through five minutes and expressible
     *     in whole milliseconds
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> heartbeatInterval(Duration interval) {
        Preconditions.checkNotNull(interval, "heartbeatInterval must not be null");
        Preconditions.checkArgument(
                interval.compareTo(MIN_HEARTBEAT_INTERVAL) >= 0
                        && interval.compareTo(MAX_HEARTBEAT_INTERVAL) <= 0,
                "heartbeatInterval must be between %s and %s, but was %s",
                MIN_HEARTBEAT_INTERVAL,
                MAX_HEARTBEAT_INTERVAL,
                interval);
        Preconditions.checkArgument(
                interval.toNanos() % 1_000_000 == 0,
                "heartbeatInterval must be expressible as whole milliseconds, but was %s",
                interval);
        this.heartbeatInterval = interval;
        return this;
    }

    /**
     * Sets the priority Spanner schedules the partition queries at. Optional; unset leaves the
     * service's own handling in place, which is the same as {@code HIGH}.
     *
     * <p>Applies to every partition query in both dialects. Change Streams queries do not use Data
     * Boost, so their load stays on the instance: the priority decides what Spanner sheds first,
     * and {@link #directedReadOptions(DirectedReadOptions)} which replicas serve them.
     *
     * @param rpcPriority the priority
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> rpcPriority(SpannerRpcPriority rpcPriority) {
        this.rpcPriority = Preconditions.checkNotNull(rpcPriority, "rpcPriority must not be null");
        return this;
    }

    /**
     * Routes the source's queries to chosen replicas or regions. Optional; unset leaves the routing
     * to Spanner.
     *
     * <p>Directed reads keep the partition queries off the replicas that serve a database's
     * transactional work, or send them to the region the job runs in. They need a dual-region or
     * multi-region instance configuration, or a regional one with read-only replicas. {@code
     * includeReplicas} lists the replicas to try, in order, and {@code excludeReplicas} the ones
     * never to use.
     *
     * <p>When every included replica is unavailable, Spanner serves the query from another replica,
     * unless {@code autoFailoverDisabled} is set, in which case the query waits for an included
     * replica and fails if none returns in time, which fails the job. A location or replica type
     * the database's instance configuration does not have is not rejected, even with {@code
     * autoFailoverDisabled}: Spanner serves the query from another replica without an error, which
     * the connector cannot detect, so check each region against the instance configuration.
     *
     * <p>The options apply to every query the coordinator and the readers make: the partition
     * queries, and the metadata queries the coordinator checks the change stream with. A job
     * restored from a checkpoint or savepoint queries by the options it is restored with.
     *
     * @param directedReadOptions the replicas or regions to query
     * @return this builder
     * @throws IllegalArgumentException if the options select no replica: neither list is set, or
     *     the set one is empty
     */
    public SpannerChangeStreamSourceBuilder<T> directedReadOptions(
            DirectedReadOptions directedReadOptions) {
        this.directedReadOptions =
                DirectedReadOptionsChecks.checkRoutes(directedReadOptions, "directedReadOptions");
        return this;
    }

    /**
     * Bounds the TVF partition queries opened concurrently by one source subtask.
     *
     * <p>The default is eight. Job-wide configured capacity is source parallelism multiplied by
     * this value; it is a connector bound, not a published Spanner quota.
     *
     * @param maximum the per-subtask query bound, positive
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> maxConcurrentQueriesPerSubtask(int maximum) {
        Preconditions.checkArgument(
                maximum > 0,
                "maxConcurrentQueriesPerSubtask must be positive, but was %s",
                maximum);
        this.maxConcurrentQueriesPerSubtask = maximum;
        return this;
    }

    /**
     * Sets when a child partition starts after its parents finish. Optional; defaults to {@link
     * PartitionHandoff#AFTER_CHECKPOINT}.
     *
     * <p>{@link PartitionHandoff#AFTER_CHECKPOINT} keeps one key's changes in commit order at a
     * keyed operator or a sink when source parallelism is above 1, at the cost of delaying the
     * children of each partition split or merge until the next checkpoint completes. {@link
     * PartitionHandoff#IMMEDIATE} starts them at once, for consumers that order each key's changes
     * by their commit coordinates.
     *
     * @param partitionHandoff when a child partition starts
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> partitionHandoff(PartitionHandoff partitionHandoff) {
        this.partitionHandoff =
                Preconditions.checkNotNull(partitionHandoff, "partitionHandoff must not be null");
        return this;
    }

    /**
     * Sets how long the source waits for a completed checkpoint before it logs a warning. Two waits
     * use it: a child partition held for this long starts without a checkpoint, and once this long
     * has passed since the source started without a completed checkpoint, the source watermark
     * follows the readers' current positions and a finished partition is final at once; both last
     * until a checkpoint completes. Optional; defaults to 10 min. {@link Duration#ZERO} waits
     * however long that takes, so a job without checkpointing then never starts a held child and
     * does not advance its watermark before the source ends.
     *
     * <p>{@link PartitionHandoff#AFTER_CHECKPOINT} starts a held child only after a checkpoint
     * completes, so a job running without checkpointing would never start one. The source cannot
     * read the job's checkpoint configuration, so it measures instead: when no checkpoint has
     * completed and a child has waited this long, it starts the children as soon as their parents
     * finish, until a checkpoint completes. A savepoint taken while the job runs does not count,
     * because Flink reports completion to the source only for a checkpoint or a savepoint that
     * stops the job. Raise this above the time a job's first checkpoint takes to complete.
     *
     * <p>The source watermark follows the positions that completed checkpoints recorded, so that a
     * failover never re-reads a record behind it, and a partition's finish is final only once a
     * completed checkpoint covers it. Without a completed checkpoint the watermark would not move,
     * so after this wait it follows the readers' current positions, and a finished partition is not
     * read again after a region failover, until a checkpoint completes. This applies with {@link
     * PartitionHandoff#IMMEDIATE} as well, where nothing is held.
     *
     * @param firstCheckpointTimeout the wait, zero or from 1 ms to {@code
     *     Duration.ofNanos(Long.MAX_VALUE)}; zero waits indefinitely
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> firstCheckpointTimeout(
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
     * Includes tables whose Spanner-reported names fully match at least one Java regular
     * expression.
     *
     * <p>An empty collection disables this filter. It is mutually exclusive with {@link
     * #tableExcludeList(Collection)}.
     *
     * @param patterns the Java regular expressions, each matching a complete table name
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> tableIncludeList(Collection<String> patterns) {
        this.tableIncludeList = compilePatterns(patterns, "tableIncludeList");
        return this;
    }

    /**
     * Excludes tables whose Spanner-reported names fully match at least one Java regular
     * expression.
     *
     * <p>An empty collection disables this filter. It is mutually exclusive with {@link
     * #tableIncludeList(Collection)}.
     *
     * @param patterns the Java regular expressions, each matching a complete table name
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> tableExcludeList(Collection<String> patterns) {
        this.tableExcludeList = compilePatterns(patterns, "tableExcludeList");
        return this;
    }

    /**
     * Includes non-key columns whose {@code table.column} identifiers fully match at least one Java
     * regular expression.
     *
     * <p>Primary-key columns are always retained. An empty collection disables this filter. It is
     * mutually exclusive with {@link #columnExcludeList(Collection)}.
     *
     * @param patterns the Java regular expressions, each matching a complete {@code table.column}
     *     identifier
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> columnIncludeList(Collection<String> patterns) {
        this.columnIncludeList = compilePatterns(patterns, "columnIncludeList");
        return this;
    }

    /**
     * Excludes non-key columns whose {@code table.column} identifiers fully match at least one Java
     * regular expression.
     *
     * <p>Primary-key columns are always retained. An empty collection disables this filter. It is
     * mutually exclusive with {@link #columnIncludeList(Collection)}.
     *
     * @param patterns the Java regular expressions, each matching a complete {@code table.column}
     *     identifier
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> columnExcludeList(Collection<String> patterns) {
        this.columnExcludeList = compilePatterns(patterns, "columnExcludeList");
        return this;
    }

    /**
     * Skips a data-change record when column filtering removes every non-key value it reported.
     *
     * <p>The default is {@code false}, which delivers the record with empty projected value objects
     * so that transaction activity remains visible.
     *
     * @param skip whether to skip such a record
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> skipMessagesWithoutChange(boolean skip) {
        this.skipMessagesWithoutChange = skip;
        return this;
    }

    /**
     * Authenticates the source with the service-account JSON key at the given path instead of
     * application-default credentials.
     *
     * <p>The JobManager reads the file when the coordinator initializes, and each TaskManager reads
     * it when its reader opens. Only the path is serialized. This setting cannot be combined with
     * {@link #emulatorEndpoint(String)}, whose plaintext channel carries no credentials.
     *
     * @param serviceAccountKeyFile the service-account JSON key-file path
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> serviceAccountKeyFile(String serviceAccountKeyFile) {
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
     * Optional. Every client the source opens follows it: the coordinator on the JobManager and the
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
    public SpannerChangeStreamSourceBuilder<T> endpoint(String endpoint) {
        this.endpoint = ServiceEndpoint.parse(endpoint, "endpoint");
        return this;
    }

    /**
     * Points the source at a Spanner emulator, over a plaintext channel with no credentials. Never
     * production.
     *
     * <p>The endpoint is parsed here rather than when the source connects, so a malformed value
     * fails where the job is assembled instead of on a TaskManager.
     *
     * <p>This setting cannot be combined with {@link #endpoint(String)}.
     *
     * @param emulatorEndpoint the emulator endpoint as {@code host:port}
     * @return this builder
     * @throws IllegalArgumentException if the endpoint is not {@code host:port} with a port in
     *     1..65535
     */
    public SpannerChangeStreamSourceBuilder<T> emulatorEndpoint(String emulatorEndpoint) {
        this.emulatorEndpoint = EmulatorEndpoint.parse(emulatorEndpoint, "emulatorEndpoint");
        return this;
    }

    /**
     * Exports the Spanner client's own metrics through Flink's metric system, so that every
     * configured Flink metric reporter sees them. Optional; off by default.
     *
     * <p>The coordinator (the split enumerator) and each reader register them under their own
     * metric group as {@code rpcMethod.METHOD.leaf}, for the RPC methods their clients call: per
     * method, the client's operation and attempt counts and latencies, and per attempt the Google
     * front end's and the Spanner API front end's timing and the attempts that arrived without it.
     * Latencies are reported as a count and a millisecond sum, so a backend divides their rates for
     * the mean over any window; no percentile is reported. A Change Streams query is one operation
     * per stream it opens, counted when the stream ends; a stream the client resumes is a new one.
     * Against an emulator the client records nothing, so the series stay at zero.
     *
     * <p>This does not stop the client's built-in export of the same metrics to Cloud Monitoring;
     * {@link #exportClientMetricsToCloudMonitoring(boolean)} does.
     *
     * @param exportClientMetricsToFlink whether to export the client's metrics to Flink
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> exportClientMetricsToFlink(
            boolean exportClientMetricsToFlink) {
        this.exportClientMetricsToFlink = exportClientMetricsToFlink;
        return this;
    }

    /**
     * Sets whether the Spanner clients of the coordinator and the readers take part in the client's
     * built-in export of client-side metrics to Cloud Monitoring. Optional; on by default, unless
     * the {@code SPANNER_DISABLE_BUILTIN_METRICS} environment variable turns the export off.
     *
     * <p>Each client that takes part exports through an exporter of its own, which closing the
     * client stops after a final export, waiting at most ten seconds for it. Off, this source's
     * clients take no part in the export. It is independent of {@link
     * #exportClientMetricsToFlink(boolean)}, which neither needs nor stops this export.
     *
     * @param exportClientMetricsToCloudMonitoring whether the clients export to Cloud Monitoring
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> exportClientMetricsToCloudMonitoring(
            boolean exportClientMetricsToCloudMonitoring) {
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
        return this;
    }

    @VisibleForTesting
    SpannerChangeStreamSourceBuilder<T> coordinatorClientFactory(
            SpannerChangeStreamCoordinatorClientFactory factory) {
        this.coordinatorClientFactory = factory;
        return this;
    }

    @VisibleForTesting
    SpannerChangeStreamSourceBuilder<T> queryClientFactory(
            SpannerChangeStreamQueryClientFactory factory) {
        this.queryClientFactory = factory;
        return this;
    }

    /**
     * Enables OpenTelemetry tracing of the Spanner client's calls, recording into the global
     * OpenTelemetry instance of each TaskManager; see {@link
     * #enableOpenTelemetryTracing(OpenTelemetrySupplier)}.
     *
     * @return this builder
     */
    public SpannerChangeStreamSourceBuilder<T> enableOpenTelemetryTracing() {
        return enableOpenTelemetryTracing(OpenTelemetrySupplier.global());
    }

    /**
     * Enables OpenTelemetry tracing of the Spanner client's calls, recording into the instance the
     * supplier returns. Optional; when unset the connector hands its client the no-op instance, so
     * the client records into no OpenTelemetry instance of the application and does not read the
     * global one.
     *
     * <p>Each reader calls the supplier once, on the TaskManager, and fails to start if the
     * instance it returns has a no-op tracer provider. The coordinator on the JobManager is not
     * traced and never calls it.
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
    public SpannerChangeStreamSourceBuilder<T> enableOpenTelemetryTracing(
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
     * @throws IllegalStateException if a required option was not set, if both sides of a mutually
     *     exclusive filter pair were set, or if a service-account key file or an endpoint was
     *     combined with an emulator endpoint, or if tracing is enabled in the {@code
     *     flink-sql-connector-gcp-spanner} jar
     */
    public SpannerChangeStreamSource<T> build() {
        Preconditions.checkState(database != null, "A database is required: set database(...).");
        Preconditions.checkState(
                changeStreamName != null,
                "A change-stream name is required: set changeStreamName(...).");
        Preconditions.checkState(
                deserializer != null, "A deserializer is required: set deserializer(...).");
        Preconditions.checkState(
                tableIncludeList.isEmpty() || tableExcludeList.isEmpty(),
                "tableIncludeList(...) and tableExcludeList(...) must not both be set.");
        Preconditions.checkState(
                columnIncludeList.isEmpty() || columnExcludeList.isEmpty(),
                "columnIncludeList(...) and columnExcludeList(...) must not both be set.");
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
        SpannerChangeStreamCoordinatorClientFactory coordinatorFactory =
                coordinatorClientFactory != null
                        ? coordinatorClientFactory
                        : new DefaultSpannerChangeStreamCoordinatorClientFactory(
                                database,
                                changeStreamName,
                                absentRetentionFallback,
                                clientEndpoint,
                                serviceAccountKeyFile,
                                exportClientMetricsToCloudMonitoring,
                                directedReadOptions);
        SpannerChangeStreamQueryClientFactory readerFactory =
                queryClientFactory != null
                        ? queryClientFactory
                        : new DefaultSpannerChangeStreamQueryClientFactory(
                                database,
                                changeStreamName,
                                rpcPriority,
                                maxConcurrentQueriesPerSubtask,
                                clientEndpoint,
                                serviceAccountKeyFile,
                                exportClientMetricsToCloudMonitoring,
                                directedReadOptions);
        return new SpannerChangeStreamSource<>(
                new SpannerChangeStreamSourceConfig<>(
                        database,
                        changeStreamName,
                        deserializer,
                        startPosition,
                        resumeFallback,
                        absentRetentionFallback,
                        heartbeatInterval.toMillis(),
                        rpcPriority,
                        maxConcurrentQueriesPerSubtask,
                        partitionHandoff,
                        firstCheckpointTimeout,
                        serviceAccountKeyFile,
                        new SpannerChangeStreamRecordFilter(
                                tableIncludeList,
                                tableExcludeList,
                                columnIncludeList,
                                columnExcludeList,
                                skipMessagesWithoutChange),
                        boundedTimestamp,
                        coordinatorFactory,
                        readerFactory,
                        exportClientMetricsToFlink,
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
