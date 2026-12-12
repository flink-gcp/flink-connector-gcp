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

package io.github.flink.gcp.connector.bigquery.sink.storage.writer;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;

import com.google.api.core.ApiFuture;
import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.grpc.GrpcStatusCode;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.NotFoundException;
import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.bigquery.storage.v1.AppendRowsRequest;
import com.google.cloud.bigquery.storage.v1.AppendRowsResponse;
import com.google.cloud.bigquery.storage.v1.BigQuerySchemaUtil;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteClient;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteSettings;
import com.google.cloud.bigquery.storage.v1.ConnectionWorkerPool;
import com.google.cloud.bigquery.storage.v1.GetWriteStreamRequest;
import com.google.cloud.bigquery.storage.v1.ProtoRows;
import com.google.cloud.bigquery.storage.v1.ProtoSchemaConverter;
import com.google.cloud.bigquery.storage.v1.StreamWriter;
import com.google.protobuf.Descriptors;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.bigquery.BigQueryCredentials;
import io.github.flink.gcp.connector.bigquery.sink.MissingValueInterpretation;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.serializer.ProtoRowAugmentationField;
import io.github.flink.gcp.connector.bigquery.sink.serializer.RowDescriptors;
import io.github.flink.gcp.connector.bigquery.sink.storage.BufferedStreamOptions;
import io.github.flink.gcp.connector.bigquery.sink.storage.DefaultStreamOptions;
import io.grpc.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Default {@link RowAppenderFactory} backed by Storage Write API {@link StreamWriter}s on the
 * destination's default write stream.
 *
 * <p>Connection multiplexing is delegated to the client's connection pool ({@code
 * setEnableConnectionPool(true)}): the pool is JVM-static per (location, credentials, endpoint,
 * universe domain) in google-cloud-bigquerystorage 3.40.0, shares connections across destination
 * tables, scales with load, and transparently reconnects on server-side idle disconnects. One
 * lightweight {@code StreamWriter} exists per destination. The SDK-facing tuning — in-stream retry
 * settings, per-connection in-flight limits and the pool's connection bounds — comes from the
 * {@link DefaultStreamOptions} this factory is constructed with; see that class for the JVM-global
 * first-writer-wins caveats.
 *
 * <p>A configured production endpoint ({@link ServiceEndpoint}) keeps the pool: it is set on the
 * writer, the pool's key includes it, so writers sent to different endpoints never share a
 * connection, and every connection the pool opens is built from the writer's settings, which carry
 * it (ADR-0213, ADR-0029). {@code StreamWriterPoolKeyTest} fails the build if an SDK version drops
 * the endpoint from that key.
 *
 * <p>An {@link EmulatorEndpoint} switches all of that off and opens a per-destination client
 * instead. That branch carries three deviations the goccy emulator requires; each is tracked
 * upstream separately, and the removal schedule is {@code docs/adr/0029}:
 *
 * <ul>
 *   <li>the emulator registers a table's default stream only when {@code GetWriteStream} is called
 *       with the {@code .../streams/_default} name form, and {@code AppendRows} then matches that
 *       exact name — so the stream is primed and that name form is used, where the production path
 *       uses the {@code .../_default} short form the service also accepts
 *       (goccy/bigquery-emulator#342 — merged upstream but unreleased: v0.8.1 shipped 2026-06-13,
 *       the issue closed the day after)
 *   <li>a missing table surfaces from {@code GetWriteStream} as {@code UNKNOWN} instead of {@code
 *       NOT_FOUND}; that one status is translated so {@link
 *       io.github.flink.gcp.connector.bigquery.sink.CreateDisposition#CREATE_IF_NEEDED} handling
 *       reacts to it, and every other status is left alone (goccy/bigquery-emulator#504 — not
 *       covered by the goccy/bigquery-emulator#342 fix, and pinned by {@code
 *       BigQueryEmulatorMissingTableDeviationITCase})
 *   <li>appends on a connection opened after an earlier one closed are silently dropped past the
 *       first, so no connection pool is enabled and no JVM-global pool bounds are applied (the
 *       goccy/bigquery-emulator#342 fix also covers this: 0.8.1 routed a follow-up request's empty
 *       stream name to an arbitrary registered stream)
 * </ul>
 */
@Internal
public class StreamWriterRowAppenderFactory implements RowAppenderFactory {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(StreamWriterRowAppenderFactory.class);

    /**
     * The SDK requires the "A:B" trace-id format (an interior colon is mandatory). Shared with the
     * buffered-stream write path ({@link WriteClientBufferedStreamService}).
     */
    static final String TRACE_ID = "flink-gcp:flink-connector-gcp-bigquery";

    /**
     * The pool bounds applied to the JVM-global {@code ConnectionWorkerPool} settings, or {@code
     * null} while no factory has applied any. {@code ConnectionWorkerPool.setOptions} overwrites a
     * process-wide static that pools read at construction (the floor) and on scale-up decisions
     * (the ceiling), so it is applied once per JVM by whichever factory creates an appender first;
     * a later factory carrying different bounds logs a warning and changes nothing — the SDK could
     * not honor a second value set anyway, exactly as it silently keeps the first writer's
     * in-flight limits.
     */
    private static final AtomicReference<PoolBounds> APPLIED_POOL_BOUNDS = new AtomicReference<>();

    /** The descriptor fields that write BigQuery pseudocolumns rather than columns. */
    private static final Set<String> WRITE_ONLY_FIELDS =
            Arrays.stream(ProtoRowAugmentationField.WriteOnlyField.values())
                    .map(ProtoRowAugmentationField.WriteOnlyField::getFieldName)
                    .collect(Collectors.toSet());

    private final DefaultStreamOptions options;
    @Nullable private final String serviceAccountKeyFile;
    private final ClientEndpoint endpoint;
    private transient CredentialsProvider credentialsProvider;

    /**
     * Creates the factory against the production service's default endpoint.
     *
     * @param options the SDK-facing tuning knobs; the factory is shipped inside the job graph, so
     *     the options travel with it
     */
    public StreamWriterRowAppenderFactory(DefaultStreamOptions options) {
        this(options, null, ClientEndpoint.serviceDefault());
    }

    /**
     * Creates the factory.
     *
     * @param options the SDK-facing tuning knobs; the factory is shipped inside the job graph, so
     *     the options travel with it
     * @param endpoint where the Storage Write API calls go: the default endpoint, a production
     *     endpoint or an emulator
     */
    public StreamWriterRowAppenderFactory(DefaultStreamOptions options, ClientEndpoint endpoint) {
        this(options, null, endpoint);
    }

    /** Creates the factory with optional runtime-loaded production credentials. */
    public StreamWriterRowAppenderFactory(
            DefaultStreamOptions options,
            @Nullable String serviceAccountKeyFile,
            ClientEndpoint endpoint) {
        this.options = Objects.requireNonNull(options, "options must not be null");
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint must not be null");
    }

    @Override
    public RowAppender create(
            TableDestination destination, Descriptors.Descriptor rowDescriptor, String location)
            throws IOException {
        if (endpoint.isEmulator()) {
            return createAgainstEmulator(destination, rowDescriptor);
        }
        applyPoolBoundsOnce(options);
        StreamWriter.Builder builder =
                StreamWriter.newBuilder(destination.toTablePath() + "/_default")
                        .setWriterSchema(ProtoSchemaConverter.convert(rowDescriptor))
                        .setEnableConnectionPool(true)
                        .setRetrySettings(toRetrySettings(options))
                        .setMaxRetryDuration(options.getMaxRetryDuration())
                        .setMaxInflightRequests(options.getMaxInflightRequests())
                        .setMaxInflightBytes(options.getMaxInflightBytes())
                        .setTraceId(TRACE_ID);
        applyMissingValueInterpretationMap(
                builder,
                rowDescriptor,
                options.getMissingValueInterpretation(),
                options.getMissingValueInterpretations());
        configureCredentials(builder::setCredentialsProvider);
        configureEndpoint(builder);
        if (location != null) {
            builder.setLocation(location);
        }
        GrpcEventLoops.Lease lease = GrpcEventLoops.acquire();
        try {
            builder.setChannelProvider(productionChannelProvider(lease));
            return new StreamWriterRowAppender(builder.build(), lease::close);
        } catch (IOException | RuntimeException | Error e) {
            lease.close();
            throw e;
        }
    }

    /**
     * Builds the transport provider the SDK would build for a pooled writer, with its channels on
     * the connector's event-loop group.
     *
     * <p>Setting a provider at all replaces the SDK's, so its settings are restated here: {@code
     * StreamWriter.getBigQueryWriteSettings} (google-cloud-bigquerystorage 3.38.0) starts from the
     * API's default provider and adds one-minute keepalives that run without calls, and two
     * channels per CPU. The provider reaches every channel a pooled writer opens — the short-lived
     * client the SDK looks the table's location up with, and each connection the pool opens from
     * the first writer's settings, which belong to the pool for the life of the class loader.
     *
     * <p>A connection the pool opens after that first writer's appender closed still lands on the
     * group: it is opened for a writer whose own appender holds a lease, and the group is shared by
     * every open lease. The pool closes and awaits a connection when its last writer closes, which
     * {@code StreamWriterRowAppender.close()} does before releasing its lease.
     */
    @VisibleForTesting
    static InstantiatingGrpcChannelProvider productionChannelProvider(GrpcEventLoops.Lease lease) {
        return lease.applyTo(
                        BigQueryWriteSettings.defaultGrpcTransportProviderBuilder()
                                .setKeepAliveTimeDuration(Duration.ofMinutes(1))
                                .setKeepAliveTimeoutDuration(Duration.ofMinutes(1))
                                .setKeepAliveWithoutCalls(true)
                                .setChannelsPerCpu(2))
                .build();
    }

    /**
     * Sends a pooled writer to the configured production endpoint, if there is one. Set on the
     * writer, it reaches the settings the SDK builds the writer's client from, so the location
     * look-up that client makes, the pool's key and every connection the pool opens all follow it;
     * the channel provider names no endpoint, so gax gives it this one.
     */
    @VisibleForTesting
    void configureEndpoint(StreamWriter.Builder builder) {
        ServiceEndpoint service = endpoint.getServiceEndpoint();
        if (service != null) {
            builder.setEndpoint(service.getTarget());
        }
    }

    /** Returns where this factory's writers send their Storage Write API calls. */
    @VisibleForTesting
    public ClientEndpoint getEndpoint() {
        return endpoint;
    }

    @VisibleForTesting
    void configureCredentials(Consumer<CredentialsProvider> setter) throws IOException {
        if (serviceAccountKeyFile == null) {
            return;
        }
        if (credentialsProvider == null) {
            credentialsProvider =
                    FixedCredentialsProvider.create(
                            BigQueryCredentials.load(serviceAccountKeyFile));
        }
        setter.accept(credentialsProvider);
    }

    /**
     * Opens an appender against the emulator: a dedicated client, the primed {@code
     * .../streams/_default} name, and no pool. The location is not forwarded — the emulator has no
     * regions, and the routing hint only picks a production endpoint.
     *
     * <p>The client is closed on every failure path here, since no appender is returned to own it —
     * in a {@code finally} rather than per catch clause, so an {@link Error} does not leak it
     * either.
     */
    private RowAppender createAgainstEmulator(
            TableDestination destination, Descriptors.Descriptor rowDescriptor) throws IOException {
        String streamName = destination.toTablePath() + "/streams/_default";
        GrpcEventLoops.LeasedClient<BigQueryWriteClient> leased =
                BigQueryWriteClients.forEmulator(endpoint.getEmulatorEndpoint());
        BigQueryWriteClient client = leased.client();
        StreamWriter streamWriter = null;
        try {
            client.getWriteStream(GetWriteStreamRequest.newBuilder().setName(streamName).build());
            streamWriter =
                    applyMissingValueInterpretationMap(
                                    StreamWriter.newBuilder(streamName, client)
                                            .setWriterSchema(
                                                    ProtoSchemaConverter.convert(rowDescriptor))
                                            .setRetrySettings(toRetrySettings(options))
                                            .setMaxRetryDuration(options.getMaxRetryDuration())
                                            .setTraceId(TRACE_ID),
                                    rowDescriptor,
                                    options.getMissingValueInterpretation(),
                                    options.getMissingValueInterpretations())
                            .build();
        } catch (ApiException e) {
            // Only the emulator's own mistranslation is rewritten. Anything else — an emulator that
            // is not listening, a request it rejects — must keep its status, or a create-if-needed
            // writer would answer it by creating a table that already exists and retrying forever.
            if (e.getStatusCode().getCode() != StatusCode.Code.UNKNOWN) {
                throw e;
            }
            throw new NotFoundException(e, GrpcStatusCode.of(Status.Code.NOT_FOUND), false);
        } finally {
            if (streamWriter == null) {
                leased.close();
            }
        }
        return new StreamWriterRowAppender(streamWriter, leased::close);
    }

    /**
     * Sets the per-column missing-value map on a stream writer, naming each top-level column of the
     * row schema that takes its default. Shared with the buffered-stream write path ({@link
     * WriteClientBufferedStreamService}), so every stream writer the connector builds goes through
     * it.
     *
     * <p>A writer whose columns all take {@code NULL} sets nothing and sends what it sent before
     * the option existed. The table-wide {@code default_missing_value_interpretation} is never set.
     * BigQuery applies it to the later requests on the same connection until one sets another
     * (storage.proto), and the SDK's connection pool shares a connection between default-stream
     * writers, so a writer that set it would change what another writer's rows receive: measured
     * against the service, a writer that set nothing received the defaults the previous writer on
     * its connection asked for. Setting {@code NULL_VALUE} would change this writer's own rows
     * instead, because BigQuery then also writes {@code NULL} into a column absent from the row
     * schema, which otherwise receives its default. The map applies to its own request only.
     *
     * @throws IllegalArgumentException when an override names no top-level column of the row schema
     */
    static StreamWriter.Builder applyMissingValueInterpretationMap(
            StreamWriter.Builder builder,
            Descriptors.Descriptor rowDescriptor,
            MissingValueInterpretation interpretation,
            Map<String, MissingValueInterpretation> overrides) {
        Map<String, AppendRowsRequest.MissingValueInterpretation> defaulted =
                defaultedColumns(rowDescriptor, interpretation, overrides);
        if (!defaulted.isEmpty()) {
            builder.setMissingValueInterpretationMap(defaulted);
        }
        return builder;
    }

    /**
     * Returns the per-column map naming each top-level column of the row schema that takes its
     * default. A column is named as BigQuery names it, which is the field's {@code column_name}
     * annotation where the column name is no valid protobuf field name. An override matches a
     * column ignoring case, as BigQuery matches column names; the CDC pseudocolumns are not columns
     * and match no override.
     */
    @VisibleForTesting
    static Map<String, AppendRowsRequest.MissingValueInterpretation> defaultedColumns(
            Descriptors.Descriptor rowDescriptor,
            MissingValueInterpretation interpretation,
            Map<String, MissingValueInterpretation> overrides) {
        Map<String, MissingValueInterpretation> unmatched = new LinkedHashMap<>(overrides);
        Map<String, AppendRowsRequest.MissingValueInterpretation> defaulted = new LinkedHashMap<>();
        for (Descriptors.FieldDescriptor field : rowDescriptor.getFields()) {
            String column = BigQuerySchemaUtil.getFieldName(field);
            if (WRITE_ONLY_FIELDS.contains(column.toLowerCase(Locale.ROOT))) {
                continue;
            }
            MissingValueInterpretation effective = interpretation;
            Iterator<Map.Entry<String, MissingValueInterpretation>> entries =
                    unmatched.entrySet().iterator();
            while (entries.hasNext()) {
                Map.Entry<String, MissingValueInterpretation> entry = entries.next();
                if (RowDescriptors.sameColumn(entry.getKey(), column)) {
                    effective = entry.getValue();
                    entries.remove();
                    break;
                }
            }
            if (effective == MissingValueInterpretation.DEFAULT_VALUE) {
                defaulted.put(column, AppendRowsRequest.MissingValueInterpretation.DEFAULT_VALUE);
            }
        }
        if (!unmatched.isEmpty()) {
            throw new IllegalArgumentException(
                    "missingValueInterpretations names "
                            + unmatched.keySet()
                            + ", which the row schema has no top-level column for");
        }
        return defaulted;
    }

    /**
     * Builds the SDK's in-stream {@link RetrySettings} from the buffered path's {@code retry*}
     * knobs. The same in-stream retries apply to offset appends there, where a retry of an append
     * that already landed answers {@code ALREADY_EXISTS} — which that writer treats as success.
     */
    static RetrySettings toRetrySettings(BufferedStreamOptions options) {
        return toRetrySettings(
                options.getRetryInitialDelay(),
                options.getRetryDelayMultiplier(),
                options.getRetryMaxDelay(),
                options.getRetryMaxAttempts());
    }

    /** Builds the SDK's in-stream {@link RetrySettings} from the {@code retry*} knobs. */
    static RetrySettings toRetrySettings(DefaultStreamOptions options) {
        return toRetrySettings(
                options.getRetryInitialDelay(),
                options.getRetryDelayMultiplier(),
                options.getRetryMaxDelay(),
                options.getRetryMaxAttempts());
    }

    private static RetrySettings toRetrySettings(
            Duration initialDelay, double multiplier, Duration maxDelay, int maxAttempts) {
        return RetrySettings.newBuilder()
                .setInitialRetryDelayDuration(initialDelay)
                .setRetryDelayMultiplier(multiplier)
                .setMaxRetryDelayDuration(maxDelay)
                .setMaxAttempts(maxAttempts)
                .build();
    }

    /**
     * Applies the pool bounds to the JVM-global {@code ConnectionWorkerPool} settings, first
     * factory wins; see {@code APPLIED_POOL_BOUNDS}. Called before {@code StreamWriter.build()} so
     * the bounds are in place before this factory can create the pool — though another BigQuery
     * client in the JVM may already have created it, in which case the floor is latched and only
     * the ceiling (read live) still applies.
     */
    @VisibleForTesting
    static void applyPoolBoundsOnce(DefaultStreamOptions options) {
        PoolBounds requested =
                new PoolBounds(
                        options.getMinConnectionsPerRegion(), options.getMaxConnectionsPerRegion());
        if (APPLIED_POOL_BOUNDS.compareAndSet(null, requested)) {
            ConnectionWorkerPool.setOptions(
                    ConnectionWorkerPool.Settings.builder()
                            .setMinConnectionsPerRegion(requested.minConnectionsPerRegion)
                            .setMaxConnectionsPerRegion(requested.maxConnectionsPerRegion)
                            .build());
            LOG.info("Applied Storage Write API connection pool bounds: {}", requested);
            return;
        }
        PoolBounds applied = APPLIED_POOL_BOUNDS.get();
        if (!requested.equals(applied)) {
            LOG.warn(
                    "Storage Write API connection pool bounds are JVM-global and already applied"
                            + " as {}; ignoring the different bounds {} requested by {}.",
                    applied,
                    requested,
                    options);
        }
    }

    /** Returns the applied pool bounds, or {@code null} if none were applied yet. */
    @VisibleForTesting
    static PoolBounds appliedPoolBounds() {
        return APPLIED_POOL_BOUNDS.get();
    }

    /** Clears the applied pool bounds so a test can exercise the first-application path. */
    @VisibleForTesting
    static void resetAppliedPoolBoundsForTests() {
        APPLIED_POOL_BOUNDS.set(null);
    }

    /** The (floor, ceiling) pair handed to {@code ConnectionWorkerPool.setOptions}. */
    static final class PoolBounds {

        final int minConnectionsPerRegion;
        final int maxConnectionsPerRegion;

        PoolBounds(int minConnectionsPerRegion, int maxConnectionsPerRegion) {
            this.minConnectionsPerRegion = minConnectionsPerRegion;
            this.maxConnectionsPerRegion = maxConnectionsPerRegion;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            PoolBounds that = (PoolBounds) o;
            return minConnectionsPerRegion == that.minConnectionsPerRegion
                    && maxConnectionsPerRegion == that.maxConnectionsPerRegion;
        }

        @Override
        public int hashCode() {
            return Objects.hash(minConnectionsPerRegion, maxConnectionsPerRegion);
        }

        @Override
        public String toString() {
            return "PoolBounds{minConnectionsPerRegion="
                    + minConnectionsPerRegion
                    + ", maxConnectionsPerRegion="
                    + maxConnectionsPerRegion
                    + "}";
        }
    }

    private static final class StreamWriterRowAppender implements RowAppender {

        private final StreamWriter streamWriter;

        /**
         * What the writer's channels are released with, after the writer closes: on the emulator
         * path the client the writer is bound to, with its lease; on the production path only the
         * lease, since the SDK's pool has already closed and awaited any connection this writer was
         * the last user of.
         */
        private final Runnable release;

        StreamWriterRowAppender(StreamWriter streamWriter, Runnable release) {
            this.streamWriter = streamWriter;
            this.release = release;
        }

        @Override
        public ApiFuture<AppendRowsResponse> append(ProtoRows rows) {
            return streamWriter.append(rows);
        }

        /**
         * Closes the writer and then releases its channels, so the event-loop group never stops
         * under a live channel.
         */
        @Override
        public void close() {
            try {
                streamWriter.close();
            } finally {
                release.run();
            }
        }
    }
}
