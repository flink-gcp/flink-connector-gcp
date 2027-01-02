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

import org.apache.flink.annotation.Public;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigtable.BigtableDataClients;
import io.github.flink.gcp.connector.bigtable.BigtableEndpoints;
import io.github.flink.gcp.connector.bigtable.BigtableTargets;
import io.github.flink.gcp.connector.bigtable.BigtableTracing;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.sink.serializer.BigtableSerializationSchema;

import javax.annotation.Nullable;

/**
 * Builder for Bigtable sinks, obtained from {@link BigtableSink#builder()}.
 *
 * <p>Required settings: a destination — {@link #table(TableDestination)} for one fixed table, or
 * {@link #destinationResolver(DestinationResolver)} to route per record — and a serialization
 * schema. Staged exactly-once delivery additionally requires an explicit transactional profile and
 * reserved marker family through {@link #stagedOptions(BigtableStagedOptions)}.
 *
 * <p>By default the sink creates no table: every table it writes to, and the column families the
 * mutations name, must exist. {@link #createDisposition(CreateDisposition)} with {@link
 * CreateDisposition#CREATE_IF_NEEDED} and {@link #tableCreateOptions(TableCreateOptions)} opts into
 * creating them for at-least-once delivery, from one schema that serves every table the sink
 * creates.
 *
 * @param <T> type of the records written by the sink
 */
@Public
public class BigtableSinkBuilder<T> {

    private DestinationResolver<? super T> destinationResolver;
    private BigtableSerializationSchema<? super T> serializer;
    @Nullable private String appProfileId;
    @Nullable private String authorizedViewId;
    private BigtableWriterOptions writerOptions = BigtableWriterOptions.builder().build();
    private boolean writerOptionsExplicit;
    private FailureHandler<? super FailedMutation> failedMutationHandler = FailureHandler.failJob();
    @Nullable private String serviceAccountKeyFile;
    @Nullable private ServiceEndpoint endpoint;
    @Nullable private ServiceEndpoint adminEndpoint;
    @Nullable private EmulatorEndpoint emulatorEndpoint;
    private CreateDisposition createDisposition = CreateDisposition.CREATE_NEVER;
    @Nullable private TableCreateOptions tableCreateOptions;
    private BigtableDeliveryGuarantee deliveryGuarantee = BigtableDeliveryGuarantee.AT_LEAST_ONCE;
    @Nullable private BigtableStagedOptions stagedOptions;
    @Nullable private OpenTelemetrySupplier openTelemetrySupplier;
    private boolean exportClientMetricsToFlink =
            BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK;
    private boolean exportClientMetricsToCloudMonitoring =
            BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_CLOUD_MONITORING;

    BigtableSinkBuilder() {}

    /**
     * Selects eager writes or checkpoint-owned writes; final service acceptance remains required.
     */
    public BigtableSinkBuilder<T> deliveryGuarantee(BigtableDeliveryGuarantee value) {
        deliveryGuarantee = Preconditions.checkNotNull(value, "deliveryGuarantee");
        return this;
    }

    /** Configures checkpoint-owned writes, including the explicitly provisioned marker family. */
    public BigtableSinkBuilder<T> stagedOptions(BigtableStagedOptions value) {
        stagedOptions = Preconditions.checkNotNull(value, "stagedOptions");
        return this;
    }

    /**
     * Writes every mutation to the given table. Sugar for a {@link DestinationResolver} returning
     * that table for every record; this and {@link #destinationResolver(DestinationResolver)} set
     * the same field, so the last call wins.
     *
     * @param table the destination table
     * @return this builder
     */
    public BigtableSinkBuilder<T> table(TableDestination table) {
        this.destinationResolver =
                new FixedDestinationResolver(
                        Preconditions.checkNotNull(table, "table must not be null"));
        return this;
    }

    /**
     * Resolves the destination table per record, so one sink writes to many tables. The resolver
     * runs before the serializer, and its result is what a failed mutation is reported against.
     *
     * <p>This and {@link #table(TableDestination)} set the same field, so the last call wins.
     *
     * <p>Each distinct table costs a bulk mutation batcher of its own, and beside {@link
     * CreateDisposition#CREATE_IF_NEEDED} each unseen table is created from the one {@link
     * #tableCreateOptions(TableCreateOptions)} schema — so a resolver's cardinality decides what
     * the sink holds, and what it may create.
     *
     * @param destinationResolver the resolver
     * @return this builder
     */
    public BigtableSinkBuilder<T> destinationResolver(
            DestinationResolver<? super T> destinationResolver) {
        this.destinationResolver =
                Preconditions.checkNotNull(
                        destinationResolver, "destinationResolver must not be null");
        return this;
    }

    /**
     * Sets the record serialization schema. Required; a schema returning {@code null} skips the
     * record rather than failing it.
     *
     * @param serializer the serialization schema
     * @return this builder
     */
    public BigtableSinkBuilder<T> serializer(BigtableSerializationSchema<? super T> serializer) {
        this.serializer = Preconditions.checkNotNull(serializer, "serializer must not be null");
        return this;
    }

    /**
     * Routes the client's requests through the given application profile, which is what selects an
     * instance's routing policy and its priority. Optional; when unset the instance's default
     * profile applies.
     *
     * <p>It is a sink option rather than part of {@link TableDestination} because it chooses a path
     * to the data, not the data's address.
     *
     * @param appProfileId the application profile id
     * @return this builder
     */
    public BigtableSinkBuilder<T> appProfileId(String appProfileId) {
        Preconditions.checkNotNull(appProfileId, "appProfileId must not be null");
        Preconditions.checkArgument(!appProfileId.isBlank(), "appProfileId must not be blank");
        this.appProfileId = appProfileId;
        return this;
    }

    /**
     * Writes through an authorized view of each destination table instead of the table itself.
     * Optional; the tables are written directly when this is not set.
     *
     * <p>An authorized view exposes a subset of a table's rows, column families and qualifiers to
     * principals who need not be able to write the table. Every mutation then addresses the view of
     * the table its record is routed to, so the credentials need {@code
     * bigtable.authorizedViews.mutateRows} on the view and nothing on the table, and a view of that
     * name must exist on every table the destination resolver names. Bigtable refuses a mutation
     * that reaches outside the view with {@code PERMISSION_DENIED}, which fails the job, and it
     * refuses every whole-row delete.
     *
     * <p>A view is written through, never provisioned, so this cannot be combined with {@link
     * CreateDisposition#CREATE_IF_NEEDED}: no table or view the sink finds missing can be created
     * through it. It cannot be combined with {@link BigtableDeliveryGuarantee#EXACTLY_ONCE} either,
     * whose checks read table metadata a view does not expose.
     *
     * @param authorizedViewId the authorized view id, a bare id rather than a resource path
     * @return this builder
     * @throws IllegalArgumentException if the id is null or blank, has leading or trailing
     *     whitespace, contains {@code '/'}, or is exactly {@code .} or {@code ..}
     */
    public BigtableSinkBuilder<T> authorizedViewId(String authorizedViewId) {
        this.authorizedViewId = BigtableTargets.checkAuthorizedViewId(authorizedViewId);
        return this;
    }

    /**
     * Sets the writer tuning options (the batch thresholds and the in-flight bounds). Optional;
     * defaults to a fresh {@link BigtableWriterOptions#builder() builder}'s values. This setting is
     * rejected for staged delivery, whose RPC settings belong to {@link BigtableStagedOptions}.
     *
     * @param writerOptions the options
     * @return this builder
     */
    public BigtableSinkBuilder<T> writerOptions(BigtableWriterOptions writerOptions) {
        this.writerOptionsExplicit = true;
        this.writerOptions =
                Preconditions.checkNotNull(writerOptions, "writerOptions must not be null");
        return this;
    }

    /**
     * Sets the policy for mutations that terminally fail — a record the serializer rejects, and a
     * mutation Bigtable rejects as malformed or oversized. Defaults to {@link
     * FailureHandler#failJob()}; transient failures never reach it, since the client retries them
     * and an exhausted retry fails the job in the default at-least-once mode. Staged delivery
     * requires {@code failJob()} and makes one SDK attempt per conditional request.
     *
     * @param failedMutationHandler the handler
     * @return this builder
     */
    public BigtableSinkBuilder<T> failedMutationHandler(
            FailureHandler<? super FailedMutation> failedMutationHandler) {
        this.failedMutationHandler =
                Preconditions.checkNotNull(
                        failedMutationHandler, "failedMutationHandler must not be null");
        return this;
    }

    /**
     * Authenticates the sink with the service-account JSON key at the given path instead of
     * application-default credentials. The file is read on each TaskManager when its writer or
     * staged committer creates service clients, so every eligible TaskManager must see the same
     * path. Optional; when unset the sink uses application-default credentials.
     *
     * <p>Service-account keys are long-lived secrets. Prefer an attached service account or
     * Workload Identity where the deployment supports one. This setting cannot be combined with
     * {@link #emulatorEndpoint(String)}, whose plaintext channel carries no credentials.
     *
     * @param serviceAccountKeyFile the service-account JSON key-file path
     * @return this builder
     */
    public BigtableSinkBuilder<T> serviceAccountKeyFile(String serviceAccountKeyFile) {
        String checked =
                Preconditions.checkNotNull(
                        serviceAccountKeyFile, "serviceAccountKeyFile must not be null");
        Preconditions.checkArgument(!checked.isBlank(), "serviceAccountKeyFile must not be blank");
        this.serviceAccountKeyFile = checked;
        return this;
    }

    /**
     * Sends the sink's Data API calls, its writes, to the given endpoint instead of the default
     * {@code bigtable.googleapis.com}, over TLS with the sink's credentials: a regional endpoint
     * such as {@code bigtable.us-central1.rep.googleapis.com}, or a Private Service Connect
     * endpoint. Optional; when unset the writes go to the default endpoint.
     *
     * <p>The sink may also call the Admin API: to create a missing table under {@link
     * CreateDisposition#CREATE_IF_NEEDED}, and under {@link BigtableDeliveryGuarantee#EXACTLY_ONCE}
     * to read the application profile and the table. This setting therefore requires {@link
     * #adminEndpoint(String)}, whatever the sink's other settings, and is refused without it in
     * {@link #build()}. Google offers regional endpoints for the Data API only, so beside a
     * regional endpoint the admin endpoint is the global {@code bigtableadmin.googleapis.com},
     * written out.
     *
     * <p>The endpoint is written as {@code host}, {@code host:port}, {@code https://host} or {@code
     * https://host:port}, with an IPv6 address in brackets; a value without a port takes 443. This
     * setting cannot be combined with {@link #emulatorEndpoint(String)}.
     *
     * @param endpoint the Data API endpoint
     * @return this builder
     * @throws IllegalArgumentException if the endpoint has none of those forms, uses another
     *     scheme, or its port is not in 1..65535
     */
    public BigtableSinkBuilder<T> endpoint(String endpoint) {
        this.endpoint = ServiceEndpoint.parse(endpoint, "endpoint");
        return this;
    }

    /**
     * Sends the sink's Admin API calls, which create a missing table, check its column families
     * and, under {@link BigtableDeliveryGuarantee#EXACTLY_ONCE}, read its application profile, to
     * the given endpoint instead of the default {@code bigtableadmin.googleapis.com}, over TLS with
     * the sink's credentials: a Private Service Connect endpoint, or the global host written out
     * beside a regional {@link #endpoint(String)}. Required with {@link #endpoint(String)}, and
     * refused without it, in {@link #build()}; written in the forms that method takes.
     *
     * @param adminEndpoint the Admin API endpoint
     * @return this builder
     * @throws IllegalArgumentException if the endpoint has none of the accepted forms, uses another
     *     scheme, or its port is not in 1..65535
     */
    public BigtableSinkBuilder<T> adminEndpoint(String adminEndpoint) {
        this.adminEndpoint = ServiceEndpoint.parse(adminEndpoint, "adminEndpoint");
        return this;
    }

    /**
     * Points the sink at a Bigtable emulator instead of the production service. The connection to
     * the given {@code host:port} uses a plaintext channel with no credentials, so this must only
     * ever be used against an emulator. Optional; when unset the sink connects to Bigtable with
     * application-default credentials. This setting cannot be combined with {@link
     * #endpoint(String)} or {@link #adminEndpoint(String)}.
     *
     * <p>The value is parsed here, so a malformed {@code host:port} is rejected on the client
     * instead of surfacing as a connection failure once the job has been deployed.
     *
     * @param emulatorEndpoint the emulator endpoint as {@code host:port}
     * @return this builder
     * @throws IllegalArgumentException if the endpoint is not {@code host:port} with a port in
     *     1..65535
     */
    public BigtableSinkBuilder<T> emulatorEndpoint(String emulatorEndpoint) {
        this.emulatorEndpoint = EmulatorEndpoint.parse(emulatorEndpoint, "emulatorEndpoint");
        return this;
    }

    /**
     * Exports the Bigtable client's own metrics through Flink's metric system, so that every
     * configured Flink metric reporter sees them. Optional; off by default.
     *
     * <p>They are registered as {@code rpcMethod.METHOD.leaf}: by the writer on its metric group,
     * for {@code MutateRows}, or under {@code EXACTLY_ONCE} by the committer on its own, for {@code
     * CheckAndMutateRow}, since the staging writer has no client. Per RPC method they are the
     * client's operation and attempt counts and latencies, its retries, its connectivity errors,
     * and its server, first-response and application time. The client's throttling time is not
     * reported: the pinned client records it in the wrong unit. Latencies are reported as a count
     * and a millisecond sum, so a backend divides their rates for the mean over any window; no
     * percentile is reported. Each series moves when the client records into it: the attempt series
     * as each RPC attempt ends, the operation series as each operation ends.
     *
     * <p>This does not stop the client's built-in export of the same metrics to Cloud Monitoring;
     * {@link #exportClientMetricsToCloudMonitoring(boolean)} does.
     *
     * @param exportClientMetricsToFlink whether to export the client's metrics to Flink
     * @return this builder
     */
    public BigtableSinkBuilder<T> exportClientMetricsToFlink(boolean exportClientMetricsToFlink) {
        this.exportClientMetricsToFlink = exportClientMetricsToFlink;
        return this;
    }

    /**
     * Sets whether the Bigtable client keeps exporting its built-in client-side metrics to Cloud
     * Monitoring. Optional; on by default.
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
    public BigtableSinkBuilder<T> exportClientMetricsToCloudMonitoring(
            boolean exportClientMetricsToCloudMonitoring) {
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
        return this;
    }

    /**
     * Enables OpenTelemetry tracing of the Bigtable data client calls, recording into the global
     * OpenTelemetry instance of each TaskManager; see {@link
     * #enableOpenTelemetryTracing(OpenTelemetrySupplier)}.
     *
     * @return this builder
     */
    public BigtableSinkBuilder<T> enableOpenTelemetryTracing() {
        return enableOpenTelemetryTracing(OpenTelemetrySupplier.global());
    }

    /**
     * Enables OpenTelemetry tracing of the Bigtable data client calls, recording into the instance
     * the supplier returns. Optional; when unset the client records no spans.
     *
     * <p>The client records a span for each operation and one for each attempt of it, a retry
     * included. They are the writer's {@code MutateRows} calls, or under {@code EXACTLY_ONCE} the
     * committer's {@code CheckAndMutateRow} calls, since the staging writer has no data client.
     * Table creation and the checks through the Admin API are not traced.
     *
     * <p>The names and attributes of the spans are the client library's, which can change them in
     * any release. A failure of the instance, such as an exception a {@code SpanProcessor} throws,
     * is logged and does not fail the client's calls.
     *
     * <p>Each writer, or under {@code EXACTLY_ONCE} each committer, calls the supplier once, on the
     * TaskManager, and fails to start if the instance it returns has a no-op tracer provider. A
     * Pub/Sub dead-letter queue set as the {@link #failedMutationHandler(FailureHandler)} does not
     * follow this setting; it has a switch of its own.
     *
     * @param openTelemetrySupplier supplies the instance the client records into
     * @return this builder
     */
    public BigtableSinkBuilder<T> enableOpenTelemetryTracing(
            OpenTelemetrySupplier openTelemetrySupplier) {
        this.openTelemetrySupplier =
                Preconditions.checkNotNull(
                        openTelemetrySupplier, "openTelemetrySupplier must not be null");
        return this;
    }

    /**
     * Sets whether the sink may create the destination table when a mutation finds it — or one of
     * its column families — missing. Defaults to {@link CreateDisposition#CREATE_NEVER}, under
     * which the table and its families must exist.
     *
     * <p>{@link CreateDisposition#CREATE_IF_NEEDED} requires {@link
     * #tableCreateOptions(TableCreateOptions)}: a Bigtable table's schema is its column families
     * and their garbage-collection policies, which the sink cannot guess.
     *
     * @param createDisposition the disposition
     * @return this builder
     */
    public BigtableSinkBuilder<T> createDisposition(CreateDisposition createDisposition) {
        this.createDisposition =
                Preconditions.checkNotNull(createDisposition, "createDisposition must not be null");
        return this;
    }

    /**
     * Sets column family names, value types and optional garbage-collection rules for {@link
     * CreateDisposition#CREATE_IF_NEEDED}. Missing declared families are added and existing GC
     * rules remain unchanged. Options containing aggregate types require every existing declared
     * type to match and inspect them before a destination first receives data, requiring {@code
     * bigtable.tables.get}. Raw-only options retain name-only reconciliation of existing families;
     * see {@link TableCreateOptions}.
     *
     * @param tableCreateOptions the creation settings
     * @return this builder
     */
    public BigtableSinkBuilder<T> tableCreateOptions(TableCreateOptions tableCreateOptions) {
        this.tableCreateOptions =
                Preconditions.checkNotNull(
                        tableCreateOptions, "tableCreateOptions must not be null");
        return this;
    }

    /**
     * Builds the sink.
     *
     * @return the sink
     * @throws IllegalStateException if the destination, serializer or required staged options were
     *     not set, if the create disposition and the table-creation options disagree, if an
     *     authorized view was combined with {@code CREATE_IF_NEEDED} or {@code EXACTLY_ONCE}, if a
     *     service-account key file was combined with an emulator endpoint, or if OpenTelemetry
     *     tracing is enabled in the SQL connector jar, whose relocated OpenTelemetry API nothing
     *     outside the jar can supply
     * @throws IllegalArgumentException if the staged configuration is invalid, including a missing
     *     application profile or incompatible creation/failure-handler settings
     */
    public Sink<T> build() {
        Preconditions.checkState(
                destinationResolver != null,
                "A destination is required: set table(...) or destinationResolver(...).");
        Preconditions.checkState(serializer != null, "A serializer is required.");
        // Before the creation checks, which would otherwise ask for creation options a sink
        // writing through a view can never use.
        Preconditions.checkState(
                authorizedViewId == null || createDisposition != CreateDisposition.CREATE_IF_NEEDED,
                "authorizedViewId(...) cannot be combined with createDisposition(CREATE_IF_NEEDED):"
                        + " the sink writes through a view but cannot create a table or a view, so"
                        + " a missing one cannot be repaired. Remove one of the two settings.");
        Preconditions.checkState(
                authorizedViewId == null
                        || deliveryGuarantee != BigtableDeliveryGuarantee.EXACTLY_ONCE,
                "authorizedViewId(...) cannot be combined with EXACTLY_ONCE delivery: the staged"
                        + " sink checks the app profile and the table's marker family in metadata"
                        + " that an authorized view does not expose. Remove one of the two"
                        + " settings.");
        Preconditions.checkState(
                tableCreateOptions == null || createDisposition != CreateDisposition.CREATE_NEVER,
                "tableCreateOptions(...) configures a table the sink creates, but"
                        + " createDisposition(CREATE_NEVER) never creates one. Remove the options"
                        + " or use CREATE_IF_NEEDED.");
        Preconditions.checkState(
                createDisposition != CreateDisposition.CREATE_IF_NEEDED
                        || tableCreateOptions != null,
                "createDisposition(CREATE_IF_NEEDED) creates the table from its creation"
                        + " settings, but none are set. A Bigtable table's schema is its column"
                        + " families, which the sink cannot guess: set tableCreateOptions(...)"
                        + " naming them.");
        Preconditions.checkState(
                serviceAccountKeyFile == null || emulatorEndpoint == null,
                "serviceAccountKeyFile(...) cannot be combined with emulatorEndpoint(...): an"
                        + " emulator uses a plaintext channel with no credentials. Remove one of"
                        + " the two settings.");
        BigtableEndpoints.checkPaired(
                "The sink",
                "its table creation and column-family checks and, under EXACTLY_ONCE, its"
                        + " application profile check",
                endpoint,
                adminEndpoint,
                emulatorEndpoint);
        BigtableTracing.TRACING.checkAvailable(openTelemetrySupplier);
        BigtableSinkConfig<T> config =
                new BigtableSinkConfig<>(
                        destinationResolver,
                        serializer,
                        appProfileId,
                        authorizedViewId,
                        writerOptions,
                        failedMutationHandler,
                        serviceAccountKeyFile,
                        ClientEndpoint.of(endpoint, emulatorEndpoint),
                        ClientEndpoint.of(adminEndpoint, emulatorEndpoint),
                        createDisposition,
                        tableCreateOptions,
                        exportClientMetricsToFlink,
                        exportClientMetricsToCloudMonitoring,
                        openTelemetrySupplier);
        if (deliveryGuarantee == BigtableDeliveryGuarantee.EXACTLY_ONCE) {
            Preconditions.checkState(
                    !writerOptionsExplicit,
                    "EXACTLY_ONCE uses stagedOptions.requestOptions, not writerOptions");
            Preconditions.checkState(
                    stagedOptions != null,
                    "EXACTLY_ONCE requires stagedOptions(...) with an explicit markerFamily");
            return new io.github.flink.gcp.connector.bigtable.sink.singlerow.BigtableStagedSink<>(
                    config, stagedOptions);
        }
        Preconditions.checkState(stagedOptions == null, "stagedOptions requires EXACTLY_ONCE");
        return new BigtableMutateRowsSink<>(config);
    }
}
