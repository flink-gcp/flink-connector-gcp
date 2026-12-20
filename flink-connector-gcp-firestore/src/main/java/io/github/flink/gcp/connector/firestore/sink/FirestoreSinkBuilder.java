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

package io.github.flink.gcp.connector.firestore.sink;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.firestore.DatabaseDestination;
import io.github.flink.gcp.connector.firestore.FirestoreTracing;
import io.github.flink.gcp.connector.firestore.sink.serializer.FirestoreWriteSerializationSchema;
import io.github.flink.gcp.connector.firestore.sink.writer.DefaultFirestoreDatabaseAccessFactory;

import javax.annotation.Nullable;

/**
 * Builder for the Firestore sink; created through {@link FirestoreSink#builder()}.
 *
 * <p>{@link #database(DatabaseDestination)} and {@link
 * #serializer(FirestoreWriteSerializationSchema)} are required; everything else is defaulted.
 *
 * @param <T> type of the records written by the sink
 */
@PublicEvolving
public class FirestoreSinkBuilder<T> {

    @Nullable private DatabaseDestination database;
    @Nullable private FirestoreWriteSerializationSchema<? super T> serializer;
    private FirestoreWriterOptions writerOptions = FirestoreWriterOptions.defaults();
    private FailureHandler<? super FailedWrite> failedWriteHandler = FailureHandler.failJob();
    private PreconditionFailurePolicy preconditionFailurePolicy =
            PreconditionFailurePolicy.FAIL_JOB;
    @Nullable private String serviceAccountKeyFile;
    @Nullable private ServiceEndpoint endpoint;
    @Nullable private EmulatorEndpoint emulatorEndpoint;
    @Nullable private OpenTelemetrySupplier openTelemetrySupplier;

    FirestoreSinkBuilder() {}

    /**
     * Sets the database to write to. Required.
     *
     * @param database the database
     * @return this builder
     */
    public FirestoreSinkBuilder<T> database(DatabaseDestination database) {
        this.database = Preconditions.checkNotNull(database, "database must not be null");
        return this;
    }

    /**
     * Sets the schema turning records into document writes. Required.
     *
     * @param serializer the serialization schema
     * @return this builder
     */
    public FirestoreSinkBuilder<T> serializer(
            FirestoreWriteSerializationSchema<? super T> serializer) {
        this.serializer = Preconditions.checkNotNull(serializer, "serializer must not be null");
        return this;
    }

    /**
     * Sets the writer's tuning options. Optional; defaults to {@link
     * FirestoreWriterOptions#defaults()}.
     *
     * @param writerOptions the writer options
     * @return this builder
     */
    public FirestoreSinkBuilder<T> writerOptions(FirestoreWriterOptions writerOptions) {
        this.writerOptions =
                Preconditions.checkNotNull(writerOptions, "writerOptions must not be null");
        return this;
    }

    /**
     * Sets what happens to a write the service terminally refused, or a record the serializer could
     * not turn into one. Optional; defaults to {@code FailureHandler.failJob()}.
     *
     * @param failedWriteHandler the failure handler
     * @return this builder
     */
    public FirestoreSinkBuilder<T> failedWriteHandler(
            FailureHandler<? super FailedWrite> failedWriteHandler) {
        this.failedWriteHandler =
                Preconditions.checkNotNull(
                        failedWriteHandler, "failedWriteHandler must not be null");
        return this;
    }

    /**
     * Sets what happens to a write whose {@code lastUpdateTime} precondition no longer holds.
     * Optional; defaults to {@link PreconditionFailurePolicy#FAIL_JOB}.
     *
     * <p>Under {@link PreconditionFailurePolicy#ROUTE_TO_FAILURE_HANDLER} such a write reaches
     * {@link #failedWriteHandler(FailureHandler)}, so that handler decides whether it fails the
     * job, is dropped or is dead-lettered.
     *
     * @param preconditionFailurePolicy the policy
     * @return this builder
     */
    public FirestoreSinkBuilder<T> preconditionFailurePolicy(
            PreconditionFailurePolicy preconditionFailurePolicy) {
        this.preconditionFailurePolicy =
                Preconditions.checkNotNull(
                        preconditionFailurePolicy, "preconditionFailurePolicy must not be null");
        return this;
    }

    /**
     * Authenticates the sink with the service-account JSON key at the given path instead of
     * application-default credentials. The file is read on each TaskManager when its writer is
     * created, so every TaskManager that can run the sink must see the same path. Optional; when
     * unset the real-service path uses application-default credentials.
     *
     * <p>Service-account keys are long-lived secrets. Prefer an attached service account or
     * Workload Identity where the deployment supports one. This setting cannot be combined with
     * {@link #emulatorEndpoint(String)}, whose plaintext channel carries no credentials.
     *
     * @param serviceAccountKeyFile the service-account JSON key-file path
     * @return this builder
     */
    public FirestoreSinkBuilder<T> serviceAccountKeyFile(String serviceAccountKeyFile) {
        String checked =
                Preconditions.checkNotNull(
                        serviceAccountKeyFile, "serviceAccountKeyFile must not be null");
        Preconditions.checkArgument(!checked.isBlank(), "serviceAccountKeyFile must not be blank");
        this.serviceAccountKeyFile = checked;
        return this;
    }

    /**
     * Sends the sink's requests to the given Firestore endpoint instead of the default {@code
     * firestore.googleapis.com}, over TLS with the sink's credentials: a regional or multi-regional
     * endpoint such as {@code firestore.us-east1.rep.googleapis.com}, or a Private Service Connect
     * endpoint. Optional.
     *
     * <p>The endpoint is written as {@code host}, {@code host:port}, {@code https://host} or {@code
     * https://host:port}, with an IPv6 address in brackets; a value without a port takes 443. This
     * setting cannot be combined with {@link #emulatorEndpoint(String)}. A client configured with
     * it fails to open in a process whose environment sets {@code FIRESTORE_EMULATOR_HOST}, which
     * the client library would otherwise follow instead.
     *
     * @param endpoint the endpoint
     * @return this builder
     * @throws IllegalArgumentException if the endpoint has none of those forms, uses another
     *     scheme, or its port is not in 1..65535
     */
    public FirestoreSinkBuilder<T> endpoint(String endpoint) {
        this.endpoint = ServiceEndpoint.parse(endpoint, "endpoint");
        return this;
    }

    /**
     * Points the sink at a Firestore emulator instead of the real service. Optional; for tests.
     *
     * <p>The emulator needs no credentials, so setting this also stops the client from looking for
     * any. Without this setting or {@link #endpoint(String)}, the client library reads the {@code
     * FIRESTORE_EMULATOR_HOST} environment variable on its own and, when it names a host, sends
     * every request to that host, and the writer logs a warning; with it, this endpoint wins over
     * the variable, and a warning names both when the variable is set too. This setting cannot be
     * combined with {@link #endpoint(String)}.
     *
     * @param emulatorEndpoint the emulator's gRPC endpoint as {@code host:port}
     * @return this builder
     * @throws IllegalArgumentException if the endpoint is not {@code host:port} with a port in
     *     1..65535
     */
    public FirestoreSinkBuilder<T> emulatorEndpoint(String emulatorEndpoint) {
        this.emulatorEndpoint = EmulatorEndpoint.parse(emulatorEndpoint, "emulatorEndpoint");
        return this;
    }

    /**
     * Enables OpenTelemetry tracing of the Firestore client's calls, recording into the global
     * OpenTelemetry instance of each TaskManager; see {@link
     * #enableOpenTelemetryTracing(OpenTelemetrySupplier)}.
     *
     * @return this builder
     */
    public FirestoreSinkBuilder<T> enableOpenTelemetryTracing() {
        return enableOpenTelemetryTracing(OpenTelemetrySupplier.global());
    }

    /**
     * Enables OpenTelemetry tracing of the Firestore client's calls, recording into the instance
     * the supplier returns. Optional; when unset the client records no spans, and the connector
     * hands it the no-op instance rather than letting it read the global one.
     *
     * <p>Each writer calls the supplier once, on the TaskManager, and fails to start if the
     * instance it returns has a no-op tracer provider. It fails before calling the supplier if
     * {@code FIRESTORE_ENABLE_TRACING} is set to {@code false} or {@code off} in that process's
     * environment, which turns the client library's tracing off whatever instance it is given. A
     * Pub/Sub dead-letter queue set as the {@link #failedWriteHandler(FailureHandler)} does not
     * follow this setting; it has a switch of its own.
     *
     * @param openTelemetrySupplier supplies the instance the client records into
     * @return this builder
     */
    public FirestoreSinkBuilder<T> enableOpenTelemetryTracing(
            OpenTelemetrySupplier openTelemetrySupplier) {
        this.openTelemetrySupplier =
                Preconditions.checkNotNull(
                        openTelemetrySupplier, "openTelemetrySupplier must not be null");
        return this;
    }

    /**
     * Builds the sink.
     *
     * @return the sink
     * @throws IllegalStateException if a required option is missing, {@code emulatorEndpoint} is
     *     set beside {@code serviceAccountKeyFile} or {@code endpoint}, or OpenTelemetry tracing is
     *     enabled in the SQL connector jar, whose relocated OpenTelemetry API nothing outside the
     *     jar can supply
     * @throws IllegalArgumentException if a writer options' {@code retry*} maximum is shorter than
     *     its initial value, set or the library's, or the overrides add up to gax's default retry
     *     settings, which the client library would treat as unset
     */
    public Sink<T> build() {
        Preconditions.checkState(
                database != null, "A database is required. Set it with database(...).");
        Preconditions.checkState(
                serializer != null, "A serializer is required. Set it with serializer(...).");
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
        // Refuses retry overrides the client library would drop, before the job is submitted.
        DefaultFirestoreDatabaseAccessFactory.retrySettings(writerOptions);
        FirestoreTracing.checkAvailable(openTelemetrySupplier);
        return new FirestoreBulkWriterSink<>(
                new FirestoreSinkConfig<>(
                        database,
                        serializer,
                        writerOptions,
                        failedWriteHandler,
                        preconditionFailurePolicy,
                        serviceAccountKeyFile,
                        ClientEndpoint.of(endpoint, emulatorEndpoint),
                        openTelemetrySupplier));
    }
}
