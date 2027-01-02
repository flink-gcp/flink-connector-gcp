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

import org.apache.flink.metrics.testutils.MetricListener;

import com.google.api.gax.batching.Batcher;
import com.google.api.gax.rpc.LibraryMetadata;
import com.google.api.gax.rpc.ServerStream;
import com.google.api.gax.tracing.ApiTracerContext;
import com.google.api.gax.tracing.ApiTracerFactory;
import com.google.api.gax.tracing.BaseApiTracerFactory;
import com.google.api.gax.tracing.OpenTelemetryTracingFactory;
import com.google.bigtable.v2.SessionCheckAndMutateRowRequest;
import com.google.bigtable.v2.SessionCheckAndMutateRowResponse;
import com.google.bigtable.v2.SessionReadModifyWriteRowRequest;
import com.google.bigtable.v2.SessionReadModifyWriteRowResponse;
import com.google.bigtable.v2.SessionReadRowRequest;
import com.google.bigtable.v2.SessionReadRowResponse;
import com.google.bigtable.v2.VirtualRpcResponse;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import com.google.cloud.bigtable.data.v2.internal.api.InstanceName;
import com.google.cloud.bigtable.data.v2.internal.csm.MetricRegistry;
import com.google.cloud.bigtable.data.v2.internal.csm.MetricsImpl;
import com.google.cloud.bigtable.data.v2.internal.csm.attributes.ClientInfo;
import com.google.cloud.bigtable.data.v2.internal.csm.tracers.VRpcTracer;
import com.google.cloud.bigtable.data.v2.internal.middleware.RetryingVRpc;
import com.google.cloud.bigtable.data.v2.internal.middleware.VRpc;
import com.google.cloud.bigtable.data.v2.internal.session.SessionPoolInfo;
import com.google.cloud.bigtable.data.v2.internal.session.VRpcDescriptor;
import com.google.cloud.bigtable.data.v2.models.ChangeStreamRecord;
import com.google.cloud.bigtable.data.v2.models.ConditionalRowMutation;
import com.google.cloud.bigtable.data.v2.models.Mutation;
import com.google.cloud.bigtable.data.v2.models.Query;
import com.google.cloud.bigtable.data.v2.models.ReadChangeStreamQuery;
import com.google.cloud.bigtable.data.v2.models.RowMutationEntry;
import com.google.cloud.bigtable.data.v2.models.TableId;
import com.google.protobuf.Message;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.bigtable.SpanRecorder.Fault;
import io.github.flink.gcp.connector.testutils.Awaits;
import io.grpc.Deadline;
import io.grpc.Status;
import io.opencensus.stats.Stats;
import io.opencensus.tags.Tags;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.sdk.trace.data.SpanData;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What a data client records through {@link BigtableDataClients#applyTracing}, and that a failing
 * OpenTelemetry instance changes neither its calls nor the Flink client metrics (ADR-0230). The
 * real client runs against a local service.
 */
@Timeout(60)
class BigtableTracingTest {

    private static final TableDestination TABLE = TableDestination.of("p", "i", "t");
    private static final TableId ID = TableId.of("t");

    /** The RPCs the connector's data clients call, as the client names them in its metrics. */
    private enum Rpc {
        MutateRows {
            @Override
            void call(BigtableDataClient client) throws Exception {
                // Bounded, because a failure at the attempt's start can leave the future pending.
                try (Batcher<RowMutationEntry, Void> batcher = client.newBulkMutationBatcher(ID)) {
                    var added = batcher.add(RowMutationEntry.create("k").setCell("f", "q", "v"));
                    batcher.sendOutstanding();
                    added.get(10, TimeUnit.SECONDS);
                }
            }
        },
        ReadRows {
            @Override
            void call(BigtableDataClient client) {
                client.readRows(Query.create(ID)).forEach(row -> {});
            }
        },
        CheckAndMutateRow {
            @Override
            void call(BigtableDataClient client) {
                client.checkAndMutateRow(
                        ConditionalRowMutation.create(ID, "k").then(Mutation.create().deleteRow()));
            }
        },
        ReadModifyWriteRow {
            @Override
            void call(BigtableDataClient client) {
                client.readModifyWriteRow(
                        com.google.cloud.bigtable.data.v2.models.ReadModifyWriteRow.create(ID, "k")
                                .increment("f", "q", 1));
            }
        },
        ReadChangeStream {
            @Override
            void call(BigtableDataClient client) {
                ServerStream<ChangeStreamRecord> stream =
                        client.readChangeStream(ReadChangeStreamQuery.create("t"));
                assertThat(stream.iterator().next()).isNotNull();
                stream.cancel();
            }
        };

        abstract void call(BigtableDataClient client) throws Exception;
    }

    @ParameterizedTest
    @MethodSource("faultsByRpc")
    void aFailingInstanceChangesNeitherTheCallNorTheFlinkMetrics(Rpc rpc, Fault fault)
            throws Exception {
        try (SpanRecorder spans = new SpanRecorder(fault);
                RecordingBigtableService service = new RecordingBigtableService()) {
            MetricListener listener = new MetricListener();
            try (GrpcEventLoops.LeasedClient<BigtableDataClient> client =
                    open(
                            service,
                            rpc,
                            listener,
                            settings ->
                                    BigtableDataClients.applyTracing(
                                            settings, spans.openTelemetry()))) {
                rpc.call(client.client());
                awaitOperation(listener, rpc);
            }

            assertThat(counter(listener, rpc, "operations")).isOne();
            assertThat(counter(listener, rpc, "attempts")).isOne();
            if (fault == Fault.NONE) {
                assertThat(spans.awaitAllEnded()).hasSize(2);
                assertThat(spans.attempts()).containsExactly("Bigtable/" + rpc.name() + "/attempt");
                assertThat(spans.sessionAttempts()).isZero();
            } else {
                assertThat(spans.thrown()).as("the fault fired").isPositive();
            }
        }
    }

    static Stream<Arguments> faultsByRpc() {
        return Arrays.stream(Rpc.values())
                .flatMap(
                        rpc ->
                                Arrays.stream(Fault.values())
                                        .map(fault -> Arguments.of(rpc, fault)));
    }

    /**
     * The control of the case above: the client isolates no tracer itself, so the same fault
     * reaches the call without {@link IsolatedTracerFactory}. A client release under which this
     * fails has started to, and the wrapper can be reconsidered (ADR-0230).
     */
    @Test
    void withoutTheWrapperTheSameFailureReachesTheCall() throws Exception {
        try (SpanRecorder spans = new SpanRecorder(Fault.OPERATION_START);
                RecordingBigtableService service = new RecordingBigtableService();
                GrpcEventLoops.LeasedClient<BigtableDataClient> client =
                        open(
                                service,
                                Rpc.ReadRows,
                                new MetricListener(),
                                settings ->
                                        settings.stubSettings()
                                                .setTracerFactory(
                                                        new OpenTelemetryTracingFactory(
                                                                        spans.openTelemetry())
                                                                .withContext(artifactOnly())))) {
            assertThatThrownBy(() -> Rpc.ReadRows.call(client.client()))
                    .hasStackTraceContaining("probe OPERATION_START");
        }
    }

    @Test
    void theSpansNameTheServiceCarryTheRetryAndSendNoTraceContext() throws Exception {
        try (SpanRecorder spans = new SpanRecorder();
                RecordingBigtableService service = new RecordingBigtableService()) {
            service.failNext(Status.UNAVAILABLE.withDescription("scripted"));
            try (GrpcEventLoops.LeasedClient<BigtableDataClient> client =
                    open(
                            service,
                            Rpc.ReadRows,
                            new MetricListener(),
                            settings ->
                                    BigtableDataClients.applyTracing(
                                            settings, spans.openTelemetry()))) {
                Rpc.ReadRows.call(client.client());
            }

            List<SpanData> ended = spans.awaitAllEnded();
            List<SpanData> attempts =
                    ended.stream()
                            .filter(span -> span.getKind() == SpanKind.CLIENT)
                            .collect(Collectors.toList());
            SpanData operation =
                    ended.stream()
                            .filter(span -> span.getKind() == SpanKind.INTERNAL)
                            .reduce(
                                    (first, second) -> {
                                        throw new AssertionError("one operation: " + ended);
                                    })
                            .orElseThrow();
            assertThat(attempts).hasSize(2);
            assertThat(attempts)
                    .allSatisfy(
                            span -> {
                                assertThat(span.getParentSpanId()).isEqualTo(operation.getSpanId());
                                assertThat(span.getInstrumentationScopeInfo().getName())
                                        .isEqualTo(BigtableTracing.ARTIFACT);
                                assertThat(attribute(span, "rpc.system.name")).isEqualTo("grpc");
                                assertThat(attribute(span, "gcp.client.service"))
                                        .isEqualTo("bigtable");
                            });
            assertThat(attempts.get(0).getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
            assertThat(
                            attempts.get(1)
                                    .getAttributes()
                                    .get(AttributeKey.longKey("gcp.grpc.resend_count")))
                    .as("the retry is numbered")
                    .isEqualTo(1);
            assertThat(service.headers())
                    .as("the service receives no trace context")
                    .isNotEmpty()
                    .doesNotContain("traceparent");
        }
    }

    @Test
    void aCallThatFailsForGoodEndsBothItsSpansInError() throws Exception {
        try (SpanRecorder spans = new SpanRecorder();
                RecordingBigtableService service = new RecordingBigtableService()) {
            service.failNext(Status.PERMISSION_DENIED.withDescription("scripted"));
            try (GrpcEventLoops.LeasedClient<BigtableDataClient> client =
                    open(
                            service,
                            Rpc.ReadModifyWriteRow,
                            new MetricListener(),
                            settings ->
                                    BigtableDataClients.applyTracing(
                                            settings, spans.openTelemetry()))) {
                assertThatThrownBy(() -> Rpc.ReadModifyWriteRow.call(client.client()))
                        .hasMessageContaining("PERMISSION_DENIED");
            }

            assertThat(spans.awaitAllEnded())
                    .hasSize(2)
                    .allSatisfy(
                            span ->
                                    assertThat(span.getStatus().getStatusCode())
                                            .isEqualTo(StatusCode.ERROR));
        }
    }

    /** The calls the connector makes that the client can send on its session path. */
    private enum SessionCall {
        ReadRow(
                VRpcDescriptor.READ_ROW,
                SessionReadRowRequest.getDefaultInstance(),
                SessionReadRowResponse.getDefaultInstance()),
        CheckAndMutateRow(
                VRpcDescriptor.CHECK_AND_MUTATE_ROW,
                SessionCheckAndMutateRowRequest.getDefaultInstance(),
                SessionCheckAndMutateRowResponse.getDefaultInstance()),
        ReadModifyWriteRow(
                VRpcDescriptor.READ_MODIFY_WRITE_ROW,
                SessionReadModifyWriteRowRequest.getDefaultInstance(),
                SessionReadModifyWriteRowResponse.getDefaultInstance());

        private final VRpcDescriptor<?, ?, ?> descriptor;
        private final Message request;
        private final Message response;

        SessionCall(VRpcDescriptor<?, ?, ?> descriptor, Message request, Message response) {
            this.descriptor = descriptor;
            this.request = request;
            this.response = response;
        }
    }

    static Stream<Arguments> faultsBySessionCall() {
        return Arrays.stream(SessionCall.values())
                .flatMap(
                        call ->
                                Arrays.stream(Fault.values())
                                        .map(fault -> Arguments.of(call, fault)));
    }

    /**
     * The client's session path, which the service enables through the client configuration, reads
     * the same factory through code of its own. No local server speaks its protocol, so this drives
     * the client's tracer and retry classes directly. This path isolates its tracers' callbacks
     * itself, so of the faults here only the one at the operation's start needs the wrapper.
     */
    @ParameterizedTest
    @MethodSource("faultsBySessionCall")
    void theSessionPathRecordsSpansAndSurvivesAFailingInstance(SessionCall call, Fault fault)
            throws Exception {
        try (SpanRecorder spans = new SpanRecorder(fault)) {
            MetricListener listener = new MetricListener();
            BigtableDataSettings.Builder settings =
                    BigtableDataSettings.newBuilder().setProjectId("p").setInstanceId("i");
            BigtableDataClients.applyTracing(settings, spans.openTelemetry());

            VRpc.VRpcResult result =
                    onSession(
                            call,
                            settings.stubSettings().getTracerFactory(),
                            BigtableClientMetrics.register(listener.getMetricGroup(), call.name()),
                            VRpc.VRpcResult.createUncommitedError(Status.UNAVAILABLE),
                            VRpc.VRpcResult.createServerOk(
                                    VirtualRpcResponse.getDefaultInstance()));

            assertThat(result.getStatus().isOk()).isTrue();
            assertThat(listener.getCounter("rpcMethod", call.name(), "operations").get().getCount())
                    .isOne();
            assertThat(listener.getCounter("rpcMethod", call.name(), "attempts").get().getCount())
                    .isEqualTo(2);
            if (fault == Fault.NONE) {
                assertThat(spans.awaitAllEnded()).hasSize(3);
                assertThat(spans.attempts())
                        .hasSize(2)
                        .containsOnly("Bigtable/" + call.name() + "/attempt");
                assertThat(spans.sessionAttempts()).isEqualTo(2);
            } else {
                assertThat(spans.thrown()).as("the fault fired").isPositive();
            }
        }
    }

    /** Runs one session call whose attempts end as scripted, and returns its result. */
    private static VRpc.VRpcResult onSession(
            SessionCall call,
            ApiTracerFactory tracerFactory,
            ClientMetrics metrics,
            VRpc.VRpcResult... attempts)
            throws Exception {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        try {
            ClientInfo client =
                    ClientInfo.builder()
                            .setInstanceName(InstanceName.of("p", "i"))
                            .setAppProfileId("")
                            .build();
            MetricsImpl tracers =
                    new MetricsImpl(
                            new MetricRegistry(),
                            client,
                            tracerFactory,
                            null,
                            metrics.openTelemetry(),
                            Tags.getTagger(),
                            Stats.getStatsRecorder(),
                            executor);
            Deadline deadline = Deadline.after(10, TimeUnit.SECONDS);
            VRpcTracer tracer =
                    tracers.newTableTracer(
                            SessionPoolInfo.create(client, VRpcDescriptor.TABLE_SESSION, "t"),
                            call.descriptor,
                            deadline);
            Queue<VRpc.VRpcResult> script = new ArrayDeque<>(Arrays.asList(attempts));
            CompletableFuture<VRpc.VRpcResult> done = new CompletableFuture<>();
            new RetryingVRpc<>(() -> new ScriptedAttempt(call.response, script.remove()), null)
                    .start(
                            call.request,
                            VRpc.VRpcCallContext.create(deadline, true, tracer),
                            new VRpc.VRpcListener<Message>() {
                                @Override
                                public void onMessage(Message response) {}

                                @Override
                                public void onClose(VRpc.VRpcResult result) {
                                    done.complete(result);
                                }
                            });
            return done.get(10, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    /** One attempt of a session call, which ends with the given result. */
    private static final class ScriptedAttempt implements VRpc<Message, Message> {

        private final Message response;
        private final VRpcResult result;

        private ScriptedAttempt(Message response, VRpcResult result) {
            this.response = response;
            this.result = result;
        }

        @Override
        public void start(
                Message request, VRpcCallContext context, VRpcListener<Message> listener) {
            context.getExecutor()
                    .execute(
                            () -> {
                                if (result.getStatus().isOk()) {
                                    listener.onMessage(response);
                                }
                                listener.onClose(result);
                            });
        }

        @Override
        public void cancel(String message, Throwable cause) {}

        @Override
        public boolean isDone() {
            return false;
        }

        @Override
        public void requestNext() {}
    }

    @Test
    void nothingIsSetWhenTracingIsOff() {
        BigtableDataSettings.Builder settings = BigtableDataSettings.newBuilder();
        settings.setProjectId("p").setInstanceId("i");

        BigtableDataClients.applyTracing(settings, null);

        assertThat(settings.stubSettings().getTracerFactory())
                .isSameAs(BaseApiTracerFactory.getInstance());
    }

    private static ApiTracerContext artifactOnly() {
        return ApiTracerContext.newBuilder()
                .setLibraryMetadata(
                        LibraryMetadata.newBuilder()
                                .setArtifactName(BigtableTracing.ARTIFACT)
                                .build())
                .build();
    }

    private static String attribute(SpanData span, String key) {
        return span.getAttributes().get(AttributeKey.stringKey(key));
    }

    private static GrpcEventLoops.LeasedClient<BigtableDataClient> open(
            RecordingBigtableService service,
            Rpc rpc,
            MetricListener listener,
            Consumer<BigtableDataSettings.Builder> tracing)
            throws Exception {
        BigtableDataSettings.Builder settings =
                BigtableDataClients.settings(
                        TABLE, null, ClientEndpoint.emulator(service.endpoint()), null);
        ClientMetrics metrics =
                BigtableClientMetrics.register(listener.getMetricGroup(), rpc.name());
        BigtableDataClients.applyClientMetrics(settings, metrics, false);
        tracing.accept(settings);
        return BigtableClients.openData(settings);
    }

    /**
     * The client records an operation after it completes the call, so the call can return first.
     */
    private static void awaitOperation(MetricListener listener, Rpc rpc) throws Exception {
        Awaits.await(
                "the client to record the operation",
                Duration.ofSeconds(10),
                () -> counter(listener, rpc, "operations") > 0);
    }

    private static long counter(MetricListener listener, Rpc rpc, String leaf) {
        return listener.getCounter("rpcMethod", rpc.name(), leaf).orElseThrow().getCount();
    }
}
