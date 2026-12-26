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

package io.github.flink.gcp.connector.bigquery;

import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcTransportChannel;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.rpc.TransportChannelProvider;
import com.google.api.gax.tracing.OpenTelemetryTracingFactory;
import com.google.cloud.bigquery.storage.v1.AppendRowsRequest;
import com.google.cloud.bigquery.storage.v1.AppendRowsResponse;
import com.google.cloud.bigquery.storage.v1.BaseBigQueryReadClient;
import com.google.cloud.bigquery.storage.v1.BaseBigQueryReadSettings;
import com.google.cloud.bigquery.storage.v1.BigQueryReadClient;
import com.google.cloud.bigquery.storage.v1.BigQueryReadGrpc;
import com.google.cloud.bigquery.storage.v1.BigQueryReadSettings;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteClient;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteGrpc;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteSettings;
import com.google.cloud.bigquery.storage.v1.CreateReadSessionRequest;
import com.google.cloud.bigquery.storage.v1.ProtoRows;
import com.google.cloud.bigquery.storage.v1.ProtoSchemaConverter;
import com.google.cloud.bigquery.storage.v1.ReadRowsRequest;
import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import com.google.cloud.bigquery.storage.v1.ReadSession;
import com.google.cloud.bigquery.storage.v1.StreamWriter;
import com.google.protobuf.Timestamp;
import io.github.flink.gcp.connector.base.lifecycle.Closers;
import io.github.flink.gcp.connector.base.rpc.EmulatorChannels;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.ReadWriteSpan;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.SpanProcessor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static io.github.flink.gcp.connector.testutils.Awaits.await;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the Storage Read and Write clients trace of a session creation, a row stream and an append
 * on a dedicated connection (ADR-0222, #2553). Pooled connections and the unary Write calls are not
 * covered here.
 *
 * <p>The server can hold a read call open, so a span that covers the call is open while it does.
 * The cases read which spans are open at that point instead of how long the spans lasted.
 *
 * <p>A failure means a client release changed what it records: re-examine ADR-0222.
 */
@Timeout(60)
class BigQueryStorageTracingTest {

    private static final String LOOPBACK = "127.0.0.1";

    private static final String READ = "com.google.cloud.bigquery.storage.v1.read.";

    /**
     * gax names an operation's span with a dot before the method, and an attempt's with a slash.
     */
    private static final String GENERATED_READ = "google.cloud.bigquery.storage.v1.BigQueryRead";

    private static final String STREAM = "projects/p/datasets/d/tables/t/streams/s";

    private final RecordingSpanProcessor spans = new RecordingSpanProcessor();
    private final CountDownLatch received = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final CountDownLatch releaseRest = new CountDownLatch(1);

    private OpenTelemetrySdk openTelemetry;
    private Server server;
    private GrpcEventLoops.LeasedClient<GrpcTransportChannel> channel;

    @BeforeEach
    void start() throws Exception {
        openTelemetry =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(
                                SdkTracerProvider.builder().addSpanProcessor(spans).build())
                        .build();
        server =
                NettyServerBuilder.forAddress(new InetSocketAddress(LOOPBACK, 0))
                        .addService(new HeldReadService())
                        .addService(new AcknowledgingWriteService())
                        .build()
                        .start();
    }

    @AfterEach
    void stop() throws Exception {
        release.countDown();
        releaseRest.countDown();
        Closers.closeAll(channel, server == null ? null : server::shutdownNow, openTelemetry);
    }

    @Test
    void theReadClientsOwnTracingDoesNotCoverTheSessionCallTheConnectorMakes() throws Exception {
        try (BigQueryReadClient client = BigQueryReadClient.create(nativelyTraced())) {
            Future<ReadSession> session =
                    client.createReadSessionCallable()
                            .futureCall(CreateReadSessionRequest.getDefaultInstance());
            awaitReceived();

            assertThat(spans.open()).isEmpty();
            release.countDown();
            session.get();
            assertThat(spans.started)
                    .containsExactly(
                            READ + "createReadSessionCallable",
                            READ + "stub.createReadSessionCallable");
        }
    }

    /** The control: the blocking method, which the connector does not call, is covered. */
    @Test
    void theReadClientsOwnTracingCoversTheBlockingSessionCall() throws Exception {
        try (BigQueryReadClient client = BigQueryReadClient.create(nativelyTraced())) {
            Future<ReadSession> session =
                    CompletableFuture.supplyAsync(
                            () ->
                                    client.createReadSession(
                                            CreateReadSessionRequest.getDefaultInstance()));
            awaitReceived();

            assertThat(spans.open()).containsExactly(READ + "createReadSession");
            release.countDown();
            session.get();
            assertThat(spans.open()).isEmpty();
        }
    }

    @Test
    void theReadClientsOwnTracingDoesNotCoverReadRows() throws Exception {
        try (BigQueryReadClient client = BigQueryReadClient.create(nativelyTraced())) {
            Iterator<ReadRowsResponse> rows =
                    client.readRowsCallable().call(ReadRowsRequest.getDefaultInstance()).iterator();
            awaitReceived();

            assertThat(spans.open()).isEmpty();
            release.countDown();
            rows.next();
            assertThat(spans.open()).isEmpty();
            releaseRest.countDown();
            rows.next();
            assertThat(rows.hasNext()).isFalse();
            assertThat(spans.started)
                    .containsExactly(READ + "readRowsCallable", READ + "stub.readRowsCallable");
        }
    }

    /** A client the connector does not use, and the control for the read client below. */
    @Test
    void gaxTracingCoversTheSessionCallOfTheGeneratedReadClient() throws Exception {
        try (BaseBigQueryReadClient client = generatedClientTracedByGax()) {
            Future<ReadSession> session =
                    client.createReadSessionCallable()
                            .futureCall(CreateReadSessionRequest.getDefaultInstance());
            awaitReceived();

            assertThat(spans.open())
                    .containsExactlyInAnyOrder(
                            GENERATED_READ + ".CreateReadSession",
                            GENERATED_READ + "/CreateReadSession");
            release.countDown();
            session.get();
            awaitNoOpenSpan();
        }
    }

    /** The same for the row stream. */
    @Test
    void gaxTracingCoversReadRowsOfTheGeneratedReadClient() throws Exception {
        try (BaseBigQueryReadClient client = generatedClientTracedByGax()) {
            Iterator<ReadRowsResponse> rows =
                    client.readRowsCallable().call(ReadRowsRequest.getDefaultInstance()).iterator();
            awaitReceived();

            assertThat(spans.open())
                    .containsExactlyInAnyOrder(
                            GENERATED_READ + ".ReadRows", GENERATED_READ + "/ReadRows");
            release.countDown();
            rows.next();
            assertThat(spans.open())
                    .containsExactlyInAnyOrder(
                            GENERATED_READ + ".ReadRows", GENERATED_READ + "/ReadRows");
            releaseRest.countDown();
            rows.next();
            assertThat(rows.hasNext()).isFalse();
            awaitNoOpenSpan();
        }
    }

    @Test
    void gaxTracingNeverReachesTheReadClient() throws Exception {
        BigQueryReadSettings.Builder settings = readSettings();
        settings.getStubSettingsBuilder()
                .setTracerFactory(new OpenTelemetryTracingFactory(openTelemetry));
        release.countDown();
        releaseRest.countDown();
        try (BigQueryReadClient client = BigQueryReadClient.create(settings.build())) {
            client.createReadSessionCallable().call(CreateReadSessionRequest.getDefaultInstance());
            assertThat(client.readRowsCallable().call(ReadRowsRequest.getDefaultInstance()))
                    .hasSize(2);
        }

        assertThat(spans.started).isEmpty();
    }

    @Test
    void gaxTracingRecordsOneSpanPerAppendConnection() throws Exception {
        BigQueryWriteSettings.Builder settings =
                BigQueryWriteSettings.newBuilder()
                        .setCredentialsProvider(NoCredentialsProvider.create())
                        .setTransportChannelProvider(
                                plaintext(
                                        BigQueryWriteSettings
                                                .defaultGrpcTransportProviderBuilder()));
        settings.getStubSettingsBuilder()
                .setTracerFactory(new OpenTelemetryTracingFactory(openTelemetry));
        try (BigQueryWriteClient client = BigQueryWriteClient.create(settings.build())) {
            try (StreamWriter writer =
                    StreamWriter.newBuilder(STREAM, client)
                            .setWriterSchema(
                                    ProtoSchemaConverter.convert(Timestamp.getDescriptor()))
                            .build()) {
                ProtoRows row =
                        ProtoRows.newBuilder()
                                .addSerializedRows(
                                        Timestamp.newBuilder().setSeconds(1).build().toByteString())
                                .build();
                for (int append = 0; append < 3; append++) {
                    writer.append(row).get();
                }

                assertThat(spans.started).singleElement().asString().contains("AppendRows");
                assertThat(spans.ended).isEmpty();
            }
            awaitNoOpenSpan();
        }
    }

    /** An attempt's span can end just after its call returns. */
    private void awaitNoOpenSpan() throws InterruptedException {
        await(
                "every span to end",
                Duration.ofSeconds(30),
                () -> spans.open().isEmpty(),
                () -> "open spans: " + spans.open());
    }

    private void awaitReceived() throws InterruptedException {
        assertThat(received.await(30, TimeUnit.SECONDS)).as("the server got the call").isTrue();
    }

    private BaseBigQueryReadClient generatedClientTracedByGax() throws Exception {
        BaseBigQueryReadSettings.Builder settings =
                BaseBigQueryReadSettings.newBuilder()
                        .setCredentialsProvider(NoCredentialsProvider.create())
                        .setTransportChannelProvider(
                                plaintext(
                                        BaseBigQueryReadSettings
                                                .defaultGrpcTransportProviderBuilder()));
        settings.getStubSettingsBuilder()
                .setTracerFactory(new OpenTelemetryTracingFactory(openTelemetry));
        return BaseBigQueryReadClient.create(settings.build());
    }

    private BigQueryReadSettings nativelyTraced() throws Exception {
        return readSettings()
                .setEnableOpenTelemetryTracing(true)
                .setOpenTelemetryTracerProvider(openTelemetry.getTracerProvider())
                .build();
    }

    private BigQueryReadSettings.Builder readSettings() throws IOException {
        return BigQueryReadSettings.newBuilder()
                .setCredentialsProvider(NoCredentialsProvider.create())
                .setTransportChannelProvider(
                        plaintext(BigQueryReadSettings.defaultGrpcTransportProviderBuilder()));
    }

    /** A channel of the test's own: gax cannot build a plaintext one under a client certificate. */
    private TransportChannelProvider plaintext(InstantiatingGrpcChannelProvider.Builder defaults)
            throws IOException {
        channel =
                EmulatorChannels.openLeasedPlaintextChannel(
                        defaults,
                        EmulatorEndpoint.parse(LOOPBACK + ":" + server.getPort(), "endpoint"));
        return EmulatorChannels.fixedProvider(channel);
    }

    /** Holds a session's answer, and a row stream before and after its first response. */
    private final class HeldReadService extends BigQueryReadGrpc.BigQueryReadImplBase {

        @Override
        public void createReadSession(
                CreateReadSessionRequest request, StreamObserver<ReadSession> observer) {
            received.countDown();
            hold(release);
            observer.onNext(ReadSession.getDefaultInstance());
            observer.onCompleted();
        }

        @Override
        public void readRows(ReadRowsRequest request, StreamObserver<ReadRowsResponse> observer) {
            received.countDown();
            hold(release);
            observer.onNext(ReadRowsResponse.newBuilder().setRowCount(1).build());
            hold(releaseRest);
            observer.onNext(ReadRowsResponse.newBuilder().setRowCount(1).build());
            observer.onCompleted();
        }

        private void hold(CountDownLatch until) {
            try {
                until.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Acknowledges every append at once. */
    private static final class AcknowledgingWriteService
            extends BigQueryWriteGrpc.BigQueryWriteImplBase {

        @Override
        public StreamObserver<AppendRowsRequest> appendRows(
                StreamObserver<AppendRowsResponse> observer) {
            return new StreamObserver<>() {
                @Override
                public void onNext(AppendRowsRequest request) {
                    observer.onNext(
                            AppendRowsResponse.newBuilder()
                                    .setAppendResult(
                                            AppendRowsResponse.AppendResult.getDefaultInstance())
                                    .build());
                }

                @Override
                public void onError(Throwable error) {}

                @Override
                public void onCompleted() {
                    observer.onCompleted();
                }
            };
        }
    }

    /** Keeps the names of the spans that started and of those that ended. */
    private static final class RecordingSpanProcessor implements SpanProcessor {

        private final List<String> started = new CopyOnWriteArrayList<>();
        private final List<String> ended = new CopyOnWriteArrayList<>();

        List<String> open() {
            List<String> open = new CopyOnWriteArrayList<>(started);
            ended.forEach(open::remove);
            return open;
        }

        @Override
        public void onStart(Context parentContext, ReadWriteSpan span) {
            started.add(span.getName());
        }

        @Override
        public boolean isStartRequired() {
            return true;
        }

        @Override
        public void onEnd(ReadableSpan span) {
            ended.add(span.getName());
        }

        @Override
        public boolean isEndRequired() {
            return true;
        }
    }
}
