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

package io.github.flink.gcp.connector.cloudtasks.sink.writer;

import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.util.InstantiationUtil;

import com.google.api.core.ApiFunction;
import com.google.api.core.ApiFuture;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.core.GoogleCredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.ChannelPoolSettings;
import com.google.api.gax.grpc.GrpcTransportChannel;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.rpc.ApiCallContext;
import com.google.api.gax.rpc.TransportChannelProvider;
import com.google.api.gax.rpc.UnaryCallable;
import com.google.api.gax.tracing.CompositeTracerFactory;
import com.google.api.gax.tracing.OpenTelemetryMetricsFactory;
import com.google.api.gax.tracing.OpenTelemetryTracingFactory;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.tasks.v2.CloudTasksSettings;
import com.google.cloud.tasks.v2.CreateTaskRequest;
import com.google.cloud.tasks.v2.Task;
import com.google.cloud.tasks.v2.stub.CloudTasksStub;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.cloudtasks.CloudTasksClientMetrics;
import io.github.flink.gcp.connector.cloudtasks.sink.CloudTasksCreateTaskSink;
import io.github.flink.gcp.connector.cloudtasks.sink.CloudTasksSinkConfig;
import io.github.flink.gcp.connector.cloudtasks.sink.CloudTasksStagedCreateTaskSink;
import io.github.flink.gcp.connector.cloudtasks.sink.CloudTasksStagedOptions;
import io.github.flink.gcp.connector.cloudtasks.sink.CloudTasksWriterOptions;
import io.github.flink.gcp.connector.testutils.EventLoopObserver;
import io.github.flink.gcp.connector.testutils.FirstByteServer;
import io.github.flink.gcp.connector.testutils.ServiceAccountKeyFiles;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DefaultTaskCreatorFactory}. */
class DefaultTaskCreatorFactoryTest {

    /** A Private Service Connect name, the kind of endpoint Cloud Tasks is reached through. */
    private static final ServiceEndpoint ENDPOINT =
            ServiceEndpoint.parse("cloudtasks-psc.p.googleapis.com", "endpoint");

    @TempDir Path tempDir;

    @AfterEach
    void noLeaseIsLeftOpen() {
        // The event-loop group is process-wide, so a creator left open would keep it running into
        // the next test and hide a release that never happened.
        assertThat(GrpcEventLoops.isRunning()).as("an event-loop lease was left open").isFalse();
    }

    @Test
    void configuredCredentialsReachTheClientSettings() throws Exception {
        Path keyFile = ServiceAccountKeyFiles.create(tempDir);

        CloudTasksSettings settings =
                DefaultTaskCreatorFactory.productionSettings(
                                CloudTasksCredentials.load(keyFile.toString()), null, null)
                        .build();

        assertThat(settings.getCredentialsProvider()).isInstanceOf(FixedCredentialsProvider.class);
        assertThat(settings.getCredentialsProvider().getCredentials())
                .isInstanceOf(ServiceAccountCredentials.class);
    }

    @Test
    void absentConfiguredCredentialsLeaveApplicationDefaultsInEffect() throws Exception {
        CloudTasksSettings settings =
                DefaultTaskCreatorFactory.productionSettings(null, null, null).build();

        assertThat(settings.getCredentialsProvider()).isInstanceOf(GoogleCredentialsProvider.class);
    }

    @Test
    void aConfiguredChannelPoolSizesTheProductionTransport() throws Exception {
        CloudTasksSettings settings =
                DefaultTaskCreatorFactory.productionSettings(null, null, 4).build();

        InstantiatingGrpcChannelProvider provider =
                (InstantiatingGrpcChannelProvider) settings.getTransportChannelProvider();
        assertThat(provider.getChannelPoolSettings())
                .isEqualTo(ChannelPoolSettings.staticallySized(4));
        // Sizing the pool must not cost the one provider-level default the service's builder
        // carries: the unbounded inbound message size a bare provider builder would cap at gRPC's
        // 4 MiB. The endpoint is not asserted because it never lives on the provider — the client
        // context applies it either way.
        assertThat(provider.toBuilder().getMaxInboundMessageSize()).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    void theClientDefaultTransportIsASingleChannel() throws Exception {
        // Pins the SDK default that ADR-0134's "unset = one channel" claim rests on; the unset arm
        // itself touches no transport code. If a gax bump fails this, the factory is not at fault:
        // update ADR-0134, the channelPoolSize javadoc and the docs' throughput formula instead.
        CloudTasksSettings settings =
                DefaultTaskCreatorFactory.productionSettings(null, null, null).build();

        InstantiatingGrpcChannelProvider provider =
                (InstantiatingGrpcChannelProvider) settings.getTransportChannelProvider();
        assertThat(provider.getChannelPoolSettings())
                .isEqualTo(ChannelPoolSettings.staticallySized(1));
    }

    @Test
    void aConfiguredEndpointReachesBothClientsSettingsWithEitherTransport() throws Exception {
        // The resized provider carries no endpoint of its own, so the settings' endpoint is the
        // one the client resolves with a pool as without one.
        for (Integer pool : new Integer[] {null, 4}) {
            assertThat(
                            DefaultTaskCreatorFactory.productionSettings(null, ENDPOINT, pool)
                                    .build()
                                    .getEndpoint())
                    .as("the creator's endpoint with channel pool %s", pool)
                    .isEqualTo("cloudtasks-psc.p.googleapis.com:443");
        }
        assertThat(
                        DefaultTaskCreatorFactory.retentionSettings(null, ENDPOINT)
                                .build()
                                .getEndpoint())
                .isEqualTo("cloudtasks-psc.p.googleapis.com:443");
    }

    @Test
    void withoutAConfiguredEndpointBothClientsKeepTheirDefault() throws Exception {
        // Compared with the SDK's own settings built here rather than with the static default: a
        // GOOGLE_CLOUD_UNIVERSE_DOMAIN in the environment moves the built endpoint, not that
        // constant.
        assertThat(
                        DefaultTaskCreatorFactory.productionSettings(null, null, null)
                                .build()
                                .getEndpoint())
                .isEqualTo(CloudTasksSettings.newBuilder().build().getEndpoint());
        assertThat(DefaultTaskCreatorFactory.retentionSettings(null, null).build().getEndpoint())
                .isEqualTo(
                        com.google.cloud.tasks.v2beta3.CloudTasksSettings.newBuilder()
                                .build()
                                .getEndpoint());
    }

    @Test
    void theFactoryCarriesItsEndpointAndCredentialsToTheCreatorAndTheReadback() throws Exception {
        // Through create() and the readback's own opener, on both transports. The channels
        // connect lazily, so nothing here talks to the service.
        Path keyFile = ServiceAccountKeyFiles.create(tempDir);
        for (Integer pool : new Integer[] {null, 2}) {
            DefaultTaskCreatorFactory factory =
                    new DefaultTaskCreatorFactory(
                            keyFile.toString(), ClientEndpoint.service(ENDPOINT), pool);
            try (var creator =
                    (DefaultTaskCreatorFactory.CloudTasksClientAdapter)
                            factory.create(null, null)) {
                CloudTasksSettings settings = creator.client().getSettings();
                assertThat(settings.getEndpoint())
                        .as("the creator's endpoint with channel pool %s", pool)
                        .isEqualTo(ENDPOINT.getTarget());
                assertThat(settings.getCredentialsProvider().getCredentials())
                        .isInstanceOf(ServiceAccountCredentials.class);
            }
            try (var readback = factory.openRetentionClient(null)) {
                var settings = readback.client().getSettings();
                assertThat(settings.getEndpoint()).isEqualTo(ENDPOINT.getTarget());
                assertThat(settings.getCredentialsProvider().getCredentials())
                        .isInstanceOf(ServiceAccountCredentials.class);
            }
        }
    }

    /**
     * A configured endpoint is dialled over TLS by the creator the factory builds, with the
     * client's default transport and with a resized pool. The first byte the loopback server reads
     * is a TLS handshake record, where the emulator arm's plaintext channel would send HTTP/2's
     * preface. The key file only lets the client be created without application-default
     * credentials: gRPC asks the credentials for a token once the connection is ready, and the
     * server closes it after that byte, so no token is requested.
     */
    @Test
    void aConfiguredEndpointIsDialledOverTlsByTheCreatorWithEitherTransport() throws Exception {
        Path keyFile = ServiceAccountKeyFiles.create(tempDir);
        for (Integer pool : new Integer[] {null, 2}) {
            try (FirstByteServer server = new FirstByteServer();
                    TaskCreator creator =
                            new DefaultTaskCreatorFactory(
                                            keyFile.toString(), loopback(server), pool)
                                    .create(null, null)) {
                ApiFuture<Task> call =
                        creator.createTask(
                                CreateTaskRequest.newBuilder()
                                        .setParent("projects/p/locations/l/queues/q")
                                        .build());
                try {
                    assertThat(server.firstByte(call))
                            .as("the first byte with channel pool %s", pool)
                            .isEqualTo(FirstByteServer.TLS_HANDSHAKE);
                } finally {
                    call.cancel(true);
                }
            }
        }
    }

    /**
     * A readback that fails names the configured endpoint through the factory's own call, not only
     * through the message helper, and still keeps no cause. The client's opening fails here as a
     * call would, so the test spends none of the client's retry budget.
     */
    @Test
    void aFailedReadbackNamesTheConfiguredEndpointItWasSentTo() {
        ClientEndpoint endpoint =
                ClientEndpoint.service(ServiceEndpoint.parse("cloudtasks.example.com", "endpoint"));
        DefaultTaskCreatorFactory factory =
                new DefaultTaskCreatorFactory(null, endpoint, null) {
                    @Override
                    GrpcEventLoops.LeasedClient<com.google.cloud.tasks.v2beta3.CloudTasksClient>
                            openRetentionClient(@Nullable OpenTelemetry openTelemetry) {
                        throw io.grpc.Status.UNAVAILABLE
                                .withDescription("private vendor payload")
                                .asRuntimeException();
                    }
                };

        assertThatThrownBy(
                        () -> factory.readQueueRetention("projects/p/locations/l/queues/q", null))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("status=UNAVAILABLE, endpoint=cloudtasks.example.com:443;")
                .hasMessageNotContaining("private")
                .hasNoCause();
    }

    /** As above, for the v2beta3 client the factory opens for the retention readback. */
    @Test
    void aConfiguredEndpointIsDialledOverTlsByTheRetentionReadback() throws Exception {
        Path keyFile = ServiceAccountKeyFiles.create(tempDir);
        try (FirstByteServer server = new FirstByteServer();
                var client =
                        new DefaultTaskCreatorFactory(keyFile.toString(), loopback(server), null)
                                .openRetentionClient(null)) {
            ApiFuture<com.google.cloud.tasks.v2beta3.Queue> call =
                    client.client()
                            .getQueueCallable()
                            .futureCall(
                                    com.google.cloud.tasks.v2beta3.GetQueueRequest.newBuilder()
                                            .setName("projects/p/locations/l/queues/q")
                                            .build());
            try {
                assertThat(server.firstByte(call)).isEqualTo(FirstByteServer.TLS_HANDSHAKE);
            } finally {
                call.cancel(true);
            }
        }
    }

    /**
     * The readback at a configured endpoint passes the emulator precondition and opens its client
     * through {@link DefaultTaskCreatorFactory#openRetentionClient(OpenTelemetry)}, which the two
     * tests above dial. The opener stops the call there, so nothing is dialled.
     */
    @Test
    void theReadbackAtAConfiguredEndpointOpensTheFactorysOwnClient() {
        DefaultTaskCreatorFactory factory =
                new DefaultTaskCreatorFactory(null, ClientEndpoint.service(ENDPOINT), null) {
                    private static final long serialVersionUID = 1L;

                    @Override
                    GrpcEventLoops.LeasedClient<com.google.cloud.tasks.v2beta3.CloudTasksClient>
                            openRetentionClient(@Nullable OpenTelemetry openTelemetry)
                                    throws IOException {
                        throw new IOException("opened the factory's readback client");
                    }
                };

        assertThatThrownBy(
                        () -> factory.readQueueRetention("projects/p/locations/l/queues/q", null))
                .isInstanceOf(IOException.class)
                .hasMessage("opened the factory's readback client");
    }

    private static ClientEndpoint loopback(FirstByteServer server) {
        return ClientEndpoint.service(
                ServiceEndpoint.parse("127.0.0.1:" + server.port(), "endpoint"));
    }

    @Test
    void theProductionArmInstallsGaxsFactoriesForClientMetricsAndTracing() throws Exception {
        // Through create() on the arm no emulator job reaches; the ITCase covers the emulator arm.
        // The channels connect lazily, so nothing here talks to the service. A factory's class
        // does not show that it records anything: the tracing tests below show that.
        Path keyFile = ServiceAccountKeyFiles.create(tempDir);
        DefaultTaskCreatorFactory factory =
                new DefaultTaskCreatorFactory(
                        keyFile.toString(), ClientEndpoint.serviceDefault(), null);
        try (OpenTelemetrySdk sdk = tracingSdk(InMemorySpanExporter.create());
                var metricsOnly =
                        (DefaultTaskCreatorFactory.CloudTasksClientAdapter)
                                factory.create(ClientMetrics.create("rpc.method"), null);
                var tracingOnly =
                        (DefaultTaskCreatorFactory.CloudTasksClientAdapter)
                                factory.create(null, sdk);
                var both =
                        (DefaultTaskCreatorFactory.CloudTasksClientAdapter)
                                factory.create(ClientMetrics.create("rpc.method"), sdk);
                var silent =
                        (DefaultTaskCreatorFactory.CloudTasksClientAdapter)
                                factory.create(null, null)) {
            assertThat(tracerFactory(metricsOnly)).isInstanceOf(OpenTelemetryMetricsFactory.class);
            assertThat(tracerFactory(tracingOnly)).isInstanceOf(OpenTelemetryTracingFactory.class);
            assertThat(tracerFactory(both)).isInstanceOf(CompositeTracerFactory.class);
            assertThat(tracerFactory(silent))
                    .isNotInstanceOfAny(
                            OpenTelemetryMetricsFactory.class,
                            OpenTelemetryTracingFactory.class,
                            CompositeTracerFactory.class);
        }
    }

    /**
     * The production creator records a span for {@code CreateTask} into the instance it is given.
     * The loopback server stops the call at its first byte and the test cancels it, which ends the
     * client's spans; a factory that fell back to gax's no-op tracer would record none.
     */
    @Test
    void theProductionCreatorRecordsItsCreateTaskSpan() throws Exception {
        Path keyFile = ServiceAccountKeyFiles.create(tempDir);
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        try (OpenTelemetrySdk sdk = tracingSdk(exporter);
                FirstByteServer server = new FirstByteServer();
                TaskCreator creator =
                        new DefaultTaskCreatorFactory(keyFile.toString(), loopback(server), null)
                                .create(null, sdk)) {
            ApiFuture<Task> call =
                    creator.createTask(
                            CreateTaskRequest.newBuilder()
                                    .setParent("projects/p/locations/l/queues/q")
                                    .build());
            try {
                server.firstByte(call);
            } finally {
                call.cancel(true);
            }
            assertThat(awaitMethodSpans(exporter, "google.cloud.tasks.v2.CloudTasks/CreateTask"))
                    .as("CreateTask spans among %s", exporter.getFinishedSpanItems())
                    .isNotEmpty();
        }
    }

    /** As above, for the v2beta3 client the retention readback opens. */
    @Test
    void theRetentionReadbackRecordsItsGetQueueSpan() throws Exception {
        Path keyFile = ServiceAccountKeyFiles.create(tempDir);
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        try (OpenTelemetrySdk sdk = tracingSdk(exporter);
                FirstByteServer server = new FirstByteServer();
                var client =
                        new DefaultTaskCreatorFactory(keyFile.toString(), loopback(server), null)
                                .openRetentionClient(sdk)) {
            ApiFuture<com.google.cloud.tasks.v2beta3.Queue> call =
                    client.client()
                            .getQueueCallable()
                            .futureCall(
                                    com.google.cloud.tasks.v2beta3.GetQueueRequest.newBuilder()
                                            .setName("projects/p/locations/l/queues/q")
                                            .build());
            try {
                server.firstByte(call);
            } finally {
                call.cancel(true);
            }
            assertThat(awaitMethodSpans(exporter, "google.cloud.tasks.v2beta3.CloudTasks/GetQueue"))
                    .as("GetQueue spans among %s", exporter.getFinishedSpanItems())
                    .isNotEmpty();
        }
    }

    /**
     * The readback opens its client with the instance the committer resolved; the loopback test
     * above opens the client directly, so only this one holds the hand-over.
     */
    @Test
    void theReadbackOpensItsClientWithTheInstanceItIsGiven() throws Exception {
        List<OpenTelemetry> opened = new ArrayList<>();
        DefaultTaskCreatorFactory factory =
                new DefaultTaskCreatorFactory(null, ClientEndpoint.service(ENDPOINT), null) {
                    private static final long serialVersionUID = 1L;

                    @Override
                    GrpcEventLoops.LeasedClient<com.google.cloud.tasks.v2beta3.CloudTasksClient>
                            openRetentionClient(@Nullable OpenTelemetry openTelemetry)
                                    throws IOException {
                        opened.add(openTelemetry);
                        throw new IOException("stopped before the client opened");
                    }
                };

        try (OpenTelemetrySdk sdk = tracingSdk(InMemorySpanExporter.create())) {
            assertThatThrownBy(
                            () ->
                                    factory.readQueueRetention(
                                            "projects/p/locations/l/queues/q", sdk))
                    .hasMessage("stopped before the client opened");
            assertThat(opened).containsExactly(sdk);
        }
    }

    private static OpenTelemetrySdk tracingSdk(InMemorySpanExporter exporter) {
        return OpenTelemetrySdk.builder()
                .setTracerProvider(
                        SdkTracerProvider.builder()
                                .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                                .build())
                .build();
    }

    /** Waits for the finished spans whose {@code rpc.method} is the given method. */
    private static List<SpanData> awaitMethodSpans(InMemorySpanExporter exporter, String method)
            throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (true) {
            List<SpanData> spans =
                    exporter.getFinishedSpanItems().stream()
                            .filter(
                                    span ->
                                            method.equals(
                                                    span.getAttributes()
                                                            .get(
                                                                    AttributeKey.stringKey(
                                                                            "rpc.method"))))
                            .collect(Collectors.toList());
            if (!spans.isEmpty() || System.nanoTime() >= deadline) {
                return spans;
            }
            Thread.sleep(50);
        }
    }

    private static Object tracerFactory(DefaultTaskCreatorFactory.CloudTasksClientAdapter adapter) {
        return adapter.client().getSettings().getStubSettings().getTracerFactory();
    }

    @Test
    void aProductionCreatorBuildsItsChannelsOnTheEventLoopGroup() throws Exception {
        // Both transports, the client's default one and a resized pool, which the lease must not
        // cost its size, at the default endpoint and at a configured one. The channels connect
        // lazily, so nothing here talks to the service.
        Path keyFile = ServiceAccountKeyFiles.create(tempDir);

        for (ClientEndpoint endpoint :
                new ClientEndpoint[] {
                    ClientEndpoint.serviceDefault(), ClientEndpoint.service(ENDPOINT)
                }) {
            for (Integer pool : new Integer[] {null, 2}) {
                EventLoopObserver.LoopStarts starts = loopStartsFromNow();
                TaskCreator creator =
                        new DefaultTaskCreatorFactory(keyFile.toString(), endpoint, pool)
                                .create(null, null);
                try {
                    assertThat(GrpcEventLoops.isRunning())
                            .as("the creator holds an event-loop lease")
                            .isTrue();
                    InstantiatingGrpcChannelProvider provider =
                            provider(
                                    ((DefaultTaskCreatorFactory.CloudTasksClientAdapter) creator)
                                            .client()
                                            .getSettings()
                                            .getTransportChannelProvider());
                    assertThat(provider.getChannelPoolSettings())
                            .as("%s with channel pool %s", endpoint, pool)
                            .isEqualTo(
                                    ChannelPoolSettings.staticallySized(pool == null ? 1 : pool));
                    assertBuildsChannelsOnTheGroup(provider, starts);
                } finally {
                    creator.close();
                }
                assertThat(GrpcEventLoops.isRunning())
                        .as("the creator released its lease")
                        .isFalse();
            }
        }
    }

    @Test
    void theRetentionReadbackBuildsItsChannelsOnTheEventLoopGroup() throws Exception {
        // A key file rather than ADC: the client resolves its credentials as it is created, and a
        // build machine need not have application-default credentials.
        Path keyFile = ServiceAccountKeyFiles.create(tempDir);
        for (ClientEndpoint endpoint :
                new ClientEndpoint[] {
                    ClientEndpoint.serviceDefault(), ClientEndpoint.service(ENDPOINT)
                }) {
            EventLoopObserver.LoopStarts starts = loopStartsFromNow();
            try (var client =
                    new DefaultTaskCreatorFactory(keyFile.toString(), endpoint, null)
                            .openRetentionClient(null)) {
                assertBuildsChannelsOnTheGroup(
                        provider(client.client().getSettings().getTransportChannelProvider()),
                        starts);
            }
        }
    }

    private static InstantiatingGrpcChannelProvider provider(TransportChannelProvider provider) {
        assertThat(provider).isInstanceOf(InstantiatingGrpcChannelProvider.class);
        return (InstantiatingGrpcChannelProvider) provider;
    }

    /**
     * Takes a baseline of the group's count of event loops started while it runs, before a client
     * opens its lease ({@link EventLoopObserver}).
     */
    private static EventLoopObserver.LoopStarts loopStartsFromNow() {
        return EventLoopObserver.loopStartsFromNow(
                GrpcEventLoops::isRunning, GrpcEventLoops::loopsStartedWhileRunning);
    }

    /**
     * Builds a channel through the provider's configurator, connects it to a local socket and
     * checks that one of the connector's group's event loops started for it. The client's own
     * channels connect lazily, so no loop has started before this channel registers.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private static void assertBuildsChannelsOnTheGroup(
            InstantiatingGrpcChannelProvider provider, EventLoopObserver.LoopStarts starts)
            throws Exception {
        assertThat(starts.anyStarted())
                .as("a group event loop started before the channel connects")
                .isFalse();
        ApiFunction<ManagedChannelBuilder, ManagedChannelBuilder> configurator =
                provider.toBuilder().getChannelConfigurator();
        assertThat(configurator).as("the provider carries the lease's configurator").isNotNull();
        try (ServerSocket server = new ServerSocket(0)) {
            ManagedChannel channel =
                    configurator
                            .apply(
                                    NettyChannelBuilder.forAddress(
                                                    "127.0.0.1", server.getLocalPort())
                                            .usePlaintext())
                            .build();
            try {
                channel.getState(true);
                assertThat(starts.awaitAnyStarted())
                        .as("a group event loop started for the channel")
                        .isTrue();
            } finally {
                channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void rejectsAChannelPoolBesideAnEmulatorEndpoint() {
        // The sink builder and the table factory refuse the combination first; this keeps the
        // impossible state unrepresentable at the factory too (ADR-0081, ADR-0134).
        assertThatThrownBy(
                        () ->
                                new DefaultTaskCreatorFactory(
                                        null,
                                        ClientEndpoint.emulator(
                                                EmulatorEndpoint.parse(
                                                        "localhost:8123", "emulatorEndpoint")),
                                        4))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("channelPoolSize");
    }

    @Test
    void anEmulatorCreatorRunsItsOwnPlaintextChannelOnTheEventLoopGroup() throws Exception {
        // Both target forms EmulatorEndpoint accepts: host:port, and a scheme-prefixed gRPC target,
        // whose resolver scheme the channel keeps rather than splitting it into a host and a port.
        // A socket each, so that a reconnect left over from one form cannot answer for the other.
        for (String scheme : new String[] {"", "dns:///"}) {
            try (ServerSocket server = new ServerSocket(0)) {
                server.setSoTimeout(10_000);
                String target = scheme + "127.0.0.1:" + server.getLocalPort();
                EventLoopObserver.LoopStarts starts = loopStartsFromNow();
                TaskCreator creator =
                        new DefaultTaskCreatorFactory(
                                        null,
                                        ClientEndpoint.emulator(
                                                EmulatorEndpoint.parse(target, "emulatorEndpoint")),
                                        null)
                                .create(null, null);
                try {
                    DefaultTaskCreatorFactory.CloudTasksClientAdapter adapter =
                            (DefaultTaskCreatorFactory.CloudTasksClientAdapter) creator;
                    TransportChannelProvider provider =
                            adapter.client().getSettings().getTransportChannelProvider();
                    assertThat(provider.shouldAutoClose())
                            .as("the client does not close the caller-owned channel")
                            .isFalse();
                    assertThat(adapter.client().getSettings().getCredentialsProvider())
                            .isInstanceOf(NoCredentialsProvider.class);

                    ManagedChannel channel =
                            (ManagedChannel)
                                    ((GrpcTransportChannel) provider.getTransportChannel())
                                            .getChannel();
                    channel.getState(true);
                    // The connection reaching this socket, opening with HTTP/2's cleartext
                    // preface rather than a TLS handshake, shows the target resolved to it and
                    // the channel is plaintext; the group's count shows the channel runs on it.
                    try (Socket accepted = server.accept()) {
                        accepted.setSoTimeout(10_000);
                        byte[] preface = new byte[3];
                        accepted.getInputStream().readNBytes(preface, 0, 3);
                        assertThat(new String(preface, StandardCharsets.US_ASCII))
                                .as("the first bytes %s sends", target)
                                .isEqualTo("PRI");
                    }
                    assertThat(starts.awaitAnyStarted())
                            .as("a group event loop started for %s", target)
                            .isTrue();
                } finally {
                    creator.close();
                }
                assertThat(GrpcEventLoops.isRunning())
                        .as("the creator released both leases")
                        .isFalse();
            }
        }
    }

    @Test
    void theSinkPassesItsConfigurationIntoTheProductionFactory() {
        // The production createWriter wiring is three config lookups, and a dropped or swapped
        // one compiles — getMaxInFlightTasks() autoboxes into the Integer parameter — so the
        // factory the sink builds is asserted field by field.
        CloudTasksSinkConfig<String> config =
                TestSinkConfigs.config(
                        TestSinkConfigs.builder()
                                .serviceAccountKeyFile("/var/run/secrets/gcp/key.json")
                                .endpoint("cloudtasks-psc.p.googleapis.com")
                                .writerOptions(
                                        CloudTasksWriterOptions.builder()
                                                .channelPoolSize(3)
                                                .build()));

        DefaultTaskCreatorFactory factory =
                new CloudTasksCreateTaskSink<>(config).taskCreatorFactory();

        assertThat(factory.serviceAccountKeyFile()).isEqualTo("/var/run/secrets/gcp/key.json");
        assertThat(factory.endpoint()).isEqualTo(ClientEndpoint.service(ENDPOINT));
        assertThat(factory.channelPoolSize()).isEqualTo(3);
    }

    @Test
    void theStagedSinkPassesItsConfigurationIntoTheFactoryItReadsBackAndCreatesWith() {
        // The committer's factory serves both the readback and the creator, so the endpoint must
        // reach it as it reaches the eager writer's.
        CloudTasksSinkConfig<String> config =
                TestSinkConfigs.config(
                        TestSinkConfigs.builder()
                                .serviceAccountKeyFile("/var/run/secrets/gcp/key.json")
                                .endpoint("cloudtasks-psc.p.googleapis.com")
                                .writerOptions(
                                        CloudTasksWriterOptions.builder()
                                                .channelPoolSize(3)
                                                .build()));
        DefaultTaskCreatorFactory[] factory = new DefaultTaskCreatorFactory[1];
        new CloudTasksStagedCreateTaskSink<>(
                config, CloudTasksStagedOptions.builder().build(), null) {
            private static final long serialVersionUID = 1L;

            {
                factory[0] = taskCreatorFactory();
            }
        };

        assertThat(factory[0].serviceAccountKeyFile()).isEqualTo("/var/run/secrets/gcp/key.json");
        assertThat(factory[0].endpoint()).isEqualTo(ClientEndpoint.service(ENDPOINT));
        assertThat(factory[0].channelPoolSize()).isEqualTo(3);
    }

    @Test
    void retentionReadbackUsesTheSameExplicitCredentialsOrAdcAndValidatesItsDuration()
            throws Exception {
        Path key = ServiceAccountKeyFiles.create(tempDir);
        assertThat(
                        DefaultTaskCreatorFactory.retentionSettings(
                                        CloudTasksCredentials.load(key.toString()), null)
                                .getCredentialsProvider()
                                .getCredentials())
                .isEqualTo(
                        DefaultTaskCreatorFactory.productionSettings(
                                        CloudTasksCredentials.load(key.toString()), null, null)
                                .getCredentialsProvider()
                                .getCredentials());
        assertThat(DefaultTaskCreatorFactory.retentionSettings(null, null).getCredentialsProvider())
                .isInstanceOf(GoogleCredentialsProvider.class);
        var queue = com.google.cloud.tasks.v2beta3.Queue.newBuilder();
        assertThat(DefaultTaskCreatorFactory.queueRetention(queue.build()))
                .isEqualTo(java.time.Duration.ofHours(1));
        queue.setTombstoneTtl(com.google.protobuf.Duration.newBuilder().setSeconds(7200));
        assertThat(DefaultTaskCreatorFactory.queueRetention(queue.build()))
                .isEqualTo(java.time.Duration.ofHours(2));
        queue.setTombstoneTtl(com.google.protobuf.Duration.newBuilder().setSeconds(-1));
        assertThatThrownBy(() -> DefaultTaskCreatorFactory.queueRetention(queue.build()))
                .hasMessageContaining("invalid tombstoneTtl");
        queue.setTombstoneTtl(com.google.protobuf.Duration.newBuilder().setNanos(1_000_000_000));
        assertThatThrownBy(() -> DefaultTaskCreatorFactory.queueRetention(queue.build()))
                .hasMessageContaining("invalid tombstoneTtl");
    }

    @Test
    void emulatorRetentionReadbackFailsBeforeLoadingCredentials() {
        var factory =
                new DefaultTaskCreatorFactory(
                        "/missing-must-not-be-read.json",
                        ClientEndpoint.emulator(
                                EmulatorEndpoint.parse("localhost:8123", "emulatorEndpoint")),
                        null);
        assertThatThrownBy(
                        () -> factory.readQueueRetention("projects/p/locations/l/queues/q", null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("unavailable for an emulator endpoint");
    }

    @Test
    void retentionDiagnosticsKeepStatusWithoutVendorDetailsOrCause() {
        for (var status :
                new io.grpc.Status[] {
                    io.grpc.Status.NOT_FOUND,
                    io.grpc.Status.PERMISSION_DENIED,
                    io.grpc.Status.UNAVAILABLE
                }) {
            var failure =
                    DefaultTaskCreatorFactory.retentionReadFailure(
                            new IllegalStateException(
                                    "private wrapper",
                                    status.withDescription("private vendor payload")
                                            .asRuntimeException()),
                            ClientEndpoint.serviceDefault());
            assertThat(failure)
                    .hasMessageContaining("status=" + status.getCode())
                    .hasMessageNotContaining("private")
                    .hasNoCause();
        }
        assertThat(
                        DefaultTaskCreatorFactory.retentionReadFailure(
                                new IllegalStateException("private"),
                                ClientEndpoint.serviceDefault()))
                .hasMessage(
                        "Cloud Tasks queue retention readback failed: status=UNCLASSIFIED; verify"
                                + " cloudtasks.queues.get, queue configuration and service"
                                + " availability.")
                .hasNoCause();
        assertThat(
                        DefaultTaskCreatorFactory.retentionReadFailure(
                                io.grpc.Status.UNAVAILABLE
                                        .withDescription("private vendor payload")
                                        .asRuntimeException(),
                                ClientEndpoint.service(
                                        ServiceEndpoint.parse(
                                                "cloudtasks.us-central1.rep.googleapis.com",
                                                "endpoint"))))
                .hasMessage(
                        "Cloud Tasks queue retention readback failed: status=UNAVAILABLE,"
                                + " endpoint=cloudtasks.us-central1.rep.googleapis.com:443; verify"
                                + " cloudtasks.queues.get, queue configuration, the endpoint and"
                                + " service availability.")
                .hasNoCause();
    }

    @Test
    void stagedCallPassesTheOriginalAbsoluteDeadlineThroughTheProductionAdapter() throws Exception {
        var observed =
                new java.util.concurrent.atomic.AtomicReference<
                        com.google.api.gax.rpc.ApiCallContext>();
        var stub =
                new com.google.cloud.tasks.v2.stub.CloudTasksStub() {
                    @Override
                    public com.google.api.gax.rpc.UnaryCallable<
                                    com.google.cloud.tasks.v2.CreateTaskRequest,
                                    com.google.cloud.tasks.v2.Task>
                            createTaskCallable() {
                        return new com.google.api.gax.rpc.UnaryCallable<>() {
                            @Override
                            public com.google.api.core.ApiFuture<com.google.cloud.tasks.v2.Task>
                                    futureCall(
                                            com.google.cloud.tasks.v2.CreateTaskRequest request,
                                            com.google.api.gax.rpc.ApiCallContext context) {
                                observed.set(context);
                                return com.google.api.core.ApiFutures.immediateFuture(
                                        request.getTask());
                            }
                        };
                    }

                    @Override
                    public void close() {}

                    @Override
                    public void shutdown() {}

                    @Override
                    public void shutdownNow() {}

                    @Override
                    public boolean isShutdown() {
                        return true;
                    }

                    @Override
                    public boolean isTerminated() {
                        return true;
                    }

                    @Override
                    public boolean awaitTermination(
                            long duration, java.util.concurrent.TimeUnit unit) {
                        return true;
                    }
                };
        var request = com.google.cloud.tasks.v2.CreateTaskRequest.getDefaultInstance();
        try (var adapter =
                new DefaultTaskCreatorFactory.CloudTasksClientAdapter(
                        GrpcEventLoops.open(
                                lease -> com.google.cloud.tasks.v2.CloudTasksClient.create(stub)),
                        null)) {
            var deadline = io.grpc.Deadline.after(-1, java.util.concurrent.TimeUnit.SECONDS);
            adapter.createTask(request, deadline).get();
            assertThat(
                            ((com.google.api.gax.grpc.GrpcCallContext) observed.get())
                                    .getCallOptions()
                                    .getDeadline())
                    .isSameAs(deadline);
        }
    }

    @Test
    void theAdapterClosesItsClientMetricsOnlyAfterItsClientTerminates() throws Exception {
        MetricListener listener = new MetricListener();
        ClientMetrics metrics = CloudTasksClientMetrics.register(listener.getMetricGroup());
        DoubleHistogram histogram =
                metrics.openTelemetry()
                        .getMeterProvider()
                        .get("gax")
                        .histogramBuilder("gcp.client.request.duration")
                        .setUnit("s")
                        .build();
        Attributes createTask =
                Attributes.of(
                        AttributeKey.stringKey("rpc.method"),
                        "google.cloud.tasks.v2.CloudTasks/CreateTask");

        // A call completing while the client terminates still records; one after close does not.
        new DefaultTaskCreatorFactory.CloudTasksClientAdapter(
                        GrpcEventLoops.open(
                                lease ->
                                        com.google.cloud.tasks.v2.CloudTasksClient.create(
                                                new IdleStub(
                                                        () -> histogram.record(0.25, createTask)))),
                        metrics)
                .close();
        histogram.record(0.5, createTask);

        assertThat(listener.getCounter("rpcMethod", "CreateTask", "operations"))
                .hasValueSatisfying(counter -> assertThat(counter.getCount()).isEqualTo(1));
        assertThat(listener.getCounter("rpcMethod", "CreateTask", "operationTimeMillis"))
                .hasValueSatisfying(counter -> assertThat(counter.getCount()).isEqualTo(250));
    }

    @Test
    void isSerializableIntoTheJobGraph() throws Exception {
        DefaultTaskCreatorFactory emulator =
                new DefaultTaskCreatorFactory(
                        null,
                        ClientEndpoint.emulator(
                                EmulatorEndpoint.parse("localhost:8123", "emulatorEndpoint")),
                        null);
        DefaultTaskCreatorFactory pooled =
                new DefaultTaskCreatorFactory(
                        "/var/run/secrets/gcp/key.json", ClientEndpoint.service(ENDPOINT), 4);

        DefaultTaskCreatorFactory restoredEmulator =
                InstantiationUtil.deserializeObject(
                        InstantiationUtil.serializeObject(emulator), getClass().getClassLoader());
        DefaultTaskCreatorFactory restoredPooled =
                InstantiationUtil.deserializeObject(
                        InstantiationUtil.serializeObject(pooled), getClass().getClassLoader());

        assertThat(restoredEmulator.endpoint().isEmulator()).isTrue();
        assertThat(restoredEmulator.channelPoolSize()).isNull();
        assertThat(restoredPooled.serviceAccountKeyFile())
                .isEqualTo("/var/run/secrets/gcp/key.json");
        assertThat(restoredPooled.channelPoolSize()).isEqualTo(4);
        assertThat(restoredPooled.endpoint()).isEqualTo(ClientEndpoint.service(ENDPOINT));
    }

    /** A stub that serves no call and terminates at once, running a hook as it does. */
    private static final class IdleStub extends CloudTasksStub {

        private final Runnable onTermination;

        private IdleStub(Runnable onTermination) {
            this.onTermination = onTermination;
        }

        @Override
        public UnaryCallable<CreateTaskRequest, Task> createTaskCallable() {
            return new UnaryCallable<>() {
                @Override
                public ApiFuture<Task> futureCall(
                        CreateTaskRequest request, ApiCallContext context) {
                    throw new AssertionError("No call is expected");
                }
            };
        }

        @Override
        public void close() {}

        @Override
        public void shutdown() {}

        @Override
        public void shutdownNow() {}

        @Override
        public boolean isShutdown() {
            return true;
        }

        @Override
        public boolean isTerminated() {
            return true;
        }

        @Override
        public boolean awaitTermination(long duration, TimeUnit unit) {
            onTermination.run();
            return true;
        }
    }
}
