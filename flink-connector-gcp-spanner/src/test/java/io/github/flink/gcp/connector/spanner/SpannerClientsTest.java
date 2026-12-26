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

package io.github.flink.gcp.connector.spanner;

import com.google.api.core.ApiFunction;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.spanner.CustomOpenTelemetryMetricsProvider;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import com.google.spanner.v1.DirectedReadOptions;
import com.google.spanner.v1.DirectedReadOptions.IncludeReplicas;
import com.google.spanner.v1.DirectedReadOptions.ReplicaSelection;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.testutils.EventLoopObserver;
import io.github.flink.gcp.connector.testutils.FirstByteServer;
import io.github.flink.gcp.connector.testutils.GrpcEventLoopThreads;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link SpannerClients}. */
class SpannerClientsTest {

    private static final DatabaseDestination DATABASE =
            DatabaseDestination.of("my-project", "my-instance", "my-db");
    private static final EmulatorEndpoint EMULATOR =
            EmulatorEndpoint.parse("localhost:9010", "emulatorEndpoint");
    private static final GoogleCredentials CREDENTIALS =
            GoogleCredentials.create(new AccessToken("token", new Date(Long.MAX_VALUE)));

    @AfterEach
    void noLeaseIsLeftOpen() {
        assertThat(GrpcEventLoops.isRunning()).as("a lease was left open").isFalse();
    }

    @Test
    void anEmulatorsChannelsRunOnTheGroupThoughBuildReplacesTheConfigurator() throws Exception {
        // build() sets its own plaintext configurator when an emulator host is set (6.127.0); the
        // builder composes the group's into it, and the client stays in its emulator mode.
        SpannerOptions settings =
                SpannerClients.settings(DATABASE, ClientEndpoint.emulator(EMULATOR));

        assertThat(settings.isEmulatorEnabled()).isTrue();
        assertRunsOnTheGroup(settings);
    }

    @Test
    void theServicesChannelsRunOnTheGroup() throws Exception {
        assertRunsOnTheGroup(
                SpannerClients.settings(
                        DATABASE,
                        ClientEndpoint.serviceDefault(),
                        CREDENTIALS,
                        null,
                        true,
                        null,
                        null));
    }

    @Test
    void theTestSwitchsChannelsRunOnTheGroup() throws Exception {
        SpannerClients.bypassEmulatorModeForTesting(true);
        try {
            assertRunsOnTheGroup(
                    SpannerClients.settings(DATABASE, ClientEndpoint.emulator(EMULATOR)));
        } finally {
            SpannerClients.bypassEmulatorModeForTesting(false);
        }
    }

    @Test
    void aBuilderAComponentSetsMoreOnKeepsTheGroup() throws Exception {
        SpannerOptions.Builder builder =
                SpannerClients.settingsBuilder(
                        DATABASE, ClientEndpoint.emulator(EMULATOR), null, null, true, null);
        builder.setNumChannels(2);

        assertRunsOnTheGroup(builder.build());
    }

    @Test
    void openRefusesARebuiltCopyWhoseBuildDroppedTheGroup() {
        // A plain toBuilder() copy rebuilt with an emulator host gets build()'s bare plaintext
        // configurator back: its channels would run on gRPC's own group.
        SpannerOptions rebuilt =
                SpannerClients.settings(DATABASE, ClientEndpoint.emulator(EMULATOR)).toBuilder()
                        .build();

        assertThatThrownBy(() -> SpannerClients.open(DATABASE, rebuilt))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("event-loop group")
                .hasMessageContaining(DATABASE.toString());
    }

    @Test
    void openRefusesSettingsWithAChannelProvider() {
        // The client uses a transport provider in place of the configurator, so its channels would
        // run on gRPC's own group.
        SpannerOptions withProvider =
                SpannerClients.settingsBuilder(
                                DATABASE, ClientEndpoint.emulator(EMULATOR), null, null, true, null)
                        .setChannelProvider(
                                com.google.api.gax.grpc.InstantiatingGrpcChannelProvider
                                        .newBuilder()
                                        .setEndpoint("localhost:9010")
                                        .build())
                        .build();

        assertThatThrownBy(() -> SpannerClients.open(DATABASE, withProvider))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("set no channel provider");
    }

    /**
     * Connects a channel through the settings' configurator under a lease and checks that one of
     * the group's event loops started for it.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private static void assertRunsOnTheGroup(SpannerOptions settings) throws Exception {
        ApiFunction<ManagedChannelBuilder, ManagedChannelBuilder> configurator =
                settings.getChannelConfigurator();
        // A group an earlier test released may still be stopping, so a live thread would not show
        // which group the channel reached; the group's count does.
        EventLoopObserver.LoopStarts starts =
                EventLoopObserver.loopStartsFromNow(
                        GrpcEventLoops::isRunning, GrpcEventLoops::loopsStartedWhileRunning);
        GrpcEventLoops.Lease lease = GrpcEventLoops.acquire();
        try (ServerSocket server = new ServerSocket(0)) {
            ManagedChannel channel =
                    configurator
                            .apply(
                                    NettyChannelBuilder.forAddress(
                                            "127.0.0.1", server.getLocalPort()))
                            .build();
            try {
                channel.getState(true);
                assertThat(starts.awaitAnyStarted())
                        .as("a group event loop started while the channel connects")
                        .isTrue();
            } finally {
                channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
            }
        } finally {
            lease.close();
        }
        assertThat(GrpcEventLoopThreads.awaitNone()).isTrue();
    }

    @Test
    void anEmulatorEndpointAlsoTurnsOffCredentialsAndTransportSecurity() {
        // One call does all three, which is why nothing else here configures the emulator — and
        // why every test touching a production path can point at a closed port safely.
        SpannerOptions settings =
                SpannerClients.settings(
                        DATABASE,
                        ClientEndpoint.emulator(
                                EmulatorEndpoint.parse("localhost:9010", "emulatorEndpoint")));

        assertThat(settings.getProjectId()).isEqualTo("my-project");
        assertThat(settings.getHost()).isEqualTo("http://localhost:9010");
        assertThat(settings.getCredentials()).isInstanceOf(NoCredentials.class);
    }

    @Test
    void withoutAnEmulatorTheProjectIsStillTheDatabasesOwn() {
        // Not asserted against the credentials: without an emulator the client reaches for
        // application default credentials, which a workstation has and a build agent does not.
        assertThat(
                        SpannerClients.settings(DATABASE, ClientEndpoint.serviceDefault())
                                .getProjectId())
                .isEqualTo("my-project");
    }

    @Test
    void runtimeCredentialsOverrideApplicationDefaultCredentials() {
        SpannerOptions settings =
                SpannerClients.settings(DATABASE, ClientEndpoint.serviceDefault(), CREDENTIALS);

        assertThat(settings.getCredentials() == CREDENTIALS).isTrue();
    }

    @Test
    void credentialsCannotBeCombinedWithAnEmulator() {
        GoogleCredentials credentials =
                GoogleCredentials.create(new AccessToken("token", new Date(Long.MAX_VALUE)));

        assertThatThrownBy(
                        () ->
                                SpannerClients.settings(
                                        DATABASE,
                                        ClientEndpoint.emulator(
                                                EmulatorEndpoint.parse(
                                                        "localhost:9010", "emulatorEndpoint")),
                                        credentials))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot be combined");
    }

    @Test
    void anEmulatorEndpointKeepsTheClientInItsEmulatorModeWithoutTheCloudMonitoringExport() {
        // The emulator mode is what makes the client record no client metrics; the export is
        // off so that leaving the mode (the test switch below) cannot start it.
        SpannerOptions settings =
                SpannerClients.settings(DATABASE, ClientEndpoint.emulator(EMULATOR));

        assertThat(settings.isEmulatorEnabled()).isTrue();
        assertThat(settings.isEnableBuiltInMetrics()).isFalse();
    }

    @Test
    void theTestSwitchReachesTheSameEmulatorOutsideTheEmulatorMode() {
        SpannerClients.bypassEmulatorModeForTesting(true);
        try {
            SpannerOptions settings =
                    SpannerClients.settings(DATABASE, ClientEndpoint.emulator(EMULATOR));

            assertThat(settings.isEmulatorEnabled()).isFalse();
            assertThat(settings.getHost()).isEqualTo("http://localhost:9010");
            assertThat(settings.getCredentials()).isInstanceOf(NoCredentials.class);
            assertThat(settings.isEnableBuiltInMetrics()).isFalse();
        } finally {
            SpannerClients.bypassEmulatorModeForTesting(false);
        }
        assertThat(
                        SpannerClients.settings(DATABASE, ClientEndpoint.emulator(EMULATOR))
                                .isEmulatorEnabled())
                .isTrue();
    }

    @Test
    void directedReadOptionsBecomeTheClientsDefault() throws Exception {
        DirectedReadOptions directed =
                DirectedReadOptions.newBuilder()
                        .setIncludeReplicas(
                                IncludeReplicas.newBuilder()
                                        .addReplicaSelections(
                                                ReplicaSelection.newBuilder()
                                                        .setLocation("us-east1")))
                        .build();

        SpannerOptions service =
                SpannerClients.settings(
                        DATABASE,
                        ClientEndpoint.serviceDefault(),
                        CREDENTIALS,
                        null,
                        true,
                        directed,
                        null);
        SpannerOptions emulator =
                SpannerClients.settings(
                        DATABASE,
                        ClientEndpoint.emulator(EMULATOR),
                        null,
                        null,
                        true,
                        directed,
                        null);

        assertThat(service.getDirectedReadOptions()).isEqualTo(directed);
        assertThat(emulator.getDirectedReadOptions()).isEqualTo(directed);
        assertRunsOnTheGroup(emulator);
        assertThat(
                        SpannerClients.settings(
                                        DATABASE,
                                        ClientEndpoint.serviceDefault(),
                                        CREDENTIALS,
                                        null,
                                        true,
                                        null,
                                        null)
                                .getDirectedReadOptions())
                .isNull();
    }

    @Test
    void directedReadOptionsSurviveTheTestSwitch() {
        DirectedReadOptions directed =
                DirectedReadOptions.newBuilder()
                        .setIncludeReplicas(
                                IncludeReplicas.newBuilder()
                                        .addReplicaSelections(
                                                ReplicaSelection.newBuilder()
                                                        .setType(ReplicaSelection.Type.READ_ONLY)))
                        .build();
        SpannerClients.bypassEmulatorModeForTesting(true);
        try {
            assertThat(
                            SpannerClients.settings(
                                            DATABASE,
                                            ClientEndpoint.emulator(EMULATOR),
                                            null,
                                            null,
                                            true,
                                            directed,
                                            null)
                                    .getDirectedReadOptions())
                    .isEqualTo(directed);
        } finally {
            SpannerClients.bypassEmulatorModeForTesting(false);
        }
    }

    @Test
    void clientMetricsAreHandedToTheClientsProvider() {
        ClientMetrics metrics = ClientMetrics.create("method");

        SpannerOptions settings =
                SpannerClients.settings(
                        DATABASE,
                        ClientEndpoint.serviceDefault(),
                        CREDENTIALS,
                        metrics,
                        true,
                        null,
                        null);

        assertThat(settings.getClientMetricsProvider())
                .isInstanceOfSatisfying(
                        CustomOpenTelemetryMetricsProvider.class,
                        provider ->
                                assertThat(provider.getOpenTelemetry())
                                        .isSameAs(metrics.openTelemetry()));
    }

    @Test
    void withoutClientMetricsTheClientKeepsItsDefaultProvider() {
        SpannerOptions settings =
                SpannerClients.settings(
                        DATABASE,
                        ClientEndpoint.serviceDefault(),
                        CREDENTIALS,
                        null,
                        true,
                        null,
                        null);

        assertThat(settings.getClientMetricsProvider())
                .isNotInstanceOf(CustomOpenTelemetryMetricsProvider.class);
    }

    @Test
    void aServiceEndpointBecomesTheHostOverTlsWithTheCredentials() throws Exception {
        SpannerOptions settings =
                SpannerClients.settings(
                        DATABASE,
                        ClientEndpoint.service(
                                ServiceEndpoint.parse(
                                        "spanner.us-central1.rep.googleapis.com", "endpoint")),
                        CREDENTIALS);

        assertThat(settings.getHost())
                .isEqualTo("https://spanner.us-central1.rep.googleapis.com:443");
        assertThat(settings.getEndpoint()).isEqualTo("spanner.us-central1.rep.googleapis.com:443");
        assertThat(settings.isEmulatorEnabled()).isFalse();
        assertThat(settings.getCredentials()).isSameAs(CREDENTIALS);
        assertThat(settings.getChannelProvider()).isNull();
        assertRunsOnTheGroup(settings);
    }

    @Test
    void aServiceEndpointInBracketsReachesTheChannelAsAnAddress() {
        assertThat(
                        SpannerClients.settings(
                                        DATABASE,
                                        ClientEndpoint.service(
                                                ServiceEndpoint.parse("[::1]:8443", "endpoint")),
                                        CREDENTIALS)
                                .getEndpoint())
                .isEqualTo("[::1]:8443");
    }

    @Test
    void aBuilderAComponentSetsMoreOnKeepsTheServiceEndpoint() throws Exception {
        SpannerOptions.Builder builder =
                SpannerClients.settingsBuilder(
                        DATABASE,
                        ClientEndpoint.service(ServiceEndpoint.parse("localhost:8443", "endpoint")),
                        CREDENTIALS,
                        null,
                        true,
                        null);
        builder.setNumChannels(2);
        SpannerOptions settings = builder.build();

        assertThat(settings.getHost()).isEqualTo("https://localhost:8443");
        assertRunsOnTheGroup(settings);
    }

    @Test
    void theCloudMonitoringExportBesideAnEndpointIsTheLibrarysDecision() {
        // The library keeps the export for the service's own host only, unless a monitoring host is
        // set, and the connector does not decide in its place (docs/adr/0213).
        Assumptions.assumeTrue(
                System.getenv("SPANNER_DISABLE_BUILTIN_METRICS") == null
                        && System.getenv("SPANNER_MONITORING_HOST") == null
                        && System.getenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN") == null,
                "the library's environment decides the export");

        assertThat(exportFor("spanner.googleapis.com")).isTrue();
        assertThat(exportFor("spanner.us-central1.rep.googleapis.com")).isFalse();
    }

    private static boolean exportFor(String endpoint) {
        return SpannerClients.settings(
                        DATABASE,
                        ClientEndpoint.service(ServiceEndpoint.parse(endpoint, "endpoint")),
                        CREDENTIALS,
                        null,
                        true,
                        null,
                        null)
                .isEnableBuiltInMetrics();
    }

    /**
     * The endpoint is dialled over TLS, even under a name containing {@code localhost}: the first
     * byte the server sees opens a TLS handshake record (22), where a plaintext gRPC channel would
     * open with HTTP/2's {@code PRI} preface. Both a name and an address, since the client library
     * keys its emulator detection on a host beginning with {@code http://localhost}.
     */
    @Test
    void aServiceEndpointIsDialledOverTls() throws Exception {
        assertDialledOverTls(InetAddress.getByName("localhost"), "localhost");
        assertDialledOverTls(InetAddress.getByName("127.0.0.1"), "127.0.0.1");
    }

    private static void assertDialledOverTls(InetAddress address, String host) throws Exception {
        ExecutorService reads = Executors.newSingleThreadExecutor();
        try (FirstByteServer server = new FirstByteServer(address)) {
            SpannerOptions settings =
                    SpannerClients.settings(
                            DATABASE,
                            ClientEndpoint.service(
                                    ServiceEndpoint.parse(host + ":" + server.port(), "endpoint")),
                            CREDENTIALS);
            try (GrpcEventLoops.LeasedClient<Spanner> client =
                    SpannerClients.open(DATABASE, settings)) {
                Future<?> read =
                        reads.submit(
                                () ->
                                        client.client()
                                                .getDatabaseClient(
                                                        DatabaseId.of(
                                                                DATABASE.getProject(),
                                                                DATABASE.getInstance(),
                                                                DATABASE.getDatabase()))
                                                .singleUse()
                                                .readRow(
                                                        "t",
                                                        Key.of(1L),
                                                        Collections.singletonList("c")));
                try {
                    assertThat(server.firstByte(read)).isEqualTo(FirstByteServer.TLS_HANDSHAKE);
                } finally {
                    read.cancel(true);
                }
            }
        } finally {
            reads.shutdownNow();
        }
    }

    /**
     * The client library reads {@code SPANNER_EMULATOR_HOST} when its settings builder is created,
     * and the endpoint must replace it, as {@code setHost} does in 6.129.0; DirectPath, which
     * {@code GOOGLE_SPANNER_ENABLE_DIRECT_ACCESS} turns on, is turned off. The variables are read
     * with {@code System.getenv}, so this runs in a JVM of its own, with the emulator variable
     * naming the very authority the endpoint does: a client that followed it would open with a
     * plaintext preface instead of a TLS handshake.
     */
    @Test
    void theEnvironmentDoesNotReplaceAnEndpoint(@TempDir Path directory) throws Exception {
        try (FirstByteServer server = new FirstByteServer(InetAddress.getByName("localhost"))) {
            Map<String, String> environment = new HashMap<>();
            environment.put("SPANNER_EMULATOR_HOST", "localhost:" + server.port());
            environment.put("GOOGLE_SPANNER_ENABLE_DIRECT_ACCESS", "true");
            Process process =
                    startProbe(directory, environment, "dial", Integer.toString(server.port()));
            int firstByte;
            try {
                firstByte = server.firstByte(process.onExit());
            } catch (Throwable e) {
                // A probe whose settings check failed exits before it dials; its output says why.
                stop(process);
                throw new AssertionError("the probe's output:\n" + output(directory), e);
            } finally {
                stop(process);
            }
            assertThat(firstByte)
                    .as("the probe's output:%n%s", output(directory))
                    .isEqualTo(FirstByteServer.TLS_HANDSHAKE);
        }
    }

    /**
     * {@code GOOGLE_SPANNER_EXPERIMENTAL_LOCATION_API} makes the client open channels to addresses
     * the service returns, and nothing turns it off again, so settings for an endpoint are refused
     * while it is on, and settings without one are not.
     */
    @Test
    void theExperimentalLocationApiIsRefusedBesideAnEndpoint(@TempDir Path directory)
            throws Exception {
        Process process =
                startProbe(
                        directory,
                        Collections.singletonMap(
                                "GOOGLE_SPANNER_EXPERIMENTAL_LOCATION_API", "true"),
                        "location-api");
        boolean finished;
        try {
            finished = process.waitFor(60, TimeUnit.SECONDS);
        } finally {
            stop(process);
        }
        String output = output(directory);

        assertThat(finished).as("the probe finished; its output:%n%s", output).isTrue();
        assertThat(process.exitValue()).as("the probe's exit; its output:%n%s", output).isZero();
    }

    private static Process startProbe(
            Path directory, Map<String, String> environment, String... args) throws IOException {
        // Surefire's own class path when it runs the tests in-process; the JVM's otherwise.
        String classPath =
                System.getProperty(
                        "surefire.test.class.path", System.getProperty("java.class.path"));
        List<String> command = new ArrayList<>();
        command.add(ProcessHandle.current().info().command().orElse("java"));
        command.add("-cp");
        command.add(classPath);
        command.add(SpannerEndpointEnvironmentProbe.class.getName());
        command.addAll(Arrays.asList(args));
        ProcessBuilder probe =
                new ProcessBuilder(command)
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("probe.out").toFile());
        probe.environment().remove("SPANNER_EMULATOR_HOST");
        probe.environment().remove("GOOGLE_SPANNER_ENABLE_DIRECT_ACCESS");
        probe.environment().remove("GOOGLE_SPANNER_EXPERIMENTAL_LOCATION_API");
        probe.environment().putAll(environment);
        return probe.start();
    }

    /** Ends the probe, also when a wait was interrupted, so that it never outlives the test. */
    private static void stop(Process process) throws InterruptedException {
        if (process.isAlive()) {
            process.destroyForcibly();
            process.waitFor();
        }
    }

    /** Decoded leniently: the child's diagnostics need not be valid UTF-8. */
    private static String output(Path directory) throws IOException {
        return new String(Files.readAllBytes(directory.resolve("probe.out")), UTF_8);
    }

    @Test
    void theCloudMonitoringExportIsTurnedOffAndNeverOn() {
        // Never on: a client whose export is already off, as SPANNER_DISABLE_BUILTIN_METRICS
        // leaves it, keeps it off when the choice is the default.
        SpannerOptions.Builder disabled =
                SpannerOptions.newBuilder()
                        .setProjectId("my-project")
                        .setCredentials(CREDENTIALS)
                        .setBuiltInMetricsEnabled(false);
        SpannerClients.applyClientMetrics(disabled, null, true);
        assertThat(disabled.build().isEnableBuiltInMetrics()).isFalse();

        SpannerOptions.Builder enabled =
                SpannerOptions.newBuilder()
                        .setProjectId("my-project")
                        .setCredentials(CREDENTIALS)
                        .setBuiltInMetricsEnabled(true);
        SpannerClients.applyClientMetrics(enabled, null, false);
        assertThat(enabled.build().isEnableBuiltInMetrics()).isFalse();
    }

    @Test
    void closesTheHandleBeforeTheClientMetrics() {
        ClientMetrics metrics = ClientMetricsProbe.create();
        assertThat(ClientMetricsProbe.isOpen(metrics)).as("the probe on open metrics").isTrue();
        ClosingSpanner spanner = new ClosingSpanner(metrics);

        SpannerClients.close(TestLeasedSpanners.leased(spanner.spanner()), metrics);

        assertThat(spanner.closes()).isOne();
        assertThat(GrpcEventLoops.isRunning()).as("the handle's lease was released").isFalse();
        assertThat(spanner.metricsOpenAtClose()).isTrue();
        assertThat(ClientMetricsProbe.isOpen(metrics)).isFalse();
    }

    @Test
    void closesTheClientMetricsWhenTheHandleCannotBeCreated() {
        ClientMetrics metrics = ClientMetricsProbe.create();
        SpannerOptions settings =
                SpannerClients.settings(
                        DATABASE,
                        ClientEndpoint.emulator(ClosedEmulator.endpoint()),
                        null,
                        metrics,
                        true,
                        null,
                        null);

        assertThatThrownBy(() -> SpannerClients.open(DATABASE, settings, metrics))
                .isInstanceOf(IOException.class);

        assertThat(ClientMetricsProbe.isOpen(metrics)).isFalse();
        assertThat(GrpcEventLoops.isRunning()).as("the failed open released its lease").isFalse();
    }
}
