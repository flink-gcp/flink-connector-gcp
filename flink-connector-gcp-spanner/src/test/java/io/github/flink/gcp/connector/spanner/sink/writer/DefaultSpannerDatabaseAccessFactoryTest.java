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

package io.github.flink.gcp.connector.spanner.sink.writer;

import com.google.api.gax.retrying.RetrySettings;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.spanner.CustomOpenTelemetryMetricsProvider;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.SpannerOptions;
import com.google.cloud.spanner.v1.stub.SpannerStubSettings;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.spanner.ClientMetricsProbe;
import io.github.flink.gcp.connector.spanner.ClosedEmulator;
import io.github.flink.gcp.connector.spanner.ClosingSpanner;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerClients;
import io.github.flink.gcp.connector.spanner.SpannerRpcPriority;
import io.github.flink.gcp.connector.spanner.TestLeasedSpanners;
import io.github.flink.gcp.connector.spanner.sink.SpannerWriterOptions;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.Arrays;
import java.util.Date;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DefaultSpannerDatabaseAccessFactory}. */
class DefaultSpannerDatabaseAccessFactoryTest {

    @AfterEach
    void noLeaseIsLeftOpen() {
        assertThat(GrpcEventLoops.isRunning()).as("a handle left its lease open").isFalse();
    }

    private static final DatabaseDestination DATABASE =
            DatabaseDestination.of("my-project", "my-instance", "my-db");

    @Test
    void unsetKnobsAddNoTransactionOptionAtAll() {
        // Leaving the service's own handling in place, rather than restating today's defaults and
        // freezing them into every job.
        assertThat(
                        DefaultSpannerDatabaseAccessFactory.transactionOptions(
                                SpannerWriterOptions.defaults()))
                .isEmpty();
    }

    @Test
    void carriesTheChangeStreamExclusionAndTagWhenTheyAreSet() {
        Options.TransactionOption[] transactionOptions =
                DefaultSpannerDatabaseAccessFactory.transactionOptions(
                        SpannerWriterOptions.builder()
                                .excludeTxnFromChangeStreams(true)
                                .transactionTag("backfill")
                                .build());

        // The exclusion is one shared instance in the client library, so it compares by identity.
        // The tag option has no value equality, and the accessor that would say what it carries is
        // package-private in the client library, so it is asserted by kind: comparing against what
        // the library's own factory produces keeps the assertion off any private class name.
        assertThat(transactionOptions)
                .hasSize(2)
                .contains(Options.excludeTxnFromChangeStreams())
                .anyMatch(option -> option.getClass() == tagKind());
    }

    @Test
    void anUnexcludedWriteAddsNoExclusionOption() {
        // false is the service's default; sending nothing leaves it the service's.
        assertThat(
                        DefaultSpannerDatabaseAccessFactory.transactionOptions(
                                SpannerWriterOptions.builder()
                                        .excludeTxnFromChangeStreams(false)
                                        .build()))
                .isEmpty();
    }

    @Test
    void injectsWriterRuntimeCredentialsIntoClientSettings() {
        GoogleCredentials credentials =
                GoogleCredentials.create(new AccessToken("token", new Date(Long.MAX_VALUE)));
        DefaultSpannerDatabaseAccessFactory factory =
                new DefaultSpannerDatabaseAccessFactory(
                        DATABASE,
                        SpannerWriterOptions.defaults(),
                        ClientEndpoint.serviceDefault(),
                        credentials);

        assertThat(factory.settings().getCredentials() == credentials).isTrue();
    }

    @Test
    void changesOnlyBatchWriteAndKeepsSdkRetriesDisabled() {
        SpannerOptions baseline =
                SpannerClients.settings(DATABASE, ClientEndpoint.serviceDefault(), null);
        SpannerOptions actual =
                new DefaultSpannerDatabaseAccessFactory(
                                DATABASE,
                                SpannerWriterOptions.builder()
                                        .batchWriteTimeout(Duration.ofSeconds(17))
                                        .build(),
                                ClientEndpoint.serviceDefault())
                        .settings();

        RetrySettings retry =
                actual.getSpannerStubSettings().batchWriteSettings().getRetrySettings();
        assertThat(actual.getSpannerStubSettings().batchWriteSettings().getRetryableCodes())
                .isEmpty();
        assertThat(retry.getInitialRpcTimeoutDuration()).isEqualTo(Duration.ofSeconds(17));
        assertThat(retry.getMaxRpcTimeoutDuration()).isEqualTo(Duration.ofSeconds(17));
        assertThat(retry.getTotalTimeoutDuration()).isEqualTo(Duration.ofSeconds(17));
        assertThat(retry.getMaxAttempts()).isEqualTo(1);

        assertThat(nonBatchWriteSettings(actual.getSpannerStubSettings()))
                .containsExactlyElementsOf(
                        nonBatchWriteSettings(baseline.getSpannerStubSettings()));
        assertThat(actual.getInstanceAdminStubSettings().getInstanceSettings())
                .isEqualTo(baseline.getInstanceAdminStubSettings().getInstanceSettings());
        assertThat(actual.getDatabaseAdminStubSettings().getDatabaseSettings())
                .isEqualTo(baseline.getDatabaseAdminStubSettings().getDatabaseSettings());
    }

    @Test
    void revalidatesTheTimeoutAtTheTaskManagerBoundary() throws Exception {
        SpannerWriterOptions forged = SpannerWriterOptions.builder().build();
        Field timeout = SpannerWriterOptions.class.getDeclaredField("batchWriteTimeout");
        timeout.setAccessible(true);
        timeout.set(forged, Duration.ofNanos(999_999));

        assertThatThrownBy(
                        () ->
                                new DefaultSpannerDatabaseAccessFactory(
                                                DATABASE, forged, ClientEndpoint.serviceDefault())
                                        .settings())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("batchWriteTimeout")
                .hasMessageContaining("at least 1 millisecond");
        assertThat(SpannerWriterOptions.defaults().getBatchWriteTimeout())
                .isEqualTo(Duration.ofSeconds(30));
    }

    @ParameterizedTest
    @EnumSource(SpannerRpcPriority.class)
    void mapsEveryPriorityThisConnectorOffers(SpannerRpcPriority priority) {
        // A value added to either enum has to fail somewhere; the mapping is a switch with no
        // default fall-through, so this pins that every one of ours reaches it.
        assertThat(
                        DefaultSpannerDatabaseAccessFactory.transactionOptions(
                                SpannerWriterOptions.builder().rpcPriority(priority).build()))
                .singleElement()
                .matches(option -> option.getClass() == priorityKind());
    }

    private static Class<?> tagKind() {
        return Options.tag("tag").getClass();
    }

    private static Class<?> priorityKind() {
        return Options.priority(Options.RpcPriority.LOW).getClass();
    }

    private static List<String> nonBatchWriteSettings(SpannerStubSettings settings) {
        return Arrays.asList(
                        settings.createSessionSettings(),
                        settings.batchCreateSessionsSettings(),
                        settings.getSessionSettings(),
                        settings.listSessionsSettings(),
                        settings.deleteSessionSettings(),
                        settings.executeSqlSettings(),
                        settings.executeStreamingSqlSettings(),
                        settings.executeBatchDmlSettings(),
                        settings.readSettings(),
                        settings.streamingReadSettings(),
                        settings.beginTransactionSettings(),
                        settings.commitSettings(),
                        settings.rollbackSettings(),
                        settings.partitionQuerySettings(),
                        settings.partitionReadSettings(),
                        settings.fetchCacheUpdateSettings())
                .stream()
                // ServerStreamingCallSettings does not implement structural equality; its string
                // form contains the retry codes, retry settings, idle timeout and wait timeout.
                .map(Object::toString)
                .toList();
    }

    @Test
    void releasesTheServiceHandleWhenTheDatabaseClientCannotBeOpened() {
        // The handle is the factory's until the adapter takes it over, and nothing downstream
        // would ever close it — a job restarting on a bad DatabaseId would otherwise leak one
        // channel pool per attempt.
        FakeSpanner spanner = new FakeSpanner(new IllegalStateException("no such database"));

        assertThatThrownBy(() -> factory("localhost:9010").create(leased(spanner)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("no such database");

        assertThat(spanner.closes()).isEqualTo(1);
        assertThat(GrpcEventLoops.isRunning()).as("the handle's lease was released").isFalse();
    }

    private static GrpcEventLoops.LeasedClient<com.google.cloud.spanner.Spanner> leased(
            com.google.cloud.spanner.Spanner spanner) {
        return TestLeasedSpanners.leased(spanner);
    }

    private static DefaultSpannerDatabaseAccessFactory factory(String emulatorEndpoint) {
        return new DefaultSpannerDatabaseAccessFactory(
                DATABASE,
                SpannerWriterOptions.defaults(),
                ClientEndpoint.emulator(
                        EmulatorEndpoint.parse(emulatorEndpoint, "emulatorEndpoint")));
    }

    @Test
    void carriesTheClientMetricsChoicesIntoTheClientSettings() {
        // No emulator: its branch turns the Cloud Monitoring export off by itself, which would
        // hide whether the factory's own choice reaches the settings.
        ClientMetrics metrics = ClientMetricsProbe.create();
        GoogleCredentials credentials =
                GoogleCredentials.create(new AccessToken("token", new Date(Long.MAX_VALUE)));

        SpannerOptions off =
                new DefaultSpannerDatabaseAccessFactory(
                                DATABASE,
                                SpannerWriterOptions.defaults(),
                                ClientEndpoint.serviceDefault(),
                                credentials,
                                false,
                                metrics,
                                null)
                        .settings();
        SpannerOptions on =
                new DefaultSpannerDatabaseAccessFactory(
                                DATABASE,
                                SpannerWriterOptions.defaults(),
                                ClientEndpoint.serviceDefault(),
                                credentials)
                        .settings();

        assertThat(off.getClientMetricsProvider())
                .isInstanceOfSatisfying(
                        CustomOpenTelemetryMetricsProvider.class,
                        provider ->
                                assertThat(provider.getOpenTelemetry())
                                        .isSameAs(metrics.openTelemetry()));
        assertThat(off.isEnableBuiltInMetrics()).isFalse();
        assertThat(on.isEnableBuiltInMetrics())
                .isEqualTo(clientDefault(credentials).isEnableBuiltInMetrics());
    }

    @Test
    void theDatabaseAccessClosesTheClientMetricsAfterTheServiceHandle() {
        ClientMetrics metrics = ClientMetricsProbe.create();
        ClosingSpanner spanner = new ClosingSpanner(metrics);

        factoryWith(metrics).create(leased(spanner.spanner())).close();

        assertThat(spanner.closes()).isOne();
        assertThat(GrpcEventLoops.isRunning()).as("the handle's lease was released").isFalse();
        assertThat(spanner.metricsOpenAtClose()).isTrue();
        assertThat(ClientMetricsProbe.isOpen(metrics)).isFalse();
    }

    @Test
    void closesTheClientMetricsWithTheServiceHandleWhenCreationFails() {
        ClientMetrics metrics = ClientMetricsProbe.create();
        FakeSpanner spanner = new FakeSpanner(new IllegalStateException("no such database"));

        assertThatThrownBy(() -> factoryWith(metrics).create(leased(spanner)))
                .isInstanceOf(IllegalStateException.class);

        assertThat(spanner.closes()).isEqualTo(1);
        assertThat(ClientMetricsProbe.isOpen(metrics)).isFalse();
    }

    @Test
    void closesTheClientMetricsWhenTheServiceHandleCannotBeOpened() {
        ClientMetrics metrics = ClientMetricsProbe.create();
        DefaultSpannerDatabaseAccessFactory factory =
                new DefaultSpannerDatabaseAccessFactory(
                        DATABASE,
                        SpannerWriterOptions.defaults(),
                        ClientEndpoint.emulator(ClosedEmulator.endpoint()),
                        null,
                        true,
                        metrics,
                        null);

        assertThatThrownBy(factory::create).isInstanceOf(IOException.class);

        assertThat(ClientMetricsProbe.isOpen(metrics)).isFalse();
    }

    private static DefaultSpannerDatabaseAccessFactory factoryWith(ClientMetrics metrics) {
        return new DefaultSpannerDatabaseAccessFactory(
                DATABASE,
                SpannerWriterOptions.defaults(),
                ClientEndpoint.emulator(
                        EmulatorEndpoint.parse("localhost:9010", "emulatorEndpoint")),
                null,
                true,
                metrics,
                null);
    }

    private static SpannerOptions clientDefault(GoogleCredentials credentials) {
        return SpannerOptions.newBuilder()
                .setProjectId(DATABASE.getProject())
                .setCredentials(credentials)
                .build();
    }

    @Test
    void theWritersClientSettingsCarryItsTracingInstance() {
        OpenTelemetry sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(SdkTracerProvider.builder().build())
                        .build();

        assertThat(
                        new DefaultSpannerDatabaseAccessFactory(
                                        DATABASE,
                                        SpannerWriterOptions.defaults(),
                                        ClientEndpoint.emulator(
                                                EmulatorEndpoint.parse(
                                                        "localhost:9010", "endpoint")),
                                        null,
                                        true,
                                        null,
                                        sdk)
                                .settings()
                                .getOpenTelemetry())
                .isSameAs(sdk);
    }

    @Test
    void carriesTheEndpointIntoTheWritersClientSettingsBesideTheCredentials() {
        GoogleCredentials credentials =
                GoogleCredentials.create(new AccessToken("token", new Date(Long.MAX_VALUE)));
        SpannerOptions settings =
                new DefaultSpannerDatabaseAccessFactory(
                                DATABASE,
                                SpannerWriterOptions.defaults(),
                                ClientEndpoint.service(
                                        ServiceEndpoint.parse(
                                                "spanner.us-central1.rep.googleapis.com",
                                                "endpoint")),
                                credentials)
                        .settings();

        assertThat(settings.getHost())
                .isEqualTo("https://spanner.us-central1.rep.googleapis.com:443");
        assertThat(settings.getCredentials()).isSameAs(credentials);
    }
}
