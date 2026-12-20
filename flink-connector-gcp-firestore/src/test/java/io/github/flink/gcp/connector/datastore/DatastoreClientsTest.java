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

package io.github.flink.gcp.connector.datastore;

import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.tracing.OpenTelemetryTracingFactory;
import com.google.auth.Credentials;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.datastore.DatastoreOptions;
import com.google.cloud.datastore.v1.DatastoreClient;
import com.google.cloud.datastore.v1.DatastoreSettings;
import com.google.datastore.v1.LookupRequest;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.testutils.FirstByteServer;
import io.github.flink.gcp.connector.testutils.ServiceAccountKeyFiles;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatastoreClientsTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(7);
    private static final EmulatorEndpoint EMULATOR = EmulatorEndpoint.parse("localhost:8081", "e");

    /** An SDK the tests compare by identity; none of them exports a span. */
    private static final OpenTelemetry SDK =
            OpenTelemetrySdk.builder()
                    .setTracerProvider(SdkTracerProvider.builder().build())
                    .build();

    /**
     * Tracing is gax's tracing factory on the stub settings, the one seam the generated client has,
     * on the service's settings as on the emulator's; without an instance the settings keep the
     * client's own factory, which records nothing.
     */
    @Test
    void anInstanceSetsGaxsTracingFactoryAndNoneLeavesTheSettingsAlone() {
        for (ClientEndpoint endpoint :
                List.of(ClientEndpoint.serviceDefault(), ClientEndpoint.emulator(EMULATOR))) {
            assertThat(
                            DatastoreClients.settings(endpoint, null, null, SDK)
                                    .getStubSettingsBuilder()
                                    .getTracerFactory())
                    .as("%s", endpoint)
                    .isInstanceOf(OpenTelemetryTracingFactory.class);
            assertThat(
                            DatastoreClients.settings(endpoint, null, null, null)
                                    .getStubSettingsBuilder()
                                    .getTracerFactory())
                    .as("%s", endpoint)
                    .isSameAs(
                            DatastoreSettings.newBuilder()
                                    .getStubSettingsBuilder()
                                    .getTracerFactory());
        }
    }

    @Test
    void anEmulatorIsReachedWithoutCredentials() throws Exception {
        DatastoreSettings settings =
                DatastoreClients.settings(ClientEndpoint.emulator(EMULATOR), null, null, null)
                        .build();

        assertThat(settings.getCredentialsProvider()).isInstanceOf(NoCredentialsProvider.class);
    }

    @Test
    void aServiceEndpointIsSetOnTheSettingsWithTheGivenCredentials() throws Exception {
        GoogleCredentials credentials = GoogleCredentials.create(new AccessToken("t", null));
        DatastoreSettings settings =
                DatastoreClients.settings(
                                ClientEndpoint.service(
                                        ServiceEndpoint.parse(
                                                "https://datastore.us-east1.rep.googleapis.com",
                                                "endpoint")),
                                credentials,
                                null,
                                null)
                        .build();

        assertThat(settings.getEndpoint()).isEqualTo("datastore.us-east1.rep.googleapis.com:443");
        assertThat(settings.getCredentialsProvider().getCredentials()).isSameAs(credentials);
    }

    /**
     * The endpoint is dialled over TLS: the first byte the server sees opens a TLS handshake
     * record, where a plaintext gRPC channel would open with HTTP/2's {@code PRI} preface.
     */
    @Test
    void aServiceEndpointIsDialledOverTls() throws Exception {
        try (FirstByteServer server = new FirstByteServer()) {
            ClientEndpoint endpoint =
                    ClientEndpoint.service(
                            ServiceEndpoint.parse("127.0.0.1:" + server.port(), "endpoint"));
            try (GrpcEventLoops.LeasedClient<DatastoreClient> client =
                    DatastoreClients.open(
                            DatabaseDestination.of("p"),
                            endpoint,
                            DatastoreClients.settings(
                                    endpoint,
                                    GoogleCredentials.create(new AccessToken("t", null)),
                                    DatastoreClients.singleAttempt(TIMEOUT),
                                    null))) {
                assertThat(
                                server.firstByte(
                                        client.client()
                                                .lookupCallable()
                                                .futureCall(
                                                        LookupRequest.newBuilder()
                                                                .setProjectId("p")
                                                                .build())))
                        .isEqualTo(FirstByteServer.TLS_HANDSHAKE);
            }
        }
    }

    @Test
    void theServiceIsReachedAtTheClientsOwnEndpointWithTheGivenCredentials() throws Exception {
        String previous = System.getProperty(DatastoreOptions.LOCAL_HOST_ENV_VAR);
        // The library's Datastore read the variable as a system property first; the generated
        // client reads neither it nor the environment variable.
        System.setProperty(DatastoreOptions.LOCAL_HOST_ENV_VAR, "localhost:9999");
        try {
            GoogleCredentials credentials = GoogleCredentials.create(new AccessToken("t", null));
            DatastoreSettings settings =
                    DatastoreClients.settings(
                                    ClientEndpoint.serviceDefault(), credentials, null, null)
                            .build();

            assertThat(settings.getEndpoint()).isEqualTo(DatastoreSettings.getDefaultEndpoint());
            assertThat(settings.getCredentialsProvider())
                    .isInstanceOf(FixedCredentialsProvider.class);
            assertThat(settings.getCredentialsProvider().getCredentials()).isSameAs(credentials);
        } finally {
            if (previous == null) {
                System.clearProperty(DatastoreOptions.LOCAL_HOST_ENV_VAR);
            } else {
                System.setProperty(DatastoreOptions.LOCAL_HOST_ENV_VAR, previous);
            }
        }
    }

    @Test
    void aSingleAttemptReachesEveryCallTheSinkMakes() throws Exception {
        DatastoreSettings settings =
                DatastoreClients.settings(
                                ClientEndpoint.emulator(EMULATOR),
                                null,
                                DatastoreClients.singleAttempt(TIMEOUT),
                                null)
                        .build();

        for (RetrySettings retry :
                new RetrySettings[] {
                    settings.commitSettings().getRetrySettings(),
                    settings.lookupSettings().getRetrySettings(),
                    settings.allocateIdsSettings().getRetrySettings()
                }) {
            assertThat(retry.getMaxAttempts()).isEqualTo(1);
            assertThat(retry.getTotalTimeoutDuration()).isEqualTo(TIMEOUT);
            assertThat(retry.getInitialRpcTimeoutDuration()).isEqualTo(TIMEOUT);
            assertThat(retry.getMaxRpcTimeoutDuration()).isEqualTo(TIMEOUT);
        }
    }

    @Test
    void theLibraryRetrySettingsAreTheOnesItsDatastoreGaveEveryCall() throws Exception {
        // The source's reads are idempotent at a fixed read time, so they keep the retries the
        // library's Datastore applied to every unary call; this fails the build if that default
        // moves away from the restated one.
        assertThat(DatastoreClients.libraryRetrySettings())
                .isEqualTo(
                        DatastoreOptions.newBuilder().setProjectId("p").build().getRetrySettings());
        assertThat(DatastoreClients.libraryRetrySettings().getMaxAttempts()).isGreaterThan(1);

        DatastoreSettings settings =
                DatastoreClients.settings(
                                ClientEndpoint.emulator(EMULATOR),
                                null,
                                DatastoreClients.libraryRetrySettings(),
                                null)
                        .build();
        assertThat(settings.runQuerySettings().getRetrySettings())
                .isEqualTo(DatastoreClients.libraryRetrySettings());
    }

    @Test
    void withoutRetrySettingsEachCallKeepsTheGeneratedClientsOwn() throws Exception {
        DatastoreSettings settings =
                DatastoreClients.settings(ClientEndpoint.emulator(EMULATOR), null, null, null)
                        .build();

        assertThat(settings.lookupSettings().getRetrySettings())
                .isEqualTo(
                        DatastoreSettings.newBuilder().build().lookupSettings().getRetrySettings());
    }

    /**
     * The service arm builds its channels from the settings' own provider, which carries the
     * connector's event-loop group while the client's lease is open. Building the client opens no
     * connection, so this needs no service.
     */
    @Test
    void theServiceClientRunsOnTheEventLoopGroupUnderALease() throws Exception {
        assertThat(GrpcEventLoops.isRunning()).as("a lease is open before the test").isFalse();
        GoogleCredentials credentials = GoogleCredentials.create(new AccessToken("t", null));
        GrpcEventLoops.LeasedClient<DatastoreClient> client =
                DatastoreClients.open(
                        DatabaseDestination.of("p"),
                        ClientEndpoint.serviceDefault(),
                        DatastoreClients.settings(
                                ClientEndpoint.serviceDefault(), credentials, null, null));
        try {
            assertThat(GrpcEventLoops.isRunning()).as("the client's lease").isTrue();
            InstantiatingGrpcChannelProvider provider =
                    (InstantiatingGrpcChannelProvider)
                            client.client().getSettings().getTransportChannelProvider();
            assertThat(provider.toBuilder().getChannelConfigurator())
                    .as("the group's configurator on the service provider")
                    .isNotNull();
        } finally {
            client.close();
        }
        assertThat(GrpcEventLoops.isRunning()).as("the lease was released").isFalse();
    }

    @Test
    void anEmulatorIsRefusedSettingsThatCarryCredentials() {
        GoogleCredentials credentials = GoogleCredentials.create(new AccessToken("t", null));

        assertThatThrownBy(
                        () ->
                                DatastoreClients.open(
                                        DatabaseDestination.of("p"),
                                        ClientEndpoint.emulator(EMULATOR),
                                        DatastoreClients.settings(
                                                ClientEndpoint.serviceDefault(),
                                                credentials,
                                                null,
                                                null)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must carry no credentials");
        assertThat(GrpcEventLoops.isRunning()).as("a lease was opened").isFalse();
    }

    /**
     * A configured service-account key signs its own scoped JWT, as the library's {@code Datastore}
     * sent it, rather than exchanging an assertion at the OAuth token endpoint, which a job with
     * egress only to Datastore cannot reach.
     */
    @Test
    void aServiceAccountKeySignsItsOwnJwt(@TempDir Path directory) throws Exception {
        GoogleCredentials loaded =
                DatastoreCredentials.load(ServiceAccountKeyFiles.create(directory).toString());
        assertThat(((ServiceAccountCredentials) loaded).getUseJwtAccessWithScope())
                .as("as the key file loads")
                .isFalse();

        Credentials sent =
                DatastoreClients.settings(ClientEndpoint.serviceDefault(), loaded, null, null)
                        .build()
                        .getCredentialsProvider()
                        .getCredentials();

        assertThat(sent).isInstanceOf(ServiceAccountCredentials.class);
        assertThat(((ServiceAccountCredentials) sent).getUseJwtAccessWithScope()).isTrue();
        assertThat(((ServiceAccountCredentials) sent).getScopes())
                .as("a scoped JWT, not an audience one")
                .isNotEmpty()
                .isEqualTo(((ServiceAccountCredentials) loaded).getScopes());
    }

    @Test
    void credentialsCannotBeCombinedWithAnEmulator() {
        assertThatThrownBy(
                        () ->
                                DatastoreClients.settings(
                                        ClientEndpoint.emulator(EMULATOR),
                                        GoogleCredentials.create(new AccessToken("t", null)),
                                        null,
                                        null))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
