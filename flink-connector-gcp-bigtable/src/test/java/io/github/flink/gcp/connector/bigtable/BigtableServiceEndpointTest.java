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

import com.google.api.core.ApiFuture;
import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.bigtable.admin.v2.GetAppProfileRequest;
import com.google.bigtable.admin.v2.GetTableRequest;
import com.google.cloud.bigtable.admin.v2.BaseBigtableInstanceAdminSettings;
import com.google.cloud.bigtable.admin.v2.BaseBigtableTableAdminSettings;
import com.google.cloud.bigtable.admin.v2.BigtableInstanceAdminClientV2;
import com.google.cloud.bigtable.admin.v2.BigtableTableAdminClientV2;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.testutils.FirstByteServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that a configured production endpoint (ADR-0213) reaches the data client and both admin
 * clients, over TLS and with the connector's credentials, and that the builders' pairing checks
 * refuse a configuration that would move only one of the two APIs.
 */
@Timeout(120)
class BigtableServiceEndpointTest {

    private static final TableDestination TABLE = TableDestination.of("p", "i", "t");

    private static final ClientEndpoint REGIONAL =
            ClientEndpoint.service(
                    ServiceEndpoint.parse("bigtable.us-central1.rep.googleapis.com", "endpoint"));

    private static final ClientEndpoint ADMIN =
            ClientEndpoint.service(
                    ServiceEndpoint.parse(
                            "https://bigtableadmin-psc.p.googleapis.com", "adminEndpoint"));

    @BeforeEach
    void noLeaseIsOpenBeforehand() {
        assertThat(GrpcEventLoops.isRunning())
                .as("a lease is open before the test: an earlier class in this fork leaked one")
                .isFalse();
    }

    @AfterEach
    void noLeaseIsLeftOpen() {
        assertThat(GrpcEventLoops.isRunning()).as("a lease was left open").isFalse();
    }

    @Test
    void theDataSettingsTakeTheEndpointBesideTheCredentialsOnTheProductionProvider() {
        CredentialsProvider credentials = NoCredentialsProvider.create();

        BigtableDataSettings settings =
                BigtableDataClients.settings(TABLE, "profile", REGIONAL, credentials).build();

        assertThat(settings.getStubSettings().getEndpoint())
                .isEqualTo("bigtable.us-central1.rep.googleapis.com:443");
        assertThat(settings.getStubSettings().getCredentialsProvider()).isSameAs(credentials);
        // The library's production provider, not the emulator builder's plaintext one.
        assertThat(
                        ((InstantiatingGrpcChannelProvider)
                                        settings.getStubSettings().getTransportChannelProvider())
                                .toBuilder().getChannelConfigurator())
                .isNull();
    }

    @Test
    void theAdminSettingsTakeTheEndpointBesideTheCredentials() {
        CredentialsProvider credentials = NoCredentialsProvider.create();

        BaseBigtableTableAdminSettings.Builder tables =
                BigtableClients.tableAdminSettings(ADMIN, credentials);
        BaseBigtableInstanceAdminSettings.Builder instances =
                BigtableClients.instanceAdminSettings(ADMIN, credentials);

        assertThat(tables.getEndpoint()).isEqualTo("bigtableadmin-psc.p.googleapis.com:443");
        assertThat(tables.getCredentialsProvider()).isSameAs(credentials);
        assertThat(instances.getEndpoint()).isEqualTo("bigtableadmin-psc.p.googleapis.com:443");
        assertThat(instances.getCredentialsProvider()).isSameAs(credentials);
    }

    @Test
    void theDefaultEndpointLeavesTheLibrarysEndpointsInPlace() {
        assertThat(
                        BigtableDataClients.settings(
                                        TABLE, null, ClientEndpoint.serviceDefault(), null)
                                .build()
                                .getStubSettings()
                                .getEndpoint())
                .isEqualTo("bigtable.googleapis.com:443");
        // Unset, gax resolves the generated default when the client is created.
        assertThat(
                        BigtableClients.tableAdminSettings(ClientEndpoint.serviceDefault(), null)
                                .getEndpoint())
                .isNull();
    }

    @Test
    void theTableAdminDialsAConfiguredEndpointOverTls() throws Exception {
        try (FirstByteServer server = new FirstByteServer();
                GrpcEventLoops.LeasedClient<BigtableTableAdminClientV2> client =
                        BigtableClients.openTableAdmin(
                                BigtableClients.tableAdminSettings(
                                        local(server, "adminEndpoint"), token()),
                                local(server, "adminEndpoint"))) {
            ApiFuture<?> call =
                    client.client()
                            .getTableCallable()
                            .futureCall(
                                    GetTableRequest.newBuilder()
                                            .setName("projects/p/instances/i/tables/t")
                                            .build());
            try {
                assertThat(server.firstByte(call)).isEqualTo(FirstByteServer.TLS_HANDSHAKE);
            } finally {
                call.cancel(true);
            }
        }
    }

    @Test
    void theInstanceAdminDialsAConfiguredEndpointOverTls() throws Exception {
        try (FirstByteServer server = new FirstByteServer();
                GrpcEventLoops.LeasedClient<BigtableInstanceAdminClientV2> client =
                        BigtableClients.openInstanceAdmin(
                                BigtableClients.instanceAdminSettings(
                                        local(server, "adminEndpoint"), token()),
                                local(server, "adminEndpoint"))) {
            ApiFuture<?> call =
                    client.client()
                            .getAppProfileCallable()
                            .futureCall(
                                    GetAppProfileRequest.newBuilder()
                                            .setName("projects/p/instances/i/appProfiles/a")
                                            .build());
            try {
                assertThat(server.firstByte(call)).isEqualTo(FirstByteServer.TLS_HANDSHAKE);
            } finally {
                call.cancel(true);
            }
        }
    }

    /**
     * The data client connects while it is created, to prime its channels and to fetch its session
     * configuration, so the creation itself is the call the server waits on. Closing the server
     * then fails what is still connecting, which lets the creation end.
     */
    @Test
    void theDataClientDialsAConfiguredEndpointOverTls() throws Exception {
        ExecutorService opener = Executors.newSingleThreadExecutor();
        Future<GrpcEventLoops.LeasedClient<BigtableDataClient>> open = null;
        try (FirstByteServer server = new FirstByteServer()) {
            BigtableDataSettings.Builder settings =
                    BigtableDataClients.settings(TABLE, null, local(server, "endpoint"), token());
            // The built-in Cloud Monitoring exporter has an endpoint of its own; keep it out.
            BigtableDataClients.applyClientMetrics(settings, null, false);
            open = opener.submit(() -> BigtableClients.openData(settings));
            assertThat(server.firstByte(open)).isEqualTo(FirstByteServer.TLS_HANDSHAKE);
        } finally {
            GrpcEventLoops.LeasedClient<BigtableDataClient> opened = null;
            try {
                if (open != null) {
                    try {
                        opened = open.get(60, TimeUnit.SECONDS);
                    } catch (ExecutionException | TimeoutException failedToOpen) {
                        // Nothing was opened, so nothing holds a lease. A creation still running
                        // after the wait is not reported here, so the test's own failure stays the
                        // one shown; the lease it may hold fails the check after the test.
                    }
                }
            } finally {
                // Whatever the wait ended with, an interrupt included.
                opener.shutdownNow();
            }
            // Outside the catch: a client that opened and then fails to close is a failure.
            if (opened != null) {
                opened.close();
            }
        }
    }

    @Test
    void aDataOnlyBuilderRefusesAnEndpointBesideTheEmulator() {
        EmulatorEndpoint emulator = EmulatorEndpoint.parse("localhost:8086", "emulatorEndpoint");

        assertThatThrownBy(
                        () -> BigtableEndpoints.dataOnly(REGIONAL.getServiceEndpoint(), emulator))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith(
                        "endpoint(...) cannot be combined with emulatorEndpoint(...)");
        assertThat(BigtableEndpoints.dataOnly(REGIONAL.getServiceEndpoint(), null))
                .isEqualTo(REGIONAL);
        assertThat(BigtableEndpoints.dataOnly(null, emulator))
                .isEqualTo(ClientEndpoint.emulator(emulator));
        assertThat(BigtableEndpoints.dataOnly(null, null))
                .isEqualTo(ClientEndpoint.serviceDefault());
    }

    @Test
    void aBuilderOfBothApisRefusesHalfThePairAndAnEndpointBesideTheEmulator() {
        ServiceEndpoint data = REGIONAL.getServiceEndpoint();
        ServiceEndpoint admin = ADMIN.getServiceEndpoint();
        EmulatorEndpoint emulator = EmulatorEndpoint.parse("localhost:8086", "emulatorEndpoint");

        assertThatThrownBy(
                        () ->
                                BigtableEndpoints.checkPaired(
                                        "The sink", "its checks", data, null, null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith(
                        "The sink requires both endpoint(...) and adminEndpoint(...) when either"
                                + " is set")
                .hasMessageContaining("adminEndpoint(\"bigtableadmin.googleapis.com\")");
        assertThatThrownBy(
                        () ->
                                BigtableEndpoints.checkPaired(
                                        "The sink", "its checks", null, admin, null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith("The sink requires both");
        assertThatThrownBy(
                        () ->
                                BigtableEndpoints.checkPaired(
                                        "The sink", "its checks", null, admin, emulator))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith(
                        "endpoint(...) and adminEndpoint(...) cannot be combined with"
                                + " emulatorEndpoint(...)");
        BigtableEndpoints.checkPaired("The sink", "its checks", data, admin, null);
        BigtableEndpoints.checkPaired("The sink", "its checks", null, null, emulator);
        BigtableEndpoints.checkPaired("The sink", "its checks", null, null, null);
    }

    private static ClientEndpoint local(FirstByteServer server, String name) {
        return ClientEndpoint.service(ServiceEndpoint.parse("127.0.0.1:" + server.port(), name));
    }

    private static CredentialsProvider token() {
        return FixedCredentialsProvider.create(
                GoogleCredentials.create(new AccessToken("t", null)));
    }
}
