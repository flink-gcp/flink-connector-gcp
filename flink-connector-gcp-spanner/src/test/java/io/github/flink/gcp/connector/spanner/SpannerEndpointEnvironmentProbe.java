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

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;

import java.util.Collections;
import java.util.Date;
import java.util.concurrent.TimeUnit;

/**
 * Builds and opens a Spanner client with a configured endpoint in a JVM whose environment carries
 * the client library's variables, for {@code SpannerClientsTest}: the library reads them with
 * {@code System.getenv}, which a test cannot set in its own JVM.
 */
public final class SpannerEndpointEnvironmentProbe {

    /** Printed once the settings hold, before the client dials. */
    static final String SETTINGS_HOLD = "SETTINGS-HOLD";

    private static final DatabaseDestination DATABASE =
            DatabaseDestination.of("my-project", "my-instance", "my-db");

    private SpannerEndpointEnvironmentProbe() {}

    /**
     * Runs one probe, exiting with 0 when its expectations hold and with 1, after printing why,
     * when they do not.
     *
     * <ul>
     *   <li>{@code dial PORT}: the settings for the endpoint {@code localhost:PORT} keep it as
     *       their host over TLS with the configured credentials and DirectPath off; the probe then
     *       prints {@link #SETTINGS_HOLD} and sends a read the parent's server receives, and waits
     *       for the parent to end it.
     *   <li>{@code location-api}: settings for an endpoint are refused, and default settings are
     *       not.
     * </ul>
     *
     * @param args the probe and its argument
     */
    public static void main(String[] args) {
        try {
            if ("dial".equals(args[0])) {
                dial(Integer.parseInt(args[1]));
            } else if ("location-api".equals(args[0])) {
                locationApi();
            } else {
                throw new IllegalArgumentException("Unknown probe " + args[0]);
            }
        } catch (Throwable e) {
            e.printStackTrace(System.out);
            System.exit(1);
        }
        System.exit(0);
    }

    private static void dial(int port) throws Exception {
        GoogleCredentials credentials =
                GoogleCredentials.create(new AccessToken("token", new Date(Long.MAX_VALUE)));
        SpannerOptions settings =
                SpannerClients.settings(
                        DATABASE,
                        ClientEndpoint.service(
                                ServiceEndpoint.parse("localhost:" + port, "endpoint")),
                        credentials);
        check(
                settings.getHost().equals("https://localhost:" + port),
                "the host is " + settings.getHost());
        check(!settings.isEmulatorEnabled(), "the settings are in the emulator mode");
        check(settings.getCredentials() == credentials, "the credentials were replaced");
        check(!settings.isEnableDirectAccess(), "DirectPath is on");
        System.out.println(SETTINGS_HOLD);
        System.out.flush();
        try (GrpcEventLoops.LeasedClient<Spanner> client =
                SpannerClients.open(DATABASE, settings)) {
            Thread read =
                    new Thread(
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
            read.setDaemon(true);
            read.start();
            // The parent ends this JVM once its server has the first byte.
            TimeUnit.SECONDS.sleep(60);
        }
    }

    private static void locationApi() {
        // Credentials keep the settings off application-default credentials.
        GoogleCredentials credentials =
                GoogleCredentials.create(new AccessToken("token", new Date(Long.MAX_VALUE)));
        try {
            SpannerClients.settings(
                    DATABASE,
                    ClientEndpoint.service(
                            ServiceEndpoint.parse(
                                    "spanner.us-central1.rep.googleapis.com", "endpoint")),
                    credentials);
            throw new AssertionError("settings for an endpoint were built");
        } catch (IllegalArgumentException expected) {
            check(
                    expected.getMessage().contains("GOOGLE_SPANNER_EXPERIMENTAL_LOCATION_API"),
                    "the refusal reads " + expected.getMessage());
        }
        check(
                SpannerClients.settings(DATABASE, ClientEndpoint.serviceDefault(), credentials)
                        .isEnableLocationApi(),
                "the location API is off without an endpoint");
    }

    private static void check(boolean condition, String failure) {
        if (!condition) {
            throw new AssertionError(failure);
        }
    }
}
