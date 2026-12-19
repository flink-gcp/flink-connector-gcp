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

package io.github.flink.gcp.connector.bigquery.sink.tables;

import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.http.HttpTransportOptions;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.testutils.FirstByteServer;
import io.github.flink.gcp.connector.testutils.ServiceAccountKeyFiles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The BigQuery REST clients follow a configured production endpoint: every request the library
 * builds, the CDC label update the connector builds itself, and the TLS connection it opens
 * (ADR-0213).
 */
class BigQueryRestEndpointTest {

    private static final ServiceEndpoint REGIONAL =
            ServiceEndpoint.parse("bigquery.us-central1.rep.googleapis.com", "restEndpoint");

    private static final String ROOT = "https://bigquery.us-central1.rep.googleapis.com:443";

    @TempDir Path tempDir;

    @Test
    void aConfiguredEndpointIsTheClientsHostBesideTheKeyFilesCredentials() throws Exception {
        BigQueryOptions options =
                BigQueryTableAdmin.productionOptions(
                        ServiceAccountKeyFiles.create(tempDir).toString(), REGIONAL, "p", null);

        assertThat(options.getHost()).isEqualTo(ROOT);
        assertThat(options.getCredentials()).isInstanceOf(ServiceAccountCredentials.class);
        assertThat(options.getProjectId()).isEqualTo("p");
    }

    @Test
    void theRestClientTakesTheConfiguredEndpoint() throws Exception {
        BigQuery client =
                BigQueryTableAdmin.restClient(null, ClientEndpoint.service(REGIONAL), "p");

        assertThat(client.getOptions().getHost()).isEqualTo(ROOT);
    }

    @Test
    void withoutAnEndpointTheDefaultHostStays() throws Exception {
        assertThat(BigQueryTableAdmin.productionOptions(null, null, "p", null).getHost())
                .isEqualTo(BigQueryOptions.newBuilder().setProjectId("p").build().getHost());
    }

    /** A request the library builds goes to the endpoint, under the library's own path. */
    @Test
    void aLibraryRequestGoesToTheEndpoint() throws Exception {
        List<String> urls = new ArrayList<>();
        BigQuery client = recording(urls).getService();

        client.getTable(TableId.of("p", "d", "t"));

        assertThat(urls).isNotEmpty();
        assertThat(urls).allMatch(url -> url.startsWith(ROOT + "/bigquery/v2/projects/p/"));
    }

    /** The CDC label update, a request the connector builds from the host, goes there too. */
    @Test
    void theConditionalLabelUpdateGoesToTheEndpoint() throws Exception {
        List<String> urls = new ArrayList<>();

        BigQueryCdcTableService.conditionalLabelPatch(
                recording(urls),
                TableDestination.of("p", "d", "t"),
                "etag",
                Collections.singletonMap("k", "v"));

        assertThat(urls).containsExactly(ROOT + "/bigquery/v2/projects/p/datasets/d/tables/t");
    }

    /**
     * The endpoint is dialled over TLS: the first byte the client sends opens a TLS handshake. The
     * credentials are a fixed token so no token endpoint is called, and one attempt is made.
     */
    @Test
    void theEndpointIsDialledOverTls() throws Exception {
        try (FirstByteServer server = new FirstByteServer()) {
            BigQuery client =
                    BigQueryTableAdmin.productionOptions(
                                    ServiceAccountKeyFiles.create(tempDir).toString(),
                                    ServiceEndpoint.parse(
                                            "127.0.0.1:" + server.port(), "restEndpoint"),
                                    "p",
                                    null)
                            .toBuilder()
                            .setCredentials(GoogleCredentials.create(new AccessToken("t", null)))
                            .setRetrySettings(ServiceOptions.getNoRetrySettings())
                            .build()
                            .getService();

            assertThat(
                            server.firstByte(
                                    CompletableFuture.supplyAsync(
                                            () -> client.getTable(TableId.of("p", "d", "t")))))
                    .isEqualTo(FirstByteServer.TLS_HANDSHAKE);
        }
    }

    /**
     * Options sent to the regional endpoint, whose transport records each request's URL. Built with
     * a key file, so no application-default credentials are looked up, and then given none.
     */
    private BigQueryOptions recording(List<String> urls) throws Exception {
        MockHttpTransport transport =
                new MockHttpTransport() {
                    @Override
                    public boolean supportsMethod(String method) {
                        return !"PATCH".equals(method);
                    }

                    @Override
                    public MockLowLevelHttpRequest buildRequest(String method, String url) {
                        urls.add(url);
                        return new MockLowLevelHttpRequest(url)
                                .setResponse(
                                        new MockLowLevelHttpResponse()
                                                .setStatusCode(200)
                                                .setContentType("application/json")
                                                .setContent(
                                                        "{\"tableReference\":{\"projectId\":\"p\","
                                                                + "\"datasetId\":\"d\","
                                                                + "\"tableId\":\"t\"},"
                                                                + "\"type\":\"TABLE\","
                                                                + "\"schema\":{\"fields\":[]}}"));
                    }
                };
        return BigQueryTableAdmin.productionOptions(
                        ServiceAccountKeyFiles.create(tempDir).toString(), REGIONAL, "p", null)
                .toBuilder()
                .setCredentials(NoCredentials.getInstance())
                .setTransportOptions(
                        HttpTransportOptions.newBuilder()
                                .setHttpTransportFactory(() -> transport)
                                .build())
                .build();
    }
}
