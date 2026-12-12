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

package io.github.flink.gcp.connector.bigquery.sink.fileloads.writer;

import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.testutils.FirstByteServer;
import io.github.flink.gcp.connector.testutils.ServiceAccountKeyFiles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The staging client follows a configured Cloud Storage endpoint: its uploads, its deletions, which
 * it sends one request per object there, and the TLS connection it opens (ADR-0213).
 */
class GcsStagingStorageEndpointTest {

    private static final ServiceEndpoint REGIONAL =
            ServiceEndpoint.parse("storage.us-central1.rep.googleapis.com", "stagingEndpoint");

    private static final String ROOT = "https://storage.us-central1.rep.googleapis.com:443";

    @TempDir Path tempDir;

    @Test
    void aConfiguredEndpointIsTheClientsHostBesideTheKeyFilesCredentials() throws Exception {
        StorageOptions options =
                GcsStagingStorage.productionOptions(
                        ServiceAccountKeyFiles.create(tempDir).toString(), REGIONAL);

        assertThat(options.getHost()).isEqualTo(ROOT);
        assertThat(options.getCredentials()).isInstanceOf(ServiceAccountCredentials.class);
    }

    /**
     * The client the instance builds for itself takes the endpoint, with no key file too: the path
     * that otherwise takes the library's default instance, which carries no host.
     */
    @Test
    void theClientTheInstanceBuildsTakesTheEndpoint() throws Exception {
        assertThat(new GcsStagingStorage(null, REGIONAL).storage().getOptions().getHost())
                .isEqualTo(ROOT);
        assertThat(
                        new GcsStagingStorage(
                                        ServiceAccountKeyFiles.create(tempDir).toString(), REGIONAL)
                                .storage()
                                .getOptions()
                                .getHost())
                .isEqualTo(ROOT);
    }

    @Test
    void theEndpointTravelsWithTheInstance() throws Exception {
        GcsStagingStorage copy =
                org.apache.flink.util.InstantiationUtil.clone(
                        new GcsStagingStorage(null, REGIONAL));

        assertThat(copy.getEndpoint()).isEqualTo(REGIONAL);
    }

    /**
     * With an endpoint, each object is deleted by a request of its own to the endpoint, never by a
     * JSON batch, which a regional endpoint refuses; a missing object and a refused one are still
     * told apart, and a refusal does not stop the next object.
     */
    @Test
    void deletionsAreSentOnePerObjectToTheEndpoint() throws Exception {
        Recorder recorder = new Recorder();
        GcsStagingStorage staging = GcsStagingStorage.withClient(storage(recorder), REGIONAL);

        StagingStorage.DeletionResult result =
                staging.deleteObjects(
                        Arrays.asList("gs://bucket/gone", "gs://bucket/refused", "gs://bucket/ok"));

        assertThat(result.getDeleted()).isEqualTo(1);
        assertThat(result.getNotFound()).isEqualTo(1);
        assertThat(result.getFailed()).isEqualTo(1);
        assertThat(result.getFirstFailure()).isInstanceOf(StorageException.class);
        assertThat(((StorageException) result.getFirstFailure()).getCode()).isEqualTo(403);
        assertThat(recorder.requests)
                .containsExactly(
                        "DELETE " + ROOT + "/storage/v1/b/bucket/o/gone",
                        "DELETE " + ROOT + "/storage/v1/b/bucket/o/refused",
                        "DELETE " + ROOT + "/storage/v1/b/bucket/o/ok");
    }

    /**
     * An interrupt, which the committer's deleter sends a running batch at close, stops the
     * deletions before the next request and counts the objects not tried as not deleted. Here it
     * arrives while the first object's request is answered.
     */
    @Test
    void anInterruptStopsTheDeletionsAndCountsTheRestAsFailed() throws Exception {
        Recorder recorder = new Recorder();
        recorder.interruptOnFirstRequest = true;
        GcsStagingStorage staging = GcsStagingStorage.withClient(storage(recorder), REGIONAL);

        StagingStorage.DeletionResult result =
                staging.deleteObjects(
                        Arrays.asList("gs://bucket/ok", "gs://bucket/ok2", "gs://bucket/ok3"));
        boolean interrupted = Thread.interrupted();

        assertThat(interrupted).as("the interrupt status is left set").isTrue();
        assertThat(result.getDeleted()).isEqualTo(1);
        assertThat(result.getFailed()).isEqualTo(2);
        assertThat(recorder.requests)
                .containsExactly("DELETE " + ROOT + "/storage/v1/b/bucket/o/ok");
    }

    /**
     * An upload is opened at the endpoint, under the JSON API's upload path. Its chunks then go to
     * the session URL the service answers with, which this transport does not imitate, so the
     * upload's own outcome is not asserted; on 2026-12-12 Cloud Storage answered an upload opened
     * at {@code storage.us-central1.rep.googleapis.com} with a session URL on that host.
     */
    @Test
    void anUploadIsOpenedAtTheEndpoint() throws Exception {
        Recorder recorder = new Recorder();
        GcsStagingStorage staging = GcsStagingStorage.withClient(storage(recorder), REGIONAL);

        try (WritableByteChannel channel = staging.createObject("gs://bucket/staged", 256 * 1024)) {
            channel.write(ByteBuffer.wrap("row".getBytes(StandardCharsets.UTF_8)));
        } catch (IOException | RuntimeException notImitated) {
            // See above.
        }

        assertThat(recorder.requests).isNotEmpty();
        assertThat(recorder.requests.get(0))
                .startsWith("POST " + ROOT + "/upload/storage/v1/b/bucket/o?");
    }

    /**
     * The endpoint is dialled over TLS: the first byte the client sends opens a TLS handshake. The
     * credentials are a fixed token so no token endpoint is called, and one attempt is made.
     */
    @Test
    void theEndpointIsDialledOverTls() throws Exception {
        try (FirstByteServer server = new FirstByteServer()) {
            Storage storage =
                    GcsStagingStorage.productionOptions(
                                    ServiceAccountKeyFiles.create(tempDir).toString(),
                                    ServiceEndpoint.parse(
                                            "127.0.0.1:" + server.port(), "stagingEndpoint"))
                            .toBuilder()
                            .setProjectId("p")
                            .setCredentials(GoogleCredentials.create(new AccessToken("t", null)))
                            .setRetrySettings(ServiceOptions.getNoRetrySettings())
                            .build()
                            .getService();

            assertThat(
                            server.firstByte(
                                    CompletableFuture.supplyAsync(
                                            () -> storage.get(BlobId.of("bucket", "staged")))))
                    .isEqualTo(FirstByteServer.TLS_HANDSHAKE);
        }
    }

    /**
     * A client sent to the regional endpoint whose transport answers from {@code recorder}. Built
     * with a key file, so no application-default credentials are looked up, and then given none.
     */
    private Storage storage(Recorder recorder) throws Exception {
        return GcsStagingStorage.productionOptions(
                        ServiceAccountKeyFiles.create(tempDir).toString(), REGIONAL)
                .toBuilder()
                .setProjectId("p")
                .setCredentials(NoCredentials.getInstance())
                .setRetrySettings(ServiceOptions.getNoRetrySettings())
                .setTransportOptions(
                        HttpTransportOptions.newBuilder()
                                .setHttpTransportFactory(() -> recorder)
                                .build())
                .build()
                .getService();
    }

    /**
     * Records each request as its method and URL and answers it: an object named {@code gone} is
     * missing, one named {@code refused} is refused, an upload is opened with a session on the same
     * host, and everything else succeeds.
     */
    private static final class Recorder extends MockHttpTransport {

        final List<String> requests = new CopyOnWriteArrayList<>();

        /** Whether the first request interrupts the thread that sends it. */
        volatile boolean interruptOnFirstRequest;

        @Override
        public MockLowLevelHttpRequest buildRequest(String method, String url) {
            requests.add(method + " " + url);
            if (interruptOnFirstRequest && requests.size() == 1) {
                Thread.currentThread().interrupt();
            }
            MockLowLevelHttpResponse response = new MockLowLevelHttpResponse();
            if (url.contains("/upload/")) {
                response.setStatusCode(200)
                        .addHeader("Location", ROOT + "/upload/storage/v1/b/bucket/o?upload_id=u");
            } else if (url.endsWith("/gone")) {
                response.setStatusCode(404)
                        .setContentType("application/json")
                        .setContent(error(404));
            } else if (url.endsWith("/refused")) {
                response.setStatusCode(403)
                        .setContentType("application/json")
                        .setContent(error(403));
            } else {
                response.setStatusCode(204);
            }
            return new MockLowLevelHttpRequest(url).setResponse(response);
        }

        private static String error(int status) {
            return "{\"error\":{\"code\":" + status + ",\"message\":\"m\",\"errors\":[]}}";
        }
    }
}
