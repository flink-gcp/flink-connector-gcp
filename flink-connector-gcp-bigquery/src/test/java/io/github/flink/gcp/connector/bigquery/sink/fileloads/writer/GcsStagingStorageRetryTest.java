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

import org.apache.flink.util.InstantiationUtil;

import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.NoCredentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The staging client retries a transient failure of the request that opens a staging file's upload,
 * which it sends under a {@code doesNotExist} precondition, and recovers a finalization answered
 * with a {@code 503} from the upload session.
 */
class GcsStagingStorageRetryTest {

    /**
     * Set on the client with its universe domain, so a {@code GOOGLE_CLOUD_UNIVERSE_DOMAIN} in the
     * environment does not move it.
     */
    private static final String HOST = "https://storage.googleapis.com";

    private static final String OPEN = "POST " + HOST + "/upload/storage/v1/b/bucket/o?";

    private static final String SESSION =
            HOST + "/upload/storage/v1/b/bucket/o?uploadType=resumable&upload_id=u";

    private static final String FINALIZE = "PUT " + SESSION + " bytes 0-2/3";

    private static final String QUERY = "PUT " + SESSION + " bytes */*";

    private static final int CHUNK_BYTES = 256 * 1024;

    /** Settings unlike the library's in each of the five values the options carry. */
    private static final RetrySettings CONFIGURED =
            ServiceOptions.getDefaultRetrySettings().toBuilder()
                    .setInitialRetryDelayDuration(Duration.ofMillis(200))
                    .setRetryDelayMultiplier(3.0)
                    .setMaxRetryDelayDuration(Duration.ofSeconds(4))
                    .setMaxAttempts(9)
                    .setTotalTimeoutDuration(Duration.ofMinutes(3))
                    .build();

    /**
     * The configured settings reach the client the instance builds, after crossing the job graph,
     * with neither a key file nor an endpoint, where the library's default client would otherwise
     * be taken.
     */
    @Test
    void theConfiguredSettingsReachTheClientTheInstanceBuilds() throws Exception {
        assertThat(GcsStagingStorage.productionOptions(null, null, CONFIGURED).getRetrySettings())
                .isEqualTo(CONFIGURED);

        GcsStagingStorage staging =
                InstantiationUtil.clone(new GcsStagingStorage(null, null, CONFIGURED));

        assertThat(staging.getRetrySettings()).isEqualTo(CONFIGURED);
        assertThat(staging.storage().getOptions().getRetrySettings()).isEqualTo(CONFIGURED);
    }

    @Test
    void aTransientFailureOpeningTheUploadIsRetried() throws Exception {
        ScriptedTransport transport = new ScriptedTransport();
        transport.openStatuses.add(503);

        writeRow(GcsStagingStorage.withClient(storage(transport)));

        assertThat(transport.requests).hasSize(3);
        assertThat(transport.requests.subList(0, 2))
                .allSatisfy(
                        request ->
                                assertThat(request)
                                        .startsWith(OPEN)
                                        .contains("ifGenerationMatch=0"));
        assertThat(transport.requests.get(2)).isEqualTo(FINALIZE);
    }

    /**
     * Without the precondition the client sends the same opening request once, so the retry above
     * comes from the precondition and not from the transport.
     */
    @Test
    void withoutThePreconditionTheSameFailureIsNotRetried() throws Exception {
        ScriptedTransport transport = new ScriptedTransport();
        transport.openStatuses.add(503);
        Storage storage = storage(transport);

        assertThatThrownBy(
                        () ->
                                storage.writer(
                                        BlobInfo.newBuilder(BlobId.of("bucket", "staged")).build()))
                .isInstanceOfSatisfying(
                        StorageException.class, e -> assertThat(e.getCode()).isEqualTo(503));
        assertThat(transport.requests).hasSize(1);
        assertThat(transport.requests.get(0)).startsWith(OPEN);
    }

    /** A refused precondition means a name collision, which fails at once instead of retrying. */
    @Test
    void aRefusedPreconditionIsThrownWithoutARetry() throws Exception {
        ScriptedTransport transport = new ScriptedTransport();
        transport.openStatuses.add(412);
        GcsStagingStorage staging = GcsStagingStorage.withClient(storage(transport));

        assertThatThrownBy(() -> staging.createObject("gs://bucket/staged", CHUNK_BYTES))
                .isInstanceOfSatisfying(
                        StorageException.class, e -> assertThat(e.getCode()).isEqualTo(412));
        assertThat(transport.requests).hasSize(1);
        assertThat(transport.requests.get(0)).startsWith(OPEN).contains("ifGenerationMatch=0");
    }

    /**
     * A finalization answered with a {@code 503}, which the service may have completed anyway, is
     * not sent again: the client asks the session, which answers with the finished object. A
     * connection reset takes another path through the client and is not covered here.
     */
    @Test
    void aFinalizationAnsweredWith503IsRecoveredFromTheSession() throws Exception {
        ScriptedTransport transport = new ScriptedTransport();
        transport.finalizeStatuses.add(503);

        writeRow(GcsStagingStorage.withClient(storage(transport)));

        assertThat(transport.requests).hasSize(3);
        assertThat(transport.requests.get(0)).startsWith(OPEN);
        assertThat(transport.requests.subList(1, 3)).containsExactly(FINALIZE, QUERY);
    }

    private static void writeRow(GcsStagingStorage staging) throws IOException {
        try (WritableByteChannel channel =
                staging.createObject("gs://bucket/staged", CHUNK_BYTES)) {
            channel.write(ByteBuffer.wrap("row".getBytes(StandardCharsets.UTF_8)));
        }
    }

    /**
     * A client whose transport answers from {@code transport}, with the library's default retry
     * settings except for millisecond delays.
     */
    private static Storage storage(ScriptedTransport transport) {
        return StorageOptions.newBuilder()
                .setHost(HOST)
                .setUniverseDomain("googleapis.com")
                .setProjectId("p")
                .setCredentials(NoCredentials.getInstance())
                .setRetrySettings(
                        ServiceOptions.getDefaultRetrySettings().toBuilder()
                                .setInitialRetryDelayDuration(Duration.ofMillis(1))
                                .setMaxRetryDelayDuration(Duration.ofMillis(1))
                                .build())
                .setTransportOptions(
                        HttpTransportOptions.newBuilder()
                                .setHttpTransportFactory(() -> transport)
                                .build())
                .build()
                .getService();
    }

    /**
     * Records each request as its method, URL and any {@code Content-Range}, and answers it. Each
     * request that opens an upload takes the next of {@link #openStatuses}, and each finalization
     * the next of {@link #finalizeStatuses}; once a queue is empty the request succeeds. A query of
     * the session answers that the three-byte object is finished.
     */
    private static final class ScriptedTransport extends MockHttpTransport {

        final List<String> requests = new CopyOnWriteArrayList<>();
        final Deque<Integer> openStatuses = new ArrayDeque<>();
        final Deque<Integer> finalizeStatuses = new ArrayDeque<>();

        @Override
        public MockLowLevelHttpRequest buildRequest(String method, String url) {
            return new MockLowLevelHttpRequest(url) {
                @Override
                public LowLevelHttpResponse execute() throws IOException {
                    String range = getFirstHeaderValue("Content-Range");
                    requests.add(method + " " + url + (range == null ? "" : " " + range));
                    if ("POST".equals(method)) {
                        return open();
                    }
                    if ("bytes */*".equals(range)) {
                        return finished();
                    }
                    Integer status = finalizeStatuses.poll();
                    return status == null ? finished() : error(status);
                }
            };
        }

        private MockLowLevelHttpResponse open() {
            Integer status = openStatuses.poll();
            return status == null
                    ? new MockLowLevelHttpResponse()
                            .setStatusCode(200)
                            .addHeader("Location", SESSION)
                    : error(status);
        }

        private static MockLowLevelHttpResponse finished() {
            return new MockLowLevelHttpResponse()
                    .setStatusCode(200)
                    .addHeader("Content-Type", "application/json")
                    .setContent(
                            "{\"bucket\":\"bucket\",\"name\":\"staged\",\"generation\":\"1\","
                                    + "\"size\":\"3\"}");
        }

        private static MockLowLevelHttpResponse error(int status) {
            return new MockLowLevelHttpResponse()
                    .setStatusCode(status)
                    .addHeader("Content-Type", "application/json")
                    .setContent(
                            "{\"error\":{\"code\":"
                                    + status
                                    + ",\"message\":\"m\",\"errors\":[]}}");
        }
    }
}
