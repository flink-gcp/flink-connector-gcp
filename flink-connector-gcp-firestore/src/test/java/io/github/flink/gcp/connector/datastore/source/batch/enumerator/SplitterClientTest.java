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

package io.github.flink.gcp.connector.datastore.source.batch.enumerator;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.datastore.v1.RunQueryRequest;
import com.google.datastore.v1.client.Datastore;
import com.google.datastore.v1.client.DatastoreException;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.testutils.FirstByteServer;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link SplitterClient} that need no emulator. */
class SplitterClientTest {

    /**
     * A configured endpoint moves the splitter's HTTP client too, over HTTPS: the first byte the
     * server sees opens a TLS handshake record, where plain HTTP would open with a method name.
     */
    @Test
    void aServiceEndpointIsCalledOverHttps() throws Exception {
        try (FirstByteServer server = new FirstByteServer();
                SplitterClient splitter =
                        new SplitterClient(
                                ClientEndpoint.service(
                                        ServiceEndpoint.parse(
                                                "127.0.0.1:" + server.port(), "endpoint")))) {
            splitter.useCredentials(GoogleCredentials.create(new AccessToken("t", null)));
            Datastore client = splitter.get("p");
            // The server closes the connection after the first byte, so the call then fails.
            CompletableFuture<Void> call =
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    client.runQuery(RunQueryRequest.getDefaultInstance());
                                } catch (DatastoreException e) {
                                    throw new CompletionException(e);
                                }
                            });

            assertThat(server.firstByte(call)).isEqualTo(FirstByteServer.TLS_HANDSHAKE);
        }
    }
}
