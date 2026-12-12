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

package io.github.flink.gcp.connector.bigquery.sink.storage.writer;

import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.bigquery.storage.v1.ProtoSchemaConverter;
import com.google.cloud.bigquery.storage.v1.StreamWriter;
import com.google.cloud.bigquery.storage.v1.TestStreamWriterSettings;
import com.google.protobuf.Int64Value;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.storage.DefaultStreamOptions;
import io.github.flink.gcp.connector.testutils.ServiceAccountKeyFiles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins the SDK fact the pooled default-stream path relies on to take a configured endpoint: the
 * JVM-wide connection pools are keyed by endpoint as well as by location and credentials, so
 * writers sent to different endpoints never share a connection (google-cloud-bigquerystorage
 * 3.40.0, ADR-0029). A version that drops the endpoint from the key fails here, on the bump, before
 * two jobs in one TaskManager could share a connection across endpoints.
 *
 * <p>No connection is opened: a pooled writer given its location builds its pool without a call,
 * and the pool opens a connection on the first append.
 */
class StreamWriterPoolKeyTest {

    @TempDir Path tempDir;

    private static final CredentialsProvider CREDENTIALS =
            FixedCredentialsProvider.create(GoogleCredentials.create(new AccessToken("t", null)));

    @Test
    void writersSentToDifferentEndpointsGetDifferentPools() throws Exception {
        List<StreamWriter> writers = new ArrayList<>();
        try {
            writers.add(pooled("pool-key-a.example:443"));
            writers.add(pooled("pool-key-b.example:443"));
            writers.add(pooled("pool-key-a.example:443"));

            assertThat(TestStreamWriterSettings.poolEndpoints(writers.get(0)))
                    .contains("pool-key-a.example:443", "pool-key-b.example:443");
        } finally {
            for (StreamWriter writer : writers) {
                writer.close();
            }
        }
    }

    /**
     * The production factory's own path, with its event-loop channel provider and a key file's
     * credentials, opens its pooled writer's pool under the configured endpoint.
     */
    @Test
    void theFactorysPooledWriterOpensItsPoolUnderTheEndpoint() throws Exception {
        StreamWriterRowAppenderFactory factory =
                new StreamWriterRowAppenderFactory(
                        DefaultStreamOptions.builder().build(),
                        ServiceAccountKeyFiles.create(tempDir).toString(),
                        ClientEndpoint.service(
                                ServiceEndpoint.parse("pool-key-factory.example", "endpoint")));
        RowAppender appender = null;
        StreamWriter probe = null;
        try {
            appender =
                    factory.create(
                            TableDestination.of("p", "d", "t"),
                            Int64Value.getDescriptor(),
                            "us-central1");
            probe = pooled("pool-key-probe.example:443");

            assertThat(TestStreamWriterSettings.poolEndpoints(probe))
                    .contains("pool-key-factory.example:443");
        } finally {
            if (probe != null) {
                probe.close();
            }
            if (appender != null) {
                appender.close();
            }
            StreamWriterRowAppenderFactory.resetAppliedPoolBoundsForTests();
        }
    }

    private static StreamWriter pooled(String endpoint) throws Exception {
        return StreamWriter.newBuilder("projects/p/datasets/d/tables/t/_default")
                .setWriterSchema(ProtoSchemaConverter.convert(Int64Value.getDescriptor()))
                .setEnableConnectionPool(true)
                .setLocation("us-central1")
                .setCredentialsProvider(CREDENTIALS)
                .setEndpoint(endpoint)
                .build();
    }
}
