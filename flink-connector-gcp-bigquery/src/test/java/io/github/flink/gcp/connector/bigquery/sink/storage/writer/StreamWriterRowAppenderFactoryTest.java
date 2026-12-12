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
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.retrying.RetrySettings;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteSettings;
import com.google.cloud.bigquery.storage.v1.StreamWriter;
import com.google.cloud.bigquery.storage.v1.TestStreamWriterSettings;
import com.google.protobuf.Empty;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.storage.BufferedStreamOptions;
import io.github.flink.gcp.connector.bigquery.sink.storage.DefaultStreamOptions;
import io.github.flink.gcp.connector.testutils.ServiceAccountKeyFiles;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link StreamWriterRowAppenderFactory}'s options mapping and pool-bounds guard. */
class StreamWriterRowAppenderFactoryTest {

    @TempDir Path tempDir;

    @BeforeEach
    @AfterEach
    void resetPoolBounds() {
        StreamWriterRowAppenderFactory.resetAppliedPoolBoundsForTests();
    }

    @Test
    void mapsEveryRetryKnobIntoTheSdkRetrySettings() {
        DefaultStreamOptions options =
                DefaultStreamOptions.builder()
                        .retryInitialDelay(Duration.ofMillis(250))
                        .retryDelayMultiplier(1.5)
                        .retryMaxDelay(Duration.ofSeconds(15))
                        .retryMaxAttempts(7)
                        .build();

        RetrySettings settings = StreamWriterRowAppenderFactory.toRetrySettings(options);

        assertThat(settings.getInitialRetryDelayDuration()).isEqualTo(Duration.ofMillis(250));
        assertThat(settings.getRetryDelayMultiplier()).isEqualTo(1.5);
        assertThat(settings.getMaxRetryDelayDuration()).isEqualTo(Duration.ofSeconds(15));
        assertThat(settings.getMaxAttempts()).isEqualTo(7);
    }

    @Test
    void defaultedKnobsProduceTheDocumentedSdkSchedule() {
        RetrySettings settings =
                StreamWriterRowAppenderFactory.toRetrySettings(
                        DefaultStreamOptions.builder().build());

        // Literals, not the constants: these are the values the tuning table publishes, and the
        // deleted shared RETRY_SETTINGS was the last thing pinning them.
        assertThat(settings.getInitialRetryDelayDuration()).isEqualTo(Duration.ofMillis(500));
        assertThat(settings.getRetryDelayMultiplier()).isEqualTo(2.0);
        assertThat(settings.getMaxRetryDelayDuration()).isEqualTo(Duration.ofSeconds(30));
        assertThat(settings.getMaxAttempts()).isEqualTo(5);
    }

    /**
     * The buffered path's knobs default to the same schedule the default-stream path uses, which is
     * what the two write methods shared through one constant before they were configurable.
     */
    @Test
    void theBufferedPathDefaultsToTheSameSdkSchedule() {
        assertThat(
                        StreamWriterRowAppenderFactory.toRetrySettings(
                                BufferedStreamOptions.builder().build()))
                .isEqualTo(
                        StreamWriterRowAppenderFactory.toRetrySettings(
                                DefaultStreamOptions.builder().build()));
    }

    @Test
    void configuredCredentialsAreLoadedWhenTheFirstProductionAppenderOpens() {
        String missingPath = tempDir.resolve("missing-default-stream-secret.json").toString();
        StreamWriterRowAppenderFactory factory =
                new StreamWriterRowAppenderFactory(
                        DefaultStreamOptions.builder().build(),
                        missingPath,
                        ClientEndpoint.serviceDefault());

        assertThatThrownBy(
                        () ->
                                factory.create(
                                        TableDestination.of("p", "d", "t"),
                                        Empty.getDescriptor(),
                                        null))
                .isInstanceOf(java.io.IOException.class)
                .hasMessage("Failed to load the configured BigQuery service-account key file.")
                .hasNoCause()
                .hasMessageNotContaining(missingPath);
    }

    @Test
    void configuredCredentialsArePassedToTheProductionStreamBuilder() throws Exception {
        StreamWriterRowAppenderFactory factory =
                new StreamWriterRowAppenderFactory(
                        DefaultStreamOptions.builder().build(),
                        ServiceAccountKeyFiles.create(tempDir).toString(),
                        ClientEndpoint.serviceDefault());
        AtomicReference<CredentialsProvider> configured = new AtomicReference<>();

        factory.configureCredentials(configured::set);

        assertThat(configured.get().getCredentials())
                .isInstanceOf(ServiceAccountCredentials.class)
                .extracting(
                        credentials -> ((ServiceAccountCredentials) credentials).getClientEmail())
                .isEqualTo(ServiceAccountKeyFiles.CLIENT_EMAIL);
    }

    @Test
    void firstApplicationRecordsThePoolBounds() {
        assertThat(StreamWriterRowAppenderFactory.appliedPoolBounds()).isNull();

        StreamWriterRowAppenderFactory.applyPoolBoundsOnce(
                DefaultStreamOptions.builder()
                        .minConnectionsPerRegion(3)
                        .maxConnectionsPerRegion(9)
                        .build());

        assertThat(StreamWriterRowAppenderFactory.appliedPoolBounds())
                .isEqualTo(new StreamWriterRowAppenderFactory.PoolBounds(3, 9));
    }

    @Test
    void identicalSecondApplicationIsANoOp() {
        DefaultStreamOptions options =
                DefaultStreamOptions.builder()
                        .minConnectionsPerRegion(3)
                        .maxConnectionsPerRegion(9)
                        .build();
        StreamWriterRowAppenderFactory.applyPoolBoundsOnce(options);

        StreamWriterRowAppenderFactory.applyPoolBoundsOnce(options);

        assertThat(StreamWriterRowAppenderFactory.appliedPoolBounds())
                .isEqualTo(new StreamWriterRowAppenderFactory.PoolBounds(3, 9));
    }

    /** A later factory with different bounds must not overwrite the applied ones. */
    @Test
    void differentSecondApplicationKeepsTheFirstBounds() {
        StreamWriterRowAppenderFactory.applyPoolBoundsOnce(
                DefaultStreamOptions.builder()
                        .minConnectionsPerRegion(3)
                        .maxConnectionsPerRegion(9)
                        .build());

        StreamWriterRowAppenderFactory.applyPoolBoundsOnce(
                DefaultStreamOptions.builder()
                        .minConnectionsPerRegion(4)
                        .maxConnectionsPerRegion(16)
                        .build());

        assertThat(StreamWriterRowAppenderFactory.appliedPoolBounds())
                .isEqualTo(new StreamWriterRowAppenderFactory.PoolBounds(3, 9));
    }

    @Test
    void resetClearsTheAppliedBounds() {
        StreamWriterRowAppenderFactory.applyPoolBoundsOnce(DefaultStreamOptions.builder().build());

        StreamWriterRowAppenderFactory.resetAppliedPoolBoundsForTests();

        assertThat(StreamWriterRowAppenderFactory.appliedPoolBounds()).isNull();
    }

    @Test
    void poolBoundsEqualityIsByValue() {
        assertThat(new StreamWriterRowAppenderFactory.PoolBounds(2, 20))
                .isEqualTo(new StreamWriterRowAppenderFactory.PoolBounds(2, 20))
                .isNotEqualTo(new StreamWriterRowAppenderFactory.PoolBounds(3, 20))
                .isNotEqualTo(new StreamWriterRowAppenderFactory.PoolBounds(2, 21));
    }

    /**
     * Setting a transport provider replaces the one the SDK builds for a pooled writer, so the
     * provider restates the SDK's settings and adds only the event-loop configurator (#2237). It is
     * compared against the SDK's own provider, so a google-cloud-bigquerystorage release that
     * changes those settings fails here instead of being silently overridden.
     */
    @Test
    void theProductionProviderRestatesTheSdksPooledWriterProvider() throws Exception {
        InstantiatingGrpcChannelProvider sdk = TestStreamWriterSettings.pooledWriterProvider();
        try (GrpcEventLoops.Lease lease = GrpcEventLoops.acquire()) {
            InstantiatingGrpcChannelProvider provider =
                    StreamWriterRowAppenderFactory.productionChannelProvider(lease);

            assertThat(provider.getKeepAliveTimeDuration())
                    .isEqualTo(sdk.getKeepAliveTimeDuration());
            assertThat(provider.getKeepAliveTimeoutDuration())
                    .isEqualTo(sdk.getKeepAliveTimeoutDuration());
            assertThat(provider.getKeepAliveWithoutCalls())
                    .isEqualTo(sdk.getKeepAliveWithoutCalls());
            assertThat(provider.getChannelPoolSettings()).isEqualTo(sdk.getChannelPoolSettings());
            assertThat(provider.toBuilder().getMaxInboundMessageSize())
                    .isEqualTo(sdk.toBuilder().getMaxInboundMessageSize());
            assertThat(provider.getEndpoint()).isEqualTo(sdk.getEndpoint());
            // The SDK's provider carries no configurator, so one here is the group's.
            assertThat(sdk.toBuilder().getChannelConfigurator()).isNull();
            assertThat(provider.toBuilder().getChannelConfigurator()).isNotNull();
        }
    }

    /**
     * A configured endpoint is set on the pooled writer's builder, so it reaches the settings the
     * SDK builds the writer's client from: the location look-up, the pool's key and the pool's
     * connections all read it there ({@link StreamWriterPoolKeyTest}).
     */
    @Test
    void aConfiguredEndpointReachesThePooledWritersSettings() throws Exception {
        StreamWriterRowAppenderFactory factory =
                new StreamWriterRowAppenderFactory(
                        DefaultStreamOptions.builder().build(),
                        ClientEndpoint.service(
                                ServiceEndpoint.parse(
                                        "bigquerystorage.us-central1.rep.googleapis.com",
                                        "endpoint")));
        StreamWriter.Builder builder =
                StreamWriter.newBuilder("projects/p/datasets/d/tables/t/_default");

        factory.configureEndpoint(builder);

        assertThat(TestStreamWriterSettings.settingsOf(builder).getEndpoint())
                .isEqualTo("bigquerystorage.us-central1.rep.googleapis.com:443");
    }

    /**
     * Without one, the builder is left alone and the writer keeps the endpoint the client library
     * resolves by itself.
     */
    @Test
    void withoutAnEndpointThePooledWriterKeepsTheDefaultEndpoint() throws Exception {
        StreamWriter.Builder builder =
                StreamWriter.newBuilder("projects/p/datasets/d/tables/t/_default");

        new StreamWriterRowAppenderFactory(DefaultStreamOptions.builder().build())
                .configureEndpoint(builder);

        assertThat(TestStreamWriterSettings.settingsOf(builder).getEndpoint())
                .isEqualTo(BigQueryWriteSettings.newBuilder().build().getEndpoint());
    }
}
