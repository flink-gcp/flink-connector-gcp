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
import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.NoCredentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.http.HttpTransportOptions;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.testutils.ServiceAccountKeyFiles;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The client library's tracing as the connector turns it on: both settings from one instance, kept
 * through the client the conditional schema patch derives, and the spans and headers that result.
 * The calls go over a mock transport, so the real client library records them.
 */
class BigQueryRestTracingTest {

    private static final AttributeKey<String> URL_FULL = AttributeKey.stringKey("url.full");

    @TempDir Path tempDir;

    private final InMemorySpanExporter exporter = InMemorySpanExporter.create();

    private OpenTelemetrySdk sdk;

    @AfterEach
    void closeSdk() {
        if (sdk != null) {
            sdk.close();
        }
    }

    @Test
    void aProductionClientTurnsOnBothSettingsOnlyWithAnInstance() throws Exception {
        String keyFile = ServiceAccountKeyFiles.create(tempDir).toString();
        sdk = sdk(Sampler.alwaysOn());

        BigQueryOptions traced = BigQueryTableAdmin.productionOptions(keyFile, null, "p", sdk);
        BigQueryOptions untraced = BigQueryTableAdmin.productionOptions(keyFile, null, "p", null);

        assertThat(traced.isOpenTelemetryTracingEnabled()).isTrue();
        assertThat(traced.getOpenTelemetryTracer())
                .isSameAs(sdk.getTracer(BigQueryTableAdmin.INSTRUMENTATION_SCOPE));
        assertThat(untraced.isOpenTelemetryTracingEnabled()).isFalse();
        assertThat(untraced.getOpenTelemetryTracer()).isNull();
    }

    @Test
    void anEmulatorClientTurnsOnBothSettingsOnlyWithAnInstance() {
        EmulatorEndpoint endpoint =
                EmulatorEndpoint.parse("localhost:9050", "emulatorRestEndpoint");
        sdk = sdk(Sampler.alwaysOn());

        BigQueryOptions traced = BigQueryTableAdmin.emulatorOptions(endpoint, "p", sdk);
        BigQueryOptions untraced = BigQueryTableAdmin.emulatorOptions(endpoint, "p", null);

        assertThat(traced.isOpenTelemetryTracingEnabled()).isTrue();
        assertThat(traced.getOpenTelemetryTracer())
                .isSameAs(sdk.getTracer(BigQueryTableAdmin.INSTRUMENTATION_SCOPE));
        assertThat(untraced.isOpenTelemetryTracingEnabled()).isFalse();
        assertThat(untraced.getOpenTelemetryTracer()).isNull();
    }

    /**
     * Three layers per call: the API method, the library's retry helper, and the request, which is
     * the {@code CLIENT} span carrying the URL.
     */
    @Test
    void aTracedCallExportsTheLibrarysThreeSpans() {
        sdk = sdk(Sampler.alwaysOn());
        BigQuery client = tracedClient(new Recording());

        client.getTable(TableId.of("p", "d", "t"));

        List<SpanData> spans = exporter.getFinishedSpanItems();
        assertThat(spans)
                .extracting(SpanData::getName)
                .containsExactlyInAnyOrder(
                        "com.google.cloud.bigquery.BigQueryRpc.getTable",
                        "com.google.cloud.bigquery.BigQueryRetryHelper.runWithRetries",
                        "com.google.cloud.bigquery.BigQuery.getTable");
        SpanData request = only(spans, SpanKind.CLIENT);
        assertThat(request.getName()).isEqualTo("com.google.cloud.bigquery.BigQueryRpc.getTable");
        assertThat(request.getAttributes().get(URL_FULL))
                .startsWith("https://bigquery.example/bigquery/v2/projects/p/datasets/d/tables/t");
    }

    /**
     * {@code BigQueryOptions#toBuilder()} drops both settings, so the client the conditional schema
     * patch derives has them put back, and its patch is traced like every other call.
     */
    @Test
    void theConditionedClientKeepsTheTracerAndItsPatchIsTraced() {
        sdk = sdk(Sampler.alwaysOn());
        Recording transport = new Recording();
        BigQuery client = tracedClient(transport);

        BigQuery conditioned = BigQueryTableAdmin.conditionedOn(client, "etag-1");
        conditioned.update(
                TableInfo.of(TableId.of("p", "d", "t"), StandardTableDefinition.of(Schema.of())));

        assertThat(conditioned.getOptions().isOpenTelemetryTracingEnabled()).isTrue();
        assertThat(conditioned.getOptions().getOpenTelemetryTracer())
                .isSameAs(client.getOptions().getOpenTelemetryTracer());
        assertThat(transport.last.getFirstHeaderValue("If-Match")).isEqualTo("etag-1");
        assertThat(exporter.getFinishedSpanItems())
                .extracting(SpanData::getName)
                .contains(
                        "com.google.cloud.bigquery.BigQuery.updateTable",
                        "com.google.cloud.bigquery.BigQueryRpc.patchTable");
    }

    /**
     * The library retries inside its retry span: the method and retry spans stay single, and each
     * attempt adds a request span.
     */
    @Test
    void aCallTheLibraryRetriesRecordsOneRequestSpanPerAttempt() {
        sdk = sdk(Sampler.alwaysOn());
        Recording transport = new Recording(1);
        BigQuery client =
                tracedClient(
                        transport,
                        RetrySettings.newBuilder()
                                .setMaxAttempts(3)
                                .setInitialRetryDelayDuration(Duration.ofMillis(1))
                                .setMaxRetryDelayDuration(Duration.ofMillis(1))
                                .setTotalTimeoutDuration(Duration.ofSeconds(30))
                                .build());

        client.getTable(TableId.of("p", "d", "t"));

        assertThat(exporter.getFinishedSpanItems())
                .extracting(SpanData::getName)
                .containsExactlyInAnyOrder(
                        "com.google.cloud.bigquery.BigQueryRpc.getTable",
                        "com.google.cloud.bigquery.BigQueryRpc.getTable",
                        "com.google.cloud.bigquery.BigQueryRetryHelper.runWithRetries",
                        "com.google.cloud.bigquery.BigQuery.getTable");
    }

    /** A span the sampler drops still has a valid context, which the request carries out. */
    @Test
    void anUnsampledCallExportsNothingButStillSendsItsContext() {
        sdk = sdk(Sampler.alwaysOff());
        Recording transport = new Recording();
        BigQuery client = tracedClient(transport);

        client.getTable(TableId.of("p", "d", "t"));

        assertThat(exporter.getFinishedSpanItems()).isEmpty();
        String traceparent = transport.last.getFirstHeaderValue("traceparent");
        assertThat(traceparent).matches("00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}");
        assertThat(Integer.parseInt(traceparent.substring(53), 16) & 0x01).isZero();
    }

    private OpenTelemetrySdk sdk(Sampler sampler) {
        return OpenTelemetrySdk.builder()
                .setTracerProvider(
                        SdkTracerProvider.builder()
                                .setSampler(sampler)
                                .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                                .build())
                .build();
    }

    /**
     * A client over the given transport with tracing on as {@code productionOptions} turns it on;
     * built by hand because {@code toBuilder()}, the only way to swap the transport of built
     * options, drops the tracing settings.
     */
    private BigQuery tracedClient(MockHttpTransport transport) {
        return tracedClient(transport, ServiceOptions.getNoRetrySettings());
    }

    private BigQuery tracedClient(MockHttpTransport transport, RetrySettings retrySettings) {
        return BigQueryOptions.newBuilder()
                .setProjectId("p")
                .setHost("https://bigquery.example")
                .setCredentials(NoCredentials.getInstance())
                .setRetrySettings(retrySettings)
                .setTransportOptions(
                        HttpTransportOptions.newBuilder()
                                .setHttpTransportFactory(() -> transport)
                                .build())
                .setEnableOpenTelemetryTracing(true)
                .setOpenTelemetryTracer(sdk.getTracer(BigQueryTableAdmin.INSTRUMENTATION_SCOPE))
                .build()
                .getService();
    }

    private static SpanData only(List<SpanData> spans, SpanKind kind) {
        List<SpanData> ofKind = spans.stream().filter(span -> span.getKind() == kind).toList();
        assertThat(ofKind).hasSize(1);
        return ofKind.get(0);
    }

    /**
     * Answers every request with a table, after the given number of {@code 503} answers, and keeps
     * the last request; like the production transport it has no {@code PATCH}, so a patch arrives
     * as a {@code POST} with an override header.
     */
    private static final class Recording extends MockHttpTransport {
        private int unavailable;
        private MockLowLevelHttpRequest last;

        Recording() {
            this(0);
        }

        Recording(int unavailable) {
            this.unavailable = unavailable;
        }

        @Override
        public boolean supportsMethod(String method) {
            return !"PATCH".equals(method);
        }

        @Override
        public MockLowLevelHttpRequest buildRequest(String method, String url) {
            if (unavailable > 0) {
                unavailable--;
                last =
                        new MockLowLevelHttpRequest(url)
                                .setResponse(
                                        new MockLowLevelHttpResponse()
                                                .setStatusCode(503)
                                                .setContentType("application/json")
                                                .setContent(
                                                        "{\"error\":{\"code\":503,"
                                                                + "\"message\":\"Unavailable\","
                                                                + "\"errors\":[{\"reason\":"
                                                                + "\"backendError\"}]}}"));
                return last;
            }
            last =
                    new MockLowLevelHttpRequest(url)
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
            return last;
        }
    }
}
