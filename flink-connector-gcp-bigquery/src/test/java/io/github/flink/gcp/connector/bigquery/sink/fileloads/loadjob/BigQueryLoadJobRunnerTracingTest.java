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

package io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob;

import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.cloud.NoCredentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.http.HttpTransportOptions;
import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.StagingFormat;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The spans a load job exports when the runner's client records them, over a transport scripted as
 * BigQuery answers a fresh load: no previous attempt's job, the submission, then a finished job.
 * The real client library records the spans; only the service is scripted, since FILE_LOADS has no
 * emulator path.
 */
class BigQueryLoadJobRunnerTracingTest {

    private static final RetrySchedule FAST = new RetrySchedule(1, 1, Integer.MAX_VALUE, 0);

    @Test
    void aLoadJobExportsItsSubmissionAndItsPolling() throws Exception {
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        try (OpenTelemetrySdk sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(
                                SdkTracerProvider.builder()
                                        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                                        .build())
                        .build()) {
            BigQuery client =
                    BigQueryOptions.newBuilder()
                            .setProjectId("p")
                            .setHost("https://bigquery.example")
                            .setCredentials(NoCredentials.getInstance())
                            .setRetrySettings(ServiceOptions.getNoRetrySettings())
                            .setTransportOptions(
                                    HttpTransportOptions.newBuilder()
                                            .setHttpTransportFactory(ScriptedLoad::new)
                                            .build())
                            .setEnableOpenTelemetryTracing(true)
                            .setOpenTelemetryTracer(sdk.getTracer("com.google.cloud.bigquery"))
                            .build()
                            .getService();
            BigQueryLoadJobRunner runner = new BigQueryLoadJobRunner(client, "US", FAST);

            runner.submitLoad(
                    "bq-1",
                    new LoadJobSpec(
                            TableDestination.of("p", "d", "t"),
                            List.of("gs://bucket/a.avro"),
                            Schema.of(Field.of("f1", StandardSQLTypeName.STRING)),
                            JobInfo.CreateDisposition.CREATE_IF_NEEDED,
                            JobInfo.WriteDisposition.WRITE_APPEND,
                            List.of(),
                            StagingFormat.AVRO));
            runner.awaitJob("bq-1");

            // Read before the SDK closes: shutting the exporter down clears what it holds.
            List<SpanData> spans = exporter.getFinishedSpanItems();
            assertThat(spans)
                    .extracting(SpanData::getName)
                    .contains(
                            "com.google.cloud.bigquery.BigQuery.getJob",
                            "com.google.cloud.bigquery.BigQuery.createJob")
                    .doesNotContain("com.google.cloud.bigquery.Job.waitFor");
            assertThat(spans)
                    .filteredOn(span -> span.getKind() == SpanKind.CLIENT)
                    .extracting(SpanData::getName)
                    .containsExactly(
                            "com.google.cloud.bigquery.BigQueryRpc.getJob",
                            "com.google.cloud.bigquery.BigQueryRpc.createJob",
                            "com.google.cloud.bigquery.BigQueryRpc.getJob");
        }
    }

    /**
     * A submission whose job already exists fails while the client traces. The library answers the
     * conflict by fetching the job with only its statistics, which carry no status, and its getJob
     * span then reads the missing status. The DataStream page documents the failure; when this test
     * fails, the library has stopped reading the status unconditionally and that passage goes.
     */
    @Test
    void aSubmissionThatFindsItsJobAlreadyThereFailsWhileTraced() {
        try (OpenTelemetrySdk sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(SdkTracerProvider.builder().build())
                        .build()) {
            BigQueryLoadJobRunner runner =
                    new BigQueryLoadJobRunner(
                            duplicateLoadClient(sdk.getTracer("com.google.cloud.bigquery")),
                            "US",
                            FAST);

            assertThatThrownBy(() -> runner.submitLoad("bq-1", loadSpec()))
                    .isInstanceOf(IOException.class)
                    .hasMessage("Failed to submit BigQuery job bq-1")
                    .rootCause()
                    .isInstanceOf(NullPointerException.class)
                    .hasMessageContaining("getStatus()");
        }
    }

    /** The same conflict, untraced: the runner attaches to the job the library fetched. */
    @Test
    void anUntracedSubmissionThatFindsItsJobAlreadyThereAttachesToIt() throws Exception {
        BigQueryLoadJobRunner runner =
                new BigQueryLoadJobRunner(duplicateLoadClient(null), "US", FAST);

        runner.submitLoad("bq-1", loadSpec());
        runner.awaitJob("bq-1");
    }

    private static BigQuery duplicateLoadClient(@Nullable Tracer tracer) {
        BigQueryOptions.Builder options =
                BigQueryOptions.newBuilder()
                        .setProjectId("p")
                        .setHost("https://bigquery.example")
                        .setCredentials(NoCredentials.getInstance())
                        .setRetrySettings(ServiceOptions.getNoRetrySettings())
                        .setTransportOptions(
                                HttpTransportOptions.newBuilder()
                                        .setHttpTransportFactory(DuplicateLoad::new)
                                        .build());
        if (tracer != null) {
            options.setEnableOpenTelemetryTracing(true).setOpenTelemetryTracer(tracer);
        }
        return options.build().getService();
    }

    private static LoadJobSpec loadSpec() {
        return new LoadJobSpec(
                TableDestination.of("p", "d", "t"),
                List.of("gs://bucket/a.avro"),
                Schema.of(Field.of("f1", StandardSQLTypeName.STRING)),
                JobInfo.CreateDisposition.CREATE_IF_NEEDED,
                JobInfo.WriteDisposition.WRITE_APPEND,
                List.of(),
                StagingFormat.AVRO);
    }

    /** The submission conflicts; the statistics-only fetch has no status; later polls finish. */
    private static final class DuplicateLoad extends MockHttpTransport {
        private boolean submitted;

        @Override
        public MockLowLevelHttpRequest buildRequest(String method, String url) {
            MockLowLevelHttpResponse response =
                    new MockLowLevelHttpResponse().setContentType("application/json");
            if ("POST".equals(method)) {
                submitted = true;
                response.setStatusCode(409)
                        .setContent(
                                "{\"error\":{\"code\":409,"
                                        + "\"message\":\"Already Exists: Job p:US.bq-1\","
                                        + "\"errors\":[{\"reason\":\"duplicate\","
                                        + "\"message\":\"Already Exists: Job p:US.bq-1\"}]}}");
            } else if (!submitted) {
                response.setStatusCode(404)
                        .setContent(
                                "{\"error\":{\"code\":404,\"message\":\"Not found\","
                                        + "\"errors\":[{\"reason\":\"notFound\"}]}}");
            } else if (url.contains("fields=")) {
                // As the service does, answer with the selected fields only: a status only when
                // the selection names it.
                String fields =
                        URLDecoder.decode(
                                url.substring(url.indexOf("fields=") + "fields=".length())
                                        .split("&")[0],
                                StandardCharsets.UTF_8);
                response.setStatusCode(200)
                        .setContent(
                                "{\"jobReference\":{\"projectId\":\"p\",\"jobId\":\"bq-1\","
                                        + "\"location\":\"US\"},"
                                        + "\"configuration\":{\"load\":{\"destinationTable\":"
                                        + "{\"projectId\":\"p\",\"datasetId\":\"d\","
                                        + "\"tableId\":\"t\"}}},"
                                        + (fields.contains("status")
                                                ? "\"status\":{\"state\":\"DONE\"},"
                                                : "")
                                        + "\"statistics\":{\"creationTime\":\""
                                        + System.currentTimeMillis()
                                        + "\"}}");
            } else {
                response.setStatusCode(200).setContent(ScriptedLoad.job("DONE"));
            }
            return new MockLowLevelHttpRequest(url).setResponse(response);
        }
    }

    /** No job under the id until one is submitted; then a running job, then a finished one. */
    private static final class ScriptedLoad extends MockHttpTransport {
        private boolean submitted;

        @Override
        public MockLowLevelHttpRequest buildRequest(String method, String url) {
            MockLowLevelHttpResponse response =
                    new MockLowLevelHttpResponse().setContentType("application/json");
            if ("POST".equals(method)) {
                submitted = true;
                response.setStatusCode(200).setContent(job("RUNNING"));
            } else if (!submitted) {
                response.setStatusCode(404)
                        .setContent(
                                "{\"error\":{\"code\":404,\"message\":\"Not found\","
                                        + "\"errors\":[{\"reason\":\"notFound\"}]}}");
            } else {
                response.setStatusCode(200).setContent(job("DONE"));
            }
            return new MockLowLevelHttpRequest(url).setResponse(response);
        }

        private static String job(String state) {
            return "{\"jobReference\":{\"projectId\":\"p\",\"jobId\":\"bq-1\","
                    + "\"location\":\"US\"},"
                    + "\"configuration\":{\"load\":{\"destinationTable\":{\"projectId\":\"p\","
                    + "\"datasetId\":\"d\",\"tableId\":\"t\"},"
                    + "\"sourceUris\":[\"gs://bucket/a.avro\"]}},"
                    + "\"status\":{\"state\":\""
                    + state
                    + "\"}}";
        }
    }
}
