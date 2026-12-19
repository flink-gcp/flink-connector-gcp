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
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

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
