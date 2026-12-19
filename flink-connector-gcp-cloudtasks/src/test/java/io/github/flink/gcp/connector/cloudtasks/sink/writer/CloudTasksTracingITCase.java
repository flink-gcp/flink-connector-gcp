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

package io.github.flink.gcp.connector.cloudtasks.sink.writer;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;

import io.github.flink.gcp.connector.cloudtasks.sink.CloudTasksDeliveryGuarantee;
import io.github.flink.gcp.connector.cloudtasks.sink.CloudTasksSink;
import io.github.flink.gcp.connector.cloudtasks.sink.QueueDestination;
import io.github.flink.gcp.connector.cloudtasks.sink.serializer.CloudTasksSerializationSchema;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The client library's OpenTelemetry tracing of {@code enableOpenTelemetryTracing}, observed
 * through an in-memory exporter while a job creates tasks in the emulator.
 *
 * <p>The real client records the spans: gax's tracing factory traces each call whatever the
 * endpoint, so the job runs the production client construction against the emulator. The
 * at-least-once writer resolves the supplier; under {@code EXACTLY_ONCE} the committer does, since
 * it owns the client there. The emulator never reaches the committer's retention readback, which
 * {@code DefaultTaskCreatorFactoryTest} traces against a loopback server instead.
 */
class CloudTasksTracingITCase extends AbstractCloudTasksEmulatorITCase {

    private static final String CREATE_TASK = "google.cloud.tasks.v2.CloudTasks/CreateTask";

    private static final AttributeKey<String> RPC_METHOD = AttributeKey.stringKey("rpc.method");

    private static final int RECORD_COUNT = 5;

    /** Closing the SDK stops its exporter for good, so each test makes both. */
    private static InMemorySpanExporter exporter;

    /** Read by the supplier on the TaskManager, which runs in this JVM. */
    private static OpenTelemetrySdk sdk;

    /** The supplier the DataStream jobs take; a static method reference captures nothing. */
    private static OpenTelemetry sdk() {
        return sdk;
    }

    @BeforeEach
    void createSdk() {
        GlobalOpenTelemetry.resetForTest();
        RpcMethodSeriesReporter.reset();
        exporter = InMemorySpanExporter.create();
        sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(
                                SdkTracerProvider.builder()
                                        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                                        .build())
                        .build();
    }

    @AfterEach
    void closeSdk() {
        GlobalOpenTelemetry.resetForTest();
        RpcMethodSeriesReporter.reset();
        if (sdk != null) {
            sdk.close();
            sdk = null;
        }
    }

    /**
     * With client metrics on as well, every call is both traced and counted: gax composes the two
     * factories, and neither crowds the other out.
     */
    @ParameterizedTest
    @EnumSource(CloudTasksDeliveryGuarantee.class)
    void tracingAndClientMetricsBothRecordEveryCreateTask(CloudTasksDeliveryGuarantee guarantee)
            throws Exception {
        runJob("tracing-metrics-" + suffix(guarantee), guarantee, true);

        List<SpanData> calls = createTaskSpans();
        assertThat(calls.size()).isBetween(RECORD_COUNT, 2 * RECORD_COUNT - 1);
        assertEachCallHasItsOperationSpan(calls);
        // Read from the values the client metrics kept when the client closed; the same bounds as
        // CloudTasksClientMetricsITCase, and the same number of calls as the spans.
        Map<String, Long> last = RpcMethodSeriesReporter.current();
        assertThat(last.get("CreateTask.operations")).isEqualTo(calls.size());
    }

    @ParameterizedTest
    @EnumSource(CloudTasksDeliveryGuarantee.class)
    void tracingAloneRecordsEveryCreateTask(CloudTasksDeliveryGuarantee guarantee)
            throws Exception {
        runJob("tracing-only-" + suffix(guarantee), guarantee, false);

        List<SpanData> calls = createTaskSpans();
        assertThat(calls.size()).isBetween(RECORD_COUNT, 2 * RECORD_COUNT - 1);
        assertEachCallHasItsOperationSpan(calls);
        // The reporter ran and saw the job's other metrics, so the empty answer is not its absence.
        assertThat(RpcMethodSeriesReporter.sawAnyMetric()).isTrue();
        assertThat(RpcMethodSeriesReporter.reported()).isEmpty();
    }

    /**
     * The table option records into the global instance of the TaskManager, which runs in this JVM;
     * the test registers the SDK there, as an OpenTelemetry Java agent would.
     */
    @Test
    void theTableOptionRecordsIntoTheGlobalInstance() throws Exception {
        GlobalOpenTelemetry.set(sdk);
        QueueDestination queue = createQueue("tracing-table");
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        tEnv.executeSql(
                "CREATE TABLE tasks (payload STRING) WITH (\n"
                        + "  'connector' = 'cloud-tasks',\n"
                        + "  'project' = '"
                        + queue.getProject()
                        + "',\n"
                        + "  'location' = '"
                        + queue.getLocation()
                        + "',\n"
                        + "  'queue' = '"
                        + queue.getQueue()
                        + "',\n"
                        + "  'format' = 'json',\n"
                        + "  'http.url' = '"
                        + targetUrl("/tracing-table")
                        + "',\n"
                        + "  'emulator-endpoint' = '"
                        + emulatorEndpoint()
                        + "',\n"
                        + "  'opentelemetry-tracing.enabled' = 'true'\n"
                        + ")");

        tEnv.executeSql("INSERT INTO tasks VALUES ('a')").await();

        assertThat(awaitDistinctBodies("/tracing-table", 1)).hasSize(1);
        assertThat(createTaskSpans()).isNotEmpty();
    }

    private static void runJob(
            String queueId, CloudTasksDeliveryGuarantee guarantee, boolean exportClientMetrics)
            throws Exception {
        QueueDestination queue = createQueue(queueId);
        String url = targetUrl("/" + queueId);

        Configuration configuration = new Configuration();
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        configuration.setString(
                "metrics.reporter.client.factory.class", RpcMethodSeriesReporter.class.getName());
        configuration.setString("metrics.reporter.client.interval", "100 ms");
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setParallelism(1);
        env.enableCheckpointing(500);

        String[] records = new String[RECORD_COUNT];
        for (int i = 0; i < RECORD_COUNT; i++) {
            records[i] = "record-" + i;
        }
        env.fromData(records)
                .sinkTo(
                        CloudTasksSink.<String>builder()
                                .queue(queue)
                                .deliveryGuarantee(guarantee)
                                .serializer(
                                        CloudTasksSerializationSchema.httpTarget(url)
                                                .withBody(new SimpleStringSchema()))
                                .emulatorEndpoint(emulatorEndpoint())
                                .exportClientMetricsToFlink(exportClientMetrics)
                                .enableOpenTelemetryTracing(CloudTasksTracingITCase::sdk)
                                .build());

        env.execute("cloudtasks-tracing-it");

        assertThat(awaitDistinctBodies("/" + queueId, RECORD_COUNT)).hasSize(RECORD_COUNT);
    }

    /**
     * The client span of each {@code CreateTask} attempt. Its operation span carries the same
     * method attribute, so the kind tells the two apart.
     */
    private static List<SpanData> createTaskSpans() {
        return exporter.getFinishedSpanItems().stream()
                .filter(span -> CREATE_TASK.equals(span.getAttributes().get(RPC_METHOD)))
                .filter(span -> span.getKind() == SpanKind.CLIENT)
                .collect(Collectors.toList());
    }

    /**
     * Each attempt's client span is the child of an operation span of the same trace, which gax
     * starts for the call; a lost operation span or a broken parent link fails here.
     */
    private static void assertEachCallHasItsOperationSpan(List<SpanData> calls) {
        Map<String, SpanData> byId =
                exporter.getFinishedSpanItems().stream()
                        .collect(Collectors.toMap(SpanData::getSpanId, span -> span));
        for (SpanData call : calls) {
            SpanData operation = byId.get(call.getParentSpanId());
            assertThat(operation)
                    .as("the operation span of %s among %s", call, exporter.getFinishedSpanItems())
                    .isNotNull();
            assertThat(operation.getKind()).isEqualTo(SpanKind.INTERNAL);
            assertThat(operation.getTraceId()).isEqualTo(call.getTraceId());
        }
    }

    private static String suffix(CloudTasksDeliveryGuarantee guarantee) {
        return guarantee.name().toLowerCase().replace('_', '-');
    }
}
