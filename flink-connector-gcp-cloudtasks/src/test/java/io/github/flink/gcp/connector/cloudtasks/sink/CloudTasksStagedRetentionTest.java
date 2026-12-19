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

package io.github.flink.gcp.connector.cloudtasks.sink;

import org.apache.flink.api.common.JobInfo;
import org.apache.flink.api.common.TaskInfo;
import org.apache.flink.api.connector.sink2.CommitterInitContext;
import org.apache.flink.metrics.groups.SinkCommitterMetricGroup;

import com.google.cloud.tasks.v2.Task;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.cloudtasks.sink.committer.CloudTasksStagedCommitter;
import io.github.flink.gcp.connector.cloudtasks.sink.writer.DefaultTaskCreatorFactory;
import io.github.flink.gcp.connector.cloudtasks.sink.writer.TaskCreator;
import io.github.flink.gcp.connector.testutils.TestSinkCommitterMetricGroup;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CloudTasksStagedRetentionTest {
    @ParameterizedTest
    @EnumSource(CloudTasksStagedOptions.ExpiredEnvelopePolicy.class)
    void retentionFailurePrecedesCreatorConstructionAndNeverUsesTheExpiryPolicy(
            CloudTasksStagedOptions.ExpiredEnvelopePolicy policy) {
        var factory = new RecordingFactory();
        var options = CloudTasksStagedOptions.builder().expiredEnvelopePolicy(policy).build();
        var sink = sink(options, false, factory);
        factory.retention = Duration.ofMinutes(59);
        assertThatThrownBy(() -> sink.createCommitter(context()))
                .hasMessageContaining("tombstoneTtl is shorter");
        factory.failReadback = true;
        assertThatThrownBy(() -> sink.createCommitter(context()))
                .hasMessageContaining("injected readback failure");
        assertThat(factory.reads).isEqualTo(2);
        assertThat(factory.creators).isZero();
    }

    @Test
    void sufficientReadbackCreatesAClientWhileEmulatorAndExplicitDisableSkipReadback()
            throws Exception {
        var factory = new RecordingFactory();
        try (var ignored =
                sink(CloudTasksStagedOptions.builder().build(), false, factory)
                        .createCommitter(context())) {
            assertThat(factory.reads).isEqualTo(1);
            assertThat(factory.creators).isEqualTo(1);
        }
        factory.failReadback = true;
        try (var ignored =
                        sink(CloudTasksStagedOptions.builder().build(), true, factory)
                                .createCommitter(context());
                var disabled =
                        sink(
                                        CloudTasksStagedOptions.builder()
                                                .verifyQueueRetention(false)
                                                .build(),
                                        false,
                                        factory)
                                .createCommitter(context())) {
            assertThat(factory.reads).isEqualTo(1);
            assertThat(factory.creators).isEqualTo(3);
        }
        assertThat(factory.closed).isEqualTo(3);
    }

    @Test
    void aConfiguredEndpointKeepsTheReadback() throws Exception {
        // Only an emulator skips it: a production endpoint serves v2beta3 as the default does.
        var factory = new RecordingFactory();
        try (var ignored =
                sink(
                                CloudTasksStagedOptions.builder().build(),
                                builder -> builder.endpoint("cloudtasks-psc.p.googleapis.com"),
                                factory,
                                false)
                        .createCommitter(context())) {
            assertThat(factory.reads).isEqualTo(1);
            assertThat(factory.creators).isEqualTo(1);
            // The committer names the endpoint in its failures, so it has to be the configured one.
            assertThat(((CloudTasksStagedCommitter) ignored).endpoint().toString())
                    .isEqualTo("cloudtasks-psc.p.googleapis.com:443");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void theCommitterRegistersTheClientSeriesOnlyWhenExportedAndHandsTheirMetricsToItsCreator(
            boolean export) throws Exception {
        // Under EXACTLY_ONCE the committer owns the client, so it is the component that registers.
        var factory = new RecordingFactory();
        var metrics = TestSinkCommitterMetricGroup.create();
        try (var ignored =
                sink(CloudTasksStagedOptions.builder().build(), true, factory, export)
                        .createCommitter(context(metrics))) {
            assertThat(metrics.hasMetric("rpcMethod", "CreateTask", "operations"))
                    .isEqualTo(export);
            assertThat(metrics.hasMetric("rpcMethod", "CreateTask", "operationTimeMillis"))
                    .isEqualTo(export);
            assertThat(factory.clientMetrics).hasSize(1);
            assertThat(factory.clientMetrics.get(0) != null).isEqualTo(export);
        }
    }

    @Test
    void theCommitterResolvesTheSupplierOnceForTheReadbackAndItsCreator() throws Exception {
        var factory = new RecordingFactory();
        SUPPLIER_CALLS.set(0);
        try (var ignored =
                sink(
                                CloudTasksStagedOptions.builder().build(),
                                builder ->
                                        builder.enableOpenTelemetryTracing(
                                                CloudTasksStagedRetentionTest::countedSdk),
                                factory,
                                false)
                        .createCommitter(context())) {
            assertThat(SUPPLIER_CALLS).hasValue(1);
            assertThat(factory.readbackInstances).containsExactly(SDK);
            assertThat(factory.creatorInstances).containsExactly(SDK);
        }
    }

    @Test
    void withoutTracingTheReadbackAndTheCreatorGetNoInstance() throws Exception {
        var factory = new RecordingFactory();
        try (var ignored =
                sink(CloudTasksStagedOptions.builder().build(), false, factory)
                        .createCommitter(context())) {
            assertThat(factory.readbackInstances).containsExactly((OpenTelemetry) null);
            assertThat(factory.creatorInstances).containsExactly((OpenTelemetry) null);
        }
    }

    @Test
    void aNoOpInstanceFailsTheCommitterBeforeTheReadback() {
        var factory = new RecordingFactory();
        var sink =
                sink(
                        CloudTasksStagedOptions.builder().build(),
                        builder -> builder.enableOpenTelemetryTracing(OpenTelemetry::noop),
                        factory,
                        false);

        assertThatThrownBy(() -> sink.createCommitter(context()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider");
        assertThat(factory.reads).isZero();
        assertThat(factory.creators).isZero();
    }

    /** One SDK for the whole class: the tests only compare it by identity and never export. */
    private static final OpenTelemetry SDK =
            OpenTelemetrySdk.builder()
                    .setTracerProvider(SdkTracerProvider.builder().build())
                    .build();

    private static final AtomicInteger SUPPLIER_CALLS = new AtomicInteger();

    /** The supplier the tracing tests take; a static method reference captures nothing. */
    private static OpenTelemetry countedSdk() {
        SUPPLIER_CALLS.incrementAndGet();
        return SDK;
    }

    private static CloudTasksStagedCreateTaskSink<String> sink(
            CloudTasksStagedOptions options, boolean emulator, RecordingFactory factory) {
        return sink(options, emulator, factory, false);
    }

    private static CloudTasksStagedCreateTaskSink<String> sink(
            CloudTasksStagedOptions options,
            boolean emulator,
            RecordingFactory factory,
            boolean exportClientMetricsToFlink) {
        return sink(
                options,
                builder -> {
                    if (emulator) {
                        builder.emulatorEndpoint("localhost:1");
                    }
                },
                factory,
                exportClientMetricsToFlink);
    }

    private static CloudTasksStagedCreateTaskSink<String> sink(
            CloudTasksStagedOptions options,
            Consumer<CloudTasksSinkBuilder<String>> configure,
            RecordingFactory factory,
            boolean exportClientMetricsToFlink) {
        var builder =
                CloudTasksSink.<String>builder()
                        .queue(QueueDestination.of("p", "l", "q"))
                        .serializer(value -> Task.getDefaultInstance())
                        .exportClientMetricsToFlink(exportClientMetricsToFlink);
        configure.accept(builder);
        var config = ((CloudTasksCreateTaskSink<String>) builder.build()).getConfig();
        return new CloudTasksStagedCreateTaskSink<>(config, options) {
            private static final long serialVersionUID = 1L;

            @Override
            protected DefaultTaskCreatorFactory taskCreatorFactory() {
                return factory;
            }
        };
    }

    private static CommitterInitContext context() {
        return context(TestSinkCommitterMetricGroup.create());
    }

    private static CommitterInitContext context(SinkCommitterMetricGroup metrics) {
        return new CommitterInitContext() {

            @Override
            public SinkCommitterMetricGroup metricGroup() {
                return metrics;
            }

            @Override
            public OptionalLong getRestoredCheckpointId() {
                return OptionalLong.empty();
            }

            @Override
            public JobInfo getJobInfo() {
                throw new AssertionError("unused job info");
            }

            @Override
            public TaskInfo getTaskInfo() {
                throw new AssertionError("unused task info");
            }
        };
    }

    private static final class RecordingFactory extends DefaultTaskCreatorFactory {
        private static final long serialVersionUID = 1L;
        private Duration retention = Duration.ofHours(1);
        private boolean failReadback;
        private int reads;
        private int creators;
        private int closed;
        private final List<ClientMetrics> clientMetrics = new ArrayList<>();
        private final List<OpenTelemetry> readbackInstances = new ArrayList<>();
        private final List<OpenTelemetry> creatorInstances = new ArrayList<>();

        private RecordingFactory() {
            super(null, ClientEndpoint.serviceDefault(), null);
        }

        @Override
        public Duration readQueueRetention(String queue, @Nullable OpenTelemetry openTelemetry)
                throws IOException {
            reads++;
            readbackInstances.add(openTelemetry);
            assertThat(queue).isEqualTo("projects/p/locations/l/queues/q");
            if (failReadback) {
                throw new IOException("injected readback failure");
            }
            return retention;
        }

        @Override
        public TaskCreator create(
                @Nullable ClientMetrics clientMetrics, @Nullable OpenTelemetry openTelemetry) {
            creators++;
            this.clientMetrics.add(clientMetrics);
            creatorInstances.add(openTelemetry);
            return new TaskCreator() {
                @Override
                public com.google.api.core.ApiFuture<Task> createTask(
                        com.google.cloud.tasks.v2.CreateTaskRequest request) {
                    throw new AssertionError("no creates during setup");
                }

                @Override
                public com.google.api.core.ApiFuture<Task> createTask(
                        com.google.cloud.tasks.v2.CreateTaskRequest request,
                        io.grpc.Deadline deadline) {
                    throw new AssertionError("no creates during setup");
                }

                @Override
                public void close() {
                    closed++;
                }
            };
        }
    }
}
