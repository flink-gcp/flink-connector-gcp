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

package io.github.flink.gcp.connector.pubsub.source;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;

import io.github.flink.gcp.connector.pubsub.sink.CreateDisposition;
import io.github.flink.gcp.connector.pubsub.sink.PubSubSink;
import io.github.flink.gcp.connector.pubsub.sink.TopicDestination;
import io.github.flink.gcp.connector.pubsub.sink.serializer.PubSubSerializationSchema;
import io.github.flink.gcp.connector.pubsub.source.serializer.PubSubDeserializationSchema;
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

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Predicate;

import static io.github.flink.gcp.connector.testutils.Drains.drainDistinct;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The {@code enableOpenTelemetryTracing(OpenTelemetrySupplier)} overload end to end: a DataStream
 * job publishes through a sink and another reads through a source, both given a supplier of an SDK
 * this test owns, against the Pub/Sub emulator. The global instance is left unset, so a writer or
 * reader that handed the client the global instance instead of the supplied one would record
 * nothing. A sink that creates its topic records the admin client's span there too.
 */
class PubSubTracingSupplierITCase extends AbstractPubSubSourceEmulatorITCase {

    /** How long the subscriber's span may take to end once the reading job is cancelled. */
    private static final Duration SPAN_TIMEOUT = Duration.ofSeconds(60);

    /** Closing the SDK stops its exporter for good, so each test makes both. */
    private static InMemorySpanExporter exporter;

    /** Read by the supplier on the TaskManager, which runs in this JVM. */
    private static OpenTelemetrySdk sdk;

    /** The supplier both builders take; a static method reference captures nothing. */
    private static OpenTelemetry sdk() {
        return sdk;
    }

    @BeforeEach
    void createSdk() {
        GlobalOpenTelemetry.resetForTest();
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
        if (sdk != null) {
            sdk.close();
            sdk = null;
        }
    }

    @Test
    void bothClientsRecordIntoTheSuppliedInstance() throws Exception {
        String name = "supplier-tracing";
        SubscriptionDestination subscription = createTopicAndSubscription(name, 30);

        publish(name);
        List<String> received = receive(subscription);

        assertThat(received).containsExactly("a");
        SpanData producer = awaitSpan(SpanKind.PRODUCER);
        SpanData consumer = awaitSpan(SpanKind.CONSUMER);
        assertThat(consumer.getTraceId()).isEqualTo(producer.getTraceId());
        assertThat(consumer.getParentSpanId()).isEqualTo(producer.getSpanId());
    }

    /**
     * The admin client records gax's span for the creation call into the writer's instance. Its
     * method attribute tells it apart from the publisher's spans, and it would be missing if gax
     * fell back to its no-op tracer, which it does without a word when the stub settings declare no
     * library metadata.
     */
    @Test
    void topicCreationRecordsTheAdminClientsSpan() throws Exception {
        String name = "supplier-tracing-created";

        publish(name, CreateDisposition.CREATE_IF_NEEDED);

        SpanData creation =
                awaitSpan(
                        "CreateTopic",
                        span ->
                                "google.pubsub.v1.Publisher/CreateTopic"
                                        .equals(
                                                span.getAttributes()
                                                        .get(
                                                                AttributeKey.stringKey(
                                                                        "rpc.method"))));
        assertThat(creation.getKind()).isEqualTo(SpanKind.CLIENT);
        assertThat(awaitSpan(SpanKind.PRODUCER)).isNotNull();
    }

    private static void publish(String topic) throws Exception {
        publish(topic, CreateDisposition.CREATE_NEVER);
    }

    private static void publish(String topic, CreateDisposition createDisposition)
            throws Exception {
        StreamExecutionEnvironment env = environment();
        env.fromData("a")
                .sinkTo(
                        PubSubSink.<String>builder()
                                .topic(TopicDestination.of(PROJECT, topic))
                                .serializer(
                                        PubSubSerializationSchema.payload(new SimpleStringSchema()))
                                .createDisposition(createDisposition)
                                .emulatorEndpoint(emulatorEndpoint())
                                .enableOpenTelemetryTracing(PubSubTracingSupplierITCase::sdk)
                                .build());
        env.execute("pubsub-supplier-tracing-publish");
    }

    private static List<String> receive(SubscriptionDestination subscription) throws Exception {
        StreamExecutionEnvironment env = environment();
        // Checkpointing is what acknowledges messages; the interval is short so the run is quick.
        env.enableCheckpointing(500);
        try (CloseableIterator<String> records =
                env.fromSource(
                                PubSubSource.<String>builder()
                                        .subscription(subscription)
                                        .deserializer(
                                                PubSubDeserializationSchema.payload(
                                                        new SimpleStringSchema()))
                                        .emulatorEndpoint(emulatorEndpoint())
                                        .enableOpenTelemetryTracing(
                                                PubSubTracingSupplierITCase::sdk)
                                        .build(),
                                WatermarkStrategy.noWatermarks(),
                                "pubsub")
                        .executeAndCollect()) {
            return drainDistinct(records, 1, COLLECT_TIMEOUT, Function.identity());
        }
    }

    private static StreamExecutionEnvironment environment() {
        Configuration configuration = new Configuration();
        // Without this a permanent failure would be retried forever instead of failing the test.
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setParallelism(1);
        return env;
    }

    /**
     * Waits for the first finished span of the kind; the subscriber's span can end after the drain.
     */
    private static SpanData awaitSpan(SpanKind kind) throws InterruptedException {
        return awaitSpan(kind.toString(), span -> span.getKind() == kind);
    }

    /** Waits for the first finished span the predicate accepts, described for the failure. */
    private static SpanData awaitSpan(String description, Predicate<SpanData> accepted)
            throws InterruptedException {
        long deadline = System.nanoTime() + SPAN_TIMEOUT.toNanos();
        while (true) {
            Optional<SpanData> span =
                    exporter.getFinishedSpanItems().stream().filter(accepted).findFirst();
            if (span.isPresent()) {
                return span.get();
            }
            assertThat(System.nanoTime())
                    .as(
                            "no finished %s span within %s; finished: %s",
                            description, SPAN_TIMEOUT, exporter.getFinishedSpanItems())
                    .isLessThan(deadline);
            Thread.sleep(50);
        }
    }
}
