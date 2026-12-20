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

package io.github.flink.gcp.connector.pubsub.sink;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;

import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.failure.FailureHandlerContext;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.pubsub.sink.serializer.PubSubSerializationSchema;
import io.github.flink.gcp.connector.testutils.StubWriterInitContext;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the production {@code createWriter} does with the configured {@link OpenTelemetrySupplier}.
 */
class PubSubPublisherSinkTracingTest {

    private static final TopicDestination TOPIC = TopicDestination.of("my-project", "my-topic");

    private static Sink<String> sink(
            OpenTelemetrySupplier supplier, FailureHandler<? super FailedMessage> handler) {
        return PubSubSink.<String>builder()
                .topic(TOPIC)
                .serializer(PubSubSerializationSchema.payload(new SimpleStringSchema()))
                .failedMessageHandler(handler)
                .emulatorEndpoint("localhost:8085")
                .enableOpenTelemetryTracing(supplier)
                .build();
    }

    /** The refusal happens after the handler is opened, so the handler must be closed again. */
    @Test
    void aWriterWhoseInstanceCannotRecordFailsToStartAndClosesTheHandler() {
        LifecycleRecordingHandler handler = new LifecycleRecordingHandler();

        assertThatThrownBy(
                        () ->
                                sink(OpenTelemetry::noop, handler)
                                        .createWriter(new StubWriterInitContext(0)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider, so the Pub/Sub client")
                .hasMessageContaining(
                        "Flink processes that run the job's Pub/Sub sources, sinks and dead-letter"
                                + " queues");
        assertThat(handler.opens).isEqualTo(1);
        assertThat(handler.closes).isEqualTo(1);
    }

    /** The configured supplier, not the global one, and once per writer rather than per client. */
    @Test
    void eachWriterCallsTheConfiguredSupplierOnce() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (OpenTelemetrySdk sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(SdkTracerProvider.builder().build())
                        .build()) {
            Sink<String> sink =
                    sink(
                            () -> {
                                calls.incrementAndGet();
                                return sdk;
                            },
                            FailureHandler.failJob());

            try (SinkWriter<String> first = sink.createWriter(new StubWriterInitContext(0));
                    SinkWriter<String> second = sink.createWriter(new StubWriterInitContext(1))) {
                assertThat(calls).hasValue(2);
            }
        }
    }

    /** Handler recording its lifecycle calls. */
    private static final class LifecycleRecordingHandler implements FailureHandler<FailedMessage> {
        private static final long serialVersionUID = 1L;

        private transient int opens;
        private transient int closes;

        @Override
        public void handle(FailedMessage element) {}

        @Override
        public void open(FailureHandlerContext context) {
            opens++;
        }

        @Override
        public void close() {
            closes++;
        }
    }
}
