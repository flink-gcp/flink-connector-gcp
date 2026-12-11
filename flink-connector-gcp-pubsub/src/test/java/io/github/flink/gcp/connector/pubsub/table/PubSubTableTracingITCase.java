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

package io.github.flink.gcp.connector.pubsub.table;

import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code opentelemetry-tracing.enabled} option end to end: a SQL job publishes through a
 * tracing sink, another reads through a tracing source, and the spans both clients record go to a
 * global OpenTelemetry SDK registered in this JVM, which is the one the local cluster's TaskManager
 * runs in. The publisher writes its span's context into the message, so the subscriber's span
 * continues the publisher's trace.
 */
class PubSubTableTracingITCase extends PubSubTableTestBase {

    private static final String TRACEPARENT = "googclient_traceparent";

    /** How long the subscriber's span may take to end once the reading job is cancelled. */
    private static final Duration SPAN_TIMEOUT = Duration.ofSeconds(60);

    private final InMemorySpanExporter exporter = InMemorySpanExporter.create();

    private OpenTelemetrySdk sdk;

    @BeforeEach
    void resetGlobal() {
        GlobalOpenTelemetry.resetForTest();
    }

    @AfterEach
    void closeSdk() {
        GlobalOpenTelemetry.resetForTest();
        if (sdk != null) {
            sdk.close();
        }
    }

    @Test
    void theSubscribersSpanContinuesThePublishersTrace() throws Exception {
        registerGlobal(Sampler.alwaysOn());

        Map<String, String> attributes = roundTrip("table-tracing");

        String traceparent = attributes.get(TRACEPARENT);
        assertThat(isSampled(traceparent)).isTrue();
        SpanData producer = awaitSpan(SpanKind.PRODUCER);
        SpanData consumer = awaitSpan(SpanKind.CONSUMER);
        assertThat(traceparent)
                .startsWith("00-" + producer.getTraceId() + "-" + producer.getSpanId() + "-");
        assertThat(consumer.getTraceId()).isEqualTo(producer.getTraceId());
        assertThat(consumer.getParentSpanId()).isEqualTo(producer.getSpanId());
    }

    /**
     * A span the sampler drops still has a valid context, and the client writes that context into
     * the message all the same: the attribute is there whether or not anything is recorded.
     */
    @Test
    void anUnsampledMessageStillCarriesTheContext() throws Exception {
        registerGlobal(Sampler.alwaysOff());

        Map<String, String> attributes = roundTrip("table-tracing-unsampled");

        assertThat(isSampled(attributes.get(TRACEPARENT))).isFalse();
        assertThat(exporter.getFinishedSpanItems()).isEmpty();
    }

    /**
     * With no agent attached and nothing registered, the global instance is the no-op one, and a
     * job that asked for tracing fails rather than running without it.
     */
    @Test
    void aTracingSinkFailsTheJobWhenTheGlobalInstanceCannotRecord() {
        String name = "table-tracing-no-op";
        createTopic(name);
        TableEnvironment tEnv = checkpointingTableEnvironment();
        tEnv.executeSql(
                "CREATE TABLE outbound (id STRING) "
                        + withOptions(
                                "topic",
                                name,
                                "format",
                                "json",
                                "opentelemetry-tracing.enabled",
                                "true"));

        assertThatThrownBy(() -> tEnv.executeSql("INSERT INTO outbound VALUES ('a')").await())
                .hasStackTraceContaining("no-op tracer provider");
    }

    /**
     * Reads the sampled flag of a W3C {@code traceparent}. The flags field carries more than that
     * bit: the SDK also sets the random-trace-id flag.
     */
    private static boolean isSampled(String traceparent) {
        assertThat(traceparent).matches("00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}");
        return (Integer.parseInt(traceparent.substring(53), 16) & 0x01) != 0;
    }

    private void registerGlobal(Sampler sampler) {
        sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(
                                SdkTracerProvider.builder()
                                        .setSampler(sampler)
                                        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                                        .build())
                        .build();
        GlobalOpenTelemetry.set(sdk);
    }

    /** Writes one row through a tracing sink and returns the attributes a tracing source reads. */
    private static Map<String, String> roundTrip(String name) throws Exception {
        createTopicAndSubscription(name, 30);
        TableEnvironment tEnv = checkpointingTableEnvironment();
        tEnv.executeSql(
                "CREATE TABLE outbound (id STRING) "
                        + withOptions(
                                "topic",
                                name,
                                "format",
                                "json",
                                "opentelemetry-tracing.enabled",
                                "true"));
        tEnv.executeSql(
                "CREATE TABLE inbound (\n"
                        + "  id STRING,\n"
                        + "  attrs MAP<STRING, STRING> METADATA FROM 'attributes' VIRTUAL\n"
                        + ") "
                        + withOptions(
                                "subscription",
                                name,
                                "format",
                                "json",
                                "opentelemetry-tracing.enabled",
                                "true"));

        tEnv.executeSql("INSERT INTO outbound VALUES ('a')").await();

        List<Row> rows =
                collect(tEnv.executeSql("SELECT id, attrs FROM inbound"), 1, r -> r.getField("id"));
        assertThat(rows)
                .singleElement()
                .satisfies(r -> assertThat(r.getField("id")).isEqualTo("a"));
        @SuppressWarnings("unchecked")
        Map<String, String> attributes = (Map<String, String>) rows.get(0).getField("attrs");
        return attributes;
    }

    /**
     * Waits for the first finished span of the kind; the subscriber's span can end after the drain.
     */
    private SpanData awaitSpan(SpanKind kind) throws InterruptedException {
        long deadline = System.nanoTime() + SPAN_TIMEOUT.toNanos();
        while (true) {
            Optional<SpanData> span =
                    exporter.getFinishedSpanItems().stream()
                            .filter(s -> s.getKind() == kind)
                            .findFirst();
            if (span.isPresent()) {
                return span.get();
            }
            assertThat(System.nanoTime())
                    .as("no finished %s span within %s", kind, SPAN_TIMEOUT)
                    .isLessThan(deadline);
            Thread.sleep(50);
        }
    }
}
