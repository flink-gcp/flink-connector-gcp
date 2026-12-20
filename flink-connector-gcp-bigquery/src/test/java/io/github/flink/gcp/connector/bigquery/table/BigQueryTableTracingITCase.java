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

package io.github.flink.gcp.connector.bigquery.table;

import org.apache.flink.table.api.TableEnvironment;

import io.opentelemetry.api.GlobalOpenTelemetry;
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

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code sink.opentelemetry-tracing.enabled} through the planner, against the emulator: the sink's
 * REST calls record into the TaskManager's global instance, which in a MiniCluster is this JVM's.
 */
class BigQueryTableTracingITCase extends BigQueryTableTestBase {

    private static final AttributeKey<String> URL_FULL = AttributeKey.stringKey("url.full");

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
    void theTableCreationIsTraced() throws Exception {
        registerGlobal();
        String table = "tracing_created";
        TableEnvironment tEnv = streamingTableEnvironment();
        tEnv.executeSql(
                "CREATE TABLE events (name STRING) "
                        + withOptions(table, "sink.opentelemetry-tracing.enabled", "true"));

        tEnv.executeSql("INSERT INTO events VALUES ('alice')").await();

        List<SpanData> spans = exporter.getFinishedSpanItems();
        assertThat(spans)
                .extracting(SpanData::getName)
                .contains("com.google.cloud.bigquery.BigQuery.createTable");
        // The request-level span, which carries the URL the call went to.
        assertThat(spans)
                .filteredOn(span -> span.getKind() == SpanKind.CLIENT)
                .extracting(span -> span.getAttributes().get(URL_FULL))
                .anySatisfy(
                        url ->
                                assertThat(url)
                                        .startsWith("http://" + restEndpoint())
                                        .contains("/datasets/" + DATASET + "/tables"));
        assertThat(queryNames(table)).containsExactly("alice");
    }

    @Test
    void withoutTheOptionNothingIsRecorded() throws Exception {
        registerGlobal();
        String table = "tracing_off";
        TableEnvironment tEnv = streamingTableEnvironment();
        tEnv.executeSql("CREATE TABLE events (name STRING) " + withOptions(table));

        tEnv.executeSql("INSERT INTO events VALUES ('alice')").await();

        assertThat(exporter.getFinishedSpanItems()).isEmpty();
        assertThat(queryNames(table)).containsExactly("alice");
    }

    @Test
    void aTaskManagerWithNoInstanceFailsTheWriter() {
        TableEnvironment tEnv = streamingTableEnvironment();
        tEnv.executeSql(
                "CREATE TABLE events (name STRING) "
                        + withOptions(
                                "tracing_noop", "sink.opentelemetry-tracing.enabled", "true"));

        assertThatThrownBy(() -> tEnv.executeSql("INSERT INTO events VALUES ('alice')").await())
                .hasStackTraceContaining("no-op tracer provider, so the BigQuery client")
                .hasStackTraceContaining("BigQuery sink writers and committers");
    }

    private void registerGlobal() {
        sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(
                                SdkTracerProvider.builder()
                                        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                                        .build())
                        .build();
        GlobalOpenTelemetry.set(sdk);
    }
}
