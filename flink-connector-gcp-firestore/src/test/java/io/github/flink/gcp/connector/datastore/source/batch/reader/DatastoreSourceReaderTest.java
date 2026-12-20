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

package io.github.flink.gcp.connector.datastore.source.batch.reader;

import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;

import io.github.flink.gcp.connector.datastore.source.TestSources;
import io.github.flink.gcp.connector.datastore.source.batch.DatastoreBatchSource;
import io.github.flink.gcp.connector.datastore.source.batch.QuerySplit;
import io.github.flink.gcp.connector.testutils.FakeSourceReaderContext;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The page reader's owner: the subtask's source reader closes it, once. */
class DatastoreSourceReaderTest {

    @Test
    void closingTheReaderClosesTheSharedPageReaderOnce() throws Exception {
        ScriptedQueryPageReader pages = new ScriptedQueryPageReader(List.of("a"));
        SourceReader<String, QuerySplit> reader =
                TestSources.source(builder -> TestSources.withPageReader(builder.kind("K"), pages))
                        .createReader(
                                new FakeSourceReaderContext(
                                        InternalSourceReaderMetricGroup.mock(
                                                new MetricListener().getMetricGroup())));

        reader.close();

        assertThat(pages.closeCalls()).isOne();
    }

    @Test
    void theReaderResolvesTheTracingSupplierOnceAndHandsTheInstanceToThePageReader()
            throws Exception {
        SUPPLIER_CALLS.set(0);
        ScriptedQueryPageReader pages = new ScriptedQueryPageReader(List.of("a"));
        SourceReader<String, QuerySplit> reader =
                TestSources.source(
                                builder ->
                                        TestSources.withPageReader(builder.kind("K"), pages)
                                                .enableOpenTelemetryTracing(
                                                        DatastoreSourceReaderTest::countedSdk))
                        .createReader(context());

        assertThat(SUPPLIER_CALLS).hasValue(1);
        assertThat(pages.openTelemetries()).containsExactly(Optional.of(SDK));
        reader.close();
    }

    @Test
    void withoutTracingTheReaderHandsNoInstance() throws Exception {
        ScriptedQueryPageReader pages = new ScriptedQueryPageReader(List.of("a"));
        SourceReader<String, QuerySplit> reader =
                TestSources.source(builder -> TestSources.withPageReader(builder.kind("K"), pages))
                        .createReader(context());

        assertThat(pages.openTelemetries()).containsExactly(Optional.empty());
        reader.close();
    }

    @Test
    void aNoOpInstanceFailsTheReaderBeforeItsClient() {
        ScriptedQueryPageReader pages = new ScriptedQueryPageReader(List.of("a"));
        DatastoreBatchSource<String> source =
                TestSources.source(
                        builder ->
                                TestSources.withPageReader(builder.kind("K"), pages)
                                        .enableOpenTelemetryTracing(OpenTelemetry::noop));

        assertThatThrownBy(() -> source.createReader(context()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider");
        assertThat(pages.openTelemetries()).isEmpty();
    }

    private static FakeSourceReaderContext context() {
        return new FakeSourceReaderContext(
                InternalSourceReaderMetricGroup.mock(new MetricListener().getMetricGroup()));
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
}
