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

package io.github.flink.gcp.connector.firestore.source.batch.reader;

import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;

import com.google.cloud.firestore.Firestore;
import io.github.flink.gcp.connector.firestore.TestDocuments;
import io.github.flink.gcp.connector.firestore.source.TestSources;
import io.github.flink.gcp.connector.firestore.source.batch.FirestoreBatchSource;
import io.github.flink.gcp.connector.firestore.source.batch.QuerySplit;
import io.github.flink.gcp.connector.testutils.FakeSourceReaderContext;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The page reader's owner: the subtask's source reader closes it, once, and hands it the
 * OpenTelemetry instance it resolved.
 */
class FirestoreSourceReaderTest {

    private static Firestore client;

    @BeforeAll
    static void openClient() {
        client = TestDocuments.offlineClient("p");
    }

    @AfterAll
    static void closeClient() throws Exception {
        client.close();
    }

    @Test
    void closingTheReaderClosesTheSharedPageReaderOnce() throws Exception {
        ScriptedQueryPageReader pages = new ScriptedQueryPageReader(client, List.of("c/a"));
        SourceReader<String, QuerySplit> reader =
                TestSources.source(
                                builder ->
                                        TestSources.withPageReader(
                                                builder.collectionGroup("orders"), pages))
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
        ScriptedQueryPageReader pages = new ScriptedQueryPageReader(client, List.of("c/a"));
        SourceReader<String, QuerySplit> reader =
                TestSources.source(
                                builder ->
                                        TestSources.withPageReader(
                                                        builder.collectionGroup("orders"), pages)
                                                .enableOpenTelemetryTracing(
                                                        FirestoreSourceReaderTest::countedSdk))
                        .createReader(context());

        assertThat(SUPPLIER_CALLS).hasValue(1);
        assertThat(pages.openTelemetries()).containsExactly(Optional.of(SDK));
        reader.close();
    }

    @Test
    void withoutTracingTheReaderHandsNoInstance() throws Exception {
        ScriptedQueryPageReader pages = new ScriptedQueryPageReader(client, List.of("c/a"));
        SourceReader<String, QuerySplit> reader =
                TestSources.source(
                                builder ->
                                        TestSources.withPageReader(
                                                builder.collectionGroup("orders"), pages))
                        .createReader(context());

        assertThat(pages.openTelemetries()).containsExactly(Optional.empty());
        reader.close();
    }

    @Test
    void aNoOpInstanceFailsTheReaderBeforeItsClient() {
        ScriptedQueryPageReader pages = new ScriptedQueryPageReader(client, List.of("c/a"));
        FirestoreBatchSource<String> source =
                TestSources.source(
                        builder ->
                                TestSources.withPageReader(builder.collectionGroup("orders"), pages)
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
