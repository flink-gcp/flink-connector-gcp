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

package io.github.flink.gcp.connector.bigquery.sink;

import org.apache.flink.api.common.operators.ProcessingTimeService;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;

import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Empty;
import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.failure.FailureHandlerContext;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigquery.sink.failure.BigQueryFailure;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsOptions;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.writer.ManualProcessingTimeService;
import io.github.flink.gcp.connector.bigquery.sink.serializer.BigQueryProtoSerializationSchema;
import io.github.flink.gcp.connector.bigquery.sink.storage.BufferedStreamOptions;
import io.github.flink.gcp.connector.testutils.StubWriterInitContext;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Where each write method's writer calls the OpenTelemetry supplier, and what it refuses. */
class BigQuerySinkTracingTest {

    /** Minimal serializer; the writers are never asked to serialize anything here. */
    private static class TestSerializer extends BigQueryProtoSerializationSchema<Object> {
        private static final long serialVersionUID = 1L;

        @Override
        public TableSchema getTableSchema(TableDestination destination) {
            return TableSchema.newBuilder()
                    .addFields(
                            TableFieldSchema.newBuilder()
                                    .setName("value")
                                    .setType(TableFieldSchema.Type.STRING)
                                    .setMode(TableFieldSchema.Mode.NULLABLE)
                                    .build())
                    .build();
        }

        @Override
        public Descriptors.Descriptor getDescriptor(TableDestination destination) {
            return Empty.getDescriptor();
        }

        @Override
        public ByteString serialize(Object element) {
            return ByteString.copyFromUtf8(element.toString());
        }
    }

    private static Sink<Object> sink(
            WriteMethod writeMethod,
            OpenTelemetrySupplier supplier,
            FailureHandler<? super BigQueryFailure> handler) {
        BigQuerySinkBuilder<Object> builder =
                BigQuerySink.builder()
                        .writeMethod(writeMethod)
                        .table(TableDestination.of("p", "d", "t"))
                        .serializer(new TestSerializer())
                        .failureHandler(handler)
                        .enableOpenTelemetryTracing(supplier);
        if (writeMethod != WriteMethod.FILE_LOADS) {
            // No client reaches the emulators here; they keep the writers off production paths.
            builder.emulatorEndpoint("localhost:9060").emulatorRestEndpoint("localhost:9050");
        }
        if (writeMethod == WriteMethod.STORAGE_API_EXACTLY_ONCE) {
            builder.bufferedStreamOptions(BufferedStreamOptions.builder().build());
        } else if (writeMethod == WriteMethod.FILE_LOADS) {
            builder.fileLoadsOptions(
                    FileLoadsOptions.builder().stagingPath("gs://bucket/prefix").build());
        }
        return builder.build();
    }

    private static StubWriterInitContext context(int subtask) {
        return new StubWriterInitContext(subtask) {
            @Override
            public ProcessingTimeService getProcessingTimeService() {
                return new ManualProcessingTimeService();
            }
        };
    }

    /** The refusal happens after the handler is opened, so the handler must be closed again. */
    @ParameterizedTest
    @EnumSource(
            value = WriteMethod.class,
            names = {"STORAGE_API_AT_LEAST_ONCE", "STORAGE_API_EXACTLY_ONCE"})
    void aWriterWhoseInstanceCannotRecordFailsToStartAndClosesTheHandler(WriteMethod writeMethod) {
        LifecycleRecordingHandler handler = new LifecycleRecordingHandler();

        assertThatThrownBy(
                        () ->
                                sink(writeMethod, OpenTelemetry::noop, handler)
                                        .createWriter(context(0)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider, so the BigQuery client")
                .hasMessageContaining(
                        "Flink processes that run the job's BigQuery sink writers and committers and"
                                + " source split enumerators");
        assertThat(handler.opens).isEqualTo(1);
        assertThat(handler.closes).isEqualTo(1);
    }

    /** The configured supplier, not the global one, and once per writer rather than per client. */
    @ParameterizedTest
    @EnumSource(
            value = WriteMethod.class,
            names = {"STORAGE_API_AT_LEAST_ONCE", "STORAGE_API_EXACTLY_ONCE"})
    void eachStorageWriteWriterCallsTheConfiguredSupplierOnce(WriteMethod writeMethod)
            throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (OpenTelemetrySdk sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(SdkTracerProvider.builder().build())
                        .build()) {
            Sink<Object> sink =
                    sink(
                            writeMethod,
                            () -> {
                                calls.incrementAndGet();
                                return sdk;
                            },
                            FailureHandler.failJob());

            try (SinkWriter<Object> first = sink.createWriter(context(0));
                    SinkWriter<Object> second = sink.createWriter(context(1))) {
                assertThat(calls).hasValue(2);
            }
        }
    }

    /** A FILE_LOADS writer only stages files; its committer is what calls BigQuery. */
    @Test
    void aFileLoadsWriterDoesNotCallTheSupplier() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        Sink<Object> sink =
                sink(
                        WriteMethod.FILE_LOADS,
                        () -> {
                            calls.incrementAndGet();
                            return OpenTelemetry.noop();
                        },
                        FailureHandler.failJob());

        try (SinkWriter<Object> writer = sink.createWriter(context(0))) {
            assertThat(calls).hasValue(0);
        }
    }

    /** Handler recording its lifecycle calls. */
    private static final class LifecycleRecordingHandler
            implements FailureHandler<BigQueryFailure> {
        private static final long serialVersionUID = 1L;

        private transient int opens;
        private transient int closes;

        @Override
        public void handle(BigQueryFailure row) {}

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
