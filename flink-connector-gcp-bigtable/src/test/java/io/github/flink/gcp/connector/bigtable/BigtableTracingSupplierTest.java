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

package io.github.flink.gcp.connector.bigtable;

import org.apache.flink.api.common.JobInfo;
import org.apache.flink.api.common.TaskInfo;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.CommitterInitContext;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.metrics.groups.SinkCommitterMetricGroup;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;

import com.google.cloud.bigtable.data.v2.models.RowMutationEntry;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigtable.sink.BigtableDeliveryGuarantee;
import io.github.flink.gcp.connector.bigtable.sink.BigtableSink;
import io.github.flink.gcp.connector.bigtable.sink.BigtableStagedOptions;
import io.github.flink.gcp.connector.bigtable.sink.conditional.BigtableConditionalSink;
import io.github.flink.gcp.connector.bigtable.sink.conditional.ConditionalFilter;
import io.github.flink.gcp.connector.bigtable.sink.conditional.ConditionalMutation;
import io.github.flink.gcp.connector.bigtable.sink.conditional.ConditionalRequest;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.BigtableReadModifyWriteSink;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.ReadModifyWriteRequest;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.ReadModifyWriteRule;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.BigtableStagedSink;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.committer.BigtableStagedCommitter;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.writer.DefaultSingleRowClientFactory;
import io.github.flink.gcp.connector.bigtable.source.BigtableChangeStreamSource;
import io.github.flink.gcp.connector.bigtable.source.BigtableSource;
import io.github.flink.gcp.connector.bigtable.source.TestSources;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.source.changestream.reader.DataClientChangeStreamOpener;
import io.github.flink.gcp.connector.bigtable.source.readrows.BigtableScanSource;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamMutationDeserializationSchema;
import io.github.flink.gcp.connector.testutils.FakeSourceReaderContext;
import io.github.flink.gcp.connector.testutils.FakeSplitEnumeratorContext;
import io.github.flink.gcp.connector.testutils.StubWriterInitContext;
import io.github.flink.gcp.connector.testutils.TestSinkCommitterMetricGroup;
import io.opentelemetry.api.OpenTelemetry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Which component resolves the {@link OpenTelemetrySupplier}: each sink writer, committer and
 * source reader once, as it is created, and no enumerator. The async functions and the lookups are
 * held by the tests beside them.
 */
@Timeout(60)
class BigtableTracingSupplierTest {

    private static final TableDestination TABLE = TableDestination.of("p", "i", "t");

    /** Nothing listens here; the components build their clients on the first request. */
    private static final EmulatorEndpoint ENDPOINT =
            EmulatorEndpoint.parse("localhost:1", "emulatorEndpoint");

    private SpanRecorder spans;

    /** Each component that resolves the supplier, created as Flink creates it and closed. */
    private enum Component {
        MUTATE_ROWS_WRITER {
            @Override
            void create(OpenTelemetrySupplier tracing) throws Exception {
                createWriter(
                        BigtableSink.<String>builder()
                                .table(TABLE)
                                .serializer(
                                        (value, context) ->
                                                RowMutationEntry.create(value)
                                                        .setCell("f", "q", 1000, value))
                                .emulatorEndpoint("localhost:1")
                                .enableOpenTelemetryTracing(tracing)
                                .build());
            }
        },
        STAGED_COMMITTER {
            @Override
            void create(OpenTelemetrySupplier tracing) throws Exception {
                try (Committer<?> committer =
                        staged(tracing).createCommitter(new CommitterContext())) {
                    assertThat(committer).isNotNull();
                }
            }
        },
        CONDITIONAL_WRITER {
            @Override
            void create(OpenTelemetrySupplier tracing) throws Exception {
                createWriter(
                        BigtableConditionalSink.<String>builder()
                                .table(TABLE)
                                .serializer(
                                        (value, context) ->
                                                ConditionalRequest.of(
                                                        ByteString.copyFromUtf8(value),
                                                        ConditionalFilter.rowExists(),
                                                        List.of(),
                                                        List.of(ConditionalMutation.deleteRow())))
                                .emulatorEndpoint(ENDPOINT)
                                .enableOpenTelemetryTracing(tracing)
                                .build());
            }
        },
        READ_MODIFY_WRITE_WRITER {
            @Override
            void create(OpenTelemetrySupplier tracing) throws Exception {
                createWriter(
                        BigtableReadModifyWriteSink.<String>builder()
                                .table(TABLE)
                                .serializer(
                                        (value, context) ->
                                                ReadModifyWriteRequest.of(
                                                        ByteString.copyFromUtf8(value),
                                                        List.of(
                                                                ReadModifyWriteRule.increment(
                                                                        "f", ByteString.EMPTY, 1))))
                                .emulatorEndpoint(ENDPOINT)
                                .enableOpenTelemetryTracing(tracing)
                                .build());
            }
        },
        SCAN_READER {
            @Override
            void create(OpenTelemetrySupplier tracing) throws Exception {
                scan(tracing).createReader(readerContext()).close();
            }
        },
        CHANGE_STREAM_READER {
            @Override
            void create(OpenTelemetrySupplier tracing) throws Exception {
                changeStream(tracing).createReader(readerContext()).close();
            }
        };

        abstract void create(OpenTelemetrySupplier tracing) throws Exception;
    }

    @BeforeEach
    void openRecorder() {
        spans = new SpanRecorder();
    }

    @AfterEach
    void closeRecorder() {
        spans.close();
    }

    @ParameterizedTest
    @EnumSource(Component.class)
    void eachComponentResolvesTheSupplierOnce(Component component) throws Exception {
        AtomicInteger calls = new AtomicInteger();

        component.create(
                () -> {
                    calls.incrementAndGet();
                    return spans.openTelemetry();
                });

        assertThat(calls).hasValue(1);
    }

    @ParameterizedTest
    @EnumSource(Component.class)
    void aNoOpInstanceFailsTheComponentsCreation(Component component) {
        assertThatThrownBy(() -> component.create(OpenTelemetry::noop))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider, so the Bigtable client");
    }

    /** A commit starts with Admin API checks, so the client's settings are read instead. */
    @Test
    void theStagedCommittersClientsRecordIntoTheInstance() throws Exception {
        try (BigtableStagedCommitter committer =
                        (BigtableStagedCommitter)
                                staged(spans::openTelemetry)
                                        .createCommitter(new CommitterContext());
                DefaultSingleRowClientFactory clients =
                        (DefaultSingleRowClientFactory)
                                committer.clientFactories().create("profile")) {
            assertThat(clients.settings(TABLE).getStubSettings().getTracerFactory())
                    .isInstanceOf(IsolatedTracerFactory.class);
        }
    }

    /** No local server answers this source's reader, so its client's settings are read instead. */
    @Test
    void theChangeStreamReadersClientRecordsIntoTheInstance() throws Exception {
        BigtableChangeStreamSource<BigtableChangeStreamMutation> source =
                changeStream(spans::openTelemetry);
        try (SourceReader<?, ?> reader = source.createReader(readerContext())) {
            assertThat(reader).isNotNull();
            assertThat(
                            ((DataClientChangeStreamOpener) source.getConfig().getOpener())
                                    .settings(TABLE)
                                    .getStubSettings()
                                    .getTracerFactory())
                    .isInstanceOf(IsolatedTracerFactory.class);
        }
    }

    @Test
    void noEnumeratorResolvesTheSupplier() throws Exception {
        OpenTelemetrySupplier refusing =
                () -> {
                    throw new AssertionError("resolved on the JobManager");
                };

        scan(refusing).createEnumerator(new FakeSplitEnumeratorContext<>(1)).close();
        changeStream(refusing).createEnumerator(new FakeSplitEnumeratorContext<>(1)).close();
    }

    private static void createWriter(Sink<String> sink) throws Exception {
        try (SinkWriter<String> writer = sink.createWriter(new StubWriterInitContext(0))) {
            assertThat(writer).isNotNull();
        }
    }

    private static BigtableStagedSink<String> staged(OpenTelemetrySupplier tracing) {
        return (BigtableStagedSink<String>)
                BigtableSink.<String>builder()
                        .table(TABLE)
                        .serializer(
                                (value, context) ->
                                        RowMutationEntry.create(value)
                                                .setCell("f", "q", 1000, value))
                        .appProfileId("profile")
                        .emulatorEndpoint("localhost:1")
                        .deliveryGuarantee(BigtableDeliveryGuarantee.EXACTLY_ONCE)
                        .stagedOptions(
                                BigtableStagedOptions.builder().markerFamily("markers").build())
                        .enableOpenTelemetryTracing(tracing)
                        .build();
    }

    private static BigtableScanSource<String> scan(OpenTelemetrySupplier tracing) {
        return (BigtableScanSource<String>)
                BigtableSource.<String>builder()
                        .table(TABLE)
                        .deserializer(new TestSources.RowKeyDeserializer())
                        .emulatorEndpoint("localhost:1")
                        .enableOpenTelemetryTracing(tracing)
                        .build();
    }

    private static BigtableChangeStreamSource<BigtableChangeStreamMutation> changeStream(
            OpenTelemetrySupplier tracing) {
        return BigtableChangeStreamSource.<BigtableChangeStreamMutation>builder()
                .table(TABLE)
                .appProfileId("single-cluster")
                .deserializer(new BigtableChangeStreamMutationDeserializationSchema())
                .enableOpenTelemetryTracing(tracing)
                .build();
    }

    private static FakeSourceReaderContext readerContext() {
        return new FakeSourceReaderContext(
                InternalSourceReaderMetricGroup.mock(new MetricListener().getMetricGroup()));
    }

    private static final class CommitterContext implements CommitterInitContext {

        private final TestSinkCommitterMetricGroup group = TestSinkCommitterMetricGroup.create();

        @Override
        public SinkCommitterMetricGroup metricGroup() {
            return group;
        }

        @Override
        public OptionalLong getRestoredCheckpointId() {
            return OptionalLong.empty();
        }

        @Override
        public JobInfo getJobInfo() {
            throw new AssertionError("Unused job info");
        }

        @Override
        public TaskInfo getTaskInfo() {
            throw new AssertionError("Unused task info");
        }
    }
}
