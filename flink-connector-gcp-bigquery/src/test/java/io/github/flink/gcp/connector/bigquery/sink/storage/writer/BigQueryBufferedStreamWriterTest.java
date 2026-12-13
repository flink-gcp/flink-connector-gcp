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

package io.github.flink.gcp.connector.bigquery.sink.storage.writer;

import org.apache.flink.api.connector.sink2.SinkWriter;

import com.google.api.gax.grpc.GrpcStatusCode;
import com.google.api.gax.rpc.ApiExceptionFactory;
import com.google.cloud.bigquery.storage.v1.BQTableSchemaToProtoDescriptor;
import com.google.cloud.bigquery.storage.v1.Exceptions;
import com.google.cloud.bigquery.storage.v1.ProtoRows;
import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Empty;
import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySink;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySinkConfig;
import io.github.flink.gcp.connector.bigquery.sink.CreateDisposition;
import io.github.flink.gcp.connector.bigquery.sink.TableCreateOptions;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.UnroutableRecord;
import io.github.flink.gcp.connector.bigquery.sink.WriteMethod;
import io.github.flink.gcp.connector.bigquery.sink.failure.BigQueryFailure;
import io.github.flink.gcp.connector.bigquery.sink.serializer.AdditionalField;
import io.github.flink.gcp.connector.bigquery.sink.serializer.AdditionalFieldNullPolicy;
import io.github.flink.gcp.connector.bigquery.sink.serializer.AdditionalFieldType;
import io.github.flink.gcp.connector.bigquery.sink.serializer.AdditionalFields;
import io.github.flink.gcp.connector.bigquery.sink.serializer.BigQueryProtoSerializationSchema;
import io.github.flink.gcp.connector.bigquery.sink.serializer.SchemaAdvancingSerializer;
import io.github.flink.gcp.connector.bigquery.sink.serializer.SchemaDerivationException;
import io.github.flink.gcp.connector.bigquery.sink.storage.BigQueryBufferedStreamSink;
import io.github.flink.gcp.connector.bigquery.sink.storage.BigQueryDefaultStreamSink;
import io.github.flink.gcp.connector.bigquery.sink.storage.BufferedStreamCommittable;
import io.github.flink.gcp.connector.bigquery.sink.storage.BufferedStreamOptions;
import io.github.flink.gcp.connector.bigquery.sink.tables.TableAdmin;
import io.github.flink.gcp.connector.testutils.TestContexts;
import io.github.flink.gcp.connector.testutils.TestSinkWriterMetricGroup;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/** Tests for {@link BigQueryBufferedStreamWriter} (happy path and stream lifecycle). */
class BigQueryBufferedStreamWriterTest {

    static final TableDestination DESTINATION = TableDestination.of("p", "d", "t");

    static final SinkWriter.Context CONTEXT = TestContexts.NO_OP;

    /**
     * Serializer writing the record string bytes; descriptor is irrelevant for the fake. Records
     * starting with {@code poison} fail, those starting with {@code skip} are skipped.
     */
    static class StringSerializer extends BigQueryProtoSerializationSchema<String> {
        private static final long serialVersionUID = 1L;

        @Override
        public TableSchema getTableSchema(TableDestination destination) {
            return TableSchema.newBuilder()
                    .addFields(
                            TableFieldSchema.newBuilder()
                                    .setName("f")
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
        public ByteString serialize(String element) {
            if (element.startsWith("poison")) {
                throw new IllegalStateException("cannot serialize " + element);
            }
            if (element.startsWith("skip")) {
                return null;
            }
            return ByteString.copyFromUtf8(element);
        }
    }

    /** Serializer recording whether destination resolution allowed serialization to begin. */
    static final class CountingSerializer extends StringSerializer {
        private static final long serialVersionUID = 1L;

        private int invocations;

        @Override
        public ByteString serialize(String element) {
            invocations++;
            return super.serialize(element);
        }
    }

    /** Serializer with matching physical and protobuf schemas for additional-field assertions. */
    static class ProtoStringSerializer extends BigQueryProtoSerializationSchema<String> {
        private static final long serialVersionUID = 1L;

        private static final TableSchema SCHEMA =
                TableSchema.newBuilder()
                        .addFields(
                                TableFieldSchema.newBuilder()
                                        .setName("value")
                                        .setType(TableFieldSchema.Type.STRING)
                                        .setMode(TableFieldSchema.Mode.NULLABLE))
                        .build();
        private static final Descriptors.Descriptor DESCRIPTOR = descriptor();

        @Override
        public TableSchema getTableSchema(TableDestination destination) {
            return SCHEMA;
        }

        @Override
        public Descriptors.Descriptor getDescriptor(TableDestination destination) {
            return DESCRIPTOR;
        }

        @Override
        public ByteString serialize(String element) {
            return DynamicMessage.newBuilder(DESCRIPTOR)
                    .setField(DESCRIPTOR.findFieldByName("value"), element)
                    .build()
                    .toByteString();
        }

        private static Descriptors.Descriptor descriptor() {
            try {
                return BQTableSchemaToProtoDescriptor.convertBQTableSchemaToProtoDescriptor(SCHEMA);
            } catch (Descriptors.DescriptorValidationException e) {
                throw new AssertionError(e);
            }
        }
    }

    /** Handler recording every failed row. */
    static class RecordingHandler implements FailureHandler<BigQueryFailure> {
        private static final long serialVersionUID = 1L;

        final List<BigQueryFailure> rows = new ArrayList<>();

        /** "handle"/"flush" in invocation order, pinning that flush runs after the drain. */
        final List<String> events = new ArrayList<>();

        boolean closed;

        @Override
        public void handle(BigQueryFailure row) {
            rows.add(row);
            events.add("handle");
        }

        @Override
        public void flush() {
            events.add("flush");
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    /** Options with a fast retry schedule for tests. */
    static BufferedStreamOptions fastOptions(int maxAttempts) {
        return BufferedStreamOptions.builder()
                .recoveryInitialBackoff(Duration.ofMillis(1))
                .recoveryMaxBackoff(Duration.ofMillis(1))
                .recoveryMaxAttempts(maxAttempts)
                .build();
    }

    static BigQuerySinkConfig<String> config() {
        return config(new StringSerializer(), null, null);
    }

    static BigQuerySinkConfig<String> config(
            BigQueryProtoSerializationSchema<? super String> serializer,
            FailureHandler<BigQueryFailure> handler,
            CreateDisposition createDisposition) {
        var builder = BigQuerySink.<String>builder().table(DESTINATION);
        builder.serializer(serializer);
        if (handler != null) {
            builder.failureHandler(handler);
        }
        if (createDisposition != null) {
            builder.createDisposition(createDisposition);
        }
        return ((BigQueryDefaultStreamSink<String>) builder.build()).getConfig();
    }

    static BigQueryBufferedStreamWriter<String> writer(
            BigQuerySinkConfig<String> config,
            BufferedStreamOptions options,
            FakeBufferedStreamService service,
            TableAdmin tableAdmin,
            BufferedStreamWriterState... restoredStates) {
        return new BigQueryBufferedStreamWriter<>(
                config,
                options,
                service.asFactory(),
                tableAdmin,
                TestSinkWriterMetricGroup.create(),
                0,
                List.of(restoredStates));
    }

    static List<String> rowsOf(ProtoRows rows) {
        List<String> values = new ArrayList<>();
        rows.getSerializedRowsList().forEach(b -> values.add(b.toStringUtf8()));
        return values;
    }

    static BufferedStreamCommittable onlyCommittable(
            Collection<BufferedStreamCommittable> committables) {
        assertThat(committables).hasSize(1);
        return committables.iterator().next();
    }

    @Test
    void createsNoStreamWithoutRecords() throws Exception {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        BigQueryBufferedStreamWriter<String> writer =
                writer(
                        config(),
                        fastOptions(3),
                        service,
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN);

        writer.flush(false);

        assertThat(writer.prepareCommit()).isEmpty();
        assertThat(service.createdStreams).isEmpty();
        assertThat(writer.snapshotState(1)).isEmpty();
        writer.close();
    }

    @Test
    void routesAnExplicitResolutionFailureWithoutCreatingAStream() throws Exception {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        RecordingHandler handler = new RecordingHandler();
        CountingSerializer serializer = new CountingSerializer();
        UnroutableRecord unroutable =
                UnroutableRecord.of(ByteString.copyFromUtf8("original"), "unknown tenant");
        BigQuerySinkConfig<String> config =
                ((BigQueryDefaultStreamSink<String>)
                                BigQuerySink.<String>builder()
                                        .destinationResolver((element, context) -> unroutable)
                                        .serializer(serializer)
                                        .failureHandler(handler)
                                        .build())
                        .getConfig();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        BigQueryBufferedStreamWriter<String> writer =
                new BigQueryBufferedStreamWriter<>(
                        config,
                        fastOptions(3),
                        service.asFactory(),
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN,
                        metrics,
                        0,
                        List.of());

        writer.write("record", CONTEXT);

        assertThat(handler.rows).containsExactly(unroutable);
        assertThat(serializer.invocations).isZero();
        assertThat(service.createdStreams).isEmpty();
        assertThat(writer.snapshotState(1)).isEmpty();
        assertThat(metrics.counterValue("numRecordsSendErrors")).isEqualTo(1);
    }

    @Test
    void explicitResolutionFailureFailsBeforeCreatingAStreamUnderTheDefaultPolicy() {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        CountingSerializer serializer = new CountingSerializer();
        UnroutableRecord unroutable =
                UnroutableRecord.of(ByteString.copyFromUtf8("original"), "unknown tenant");
        BigQuerySinkConfig<String> config =
                ((BigQueryDefaultStreamSink<String>)
                                BigQuerySink.<String>builder()
                                        .destinationResolver((element, context) -> unroutable)
                                        .serializer(serializer)
                                        .build())
                        .getConfig();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        BigQueryBufferedStreamWriter<String> writer =
                new BigQueryBufferedStreamWriter<>(
                        config,
                        fastOptions(3),
                        service.asFactory(),
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN,
                        metrics,
                        0,
                        List.of());

        assertThatThrownBy(() -> writer.write("record", CONTEXT))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("destination unresolved")
                .hasMessageContaining("unknown tenant");
        assertThat(serializer.invocations).isZero();
        assertThat(service.createdStreams).isEmpty();
        assertThat(writer.snapshotState(1)).isEmpty();
        assertThat(metrics.counterValue("numRecordsSendErrors")).isEqualTo(1);
    }

    @Test
    void treatsANullResolutionAsFatalBeforeTheFailurePolicy() {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        RecordingHandler handler = new RecordingHandler();
        CountingSerializer serializer = new CountingSerializer();
        BigQuerySinkConfig<String> config =
                ((BigQueryDefaultStreamSink<String>)
                                BigQuerySink.<String>builder()
                                        .destinationResolver((element, context) -> null)
                                        .serializer(serializer)
                                        .failureHandler(handler)
                                        .build())
                        .getConfig();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        BigQueryBufferedStreamWriter<String> writer =
                new BigQueryBufferedStreamWriter<>(
                        config,
                        fastOptions(3),
                        service.asFactory(),
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN,
                        metrics,
                        0,
                        List.of());

        assertThatThrownBy(() -> writer.write("record", CONTEXT))
                .isInstanceOf(IOException.class)
                .hasMessage("The destination resolver returned null for a record.");
        assertThat(handler.rows).isEmpty();
        assertThat(serializer.invocations).isZero();
        assertThat(service.createdStreams).isEmpty();
        assertThat(metrics.counterValue("numRecordsSendErrors")).isZero();
    }

    @Test
    void keepsUnexpectedResolverExceptionsFatal() {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        RecordingHandler handler = new RecordingHandler();
        CountingSerializer serializer = new CountingSerializer();
        BigQuerySinkConfig<String> config =
                ((BigQueryDefaultStreamSink<String>)
                                BigQuerySink.<String>builder()
                                        .destinationResolver(
                                                (element, context) -> {
                                                    throw new IllegalStateException("resolver bug");
                                                })
                                        .serializer(serializer)
                                        .failureHandler(handler)
                                        .build())
                        .getConfig();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        BigQueryBufferedStreamWriter<String> writer =
                new BigQueryBufferedStreamWriter<>(
                        config,
                        fastOptions(3),
                        service.asFactory(),
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN,
                        metrics,
                        0,
                        List.of());

        assertThatThrownBy(() -> writer.write("record", CONTEXT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("resolver bug");
        assertThat(handler.rows).isEmpty();
        assertThat(serializer.invocations).isZero();
        assertThat(service.createdStreams).isEmpty();
        assertThat(metrics.counterValue("numRecordsSendErrors")).isZero();
    }

    @Test
    void handlerFlushRunsAtEveryWriterFlushAfterRoutedRowsAreHandled() throws Exception {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        // Rejected inside flush()'s drain, not at write() time, so the events order pins that
        // the handler flushes only after the drain routed the row.
        service.appendResults.add(
                FakeBufferedStreamService.failure(
                        new Exceptions.AppendSerializtionError(
                                Status.Code.INVALID_ARGUMENT.value(),
                                "bad rows",
                                "stream",
                                Map.of(0, "bad row"))));
        RecordingHandler handler = new RecordingHandler();
        BigQueryBufferedStreamWriter<String> writer =
                writer(
                        config(new StringSerializer(), handler, null),
                        fastOptions(3),
                        service,
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN);

        writer.write("a", CONTEXT);
        writer.flush(false);
        writer.flush(true);

        // The routed row is handled before the first flush(), so a buffering handler has
        // everything when it persists; end of input flushes the handler too.
        assertThat(handler.events).containsExactly("handle", "flush", "flush");
        writer.close();
    }

    @Test
    void closeClosesTheHandler() throws Exception {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        RecordingHandler handler = new RecordingHandler();
        BigQueryBufferedStreamWriter<String> writer =
                writer(
                        config(new StringSerializer(), handler, null),
                        fastOptions(3),
                        service,
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN);

        writer.close();

        assertThat(handler.closed).isTrue();
    }

    @Test
    void closeStillClosesTheHandlerWhenTheServiceCloseThrows() throws Exception {
        // The lifecycle contract promises close on the failure path too; sequential closes would
        // skip the handler when the service close throws.
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        service.closeFailure = new IllegalStateException("service close failure");
        RecordingHandler handler = new RecordingHandler();
        BigQueryBufferedStreamWriter<String> writer =
                writer(
                        config(new StringSerializer(), handler, null),
                        fastOptions(3),
                        service,
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN);
        writer.write("a", CONTEXT);
        writer.flush(false);

        assertThatThrownBy(writer::close)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("service close failure");
        assertThat(handler.closed).isTrue();
    }

    @Test
    void closeStillClosesTheHandlerWhenTheAppenderCloseThrowsAnError() throws Exception {
        // #276: Flink's IOUtils.closeAll rethrows an Error from inside its loop, so everything
        // after it was left open — here the service *and* the handler, which since #211 owns an
        // SDK publisher and a gRPC channel. The appender is deliberately the thing that throws:
        // it is first in the close list, so this is the only ordering that leaves resources
        // behind it to strand. A NoClassDefFoundError from a client's first classload is the
        // realistic shape. That the Error reaches the caller as an Error is the other half:
        // Flink halts the JVM on a fatal one, and only if it arrives unwrapped.
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        service.appenderCloseFailure = new NoClassDefFoundError("appender close blew up");
        RecordingHandler handler = new RecordingHandler();
        BigQueryBufferedStreamWriter<String> writer =
                writer(
                        config(new StringSerializer(), handler, null),
                        fastOptions(3),
                        service,
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN);
        writer.write("a", CONTEXT);
        writer.flush(false);

        assertThatThrownBy(writer::close)
                .isInstanceOf(NoClassDefFoundError.class)
                .hasMessage("appender close blew up");
        assertThat(service.closed).isTrue();
        assertThat(handler.closed).isTrue();
    }

    @Test
    void appendsAndEmitsOneCommittablePerCheckpoint() throws Exception {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        BigQueryBufferedStreamWriter<String> writer =
                writer(
                        config(),
                        fastOptions(3),
                        service,
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN);

        writer.write("a", CONTEXT);
        writer.write("b", CONTEXT);
        writer.flush(false);

        assertThat(service.createdStreams).hasSize(1);
        String stream = service.createdStreams.get(0);
        assertThat(service.appends).hasSize(1);
        assertThat(service.appends.get(0).offset).isEqualTo(0);
        assertThat(rowsOf(service.appends.get(0).rows)).containsExactly("a", "b");

        BufferedStreamCommittable committable = onlyCommittable(writer.prepareCommit());
        assertThat(committable.getStreamName()).isEqualTo(stream);
        assertThat(committable.getFlushOffset()).isEqualTo(1);
        assertThat(committable.getSubtaskId()).isEqualTo(0);

        assertThat(writer.snapshotState(7))
                .containsExactly(new BufferedStreamWriterState(DESTINATION, stream, 2, 7));

        // A quiet checkpoint emits nothing.
        writer.flush(false);
        assertThat(writer.prepareCommit()).isEmpty();

        // Progress on the same stream emits the advanced offset; no new stream is created.
        writer.write("c", CONTEXT);
        writer.flush(false);
        BufferedStreamCommittable next = onlyCommittable(writer.prepareCommit());
        assertThat(next.getStreamName()).isEqualTo(stream);
        assertThat(next.getFlushOffset()).isEqualTo(2);
        assertThat(service.createdStreams).hasSize(1);
        assertThat(service.appends.get(1).offset).isEqualTo(2);
    }

    @Test
    void appendsConfiguredPhysicalFieldsThroughTheBufferedStreamWriter() throws Exception {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        BigQueryBufferedStreamSink<String> sink =
                (BigQueryBufferedStreamSink<String>)
                        BigQuerySink.<String>builder()
                                .writeMethod(WriteMethod.STORAGE_API_EXACTLY_ONCE)
                                .table(DESTINATION)
                                .serializer(new ProtoStringSerializer())
                                .bufferedStreamOptions(fastOptions(3))
                                .additionalFields(
                                        AdditionalFields.<String>builder()
                                                .field(
                                                        AdditionalField.of(
                                                                "source",
                                                                AdditionalFieldType.STRING,
                                                                AdditionalFieldNullPolicy.REQUIRED,
                                                                value -> "computed-" + value))
                                                .build())
                                .build();
        BigQueryBufferedStreamWriter<String> writer =
                writer(
                        sink.getConfig(),
                        sink.getOptions(),
                        service,
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN);

        writer.write("alpha", CONTEXT);
        writer.flush(false);

        Descriptors.Descriptor descriptor = service.openedDescriptors.get(0);
        DynamicMessage row =
                DynamicMessage.parseFrom(
                        descriptor, service.appends.get(0).rows.getSerializedRows(0));
        assertThat(row.getField(descriptor.findFieldByName("value"))).isEqualTo("alpha");
        assertThat(row.getField(descriptor.findFieldByName("source"))).isEqualTo("computed-alpha");
    }

    /**
     * A schema the serializer changes to while serializing a record is derived inside the
     * row-failure boundary; a conflict in it is the destination's, so it fails the write rather
     * than dropping the record (#1954).
     */
    @Test
    void aSchemaConflictFoundWhileSerializingFailsTheWrite() throws Exception {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        SchemaAdvancingSerializer serializer = new SchemaAdvancingSerializer();
        RecordingHandler handler = new RecordingHandler();
        BigQueryBufferedStreamSink<String> sink =
                (BigQueryBufferedStreamSink<String>)
                        BigQuerySink.<String>builder()
                                .writeMethod(WriteMethod.STORAGE_API_EXACTLY_ONCE)
                                .table(DESTINATION)
                                .serializer(serializer)
                                .failureHandler(handler)
                                .bufferedStreamOptions(fastOptions(3))
                                .additionalFields(
                                        AdditionalFields.<String>builder()
                                                .field(
                                                        AdditionalField.of(
                                                                "source",
                                                                AdditionalFieldType.STRING,
                                                                AdditionalFieldNullPolicy.REQUIRED,
                                                                value -> "computed-" + value))
                                                .build())
                                .build();
        BigQueryBufferedStreamWriter<String> writer =
                writer(
                        sink.getConfig(),
                        sink.getOptions(),
                        service,
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN);
        writer.write("first", CONTEXT);
        serializer.addColumnOnNextSerialize("source");

        Throwable thrown = catchThrowable(() -> writer.write("second", CONTEXT));

        // The handler first: had the record reached it, its failure says why.
        assertThat(handler.rows).isEmpty();
        assertThat(thrown)
                .isInstanceOf(SchemaDerivationException.class)
                .hasRootCauseMessage(
                        "The physical BigQuery table schema must not declare additional field"
                                + " source");
    }

    @Test
    void autoCreationUsesConfiguredPhysicalFields() throws Exception {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        service.createFailures.add(
                ApiExceptionFactory.createException(
                        null, GrpcStatusCode.of(Status.Code.NOT_FOUND), false));
        List<TableSchema> createdSchemas = new ArrayList<>();
        TableAdmin admin =
                new BigQueryDefaultStreamWriterTest.NoopTableAdmin() {
                    @Override
                    public void create(
                            TableDestination destination,
                            TableSchema schema,
                            TableCreateOptions options) {
                        createdSchemas.add(schema);
                    }
                };
        BigQueryBufferedStreamSink<String> sink =
                (BigQueryBufferedStreamSink<String>)
                        BigQuerySink.<String>builder()
                                .writeMethod(WriteMethod.STORAGE_API_EXACTLY_ONCE)
                                .table(DESTINATION)
                                .serializer(new ProtoStringSerializer())
                                .bufferedStreamOptions(fastOptions(3))
                                .additionalFields(
                                        AdditionalFields.<String>builder()
                                                .field(
                                                        AdditionalField.of(
                                                                "source",
                                                                AdditionalFieldType.STRING,
                                                                AdditionalFieldNullPolicy.REQUIRED,
                                                                value -> "computed-" + value))
                                                .build())
                                .build();
        BigQueryBufferedStreamWriter<String> writer =
                writer(sink.getConfig(), sink.getOptions(), service, admin);

        writer.write("alpha", CONTEXT);
        writer.flush(false);

        assertThat(createdSchemas).singleElement();
        assertThat(createdSchemas.get(0).getFieldsList())
                .extracting(TableFieldSchema::getName)
                .containsExactly("value", "source");
    }

    @Test
    void rollsBatchesAtMaxAppendRequestBytes() throws Exception {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        BufferedStreamOptions options =
                BufferedStreamOptions.builder().maxAppendRequestBytes(4).build();
        BigQueryBufferedStreamWriter<String> writer =
                writer(config(), options, service, BigQueryDefaultStreamWriterTest.NOOP_ADMIN);

        writer.write("aa", CONTEXT);
        writer.write("bb", CONTEXT);
        writer.write("cc", CONTEXT);
        writer.flush(false);

        assertThat(service.appends).hasSize(2);
        assertThat(service.appends.get(0).offset).isEqualTo(0);
        assertThat(rowsOf(service.appends.get(0).rows)).containsExactly("aa", "bb");
        assertThat(service.appends.get(1).offset).isEqualTo(2);
        assertThat(rowsOf(service.appends.get(1).rows)).containsExactly("cc");
        assertThat(onlyCommittable(writer.prepareCommit()).getFlushOffset()).isEqualTo(2);
    }

    @Test
    void routesSerializationFailuresWithoutCreatingAStream() throws Exception {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        RecordingHandler handler = new RecordingHandler();
        BigQueryBufferedStreamWriter<String> writer =
                writer(
                        config(new StringSerializer(), handler, null),
                        fastOptions(3),
                        service,
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN);

        writer.write("poison1", CONTEXT);
        writer.flush(false);

        assertThat(handler.rows).hasSize(1);
        assertThat(handler.rows.get(0).getErrorMessage()).contains("Failed to serialize");
        assertThat(service.createdStreams).isEmpty();
        assertThat(writer.prepareCommit()).isEmpty();
    }

    @Test
    void routesOversizedRowsWithoutAppending() throws Exception {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        RecordingHandler handler = new RecordingHandler();
        BigQueryProtoSerializationSchema<String> oversized =
                new StringSerializer() {
                    private static final long serialVersionUID = 1L;

                    @Override
                    public ByteString serialize(String element) {
                        return ByteString.copyFrom(
                                new byte[BigQueryDefaultStreamWriter.MAX_ROW_BYTES + 1]);
                    }
                };
        BigQueryBufferedStreamWriter<String> writer =
                writer(
                        config(oversized, handler, null),
                        fastOptions(3),
                        service,
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN);

        writer.write("big", CONTEXT);
        writer.flush(false);

        assertThat(handler.rows).hasSize(1);
        assertThat(handler.rows.get(0).getErrorMessage()).contains("per-row limit");
        assertThat(service.createdStreams).isEmpty();
    }

    @Test
    void createsTheTableOnNotFoundUnderCreateIfNeeded() throws Exception {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        service.createFailures.add(
                ApiExceptionFactory.createException(
                        null, GrpcStatusCode.of(Status.Code.NOT_FOUND), false));
        List<TableDestination> created = new ArrayList<>();
        TableAdmin admin =
                new BigQueryDefaultStreamWriterTest.NoopTableAdmin() {
                    @Override
                    public void create(
                            TableDestination destination,
                            TableSchema schema,
                            TableCreateOptions options) {
                        created.add(destination);
                    }
                };
        BigQueryBufferedStreamWriter<String> writer =
                writer(config(), fastOptions(3), service, admin);

        writer.write("a", CONTEXT);
        writer.flush(false);

        assertThat(created).containsExactly(DESTINATION);
        assertThat(service.createdStreams).hasSize(1);
        assertThat(onlyCommittable(writer.prepareCommit()).getFlushOffset()).isEqualTo(0);
    }

    @Test
    void failsOnNotFoundUnderCreateNever() {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        service.createFailures.add(
                ApiExceptionFactory.createException(
                        null, GrpcStatusCode.of(Status.Code.NOT_FOUND), false));
        BigQueryBufferedStreamWriter<String> writer =
                writer(
                        config(new StringSerializer(), null, CreateDisposition.CREATE_NEVER),
                        fastOptions(3),
                        service,
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN);

        assertThatThrownBy(
                        () -> {
                            writer.write("a", CONTEXT);
                            writer.flush(false);
                        })
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to create a BigQuery buffered stream");
    }

    @Test
    void createsTheTableOnTheMaskedPermissionDeniedTheServiceAnswers() throws Exception {
        // NOT_FOUND is the emulator's answer. CreateWriteStream against a table that is not there
        // answers PERMISSION_DENIED on the real service, so without the wide verdict auto-creation
        // on this path would fire nowhere but the emulator.
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        service.createFailures.add(maskedAsPermissionDenied("TABLES_GET"));
        List<TableDestination> created = new ArrayList<>();
        BigQueryBufferedStreamWriter<String> writer =
                writer(config(), fastOptions(3), service, recordingAdmin(created));

        writer.write("a", CONTEXT);
        writer.flush(false);

        assertThat(created).containsExactly(DESTINATION);
        assertThat(service.createdStreams).hasSize(1);
        // As in the NOT_FOUND twin: the recovered stream must still carry the pending batch.
        assertThat(onlyCommittable(writer.prepareCommit()).getFlushOffset()).isEqualTo(0);
    }

    @Test
    void waitsOutTheSameMaskingWhileTheCreatedTablePropagates() throws Exception {
        // The propagation window right after creation masks the same way, naming a different
        // permission. createStream's post-creation clause has to take the wide verdict too, or the
        // writer creates the table and then fails on the very next CreateWriteStream.
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        service.createFailures.add(maskedAsPermissionDenied("TABLES_GET"));
        service.createFailures.add(maskedAsPermissionDenied("TABLES_UPDATE_DATA"));
        List<TableDestination> created = new ArrayList<>();
        BigQueryBufferedStreamWriter<String> writer =
                writer(config(), fastOptions(3), service, recordingAdmin(created));

        writer.write("a", CONTEXT);
        writer.flush(false);

        // Created once — the guard holds across the retry — and the third attempt opened a stream.
        assertThat(created).containsExactly(DESTINATION);
        assertThat(service.createdStreams).hasSize(1);
        assertThat(onlyCommittable(writer.prepareCommit()).getFlushOffset()).isEqualTo(0);
    }

    @Test
    void failsOnTheMaskedPermissionDeniedUnderCreateNever() {
        // The disposition is what authorises creation; the wider verdict must not slip past it.
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        service.createFailures.add(maskedAsPermissionDenied("TABLES_GET"));
        List<TableDestination> created = new ArrayList<>();
        BigQueryBufferedStreamWriter<String> writer =
                writer(
                        config(new StringSerializer(), null, CreateDisposition.CREATE_NEVER),
                        fastOptions(3),
                        service,
                        recordingAdmin(created));

        assertThatThrownBy(
                        () -> {
                            writer.write("a", CONTEXT);
                            writer.flush(false);
                        })
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to create a BigQuery buffered stream");
        assertThat(created).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(
            value = CreateDisposition.class,
            names = {"CREATE_NEVER", "CREATE_IF_NEEDED"})
    void aMaskedDenialAtAConfiguredStorageEndpointNamesTheEndpoint(CreateDisposition disposition) {
        // Under CREATE_IF_NEEDED the measured case: masked on every attempt, a creation the REST
        // API answers with a conflict (which the table admin takes for success), the budget spent.
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        for (int i = 0; i < 3; i++) {
            service.createFailures.add(maskedAsPermissionDenied("TABLES_UPDATE_DATA"));
        }
        BigQuerySinkConfig<String> config =
                ((BigQueryDefaultStreamSink<String>)
                                BigQuerySink.<String>builder()
                                        .table(DESTINATION)
                                        .serializer(new StringSerializer())
                                        .createDisposition(disposition)
                                        .endpoint("bigquerystorage.us-east1.rep.googleapis.com")
                                        .restEndpoint("bigquery.us-central1.rep.googleapis.com")
                                        .build())
                        .getConfig();
        BigQueryBufferedStreamWriter<String> writer =
                writer(config, fastOptions(3), service, recordingAdmin(new ArrayList<>()));

        assertThatThrownBy(
                        () -> {
                            writer.write("a", CONTEXT);
                            writer.flush(false);
                        })
                .isInstanceOf(IOException.class)
                .hasMessageContaining(
                        disposition == CreateDisposition.CREATE_IF_NEEDED
                                ? "after a table-creation attempt, the retry budget is exhausted"
                                : "Failed to create a BigQuery buffered stream")
                .hasMessageContaining(
                        "check the configured Storage API endpoint"
                                + " bigquerystorage.us-east1.rep.googleapis.com:443");
    }

    /** The failure real BigQuery masks a missing table behind, naming the given permission. */
    private static StatusRuntimeException maskedAsPermissionDenied(String permission) {
        return new StatusRuntimeException(
                Status.PERMISSION_DENIED.withDescription(
                        "Permission '"
                                + permission
                                + "' denied on resource"
                                + " 'projects/p/datasets/d/tables/t' (or it may not exist)."));
    }

    private static TableAdmin recordingAdmin(List<TableDestination> created) {
        return recordingAdmin(created, new ArrayDeque<>());
    }

    /**
     * A recording admin whose creations fail off {@code failures}, one entry per attempt, and
     * succeed once it runs out.
     */
    private static TableAdmin recordingAdmin(
            List<TableDestination> created, Deque<IOException> failures) {
        return new BigQueryDefaultStreamWriterTest.NoopTableAdmin() {
            @Override
            public void create(
                    TableDestination destination, TableSchema schema, TableCreateOptions options)
                    throws IOException {
                created.add(destination);
                IOException failure = failures.poll();
                if (failure != null) {
                    throw failure;
                }
            }
        };
    }

    // ------------------------------------------------------------------
    // A lost creation race (#383)
    // ------------------------------------------------------------------

    @Test
    void closeNeverFinalizesTheStream() throws Exception {
        // BigQuery rejects FlushRows on a finalized stream, and in batch execution (and after a
        // crash) committables are committed after the writer closed — the stream must stay open.
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        BigQueryBufferedStreamWriter<String> writer =
                writer(
                        config(),
                        fastOptions(3),
                        service,
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN);

        writer.write("a", CONTEXT);
        writer.flush(false);
        writer.prepareCommit();
        writer.close();

        assertThat(service.closed).isTrue();
        // The committable emitted before close must still be flushable.
        assertThat(service.flushRows(service.createdStreams.get(0), 0)).isEqualTo(0);
    }

    @Test
    void emitsNothingWhenEveryRowWasDropped() throws Exception {
        // All rows routed to the handler: no stream progress, no committable with offset -1.
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        RecordingHandler handler = new RecordingHandler();
        BigQueryBufferedStreamWriter<String> writer =
                writer(
                        config(new StringSerializer(), handler, null),
                        fastOptions(3),
                        service,
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN);

        writer.write("poison1", CONTEXT);
        writer.write("poison2", CONTEXT);
        writer.flush(false);

        assertThat(handler.rows).hasSize(2);
        assertThat(writer.prepareCommit()).isEmpty();
        assertThat(writer.snapshotState(1)).isEmpty();
    }

    @Test
    void statelessRestoreBehavesLikeAFreshWriter() throws Exception {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        BigQueryBufferedStreamWriter<String> writer =
                new BigQueryBufferedStreamWriter<>(
                        config(),
                        fastOptions(3),
                        service.asFactory(),
                        BigQueryDefaultStreamWriterTest.NOOP_ADMIN,
                        TestSinkWriterMetricGroup.create(),
                        0,
                        Collections.emptyList());

        writer.write("a", CONTEXT);
        writer.flush(false);

        assertThat(service.createdStreams).hasSize(1);
        assertThat(onlyCommittable(writer.prepareCommit()).getFlushOffset()).isEqualTo(0);
    }

    /**
     * The SPI takes the options so the SDK {@code retry*} knobs reach the appenders. A service
     * built with anything other than the writer's own options — defaults, say — would drop them
     * silently, since the appender is the only thing that reads them.
     */
    @Test
    void theWriterBuildsItsServiceWithItsOwnOptions() throws Exception {
        FakeBufferedStreamService service = new FakeBufferedStreamService();
        BufferedStreamOptions options =
                BufferedStreamOptions.builder()
                        .recoveryInitialBackoff(Duration.ofMillis(1))
                        .recoveryMaxBackoff(Duration.ofMillis(1))
                        .retryMaxAttempts(9)
                        .build();
        BigQueryBufferedStreamWriter<String> writer =
                writer(config(), options, service, BigQueryDefaultStreamWriterTest.NOOP_ADMIN);

        writer.write("row-1", CONTEXT);
        writer.flush(false);

        assertThat(service.createdWith).isSameAs(options);
        writer.close();
    }
}
