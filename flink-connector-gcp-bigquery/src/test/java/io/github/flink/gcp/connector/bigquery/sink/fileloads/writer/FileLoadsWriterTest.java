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

package io.github.flink.gcp.connector.bigquery.sink.fileloads.writer;

import org.apache.flink.api.common.operators.ProcessingTimeService;
import org.apache.flink.api.connector.sink2.SinkWriter;

import com.google.cloud.bigquery.storage.v1.BQTableSchemaToProtoDescriptor;
import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySink;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySinkConfig;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.UnroutableRecord;
import io.github.flink.gcp.connector.bigquery.sink.WriteMethod;
import io.github.flink.gcp.connector.bigquery.sink.failure.BigQueryFailure;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.AvroCompression;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.BigQueryFileLoadsSink;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsCommittable;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsOptions;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.ParquetCompression;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.StagingFormat;
import io.github.flink.gcp.connector.bigquery.sink.serializer.AdditionalField;
import io.github.flink.gcp.connector.bigquery.sink.serializer.AdditionalFieldNullPolicy;
import io.github.flink.gcp.connector.bigquery.sink.serializer.AdditionalFieldType;
import io.github.flink.gcp.connector.bigquery.sink.serializer.AdditionalFields;
import io.github.flink.gcp.connector.bigquery.sink.serializer.BigQueryProtoSerializationSchema;
import io.github.flink.gcp.connector.bigquery.sink.serializer.ProtoRowMessageProvider;
import io.github.flink.gcp.connector.bigquery.sink.serializer.SchemaAdvancingSerializer;
import io.github.flink.gcp.connector.bigquery.sink.serializer.SchemaDerivationException;
import io.github.flink.gcp.connector.testutils.LogCapture;
import io.github.flink.gcp.connector.testutils.TestContexts;
import io.github.flink.gcp.connector.testutils.TestSinkWriterMetricGroup;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.SeekableByteArrayInput;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.DelegatingSeekableInputStream;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.SeekableInputStream;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/** Tests for {@link FileLoadsWriter}, staging into an {@link InMemoryStagingStorage}. */
class FileLoadsWriterTest {

    private static final TableSchema SCHEMA =
            TableSchema.newBuilder()
                    .addFields(
                            TableFieldSchema.newBuilder()
                                    .setName("name")
                                    .setType(TableFieldSchema.Type.STRING)
                                    .setMode(TableFieldSchema.Mode.REQUIRED))
                    .addFields(
                            TableFieldSchema.newBuilder()
                                    .setName("value")
                                    .setType(TableFieldSchema.Type.INT64)
                                    .setMode(TableFieldSchema.Mode.NULLABLE))
                    // A column whose Avro conversion can fail on the value, which INT64 and STRING
                    // cannot: the writer routes those failures differently from parse failures.
                    .addFields(
                            TableFieldSchema.newBuilder()
                                    .setName("amount")
                                    .setType(TableFieldSchema.Type.NUMERIC)
                                    .setMode(TableFieldSchema.Mode.NULLABLE))
                    .build();

    /** The same shape plus a REPEATED column, whose Parquet encoding is the silent failure. */
    private static final TableSchema SCHEMA_WITH_REPEATED =
            SCHEMA.toBuilder()
                    .addFields(
                            TableFieldSchema.newBuilder()
                                    .setName("tags")
                                    .setType(TableFieldSchema.Type.STRING)
                                    .setMode(TableFieldSchema.Mode.REPEATED))
                    .build();

    /** The same shape plus a JSON column, which a Parquet load job refuses outright. */
    private static final TableSchema SCHEMA_WITH_JSON =
            SCHEMA.toBuilder()
                    .addFields(
                            TableFieldSchema.newBuilder()
                                    .setName("doc")
                                    .setType(TableFieldSchema.Type.JSON)
                                    .setMode(TableFieldSchema.Mode.NULLABLE))
                    .build();

    private static final SinkWriter.Context CONTEXT = TestContexts.NO_OP;

    /** A record routed to a table, optionally failing serialization or producing bad bytes. */
    static final class TestRow {
        private final String table;
        private final String name;
        private final Long value;
        private final boolean failSerialization;
        private final boolean produceGarbageBytes;

        TestRow(String table, String name, Long value) {
            this(table, name, value, false, false);
        }

        TestRow(
                String table,
                String name,
                Long value,
                boolean failSerialization,
                boolean produceGarbageBytes) {
            this.table = table;
            this.name = name;
            this.value = value;
            this.failSerialization = failSerialization;
            this.produceGarbageBytes = produceGarbageBytes;
        }
    }

    /** Serializes {@link TestRow}s into the wire form of the schema-derived descriptor. */
    private static final class TestRowSerializer extends BigQueryProtoSerializationSchema<TestRow> {
        private static final long serialVersionUID = 1L;

        private final TableSchema schema;
        private transient Descriptors.Descriptor descriptor;
        private int invocations;

        TestRowSerializer(TableSchema schema) {
            this.schema = schema;
        }

        @Override
        public TableSchema getTableSchema(TableDestination destination) {
            return schema;
        }

        @Override
        public Descriptors.Descriptor getDescriptor(TableDestination destination) {
            return descriptor();
        }

        private Descriptors.Descriptor descriptor() {
            if (descriptor == null) {
                try {
                    descriptor =
                            BQTableSchemaToProtoDescriptor.convertBQTableSchemaToProtoDescriptor(
                                    schema);
                } catch (Descriptors.DescriptorValidationException e) {
                    throw new IllegalStateException(e);
                }
            }
            return descriptor;
        }

        @Override
        public ByteString serialize(TestRow element) throws IOException {
            invocations++;
            if (element.failSerialization) {
                throw new IOException("boom");
            }
            if ("runtime-boom".equals(element.name)) {
                throw new IllegalStateException("unchecked boom");
            }
            if ("skip-me".equals(element.name)) {
                return null;
            }
            if ("truncated".equals(element.name)) {
                // Field 1 declares five bytes and carries one: not a well-formed encoding.
                return ByteString.copyFrom(new byte[] {0x0A, 0x05, 0x61});
            }
            if (element.produceGarbageBytes) {
                // Missing the REQUIRED name field; parsing rejects it.
                return ByteString.EMPTY;
            }
            DynamicMessage.Builder row = DynamicMessage.newBuilder(descriptor());
            row.setField(descriptor().findFieldByName("name"), element.name);
            if (element.value != null) {
                row.setField(descriptor().findFieldByName("value"), element.value);
            }
            if ("unconvertible".equals(element.name)) {
                // A NUMERIC too wide for the column's decimal precision: the row parses, and then
                // fails on the value — the writer's other row-level failure path.
                Descriptors.FieldDescriptor amount = descriptor().findFieldByName("amount");
                byte[] huge = new byte[32];
                Arrays.fill(huge, (byte) 0x7F);
                row.setField(
                        amount,
                        amount.getJavaType() == Descriptors.FieldDescriptor.JavaType.STRING
                                ? new BigInteger(huge).toString()
                                : ByteString.copyFrom(huge));
            }
            return row.build().toByteString();
        }
    }

    /**
     * Hands over the message {@link TestRowSerializer} would encode; encoding it through {@link
     * #serialize} is a test failure.
     */
    private static final class MessageTestRowSerializer
            extends BigQueryProtoSerializationSchema<TestRow>
            implements ProtoRowMessageProvider<TestRow> {
        private static final long serialVersionUID = 1L;

        private final TestRowSerializer rows;

        MessageTestRowSerializer(TableSchema schema) {
            this.rows = new TestRowSerializer(schema);
        }

        @Override
        public TableSchema getTableSchema(TableDestination destination) {
            return rows.getTableSchema(destination);
        }

        @Override
        public Descriptors.Descriptor getDescriptor(TableDestination destination) {
            return rows.getDescriptor(destination);
        }

        @Override
        public ByteString serialize(TestRow element) {
            throw new AssertionError("the message must be handed over, not encoded");
        }

        @Override
        public Message serializeToMessage(TestRow element) throws IOException {
            ByteString bytes = rows.serialize(element);
            return bytes == null ? null : DynamicMessage.parseFrom(rows.descriptor(), bytes);
        }
    }

    /**
     * Hands over a row of 2,048 references to one 1 MiB {@code ByteString}: past 2 GiB encoded, in
     * 1 MiB of memory.
     */
    private static final class AliasedHugeRowSerializer
            extends BigQueryProtoSerializationSchema<TestRow>
            implements ProtoRowMessageProvider<TestRow> {
        private static final long serialVersionUID = 1L;

        private static final TableSchema BLOBS =
                TableSchema.newBuilder()
                        .addFields(
                                TableFieldSchema.newBuilder()
                                        .setName("blobs")
                                        .setType(TableFieldSchema.Type.BYTES)
                                        .setMode(TableFieldSchema.Mode.REPEATED))
                        .build();

        private final TestRowSerializer rows = new TestRowSerializer(BLOBS);

        @Override
        public TableSchema getTableSchema(TableDestination destination) {
            return BLOBS;
        }

        @Override
        public Descriptors.Descriptor getDescriptor(TableDestination destination) {
            return rows.descriptor();
        }

        @Override
        public ByteString serialize(TestRow element) {
            throw new AssertionError("the message must be handed over, not encoded");
        }

        @Override
        public Message serializeToMessage(TestRow element) {
            Descriptors.FieldDescriptor blobs = rows.descriptor().findFieldByName("blobs");
            ByteString mebibyte = ByteString.copyFrom(new byte[1 << 20]);
            DynamicMessage.Builder row = DynamicMessage.newBuilder(rows.descriptor());
            for (int i = 0; i < 2048; i++) {
                row.addRepeatedField(blobs, mebibyte);
            }
            return row.build();
        }
    }

    /** Collects failed rows instead of failing the job. */
    static final class CollectingHandler implements FailureHandler<BigQueryFailure> {
        private static final long serialVersionUID = 1L;

        private final List<BigQueryFailure> rows = new ArrayList<>();

        /** "handle"/"flush" in invocation order, pinning that flush follows the routed rows. */
        private final List<String> events = new ArrayList<>();

        private boolean closed;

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

    private static final class CloseFailingHandler implements FailureHandler<BigQueryFailure> {
        private static final long serialVersionUID = 1L;

        private final Error closeFailure;

        private CloseFailingHandler(Error closeFailure) {
            this.closeFailure = closeFailure;
        }

        @Override
        public void handle(BigQueryFailure row) {}

        @Override
        public void close() {
            throw closeFailure;
        }
    }

    static BigQuerySinkConfig<TestRow> config(FailureHandler<BigQueryFailure> handler) {
        return config(handler, SCHEMA);
    }

    static BigQuerySinkConfig<TestRow> config(
            FailureHandler<BigQueryFailure> handler, TableSchema schema) {
        return config(handler, schema, null);
    }

    static BigQuerySinkConfig<TestRow> config(
            FailureHandler<BigQueryFailure> handler,
            TableSchema schema,
            AdditionalFields<TestRow> additionalFields) {
        return config(handler, new TestRowSerializer(schema), additionalFields);
    }

    private static BigQuerySinkConfig<TestRow> config(
            FailureHandler<BigQueryFailure> handler,
            BigQueryProtoSerializationSchema<TestRow> serializer,
            AdditionalFields<TestRow> additionalFields) {
        var builder =
                BigQuerySink.<TestRow>builder()
                        .writeMethod(WriteMethod.FILE_LOADS)
                        .destinationResolver(
                                (element, context) -> TableDestination.of("p", "d", element.table))
                        .serializer(serializer)
                        .failureHandler(handler)
                        .fileLoadsOptions(
                                FileLoadsOptions.builder()
                                        .stagingPath("gs://bucket/prefix")
                                        .build());
        if (additionalFields != null) {
            builder.additionalFields(additionalFields);
        }
        BigQueryFileLoadsSink<TestRow> sink = (BigQueryFileLoadsSink<TestRow>) builder.build();
        return sink.getConfig();
    }

    /** Options that keep every upload and finalization on the task thread. */
    private static FileLoadsOptions.Builder taskThreadOptions() {
        return FileLoadsOptions.builder()
                .stagingPath("gs://bucket/prefix")
                .backgroundStagingUploadEnabled(false);
    }

    private static FileLoadsWriter<TestRow> writer(
            BigQuerySinkConfig<TestRow> config, StagingStorage storage, FileLoadsOptions options) {
        return writer(
                config,
                storage,
                options,
                new ManualProcessingTimeService(),
                TestSinkWriterMetricGroup.create());
    }

    private static FileLoadsWriter<TestRow> writer(
            BigQuerySinkConfig<TestRow> config,
            StagingStorage storage,
            FileLoadsOptions options,
            ProcessingTimeService timers,
            TestSinkWriterMetricGroup metrics) {
        return new FileLoadsWriter<>(
                config,
                options,
                storage,
                metrics,
                "0123456789abcdef0123456789abcdef",
                3,
                1,
                timers);
    }

    private static FileLoadsWriter<TestRow> writer(
            BigQuerySinkConfig<TestRow> config, StagingStorage storage, long maxStagingFileBytes) {
        return new FileLoadsWriter<>(
                config,
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket/prefix")
                        .maxStagingFileBytes(maxStagingFileBytes)
                        .build(),
                storage,
                TestSinkWriterMetricGroup.create(),
                "0123456789abcdef0123456789abcdef",
                3,
                1,
                new ManualProcessingTimeService());
    }

    private static List<GenericRecord> readAvro(byte[] bytes) throws IOException {
        List<GenericRecord> records = new ArrayList<>();
        try (DataFileReader<GenericRecord> reader =
                new DataFileReader<>(
                        new SeekableByteArrayInput(bytes), new GenericDatumReader<>())) {
            reader.forEach(records::add);
        }
        return records;
    }

    @Test
    void rejectsAMissingProcessingTimeService() {
        assertThatThrownBy(
                        () ->
                                new FileLoadsWriter<>(
                                        config(FailureHandler.failJob()),
                                        FileLoadsOptions.builder()
                                                .stagingPath("gs://bucket/prefix")
                                                .build(),
                                        new InMemoryStagingStorage(),
                                        TestSinkWriterMetricGroup.create(),
                                        "0123456789abcdef0123456789abcdef",
                                        3,
                                        1,
                                        null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("timerService");
    }

    @Test
    void routesAnExplicitResolutionFailureWithoutOpeningAStagingFile() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        CollectingHandler handler = new CollectingHandler();
        TestRowSerializer serializer = new TestRowSerializer(SCHEMA);
        UnroutableRecord unroutable =
                UnroutableRecord.of(ByteString.copyFromUtf8("original"), "unknown tenant");
        BigQuerySinkConfig<TestRow> config =
                ((BigQueryFileLoadsSink<TestRow>)
                                BigQuerySink.<TestRow>builder()
                                        .writeMethod(WriteMethod.FILE_LOADS)
                                        .destinationResolver((element, context) -> unroutable)
                                        .serializer(serializer)
                                        .failureHandler(handler)
                                        .fileLoadsOptions(
                                                FileLoadsOptions.builder()
                                                        .stagingPath("gs://bucket/prefix")
                                                        .build())
                                        .build())
                        .getConfig();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        FileLoadsWriter<TestRow> writer =
                new FileLoadsWriter<>(
                        config,
                        FileLoadsOptions.builder().stagingPath("gs://bucket/prefix").build(),
                        storage,
                        metrics,
                        "0123456789abcdef0123456789abcdef",
                        3,
                        1,
                        new ManualProcessingTimeService());

        writer.write(new TestRow("ignored", "record", 1L), CONTEXT);

        assertThat(handler.rows).containsExactly(unroutable);
        assertThat(serializer.invocations).isZero();
        assertThat(writer.prepareCommit()).isEmpty();
        assertThat(storage.getObjects()).isEmpty();
        assertThat(metrics.counterValue("numRecordsSendErrors")).isEqualTo(1);
        assertThat(metrics.hasMetric("destination", "unresolved", "sendErrors")).isFalse();
    }

    @Test
    void explicitResolutionFailureFailsBeforeOpeningAStagingFileUnderTheDefaultPolicy()
            throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        TestRowSerializer serializer = new TestRowSerializer(SCHEMA);
        UnroutableRecord unroutable =
                UnroutableRecord.of(ByteString.copyFromUtf8("original"), "unknown tenant");
        BigQuerySinkConfig<TestRow> config =
                ((BigQueryFileLoadsSink<TestRow>)
                                BigQuerySink.<TestRow>builder()
                                        .writeMethod(WriteMethod.FILE_LOADS)
                                        .destinationResolver((element, context) -> unroutable)
                                        .serializer(serializer)
                                        .fileLoadsOptions(
                                                FileLoadsOptions.builder()
                                                        .stagingPath("gs://bucket/prefix")
                                                        .build())
                                        .build())
                        .getConfig();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        FileLoadsWriter<TestRow> writer =
                new FileLoadsWriter<>(
                        config,
                        FileLoadsOptions.builder().stagingPath("gs://bucket/prefix").build(),
                        storage,
                        metrics,
                        "0123456789abcdef0123456789abcdef",
                        3,
                        1,
                        new ManualProcessingTimeService());

        assertThatThrownBy(() -> writer.write(new TestRow("ignored", "record", 1L), CONTEXT))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("destination unresolved")
                .hasMessageContaining("unknown tenant");
        assertThat(serializer.invocations).isZero();
        assertThat(writer.prepareCommit()).isEmpty();
        assertThat(storage.getObjects()).isEmpty();
        assertThat(metrics.counterValue("numRecordsSendErrors")).isEqualTo(1);
        assertThat(metrics.hasMetric("destination", "unresolved", "sendErrors")).isFalse();
    }

    @Test
    void treatsANullResolutionAsFatalBeforeTheFailurePolicy() {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        CollectingHandler handler = new CollectingHandler();
        TestRowSerializer serializer = new TestRowSerializer(SCHEMA);
        BigQuerySinkConfig<TestRow> config =
                ((BigQueryFileLoadsSink<TestRow>)
                                BigQuerySink.<TestRow>builder()
                                        .writeMethod(WriteMethod.FILE_LOADS)
                                        .destinationResolver((element, context) -> null)
                                        .serializer(serializer)
                                        .failureHandler(handler)
                                        .fileLoadsOptions(
                                                FileLoadsOptions.builder()
                                                        .stagingPath("gs://bucket/prefix")
                                                        .build())
                                        .build())
                        .getConfig();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        FileLoadsWriter<TestRow> writer =
                new FileLoadsWriter<>(
                        config,
                        FileLoadsOptions.builder().stagingPath("gs://bucket/prefix").build(),
                        storage,
                        metrics,
                        "0123456789abcdef0123456789abcdef",
                        3,
                        1,
                        new ManualProcessingTimeService());

        assertThatThrownBy(() -> writer.write(new TestRow("ignored", "record", 1L), CONTEXT))
                .isInstanceOf(IOException.class)
                .hasMessage("The destination resolver returned null for a record.");
        assertThat(handler.rows).isEmpty();
        assertThat(serializer.invocations).isZero();
        assertThat(storage.getObjects()).isEmpty();
        assertThat(metrics.counterValue("numRecordsSendErrors")).isZero();
    }

    @Test
    void keepsUnexpectedResolverExceptionsFatal() {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        CollectingHandler handler = new CollectingHandler();
        TestRowSerializer serializer = new TestRowSerializer(SCHEMA);
        BigQuerySinkConfig<TestRow> config =
                ((BigQueryFileLoadsSink<TestRow>)
                                BigQuerySink.<TestRow>builder()
                                        .writeMethod(WriteMethod.FILE_LOADS)
                                        .destinationResolver(
                                                (element, context) -> {
                                                    throw new IllegalStateException("resolver bug");
                                                })
                                        .serializer(serializer)
                                        .failureHandler(handler)
                                        .fileLoadsOptions(
                                                FileLoadsOptions.builder()
                                                        .stagingPath("gs://bucket/prefix")
                                                        .build())
                                        .build())
                        .getConfig();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        FileLoadsWriter<TestRow> writer =
                new FileLoadsWriter<>(
                        config,
                        FileLoadsOptions.builder().stagingPath("gs://bucket/prefix").build(),
                        storage,
                        metrics,
                        "0123456789abcdef0123456789abcdef",
                        3,
                        1,
                        new ManualProcessingTimeService());

        assertThatThrownBy(() -> writer.write(new TestRow("ignored", "record", 1L), CONTEXT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("resolver bug");
        assertThat(handler.rows).isEmpty();
        assertThat(serializer.invocations).isZero();
        assertThat(storage.getObjects()).isEmpty();
        assertThat(metrics.counterValue("numRecordsSendErrors")).isZero();
    }

    @Test
    void twoRunsOfOneSubtaskStageUnderDifferentWholeUuids() throws Exception {
        // A commit names its temporary tables from its staged URIs, and a redeploy without state
        // under a fixed job id repeats the job id, subtask and attempt, so the random segment alone
        // tells two runs' files apart; it is a whole UUID, not a 32-bit prefix of one (#2289).
        List<String> uris = new ArrayList<>();
        for (int run = 0; run < 2; run++) {
            FileLoadsWriter<TestRow> writer =
                    writer(
                            config(FailureHandler.failJob()),
                            new InMemoryStagingStorage(),
                            taskThreadOptions().build());
            writer.write(new TestRow("t1", "a", 1L), CONTEXT);
            uris.add(writer.prepareCommit().iterator().next().getUri());
            writer.close();
        }

        assertThat(uris)
                .allSatisfy(uri -> assertThat(uri).matches(".*/\\d+-\\d+-[0-9a-f]{32}-0\\.avro"));
        assertThat(uris.get(0)).isNotEqualTo(uris.get(1));
    }

    @Test
    void everyCommittableCarriesItsRunsJobProjectLoadJobBudgetAndTemporaryDataset()
            throws Exception {
        // One option set per way a file finishes, since each records its committable from a
        // different place: a checkpoint's serial close after the uploader is drained, an eviction
        // collected from the background uploader, a close on the task thread, and the concurrent
        // checkpoint finalizer. The commit looks for previous attempts' jobs in this project, so a
        // committable missing it would be looked for wherever the restored job is configured.
        BigQuerySinkConfig<TestRow> config =
                ((BigQueryFileLoadsSink<TestRow>)
                                BigQuerySink.<TestRow>builder()
                                        .writeMethod(WriteMethod.FILE_LOADS)
                                        .destinationResolver(
                                                (element, context) ->
                                                        TableDestination.of(
                                                                "p",
                                                                // t2 lives in another dataset.
                                                                element.table.equals("t2")
                                                                        ? "e"
                                                                        : "d",
                                                                element.table))
                                        .serializer(new TestRowSerializer(SCHEMA))
                                        .parentProject("jobs-project")
                                        .fileLoadsOptions(
                                                FileLoadsOptions.builder()
                                                        .stagingPath("gs://bucket/prefix")
                                                        .build())
                                        .build())
                        .getConfig();
        Map<String, FileLoadsOptions> finishPaths = new LinkedHashMap<>();
        long budget = 4L << 30;
        finishPaths.put(
                "checkpoint close after the uploader drains",
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket/prefix")
                        .maxLoadJobBytes(budget)
                        .build());
        finishPaths.put(
                "eviction collected from the uploader",
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket/prefix")
                        .maxOpenDestinations(1)
                        .maxLoadJobBytes(budget)
                        .build());
        finishPaths.put(
                "close on the task thread", taskThreadOptions().maxLoadJobBytes(budget).build());
        finishPaths.put(
                "concurrent checkpoint finalizer",
                taskThreadOptions()
                        .maxConcurrentCheckpointFinalizations(2)
                        .maxLoadJobBytes(budget)
                        .build());
        for (Map.Entry<String, FileLoadsOptions> path : finishPaths.entrySet()) {
            FileLoadsWriter<TestRow> writer =
                    writer(config, new InMemoryStagingStorage(), path.getValue());
            writer.write(new TestRow("t1", "a", 1L), CONTEXT);
            writer.write(new TestRow("t2", "b", 2L), CONTEXT);
            Collection<FileLoadsCommittable> committables = writer.prepareCommit();
            writer.close();

            assertThat(committables)
                    .as(path.getKey())
                    .hasSize(2)
                    .allSatisfy(
                            committable -> {
                                assertThat(committable.getJobProject())
                                        .as(path.getKey())
                                        .isEqualTo("jobs-project");
                                assertThat(committable.getMaxLoadJobBytes())
                                        .as(path.getKey())
                                        .isEqualTo(budget);
                                // No tempDataset configured: each destination's own dataset.
                                assertThat(committable.getRecordedTempDataset())
                                        .as(path.getKey())
                                        .isEqualTo(committable.getDestination().getDataset());
                            });
            assertThat(committables)
                    .as(path.getKey())
                    .extracting(FileLoadsCommittable::getRecordedTempDataset)
                    .containsExactlyInAnyOrder("d", "e");
        }

        FileLoadsWriter<TestRow> unconfigured =
                writer(
                        config(FailureHandler.failJob()),
                        new InMemoryStagingStorage(),
                        taskThreadOptions().build());
        unconfigured.write(new TestRow("t1", "a", 1L), CONTEXT);
        Collection<FileLoadsCommittable> committables = unconfigured.prepareCommit();
        unconfigured.close();
        assertThat(committables).singleElement().returns(null, FileLoadsCommittable::getJobProject);

        FileLoadsWriter<TestRow> scratch =
                writer(
                        config(FailureHandler.failJob()),
                        new InMemoryStagingStorage(),
                        taskThreadOptions().tempDataset("scratch").build());
        scratch.write(new TestRow("t1", "a", 1L), CONTEXT);
        Collection<FileLoadsCommittable> scratchCommittables = scratch.prepareCommit();
        scratch.close();
        // A restored commit names its temporary tables in the dataset this run resolved (#2289).
        assertThat(scratchCommittables)
                .singleElement()
                .returns("scratch", FileLoadsCommittable::getRecordedTempDataset);
    }

    @Test
    void stagesParquetWhenTheFormatSelectsIt() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        parquetOptions(ParquetCompression.ZSTD));

        writer.write(new TestRow("t", "a", 1L), CONTEXT);
        writer.write(new TestRow("t", "b", 2L), CONTEXT);
        FileLoadsCommittable committable = writer.prepareCommit().iterator().next();
        writer.close();

        assertThat(committable.getFormat()).isEqualTo(StagingFormat.PARQUET);
        assertThat(committable.getUri()).endsWith(".parquet");
        assertThat(committable.getRowCount()).isEqualTo(2);
        // The container's own magic at both ends. Asserting the committable alone would pass on a
        // writer that stamped PARQUET and wrote an Avro file; the load job would then fail on the
        // service, which is the slowest possible place to find out.
        byte[] staged = storage.getObjects().get(committable.getUri());
        assertThat(new String(staged, 0, 4, StandardCharsets.US_ASCII)).isEqualTo("PAR1");
        assertThat(codecOf(staged)).isEqualTo(CompressionCodecName.ZSTD);
        assertThat(committable.getByteCount()).isEqualTo(staged.length);
    }

    @Test
    void stagesUncompressedParquetWhenTheCodecSelectsIt() throws Exception {
        // The Hadoop-free configuration. It has to be exercised because it takes a different
        // branch through parquet-hadoop's CodecFactory — the one that does not resolve a codec.
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        parquetOptions(ParquetCompression.NONE));

        writer.write(new TestRow("t", "a", 1L), CONTEXT);
        FileLoadsCommittable committable = writer.prepareCommit().iterator().next();
        writer.close();

        assertThat(committable.getFormat()).isEqualTo(StagingFormat.PARQUET);
        // The codec out of the footer, not the magic bytes: every codec writes PAR1, so magic
        // alone would pass on a writer that quietly compressed — which is the difference between
        // needing a Hadoop runtime and not.
        assertThat(codecOf(storage.getObjects().get(committable.getUri())))
                .isEqualTo(CompressionCodecName.UNCOMPRESSED);
    }

    @Test
    void stagesAvroForADestinationWhoseSchemaNamesAJsonColumn() throws Exception {
        // Not a preference: a PARQUET load job is refused whenever the provided schema names a
        // JSON column, whatever the file holds, so a Parquet file here could never be loaded.
        // The fallback is zstandard whatever the Parquet codec says (#2022): avroCompression cannot
        // be set under Parquet, so a NONE Parquet codec must not leak into the Avro file.
        for (ParquetCompression parquet : ParquetCompression.values()) {
            InMemoryStagingStorage storage = new InMemoryStagingStorage();
            FileLoadsWriter<TestRow> writer =
                    new FileLoadsWriter<>(
                            config(FailureHandler.failJob(), SCHEMA_WITH_JSON),
                            parquetOptions(parquet),
                            storage,
                            TestSinkWriterMetricGroup.create(),
                            "0123456789abcdef0123456789abcdef",
                            3,
                            1,
                            new ManualProcessingTimeService());

            writer.write(new TestRow("t", "a", 1L), CONTEXT);
            FileLoadsCommittable committable = writer.prepareCommit().iterator().next();
            writer.close();

            assertThat(committable.getFormat()).as("%s", parquet).isEqualTo(StagingFormat.AVRO);
            assertThat(committable.getUri()).endsWith(".avro");
            try (DataFileReader<GenericRecord> reader =
                    new DataFileReader<>(
                            new SeekableByteArrayInput(
                                    storage.getObjects().get(committable.getUri())),
                            new GenericDatumReader<>())) {
                assertThat(reader.getMetaString("avro.codec"))
                        .as("%s", parquet)
                        .isEqualTo("zstandard");
            }
        }
    }

    @Test
    void jsonFallbackWarningIsBoundedAcrossDestinationReactivation() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> writer =
                new FileLoadsWriter<>(
                        config(FailureHandler.failJob(), SCHEMA_WITH_JSON),
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .stagingFormat(StagingFormat.PARQUET)
                                .parquetCompression(ParquetCompression.ZSTD)
                                .maxOpenDestinations(1)
                                .build(),
                        storage,
                        TestSinkWriterMetricGroup.create(),
                        "0123456789abcdef0123456789abcdef",
                        3,
                        1,
                        new ManualProcessingTimeService());

        try (LogCapture capture = LogCapture.of(FileLoadsWriter.class);
                writer) {
            writer.write(new TestRow("a", "row", 1L), CONTEXT);
            writer.write(new TestRow("b", "row", 2L), CONTEXT);
            writer.write(new TestRow("a", "row", 3L), CONTEXT);

            assertThat(capture.getMessages())
                    .filteredOn(message -> message.contains("later fallback destinations"))
                    .singleElement()
                    .asString()
                    .contains("p.d.a");
        }
    }

    @Test
    void parquetCarriesAThreeLevelListSoRepeatedColumnsSurviveTheLoad() throws Exception {
        // The one silent failure this format has. parquet-avro's legacy default is a two-level
        // list, which BigQuery's enableListInference does not recognise — a REPEATED column then
        // loads as an empty array and the job reports success. Read back rather than assumed.
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> writer =
                new FileLoadsWriter<>(
                        config(FailureHandler.failJob(), SCHEMA_WITH_REPEATED),
                        parquetOptions(ParquetCompression.ZSTD),
                        storage,
                        TestSinkWriterMetricGroup.create(),
                        "0123456789abcdef0123456789abcdef",
                        3,
                        1,
                        new ManualProcessingTimeService());

        writer.write(new TestRow("t", "a", 1L), CONTEXT);
        FileLoadsCommittable committable = writer.prepareCommit().iterator().next();
        writer.close();

        byte[] staged = storage.getObjects().get(committable.getUri());
        try (ParquetFileReader reader = ParquetFileReader.open(new BytesInputFile(staged))) {
            String schema = reader.getFooter().getFileMetaData().getSchema().toString();
            assertThat(schema).contains("group tags (LIST)").contains("repeated group list");
        }
    }

    @Test
    void parquetRollsAtTheThresholdRatherThanRunningToEndOfInput() throws Exception {
        // Parquet buffers a whole row group before anything reaches the stream, so the row-group
        // size has to come from the roll threshold. Left at Parquet's own 128 MiB default the
        // written byte count stays at zero and this produces one file however much is written.
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .stagingFormat(StagingFormat.PARQUET)
                                // Small enough that 20,000 rows flush several row groups,
                                // each of which the writer can roll on.
                                .maxStagingFileBytes(8 * 1024)
                                .build());

        for (int i = 0; i < 20_000; i++) {
            writer.write(new TestRow("t", "row-" + i, (long) i), CONTEXT);
        }
        Collection<FileLoadsCommittable> committables = writer.prepareCommit();
        writer.close();

        assertThat(committables).hasSizeGreaterThan(1);
        assertThat(committables).allSatisfy(c -> assertThat(c.getUri()).endsWith(".parquet"));
    }

    private static CompressionCodecName codecOf(byte[] staged) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(new BytesInputFile(staged))) {
            return reader.getFooter().getBlocks().get(0).getColumns().get(0).getCodec();
        }
    }

    /** Parquet input over a byte array: the read side of the no-filesystem argument. */
    static final class BytesInputFile implements InputFile {

        private final byte[] bytes;

        BytesInputFile(byte[] bytes) {
            this.bytes = bytes;
        }

        @Override
        public long getLength() {
            return bytes.length;
        }

        @Override
        public SeekableInputStream newStream() {
            return new DelegatingSeekableInputStream(new ByteArrayInputStream(bytes)) {
                private long pos;

                @Override
                public long getPos() {
                    return pos;
                }

                @Override
                public void seek(long newPos) throws IOException {
                    getStream().reset();
                    long skipped = getStream().skip(newPos);
                    if (skipped != newPos) {
                        throw new IOException("Short seek: " + skipped + " of " + newPos);
                    }
                    pos = newPos;
                }

                @Override
                public int read() throws IOException {
                    int b = getStream().read();
                    if (b >= 0) {
                        pos++;
                    }
                    return b;
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    int n = getStream().read(b, off, len);
                    if (n > 0) {
                        pos += n;
                    }
                    return n;
                }
            };
        }
    }

    private static FileLoadsOptions parquetOptions(ParquetCompression compression) {
        return FileLoadsOptions.builder()
                .stagingPath("gs://bucket/prefix")
                .stagingFormat(StagingFormat.PARQUET)
                .parquetCompression(compression)
                .build();
    }

    @Test
    void stagesWithTheZstandardCodec() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);

        writer.write(new TestRow("t", "a", 1L), CONTEXT);
        FileLoadsCommittable committable = writer.prepareCommit().iterator().next();
        writer.close();

        byte[] staged = storage.getObjects().get(committable.getUri());
        try (DataFileReader<GenericRecord> reader =
                new DataFileReader<>(
                        new SeekableByteArrayInput(staged), new GenericDatumReader<>())) {
            // Read out of the container's own metadata, so this fails when the codec changes rather
            // than only when it stops working. Asserting the bytes decode would not do: every codec
            // decodes, so a silent switch back to deflate would cost 3.6x the write CPU (#283) with
            // nothing to report it.
            assertThat(reader.getMetaString("avro.codec")).isEqualTo("zstandard");
            assertThat(reader.next().get("name")).hasToString("a");
        }
    }

    @Test
    void stagesUncompressedAvroWhenTheCodecSelectsIt() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .avroCompression(AvroCompression.NONE)
                                .build());

        writer.write(new TestRow("t", "a", 1L), CONTEXT);
        FileLoadsCommittable committable = writer.prepareCommit().iterator().next();
        writer.close();

        try (DataFileReader<GenericRecord> reader =
                new DataFileReader<>(
                        new SeekableByteArrayInput(storage.getObjects().get(committable.getUri())),
                        new GenericDatumReader<>())) {
            assertThat(reader.getMetaString("avro.codec")).isEqualTo("null");
            assertThat(reader.next().get("name")).hasToString("a");
        }
    }

    /**
     * The level reaches the Avro codec: the same rows stage smaller at the slowest level than at a
     * fast one. The container records only the codec's name, so the size is what can tell.
     */
    @Test
    void theZstandardLevelReachesTheAvroCodec() throws Exception {
        // Three points, so a fast level mapped to the default fails too, not only an ignored one.
        long slowest = stagedBytesAtLevel(StagingFormat.AVRO, 19);
        long standard = stagedBytesAtLevel(StagingFormat.AVRO, FileLoadsOptions.DEFAULT_ZSTD_LEVEL);
        long fast = stagedBytesAtLevel(StagingFormat.AVRO, -5);
        assertThat(slowest).isLessThan(standard);
        assertThat(standard).isLessThan(fast);
    }

    /** The level travels from the options through the writer to the Parquet codec as well. */
    @Test
    void theZstandardLevelReachesTheParquetCodecThroughTheWriter() throws Exception {
        long slowest = stagedBytesAtLevel(StagingFormat.PARQUET, 19);
        long standard =
                stagedBytesAtLevel(StagingFormat.PARQUET, FileLoadsOptions.DEFAULT_ZSTD_LEVEL);
        long fast = stagedBytesAtLevel(StagingFormat.PARQUET, -5);
        assertThat(slowest).isLessThan(standard);
        assertThat(standard).isLessThan(fast);
    }

    private static long stagedBytesAtLevel(StagingFormat format, int level) throws Exception {
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        new InMemoryStagingStorage(),
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .stagingFormat(format)
                                .zstdLevel(level)
                                .build());
        java.util.SplittableRandom random = new java.util.SplittableRandom(7);
        for (int i = 0; i < 20_000; i++) {
            writer.write(
                    new TestRow(
                            "t",
                            "event-" + random.nextInt(5_000) + "-" + random.nextInt(5_000),
                            (long) random.nextInt(1_000)),
                    CONTEXT);
        }
        long bytes = writer.prepareCommit().iterator().next().getByteCount();
        writer.close();
        return bytes;
    }

    @Test
    void stagesOneFilePerDestination() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        BigQuerySinkConfig<TestRow> config = config(FailureHandler.failJob());
        // On the task thread, which the uploader's own tests mirror for the uploader.
        FileLoadsWriter<TestRow> writer = writer(config, storage, taskThreadOptions().build());

        writer.write(new TestRow("t1", "a", 1L), CONTEXT);
        writer.write(new TestRow("t1", "b", null), CONTEXT);
        writer.write(new TestRow("t2", "c", 3L), CONTEXT);
        assertThat(storage.getObjects()).isEmpty(); // Nothing visible before prepareCommit.

        Collection<FileLoadsCommittable> committables = writer.prepareCommit();
        writer.close();

        assertThat(committables).hasSize(2);
        FileLoadsCommittable t1 =
                committables.stream()
                        .filter(c -> c.getDestination().getTable().equals("t1"))
                        .findFirst()
                        .orElseThrow();
        assertThat(t1.getRowCount()).isEqualTo(2);
        assertThat(t1.getByteCount()).isPositive();
        assertThat(t1.getUri())
                .startsWith("gs://bucket/prefix/0123456789abcdef0123456789abcdef/p.d.t1/3-1-")
                .endsWith(".avro");
        assertThat(storage.getObjects()).containsKey(t1.getUri());
        assertThat(t1.getByteCount()).isEqualTo(storage.getObjects().get(t1.getUri()).length);

        List<GenericRecord> records = readAvro(storage.getObjects().get(t1.getUri()));
        assertThat(records).hasSize(2);
        assertThat(records.get(0).get("name")).hasToString("a");
        assertThat(records.get(0).get("value")).isEqualTo(1L);
        assertThat(records.get(1).get("name")).hasToString("b");
        assertThat(records.get(1).get("value")).isNull();
    }

    @Test
    void stagesConfiguredPhysicalFieldsThroughTheFileLoadsWriter() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        AdditionalFields<TestRow> additionalFields =
                AdditionalFields.<TestRow>builder()
                        .field(
                                AdditionalField.of(
                                        "source",
                                        AdditionalFieldType.STRING,
                                        AdditionalFieldNullPolicy.REQUIRED,
                                        row -> "computed-" + row.name))
                        .build();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob(), SCHEMA, additionalFields),
                        storage,
                        FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);

        writer.write(new TestRow("t", "alpha", 1L), CONTEXT);
        FileLoadsCommittable committable = writer.prepareCommit().iterator().next();
        writer.close();

        List<GenericRecord> records = readAvro(storage.getObjects().get(committable.getUri()));
        assertThat(records)
                .singleElement()
                .satisfies(
                        record -> {
                            assertThat(record.get("name")).hasToString("alpha");
                            assertThat(record.get("source")).hasToString("computed-alpha");
                        });
    }

    /**
     * A serializer that hands its message over is converted from that message, with the added
     * fields read from the sink's tail, and stages the same record as one returning bytes (#2019).
     */
    @Test
    void stagesAHandedOverMessageWithItsPhysicalFieldsWithoutEncodingIt() throws Exception {
        AdditionalFields<TestRow> additionalFields = sourceField();
        InMemoryStagingStorage bytesStorage = new InMemoryStagingStorage();
        InMemoryStagingStorage messageStorage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> bytesWriter =
                writer(
                        config(FailureHandler.failJob(), SCHEMA, additionalFields),
                        bytesStorage,
                        FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);
        FileLoadsWriter<TestRow> messageWriter =
                writer(
                        config(
                                FailureHandler.failJob(),
                                new MessageTestRowSerializer(SCHEMA),
                                additionalFields),
                        messageStorage,
                        FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);

        for (FileLoadsWriter<TestRow> writer : List.of(bytesWriter, messageWriter)) {
            writer.write(new TestRow("t", "alpha", 1L), CONTEXT);
            writer.write(new TestRow("t", "beta", null), CONTEXT);
            writer.write(new TestRow("t", "skip-me", 3L), CONTEXT);
        }
        String bytesUri = bytesWriter.prepareCommit().iterator().next().getUri();
        String messageUri = messageWriter.prepareCommit().iterator().next().getUri();
        bytesWriter.close();
        messageWriter.close();

        List<GenericRecord> fromMessages = readAvro(messageStorage.getObjects().get(messageUri));
        assertThat(fromMessages).isEqualTo(readAvro(bytesStorage.getObjects().get(bytesUri)));
        assertThat(fromMessages)
                .extracting(record -> record.get("source").toString())
                .containsExactly("computed-alpha", "computed-beta");
        assertThat(fromMessages.get(1).get("value")).isNull();
    }

    /**
     * The size limit counts the added fields of a row that was never encoded, and a row over it is
     * routed with exactly the bytes the Storage Write paths would have sent.
     */
    @Test
    void serializedRowLimitCountsAHandedOverRowsTailAndRoutesItsEncoding() throws Exception {
        TestRow row = new TestRow("a", "row", 1L);
        BigQuerySinkConfig<TestRow> probe =
                config(FailureHandler.failJob(), new TestRowSerializer(SCHEMA), sourceField());
        ByteString encoded = probe.serialize(row, TableDestination.of("p", "d", "a"));

        InMemoryStagingStorage acceptedStorage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> accepted =
                writer(
                        config(
                                FailureHandler.failJob(),
                                new MessageTestRowSerializer(SCHEMA),
                                sourceField()),
                        acceptedStorage,
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .maxSerializedRowBytes(encoded.size())
                                .build());
        accepted.write(row, CONTEXT);
        assertThat(accepted.prepareCommit()).hasSize(1);
        accepted.close();

        CollectingHandler handler = new CollectingHandler();
        FileLoadsWriter<TestRow> rejected =
                writer(
                        config(handler, new MessageTestRowSerializer(SCHEMA), sourceField()),
                        new InMemoryStagingStorage(),
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .maxSerializedRowBytes(encoded.size() - 1L)
                                .build());
        rejected.write(row, CONTEXT);
        rejected.close();

        assertThat(handler.rows)
                .singleElement()
                .satisfies(
                        failure -> {
                            assertThat(failure.getPayloadBytes()).isEqualTo(encoded);
                            assertThat(failure.getErrorMessage())
                                    .contains(" is " + encoded.size() + " bytes");
                        });
        Descriptors.Descriptor writeDescriptor =
                probe.getWriteDescriptor(TableDestination.of("p", "d", "a"));
        DynamicMessage routed =
                DynamicMessage.newBuilder(writeDescriptor)
                        .mergeFrom(handler.rows.get(0).getPayloadBytes())
                        .buildPartial();
        assertThat(routed.getField(writeDescriptor.findFieldByName("name"))).isEqualTo("row");
        assertThat(routed.getField(writeDescriptor.findFieldByName("source")))
                .isEqualTo("computed-row");
    }

    /**
     * Bytes that are not a well-formed encoding are refused before the added fields follow them,
     * and reach the handler as the serialization failure they were before #2019.
     */
    @Test
    void routesMalformedSerializerBytesWithAddedFieldsAsASerializationFailure() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        CollectingHandler handler = new CollectingHandler();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(handler, SCHEMA, sourceField()),
                        storage,
                        FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);

        writer.write(new TestRow("t", "truncated", 1L), CONTEXT);
        assertThat(writer.prepareCommit()).isEmpty();
        writer.close();

        assertThat(handler.rows)
                .singleElement()
                .satisfies(
                        failure -> {
                            assertThat(failure.getErrorMessage())
                                    .startsWith("Failed to serialize a record for");
                            assertThat(failure.getPayloadBytes()).isNull();
                        });
        assertThat(storage.getObjects()).isEmpty();
    }

    /**
     * Protobuf's size of a row past 2 GiB overflows negative; the row is routed as over the limit,
     * without the encoding it cannot have, rather than passing the check into conversion.
     */
    @Test
    void routesARowWhoseProtobufSizeOverflowedWithoutItsEncoding() throws Exception {
        // The largest limit the builder accepts as well as the default: a row with no encoding
        // fails under either.
        for (long limit :
                new long[] {FileLoadsOptions.DEFAULT_MAX_SERIALIZED_ROW_BYTES, Long.MAX_VALUE}) {
            CollectingHandler handler = new CollectingHandler();
            InMemoryStagingStorage storage = new InMemoryStagingStorage();
            FileLoadsWriter<TestRow> writer =
                    writer(
                            config(handler, new AliasedHugeRowSerializer(), null),
                            storage,
                            FileLoadsOptions.builder()
                                    .stagingPath("gs://bucket/prefix")
                                    .maxSerializedRowBytes(limit)
                                    .build());

            writer.write(new TestRow("t", "huge", 1L), CONTEXT);
            assertThat(writer.prepareCommit()).as("limit %s", limit).isEmpty();
            writer.close();

            assertThat(handler.rows)
                    .as("limit %s", limit)
                    .singleElement()
                    .satisfies(
                            failure -> {
                                assertThat(failure.getPayloadBytes()).isNull();
                                assertThat(failure.getErrorMessage())
                                        .contains("is more than " + Integer.MAX_VALUE + " bytes")
                                        .contains("no protobuf encoding can hold")
                                        .doesNotContain("configured");
                            });
            assertThat(storage.getObjects()).as("limit %s", limit).isEmpty();
        }
    }

    private static AdditionalFields<TestRow> sourceField() {
        return AdditionalFields.<TestRow>builder()
                .field(
                        AdditionalField.of(
                                "source",
                                AdditionalFieldType.STRING,
                                AdditionalFieldNullPolicy.REQUIRED,
                                row -> "computed-" + row.name))
                .build();
    }

    /**
     * A schema the serializer changes to while serializing a record is derived inside the
     * row-failure boundary; a conflict in it is the destination's, so it fails the write rather
     * than dropping the record (#1954).
     */
    @Test
    void aSchemaConflictFoundWhileSerializingFailsTheWrite() throws Exception {
        SchemaAdvancingSerializer serializer = new SchemaAdvancingSerializer();
        CollectingHandler handler = new CollectingHandler();
        BigQueryFileLoadsSink<String> sink =
                (BigQueryFileLoadsSink<String>)
                        BigQuerySink.<String>builder()
                                .writeMethod(WriteMethod.FILE_LOADS)
                                .table(TableDestination.of("p", "d", "t"))
                                .serializer(serializer)
                                .failureHandler(handler)
                                .fileLoadsOptions(
                                        FileLoadsOptions.builder()
                                                .stagingPath("gs://bucket/prefix")
                                                .build())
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
        FileLoadsWriter<String> writer =
                new FileLoadsWriter<>(
                        sink.getConfig(),
                        FileLoadsOptions.builder().stagingPath("gs://bucket/prefix").build(),
                        new InMemoryStagingStorage(),
                        TestSinkWriterMetricGroup.create(),
                        "0123456789abcdef0123456789abcdef",
                        3,
                        1,
                        new ManualProcessingTimeService());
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
    void rollsFilesAtMaxSize() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        // Rolled on the task thread; FileLoadsWriterStagingUploaderTest rolls on the uploader.
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        taskThreadOptions().maxStagingFileBytes(1).build());

        writer.write(new TestRow("t1", "a", 1L), CONTEXT);
        writer.write(new TestRow("t1", "b", 2L), CONTEXT);
        writer.write(new TestRow("t1", "c", 3L), CONTEXT);
        Collection<FileLoadsCommittable> committables = writer.prepareCommit();
        writer.close();

        assertThat(committables).hasSize(3);
        assertThat(committables.stream().map(FileLoadsCommittable::getUri).distinct()).hasSize(3);
        assertThat(committables).allSatisfy(c -> assertThat(c.getRowCount()).isEqualTo(1));
    }

    @Test
    void routesSerializationFailuresToHandler() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        CollectingHandler handler = new CollectingHandler();
        FileLoadsWriter<TestRow> writer =
                writer(config(handler), storage, FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);

        writer.write(new TestRow("t1", "a", 1L, true, false), CONTEXT);
        Collection<FileLoadsCommittable> committables = writer.prepareCommit();
        writer.close();

        assertThat(committables).isEmpty();
        assertThat(handler.rows).hasSize(1);
        assertThat(handler.rows.get(0).getPayloadBytes()).isNull();
        assertThat(handler.rows.get(0).describeDestination()).isEqualTo("p.d.t1");
    }

    @Test
    void routesSerializerRuntimeExceptionsToHandler() throws Exception {
        // A poison record must reach the handler no matter how the serializer fails.
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        CollectingHandler handler = new CollectingHandler();
        FileLoadsWriter<TestRow> writer =
                writer(config(handler), storage, FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);

        writer.write(new TestRow("t1", "runtime-boom", 1L), CONTEXT);
        Collection<FileLoadsCommittable> committables = writer.prepareCommit();
        writer.close();

        assertThat(committables).isEmpty();
        assertThat(handler.rows).hasSize(1);
        assertThat(handler.rows.get(0).getCause()).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void routesUnparseableRowsToHandler() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        CollectingHandler handler = new CollectingHandler();
        FileLoadsWriter<TestRow> writer =
                writer(config(handler), storage, FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);

        writer.write(new TestRow("t1", "a", 1L, false, true), CONTEXT);
        writer.write(new TestRow("t1", "b", 2L), CONTEXT);
        Collection<FileLoadsCommittable> committables = writer.prepareCommit();
        writer.close();

        assertThat(handler.rows).hasSize(1);
        assertThat(handler.rows.get(0).getPayloadBytes()).isNotNull();
        assertThat(committables)
                .singleElement()
                .satisfies(c -> assertThat(c.getRowCount()).isEqualTo(1));
    }

    @Test
    void serializationFailureFailsJobUnderDefaultPolicy() {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);

        assertThatThrownBy(() -> writer.write(new TestRow("t1", "a", 1L, true, false), CONTEXT))
                .isInstanceOf(IOException.class);
    }

    @Test
    void flushLeavesStagedFilesAloneInBothModes() throws Exception {
        // A pre-end-of-input flush is a checkpoint — the streaming trigger; prepareCommit(),
        // which follows every flush, does the actual file finishing. flush() only tells the
        // failure handler to persist what was routed to it.
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        new InMemoryStagingStorage(),
                        FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);

        writer.flush(false);
        writer.flush(true);
    }

    @Test
    void handlerFlushRunsAtEveryWriterFlush() throws Exception {
        CollectingHandler handler = new CollectingHandler();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(handler),
                        new InMemoryStagingStorage(),
                        FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);

        writer.write(new TestRow("t1", "a", 1L, true, false), CONTEXT);
        writer.flush(false);
        writer.flush(true);

        // The routed row is handled before the first flush(), so a buffering handler has
        // everything when it persists; end of input flushes the handler too.
        assertThat(handler.events).containsExactly("handle", "flush", "flush");
    }

    @Test
    void closeClosesTheHandler() throws Exception {
        CollectingHandler handler = new CollectingHandler();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(handler),
                        new InMemoryStagingStorage(),
                        FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);

        writer.close();

        assertThat(handler.closed).isTrue();
    }

    @Test
    void closeDiscardsAnOpenFileWithoutFinalizingItsObject() throws Exception {
        // #1532: an abort discards the file. Finalizing it would encode and upload data that no
        // load job references, so the staged stream is never closed: the close failure scripted
        // on it cannot fire, no object appears, and the handler and the client still close.
        CollectingHandler handler = new CollectingHandler();
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> writer =
                writer(config(handler), storage, FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);
        writer.write(new TestRow("t1", "a", 1L), CONTEXT);
        storage.closeFailure = new NoClassDefFoundError("staged file close blew up");

        writer.close();

        assertThat(storage.getObjects()).isEmpty();
        assertThat(handler.closed).isTrue();
        assertThat(storage.getCloseCount()).isEqualTo(1);
    }

    @Test
    void closeDiscardsAnOpenParquetFileWithoutFinalizingItsObject() throws Exception {
        // Parquet encodes, compresses and uploads its whole buffered row group inside close(), so
        // this is the format where finalizing an abandoned file would cost the most.
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        parquetOptions(ParquetCompression.ZSTD));
        writer.write(new TestRow("t1", "a", 1L), CONTEXT);

        writer.close();

        assertThat(storage.getObjects()).isEmpty();
    }

    @Test
    void closeClosesTheStagingStorage() throws Exception {
        // #820: GcsStagingStorage holds a Storage client for the life of the task and no close()
        // path reached it. The writer owns its own deserialized copy of the sink's storage, so it
        // is the writer's close() that has to release it.
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(new CollectingHandler()),
                        storage,
                        FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);

        writer.close();

        assertThat(storage.getCloseCount()).isEqualTo(1);
    }

    @Test
    void aStagingStorageCloseFailureIsSuppressedOntoTheOneAlreadyBeingReported() throws Exception {
        // The staging client is last in the Closers.closeAll list, which reports the *first*
        // failure and suppresses the rest onto it. So a client this writer has finished with can
        // never displace what the handler had to say. Aborting a staged file does no I/O and
        // cannot fail, so the handler is the earlier entry that can.
        NoClassDefFoundError handlerFailure = new NoClassDefFoundError("handler close blew up");
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(new CloseFailingHandler(handlerFailure)),
                        storage,
                        FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);
        writer.write(new TestRow("t1", "a", 1L), CONTEXT);
        IllegalStateException clientTeardown =
                new IllegalStateException("staging client teardown blew up");
        storage.failOnClose(clientTeardown);

        assertThatThrownBy(writer::close)
                .isSameAs(handlerFailure)
                .satisfies(e -> assertThat(e.getSuppressed()).containsExactly(clientTeardown));
        assertThat(storage.getCloseCount()).isEqualTo(1);
    }

    @Test
    void capacityFinishesTheLeastRecentlyUsedDestinationAndReopenUsesANewUri() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        // On the task thread, so the evicted file is in storage once the write
                        // that evicted it returns.
                        taskThreadOptions().maxOpenDestinations(2).build(),
                        new ManualProcessingTimeService(),
                        metrics);

        writer.write(new TestRow("a", "a1", 1L), CONTEXT);
        writer.write(new TestRow("b", "b1", 1L), CONTEXT);
        writer.write(new TestRow("a", "a2", 2L), CONTEXT);
        writer.write(new TestRow("c", "c1", 1L), CONTEXT);

        assertThat(metrics.<Integer>gaugeValue("openDestinations")).isEqualTo(2);
        assertThat(metrics.counterValue("capacityEvictions")).isEqualTo(1);
        assertThat(storage.getObjects().keySet()).singleElement().asString().contains("/p.d.b/");

        writer.write(new TestRow("b", "b2", 2L), CONTEXT);
        Collection<FileLoadsCommittable> committables = writer.prepareCommit();

        assertThat(committables).hasSize(4);
        assertThat(committables).extracting(FileLoadsCommittable::getUri).doesNotHaveDuplicates();
        assertThat(metrics.<Integer>gaugeValue("openDestinations")).isZero();
        assertThat(metrics.counterValue("destinationActivations")).isEqualTo(4);
        assertThat(metrics.counterValue("capacityEvictions")).isEqualTo(2);
    }

    @Test
    void invalidNewDestinationDoesNotEvictAHealthyActiveDestination() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.logAndDrop()),
                        storage,
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .maxOpenDestinations(1)
                                .build(),
                        new ManualProcessingTimeService(),
                        metrics);

        writer.write(new TestRow("a", "valid", 1L), CONTEXT);
        writer.write(new TestRow("b", "invalid", 1L, false, true), CONTEXT);

        assertThat(metrics.<Integer>gaugeValue("openDestinations")).isEqualTo(1);
        assertThat(metrics.counterValue("capacityEvictions")).isZero();
        assertThat(storage.getObjects()).isEmpty();
        assertThat(writer.prepareCommit())
                .singleElement()
                .extracting(FileLoadsCommittable::getDestination)
                .isEqualTo(TableDestination.of("p", "d", "a"));
    }

    @Test
    void defaultCapacityBoundsTheActiveDestinationGauge() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        FileLoadsOptions.builder().stagingPath("gs://bucket/prefix").build(),
                        new ManualProcessingTimeService(),
                        metrics);

        for (int i = 0; i < 17; i++) {
            writer.write(new TestRow("t" + i, "row", (long) i), CONTEXT);
        }

        assertThat(metrics.<Integer>gaugeValue("openDestinations")).isEqualTo(16);
        assertThat(metrics.counterValue("capacityEvictions")).isEqualTo(1);
        assertThat(writer.prepareCommit()).hasSize(17);
        assertThat(metrics.<Integer>gaugeValue("openDestinations")).isZero();
    }

    @Test
    void pendingFileLimitFailsBeforeDestinationChurnCanRetainAnotherFile() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .maxOpenDestinations(2)
                                .maxPendingFiles(3)
                                .build(),
                        new ManualProcessingTimeService(),
                        metrics);

        writer.write(new TestRow("a", "row", 1L), CONTEXT);
        writer.write(new TestRow("b", "row", 2L), CONTEXT);
        writer.write(new TestRow("c", "row", 3L), CONTEXT);

        assertThatThrownBy(() -> writer.write(new TestRow("d", "row", 4L), CONTEXT))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("reached maxPendingFiles=3");
        assertThat(metrics.<Integer>gaugeValue("pendingFiles")).isEqualTo(3);
        assertThat(metrics.<Integer>gaugeValue("openDestinations")).isEqualTo(2);
        assertThat(metrics.counterValue("capacityEvictions")).isEqualTo(1);
        assertThat(writer.prepareCommit()).hasSize(3);
        assertThat(metrics.<Integer>gaugeValue("pendingFiles")).isZero();
    }

    @Test
    void idleTimeoutFinishesAtTheBoundaryAndRearmsUntilClose() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        ManualProcessingTimeService timers = new ManualProcessingTimeService();
        // On the task thread, so the idle close has finalized its object when the timer returns.
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .destinationIdleTimeout(java.time.Duration.ofMinutes(1))
                                .backgroundStagingUploadEnabled(false)
                                .build(),
                        timers,
                        metrics);

        writer.write(new TestRow("a", "a1", 1L), CONTEXT);
        timers.advanceTo(59_999);
        assertThat(metrics.<Integer>gaugeValue("openDestinations")).isEqualTo(1);

        timers.advanceTo(60_000);
        assertThat(metrics.<Integer>gaugeValue("openDestinations")).isZero();
        assertThat(metrics.counterValue("idleEvictions")).isEqualTo(1);
        assertThat(storage.getObjects()).hasSize(1);

        writer.write(new TestRow("b", "b1", 1L), CONTEXT);
        timers.advanceTo(120_000);
        assertThat(metrics.counterValue("idleEvictions")).isEqualTo(2);
        writer.close();
        timers.advanceTo(180_000);
        assertThat(metrics.counterValue("idleEvictions")).isEqualTo(2);
    }

    @Test
    void aRecentWriteRefreshesTheIdleDeadline() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        ManualProcessingTimeService timers = new ManualProcessingTimeService();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .destinationIdleTimeout(java.time.Duration.ofMinutes(1))
                                .build(),
                        timers,
                        metrics);

        writer.write(new TestRow("a", "a1", 1L), CONTEXT);
        timers.advanceTo(30_000);
        writer.write(new TestRow("a", "a2", 2L), CONTEXT);
        timers.advanceTo(60_000);

        assertThat(metrics.<Integer>gaugeValue("openDestinations")).isEqualTo(1);
        assertThat(metrics.counterValue("idleEvictions")).isZero();

        timers.advanceTo(90_000);
        assertThat(metrics.<Integer>gaugeValue("openDestinations")).isZero();
        assertThat(metrics.counterValue("idleEvictions")).isEqualTo(1);
    }

    @Test
    void maximumIdleTimeoutCannotOverflowTheTimerDeadline() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        ManualProcessingTimeService timers = new ManualProcessingTimeService();
        timers.advanceTo(1);
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .destinationIdleTimeout(java.time.Duration.ofMillis(Long.MAX_VALUE))
                                .build(),
                        timers,
                        metrics);

        writer.write(new TestRow("a", "a1", 1L), CONTEXT);

        assertThat(timers.registeredTimerCount()).isZero();
        assertThat(metrics.<Integer>gaugeValue("openDestinations")).isEqualTo(1);
    }

    @Test
    void serializedRowLimitAcceptsTheBoundaryAndRoutesTheNextByte() throws Exception {
        TestRow row = new TestRow("a", "row", 1L);
        int serializedSize = new TestRowSerializer(SCHEMA).serialize(row).size();

        InMemoryStagingStorage acceptedStorage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> accepted =
                writer(
                        config(FailureHandler.failJob()),
                        acceptedStorage,
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .maxSerializedRowBytes(serializedSize)
                                .build());
        accepted.write(row, CONTEXT);
        assertThat(accepted.prepareCommit()).hasSize(1);

        CollectingHandler handler = new CollectingHandler();
        InMemoryStagingStorage rejectedStorage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> rejected =
                writer(
                        config(handler),
                        rejectedStorage,
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .maxSerializedRowBytes(serializedSize - 1L)
                                .build());
        rejected.write(row, CONTEXT);

        assertThat(handler.rows)
                .singleElement()
                .extracting(BigQueryFailure::getErrorMessage)
                .asString()
                .contains("exceeding the configured")
                .contains((serializedSize - 1L) + "-byte");
        assertThat(rejected.prepareCommit()).isEmpty();
        assertThat(rejectedStorage.getObjects()).isEmpty();
    }

    @Test
    void checkpointFinalizationUsesTheConfiguredConcurrencyBound() throws Exception {
        BlockingCloseStagingStorage storage = new BlockingCloseStagingStorage();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .maxOpenDestinations(3)
                                .maxConcurrentCheckpointFinalizations(3)
                                .build(),
                        new ManualProcessingTimeService(),
                        metrics);
        writer.write(new TestRow("a", "row", 1L), CONTEXT);
        writer.write(new TestRow("b", "row", 2L), CONTEXT);
        writer.write(new TestRow("c", "row", 3L), CONTEXT);

        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            Future<Collection<FileLoadsCommittable>> finalization =
                    caller.submit(writer::prepareCommit);

            assertThat(storage.awaitAllCloses()).isTrue();
            assertThat(storage.maximumActiveCloses()).isEqualTo(3);
            // Ownership moved to the finalizer before its workers started. A fatal worker can
            // return while a peer still runs, so writer.close() must not see that peer as open.
            assertThat(metrics.<Integer>gaugeValue("openDestinations")).isZero();
            storage.releaseCloses();

            assertThat(finalization.get(5, TimeUnit.SECONDS)).hasSize(3);
            assertThat(storage.maximumActiveCloses()).isEqualTo(3);
        } finally {
            storage.releaseCloses();
            caller.shutdownNow();
        }
    }

    @Test
    void checkpointFinalizationDefaultsToTheCallingThread() throws Exception {
        CloseThreadStagingStorage storage = new CloseThreadStagingStorage();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        taskThreadOptions().maxOpenDestinations(2).build());
        writer.write(new TestRow("a", "row", 1L), CONTEXT);
        writer.write(new TestRow("b", "row", 2L), CONTEXT);
        Thread caller = Thread.currentThread();

        assertThat(writer.prepareCommit()).hasSize(2);

        assertThat(storage.closeThreads()).containsExactly(caller, caller);
    }

    @Test
    void singletonCheckpointFinalizationStaysOnTheCallingThreadAtHigherConcurrency()
            throws Exception {
        CloseThreadStagingStorage storage = new CloseThreadStagingStorage();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .maxConcurrentCheckpointFinalizations(3)
                                .build());
        writer.write(new TestRow("a", "row", 1L), CONTEXT);
        Thread caller = Thread.currentThread();

        assertThat(writer.prepareCommit()).hasSize(1);

        assertThat(storage.closeThreads()).containsExactly(caller);
    }

    @Test
    void multiplePrepareCommitCyclesYieldDistinctUris() throws Exception {
        // Streaming execution calls prepareCommit once per checkpoint; the per-destination file
        // sequence must keep growing so a later checkpoint's file never reuses an earlier URI.
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        FileLoadsOptions.DEFAULT_MAX_STAGING_FILE_BYTES);

        writer.write(new TestRow("t1", "a", 1L), CONTEXT);
        writer.flush(false);
        Collection<FileLoadsCommittable> first = writer.prepareCommit();

        writer.write(new TestRow("t1", "b", 2L), CONTEXT);
        writer.flush(false);
        Collection<FileLoadsCommittable> second = writer.prepareCommit();
        writer.close();

        assertThat(first).hasSize(1);
        assertThat(second).hasSize(1);
        String firstUri = first.iterator().next().getUri();
        String secondUri = second.iterator().next().getUri();
        assertThat(secondUri).isNotEqualTo(firstUri);
        assertThat(storage.getObjects()).containsKeys(firstUri, secondUri);
        assertThat(readAvro(storage.getObjects().get(secondUri)))
                .singleElement()
                .satisfies(record -> assertThat(record.get("name")).hasToString("b"));
    }

    @Test
    void anIdleCloseOnTheUploaderIsCommittedOnceTheCheckpointDrainsIt() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        TestSinkWriterMetricGroup metrics = TestSinkWriterMetricGroup.create();
        ManualProcessingTimeService timers = new ManualProcessingTimeService();
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .destinationIdleTimeout(java.time.Duration.ofMinutes(1))
                                .backgroundStagingUploadEnabled(true)
                                .build(),
                        timers,
                        metrics);

        writer.write(new TestRow("a", "a1", 1L), CONTEXT);
        timers.advanceTo(60_000);
        assertThat(metrics.counterValue("idleEvictions")).isEqualTo(1);
        assertThat(metrics.<Integer>gaugeValue("openDestinations")).isZero();

        Collection<FileLoadsCommittable> committables = writer.prepareCommit();
        assertThat(committables).singleElement();
        assertThat(storage.getObjects()).containsOnlyKeys(committables.iterator().next().getUri());
        writer.close();
    }

    @Test
    void closeWithoutPrepareCommitLeavesNoCommittables() throws Exception {
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        // The task-thread path: with the uploader a prepareCommit after close is refused instead,
        // and its abort is FileLoadsWriterStagingUploaderTest's.
        FileLoadsWriter<TestRow> writer =
                writer(
                        config(FailureHandler.failJob()),
                        storage,
                        FileLoadsOptions.builder()
                                .stagingPath("gs://bucket/prefix")
                                .backgroundStagingUploadEnabled(false)
                                .build());

        writer.write(new TestRow("t1", "a", 1L), CONTEXT);
        writer.close();

        // The aborted file finalizes no object, and no committable references it, which is what
        // keeps failed attempts out of load jobs.
        assertThat(writer.prepareCommit()).isEmpty();
    }

    private static final class BlockingCloseStagingStorage implements StagingStorage {
        private static final long serialVersionUID = 1L;

        private final CountDownLatch allCloses = new CountDownLatch(3);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicInteger activeCloses = new AtomicInteger();
        private final AtomicInteger maximumActiveCloses = new AtomicInteger();

        @Override
        public WritableByteChannel createObject(String gcsUri, int chunkBytes) {
            return Channels.newChannel(
                    new ByteArrayOutputStream() {
                        private final AtomicBoolean closed = new AtomicBoolean();

                        @Override
                        public void close() throws IOException {
                            if (!closed.compareAndSet(false, true)) {
                                return;
                            }
                            int active = activeCloses.incrementAndGet();
                            maximumActiveCloses.accumulateAndGet(active, Math::max);
                            allCloses.countDown();
                            try {
                                if (!release.await(5, TimeUnit.SECONDS)) {
                                    throw new IOException(
                                            "Timed out waiting to release staged files");
                                }
                                super.close();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IOException("Staging close interrupted", e);
                            } finally {
                                activeCloses.decrementAndGet();
                            }
                        }
                    });
        }

        @Override
        public DeletionResult deleteObjects(List<String> gcsUris, RetrySchedule retries) {
            return DeletionResult.allDeleted(gcsUris.size());
        }

        @Override
        public void close() {}

        private boolean awaitAllCloses() throws InterruptedException {
            return allCloses.await(5, TimeUnit.SECONDS);
        }

        private void releaseCloses() {
            release.countDown();
        }

        private int maximumActiveCloses() {
            return maximumActiveCloses.get();
        }
    }

    private static final class CloseThreadStagingStorage implements StagingStorage {
        private static final long serialVersionUID = 1L;

        private final List<Thread> closeThreads = new ArrayList<>();

        @Override
        public WritableByteChannel createObject(String gcsUri, int chunkBytes) {
            return Channels.newChannel(
                    new ByteArrayOutputStream() {
                        @Override
                        public void close() throws IOException {
                            closeThreads.add(Thread.currentThread());
                            super.close();
                        }
                    });
        }

        @Override
        public DeletionResult deleteObjects(List<String> gcsUris, RetrySchedule retries) {
            return DeletionResult.allDeleted(gcsUris.size());
        }

        @Override
        public void close() {}

        private List<Thread> closeThreads() {
            return closeThreads;
        }
    }
}
