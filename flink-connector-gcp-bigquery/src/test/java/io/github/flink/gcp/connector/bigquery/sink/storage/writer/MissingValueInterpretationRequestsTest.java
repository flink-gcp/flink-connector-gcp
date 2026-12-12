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

import com.google.cloud.bigquery.storage.v1.AnnotationsProto;
import com.google.cloud.bigquery.storage.v1.AppendRowsRequest;
import com.google.cloud.bigquery.storage.v1.AppendRowsResponse;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteGrpc;
import com.google.cloud.bigquery.storage.v1.GetWriteStreamRequest;
import com.google.cloud.bigquery.storage.v1.ProtoRows;
import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.cloud.bigquery.storage.v1.WriteStream;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Int64Value;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.bigquery.sink.MissingValueInterpretation;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.serializer.RowDescriptors;
import io.github.flink.gcp.connector.bigquery.sink.storage.BufferedStreamOptions;
import io.github.flink.gcp.connector.bigquery.sink.storage.DefaultStreamOptions;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/**
 * The append requests the connector's stream writers send name each field that takes its column's
 * default, and never the table-wide interpretation BigQuery keeps for a connection (#2011).
 *
 * <p>Read off the wire from a local server, because the SDK decides per request what goes out: it
 * sends the per-column map on every request and the table-wide value only when it is set. The
 * production default-stream writer is the one site this cannot reach, since it dials the production
 * endpoint through the connection pool; it shares {@code
 * StreamWriterRowAppenderFactory.applyMissingValueInterpretationMap} with the two sites tested
 * here.
 */
@Timeout(60)
class MissingValueInterpretationRequestsTest {

    private static final TableDestination DESTINATION =
            TableDestination.of("project", "dataset", "table");

    private final List<AppendRowsRequest> requests = new CopyOnWriteArrayList<>();
    private Server server;
    private EmulatorEndpoint endpoint;

    @BeforeEach
    void startServer() throws Exception {
        server =
                NettyServerBuilder.forAddress(
                                new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0))
                        .addService(new RecordingWriteService())
                        .build()
                        .start();
        endpoint = EmulatorEndpoint.parse("127.0.0.1:" + server.getPort(), "emulatorEndpoint");
    }

    @AfterEach
    void stopServer() throws Exception {
        server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
    }

    @Test
    void anUnconfiguredDefaultStreamWriterSendsNoInterpretation() throws Exception {
        appendToDefaultStream(DefaultStreamOptions.builder().build());

        assertSentNothing();
    }

    @Test
    void aDefaultStreamWriterNamesEachDefaultedFieldAndNeverTheTableWideValue() throws Exception {
        appendToDefaultStream(
                DefaultStreamOptions.builder()
                        .missingValueInterpretation(MissingValueInterpretation.DEFAULT_VALUE)
                        .build());

        assertSentDefaultFor("value");
    }

    @Test
    void anUnconfiguredBufferedStreamWriterSendsNoInterpretation() throws Exception {
        appendToBufferedStream(BufferedStreamOptions.builder().build());

        assertSentNothing();
    }

    @Test
    void aBufferedStreamWriterNamesEachDefaultedFieldAndNeverTheTableWideValue() throws Exception {
        appendToBufferedStream(
                BufferedStreamOptions.builder()
                        .missingValueInterpretations(
                                Collections.singletonMap(
                                        "VALUE", MissingValueInterpretation.DEFAULT_VALUE))
                        .build());

        assertSentDefaultFor("value");
    }

    @Test
    void anOverrideNamingNoFieldFailsTheWriter() {
        DefaultStreamOptions options =
                DefaultStreamOptions.builder()
                        .missingValueInterpretations(
                                Collections.singletonMap(
                                        "Updated_At", MissingValueInterpretation.DEFAULT_VALUE))
                        .build();

        assertThatThrownBy(
                        () ->
                                new StreamWriterRowAppenderFactory(
                                                options, ClientEndpoint.emulator(endpoint))
                                        .create(DESTINATION, Int64Value.getDescriptor(), null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "missingValueInterpretations names [Updated_At], which the row schema has"
                                + " no top-level column for");
    }

    @Test
    void anOverrideNamingNoFieldFailsTheBufferedStreamWriter() throws Exception {
        BufferedStreamOptions options =
                BufferedStreamOptions.builder()
                        .missingValueInterpretations(
                                Collections.singletonMap(
                                        "Updated_At", MissingValueInterpretation.DEFAULT_VALUE))
                        .build();

        try (WriteClientBufferedStreamService service =
                new WriteClientBufferedStreamService(
                        null, options, ClientEndpoint.emulator(endpoint))) {
            assertThatThrownBy(
                            () ->
                                    service.openAppender(
                                            DESTINATION.toTablePath() + "/streams/buffered",
                                            Int64Value.getDescriptor()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(
                            "missingValueInterpretations names [Updated_At], which the row schema"
                                    + " has no top-level column for");
        }
    }

    @Test
    void aColumnWithoutAProtobufNameIsNamedByItsColumnName() {
        Descriptors.Descriptor descriptor =
                RowDescriptors.derive(
                        TableSchema.newBuilder()
                                .addFields(field("id"))
                                .addFields(field("event-time"))
                                .build(),
                        "the schema");
        assertThat(descriptor.getFields().get(1).getName()).isNotEqualTo("event-time");

        assertThat(
                        StreamWriterRowAppenderFactory.defaultedColumns(
                                descriptor,
                                MissingValueInterpretation.NULL_VALUE,
                                Collections.singletonMap(
                                        "EVENT-TIME", MissingValueInterpretation.DEFAULT_VALUE)))
                .containsExactly(
                        entry(
                                "event-time",
                                AppendRowsRequest.MissingValueInterpretation.DEFAULT_VALUE));
    }

    @Test
    void aColumnWhoseLowerCasingChangesItsLengthIsMatched() {
        // Locale.ROOT lower-cases U+0130 into two chars, so equalsIgnoreCase alone cannot match
        // the descriptor's column name against the name the table declares.
        Descriptors.Descriptor descriptor =
                RowDescriptors.derive(
                        TableSchema.newBuilder().addFields(field("\u0130d")).build(), "the schema");

        assertThat(
                        StreamWriterRowAppenderFactory.defaultedColumns(
                                descriptor,
                                MissingValueInterpretation.NULL_VALUE,
                                Collections.singletonMap(
                                        "\u0130d", MissingValueInterpretation.DEFAULT_VALUE)))
                .containsOnlyKeys("i\u0307d");
    }

    @Test
    void aColumnIsMatchedByTheDescriptorsLowerCasingOnly() {
        // "id" equals "\u0130d" ignoring case, but the descriptor names the column "i\u0307d";
        // the planner refuses that name by the same rule, so the writer must not accept it.
        Descriptors.Descriptor descriptor =
                RowDescriptors.derive(
                        TableSchema.newBuilder().addFields(field("\u0130d")).build(), "the schema");

        assertThatThrownBy(
                        () ->
                                StreamWriterRowAppenderFactory.defaultedColumns(
                                        descriptor,
                                        MissingValueInterpretation.NULL_VALUE,
                                        Collections.singletonMap(
                                                "id", MissingValueInterpretation.DEFAULT_VALUE)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("[id]");
    }

    @Test
    void aPhysicalColumnInAFieldNamedLikeAPseudocolumnIsNamed() throws Exception {
        assertThat(
                        StreamWriterRowAppenderFactory.defaultedColumns(
                                annotatedField("_change_type", "event-kind"),
                                MissingValueInterpretation.DEFAULT_VALUE,
                                Collections.emptyMap()))
                .containsOnlyKeys("event-kind");
    }

    @Test
    void aPseudocolumnIsSkippedWhateverTheCaseOfItsColumnName() throws Exception {
        assertThat(
                        StreamWriterRowAppenderFactory.defaultedColumns(
                                annotatedField("event_kind", "_CHANGE_TYPE"),
                                MissingValueInterpretation.DEFAULT_VALUE,
                                Collections.emptyMap()))
                .isEmpty();
    }

    /** A one-field descriptor whose field carries the given {@code column_name} annotation. */
    private static Descriptors.Descriptor annotatedField(String fieldName, String columnName)
            throws Exception {
        DescriptorProtos.FieldOptions options =
                DescriptorProtos.FieldOptions.newBuilder()
                        .setExtension(AnnotationsProto.columnName, columnName)
                        .build();
        DescriptorProtos.DescriptorProto message =
                DescriptorProtos.DescriptorProto.newBuilder()
                        .setName("Row")
                        .addField(
                                DescriptorProtos.FieldDescriptorProto.newBuilder()
                                        .setName(fieldName)
                                        .setNumber(1)
                                        .setLabel(
                                                DescriptorProtos.FieldDescriptorProto.Label
                                                        .LABEL_OPTIONAL)
                                        .setType(
                                                DescriptorProtos.FieldDescriptorProto.Type
                                                        .TYPE_STRING)
                                        .setOptions(options))
                        .build();
        return Descriptors.FileDescriptor.buildFrom(
                        DescriptorProtos.FileDescriptorProto.newBuilder()
                                .setName("row.proto")
                                .addDependency(AnnotationsProto.getDescriptor().getName())
                                .addMessageType(message)
                                .build(),
                        new Descriptors.FileDescriptor[] {AnnotationsProto.getDescriptor()})
                .findMessageTypeByName("Row");
    }

    private static TableFieldSchema field(String name) {
        return TableFieldSchema.newBuilder()
                .setName(name)
                .setType(TableFieldSchema.Type.STRING)
                .setMode(TableFieldSchema.Mode.NULLABLE)
                .build();
    }

    @Test
    void anOverrideTakesPrecedenceOverTheTableWideValueAndSkipsThePseudocolumns() throws Exception {
        Descriptors.Descriptor descriptor =
                descriptor("id", "Updated_At", "note", "_change_type", "_change_sequence_number");
        Map<String, MissingValueInterpretation> overrides = new LinkedHashMap<>();
        overrides.put("NOTE", MissingValueInterpretation.NULL_VALUE);
        overrides.put("updated_at", MissingValueInterpretation.DEFAULT_VALUE);

        assertThat(
                        StreamWriterRowAppenderFactory.defaultedColumns(
                                descriptor, MissingValueInterpretation.DEFAULT_VALUE, overrides))
                .containsExactly(
                        entry("id", AppendRowsRequest.MissingValueInterpretation.DEFAULT_VALUE),
                        entry(
                                "Updated_At",
                                AppendRowsRequest.MissingValueInterpretation.DEFAULT_VALUE));
        assertThat(
                        StreamWriterRowAppenderFactory.defaultedColumns(
                                descriptor, MissingValueInterpretation.NULL_VALUE, overrides))
                .containsExactly(
                        entry(
                                "Updated_At",
                                AppendRowsRequest.MissingValueInterpretation.DEFAULT_VALUE));
        assertThatThrownBy(
                        () ->
                                StreamWriterRowAppenderFactory.defaultedColumns(
                                        descriptor,
                                        MissingValueInterpretation.NULL_VALUE,
                                        Collections.singletonMap(
                                                "_CHANGE_TYPE",
                                                MissingValueInterpretation.DEFAULT_VALUE)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("[_CHANGE_TYPE]");
    }

    private void assertSentNothing() {
        assertThat(requests).hasSize(1);
        assertThat(requests.get(0).getDefaultMissingValueInterpretation())
                .isEqualTo(
                        AppendRowsRequest.MissingValueInterpretation
                                .MISSING_VALUE_INTERPRETATION_UNSPECIFIED);
        assertThat(requests.get(0).getMissingValueInterpretationsMap()).isEmpty();
    }

    private void assertSentDefaultFor(String field) {
        assertThat(requests).hasSize(1);
        assertThat(requests.get(0).getDefaultMissingValueInterpretation())
                .isEqualTo(
                        AppendRowsRequest.MissingValueInterpretation
                                .MISSING_VALUE_INTERPRETATION_UNSPECIFIED);
        assertThat(requests.get(0).getMissingValueInterpretationsMap())
                .containsExactly(
                        entry(field, AppendRowsRequest.MissingValueInterpretation.DEFAULT_VALUE));
    }

    private static Descriptors.Descriptor descriptor(String... fields) throws Exception {
        DescriptorProtos.DescriptorProto.Builder message =
                DescriptorProtos.DescriptorProto.newBuilder().setName("Row");
        for (int i = 0; i < fields.length; i++) {
            message.addField(
                    DescriptorProtos.FieldDescriptorProto.newBuilder()
                            .setName(fields[i])
                            .setNumber(i + 1)
                            .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
                            .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_STRING));
        }
        return Descriptors.FileDescriptor.buildFrom(
                        DescriptorProtos.FileDescriptorProto.newBuilder()
                                .setName("row.proto")
                                .addMessageType(message)
                                .build(),
                        new Descriptors.FileDescriptor[0])
                .findMessageTypeByName("Row");
    }

    private void appendToDefaultStream(DefaultStreamOptions options) throws Exception {
        try (RowAppender appender =
                new StreamWriterRowAppenderFactory(options, ClientEndpoint.emulator(endpoint))
                        .create(DESTINATION, Int64Value.getDescriptor(), null)) {
            appender.append(rows()).get(30, TimeUnit.SECONDS);
        }
    }

    private void appendToBufferedStream(BufferedStreamOptions options) throws Exception {
        try (WriteClientBufferedStreamService service =
                new WriteClientBufferedStreamService(
                        null, options, ClientEndpoint.emulator(endpoint))) {
            OffsetRowAppender appender =
                    service.openAppender(
                            DESTINATION.toTablePath() + "/streams/buffered",
                            Int64Value.getDescriptor());
            try {
                appender.append(rows(), 0).get(30, TimeUnit.SECONDS);
            } finally {
                appender.close();
            }
        }
    }

    private static ProtoRows rows() {
        return ProtoRows.newBuilder().addSerializedRows(Int64Value.of(1).toByteString()).build();
    }

    /** Answers every append with success, keeping each request it receives. */
    private final class RecordingWriteService extends BigQueryWriteGrpc.BigQueryWriteImplBase {

        @Override
        public void getWriteStream(
                GetWriteStreamRequest request, StreamObserver<WriteStream> response) {
            response.onNext(WriteStream.newBuilder().setName(request.getName()).build());
            response.onCompleted();
        }

        @Override
        public StreamObserver<AppendRowsRequest> appendRows(
                StreamObserver<AppendRowsResponse> responses) {
            return new StreamObserver<AppendRowsRequest>() {
                @Override
                public void onNext(AppendRowsRequest request) {
                    requests.add(request);
                    responses.onNext(
                            AppendRowsResponse.newBuilder()
                                    .setAppendResult(
                                            AppendRowsResponse.AppendResult.getDefaultInstance())
                                    .build());
                }

                @Override
                public void onError(Throwable error) {}

                @Override
                public void onCompleted() {
                    responses.onCompleted();
                }
            };
        }
    }
}
