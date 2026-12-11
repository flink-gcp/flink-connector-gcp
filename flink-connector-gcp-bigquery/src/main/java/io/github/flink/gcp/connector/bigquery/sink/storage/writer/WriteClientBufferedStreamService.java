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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;

import com.google.api.core.ApiFuture;
import com.google.cloud.bigquery.storage.v1.AppendRowsResponse;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteClient;
import com.google.cloud.bigquery.storage.v1.CreateWriteStreamRequest;
import com.google.cloud.bigquery.storage.v1.FlushRowsRequest;
import com.google.cloud.bigquery.storage.v1.ProtoRows;
import com.google.cloud.bigquery.storage.v1.ProtoSchemaConverter;
import com.google.cloud.bigquery.storage.v1.StreamWriter;
import com.google.cloud.bigquery.storage.v1.WriteStream;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Int64Value;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.storage.BufferedStreamOptions;

import javax.annotation.Nullable;

import java.io.IOException;

/**
 * Production {@link BufferedStreamService} over one {@link BigQueryWriteClient}.
 *
 * <p>Unlike the default-stream path, appenders here never enable the SDK connection pool: the pool
 * multiplexes default-stream writers only, so each buffered stream gets a dedicated {@link
 * StreamWriter} bound to the shared client.
 */
@Internal
public final class WriteClientBufferedStreamService implements BufferedStreamService {

    private final BigQueryWriteClient client;

    /**
     * The client this service created, with the event-loop lease covering it, or {@code null} for
     * an injected client, whose channels are its creator's to release.
     */
    @Nullable private final GrpcEventLoops.LeasedClient<BigQueryWriteClient> owned;

    @Nullable private final String location;
    private final BufferedStreamOptions options;

    /**
     * Creates a service with a default client against the production service.
     *
     * @param location the BigQuery location routing hint for appends, or {@code null}
     * @param options the buffered-stream options
     * @throws IOException if the client cannot be created
     */
    public WriteClientBufferedStreamService(
            @Nullable String location, BufferedStreamOptions options) throws IOException {
        this(location, options, null, null);
    }

    /**
     * Creates a service with a default client.
     *
     * @param location the BigQuery location routing hint for appends, or {@code null}
     * @param options the buffered-stream options
     * @param emulatorEndpoint the emulator to write to, or {@code null} for the production service
     * @throws IOException if the client cannot be created
     */
    public WriteClientBufferedStreamService(
            @Nullable String location,
            BufferedStreamOptions options,
            @Nullable EmulatorEndpoint emulatorEndpoint)
            throws IOException {
        this(location, options, null, emulatorEndpoint);
    }

    /** Creates a service with optional runtime-loaded production credentials. */
    public WriteClientBufferedStreamService(
            @Nullable String location,
            BufferedStreamOptions options,
            @Nullable String serviceAccountKeyFile,
            @Nullable EmulatorEndpoint emulatorEndpoint)
            throws IOException {
        this.owned =
                emulatorEndpoint == null
                        ? BigQueryWriteClients.forProduction(serviceAccountKeyFile)
                        : BigQueryWriteClients.forEmulator(emulatorEndpoint);
        this.client = owned.client();
        this.location = location;
        this.options = options;
    }

    /**
     * Creates a service over the given client (emulator or test injection). The service takes
     * ownership of the client.
     *
     * @param client the write client
     * @param location the BigQuery location routing hint for appends, or {@code null}
     * @param options the buffered-stream options
     */
    @VisibleForTesting
    public WriteClientBufferedStreamService(
            BigQueryWriteClient client, @Nullable String location, BufferedStreamOptions options) {
        this.client = client;
        this.owned = null;
        this.location = location;
        this.options = options;
    }

    @Override
    public String createBufferedStream(TableDestination destination) throws IOException {
        return client.createWriteStream(
                        CreateWriteStreamRequest.newBuilder()
                                .setParent(destination.toTablePath())
                                .setWriteStream(
                                        WriteStream.newBuilder()
                                                .setType(WriteStream.Type.BUFFERED)
                                                .build())
                                .build())
                .getName();
    }

    @Override
    public OffsetRowAppender openAppender(String streamName, Descriptors.Descriptor rowDescriptor)
            throws IOException {
        StreamWriter.Builder builder =
                StreamWriter.newBuilder(streamName, client)
                        .setWriterSchema(ProtoSchemaConverter.convert(rowDescriptor))
                        .setRetrySettings(StreamWriterRowAppenderFactory.toRetrySettings(options))
                        .setMaxRetryDuration(options.getMaxRetryDuration())
                        .setTraceId(StreamWriterRowAppenderFactory.TRACE_ID);
        StreamWriterRowAppenderFactory.applyMissingValueInterpretationMap(
                builder,
                rowDescriptor,
                options.getMissingValueInterpretation(),
                options.getMissingValueInterpretations());
        if (location != null) {
            builder.setLocation(location);
        }
        StreamWriter streamWriter = builder.build();
        return new OffsetRowAppender() {
            @Override
            public ApiFuture<AppendRowsResponse> append(ProtoRows rows, long offset) {
                return streamWriter.append(rows, offset);
            }

            @Override
            public void close() {
                streamWriter.close();
            }
        };
    }

    @Override
    public long flushRows(String streamName, long offset) throws IOException {
        return client.flushRows(
                        FlushRowsRequest.newBuilder()
                                .setWriteStream(streamName)
                                .setOffset(Int64Value.of(offset))
                                .build())
                .getOffset();
    }

    /**
     * Closes the client. One this service created is shut down and awaited before its event-loop
     * lease is released, so the lease never ends under a live channel.
     */
    @Override
    public void close() {
        if (owned == null) {
            client.close();
        } else {
            owned.close();
        }
    }
}
