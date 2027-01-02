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

import com.google.bigtable.v2.BigtableGrpc;
import com.google.bigtable.v2.CheckAndMutateRowRequest;
import com.google.bigtable.v2.CheckAndMutateRowResponse;
import com.google.bigtable.v2.MutateRowsRequest;
import com.google.bigtable.v2.MutateRowsResponse;
import com.google.bigtable.v2.ReadChangeStreamRequest;
import com.google.bigtable.v2.ReadChangeStreamResponse;
import com.google.bigtable.v2.ReadModifyWriteRowRequest;
import com.google.bigtable.v2.ReadModifyWriteRowResponse;
import com.google.bigtable.v2.ReadRowsRequest;
import com.google.bigtable.v2.ReadRowsResponse;
import com.google.bigtable.v2.Row;
import com.google.bigtable.v2.RowRange;
import com.google.bigtable.v2.SampleRowKeysRequest;
import com.google.bigtable.v2.SampleRowKeysResponse;
import com.google.bigtable.v2.StreamContinuationToken;
import com.google.bigtable.v2.StreamPartition;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import com.google.rpc.Code;
import com.google.rpc.Status;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/**
 * A local Bigtable data service that records every request it receives and answers each with the
 * smallest successful reply: no rows, one empty sample, every mutation applied, an unmatched
 * condition, and an empty modified row. A request that names more than one of a table, an
 * authorized view and a materialized view, or none, is refused with {@code INVALID_ARGUMENT}, so a
 * connector that sent either would fail here rather than pass.
 *
 * <p>It exists for what the emulator cannot show: the emulator answered every view-scoped data
 * request tried with {@code NOT_FOUND: table ""}, so whether a request names the view is observable
 * only on the wire. A test points a connector component at {@link #endpoint()}, the same plaintext
 * path an emulator endpoint takes, and reads the resource names back from {@link #requests()}.
 */
public final class RecordingBigtableService implements AutoCloseable {

    private final List<Message> requests = new CopyOnWriteArrayList<>();
    private final Set<String> headers = ConcurrentHashMap.newKeySet();
    private final Queue<io.grpc.Status> failures = new ConcurrentLinkedQueue<>();
    private final Server server;

    public RecordingBigtableService() throws Exception {
        // Bound to the address its clients dial, not the wildcard (ADR-0132).
        server =
                NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                        .addService(new Service())
                        .intercept(new HeaderRecorder())
                        .build()
                        .start();
    }

    /** Returns the endpoint a component under test is pointed at. */
    public EmulatorEndpoint endpoint() {
        return EmulatorEndpoint.parse("127.0.0.1:" + server.getPort(), "emulatorEndpoint");
    }

    /** Returns the endpoint as the {@code host:port} text a Table option carries. */
    public String endpointText() {
        return "127.0.0.1:" + server.getPort();
    }

    /** Returns every request received so far, in arrival order. */
    public List<Message> requests() {
        return List.copyOf(requests);
    }

    /** Returns the requests of one type received so far, in arrival order. */
    public <M extends Message> List<M> requests(Class<M> type) {
        return requests.stream().filter(type::isInstance).map(type::cast).toList();
    }

    /** Returns the name of every metadata header any request has carried so far. */
    public Set<String> headers() {
        return Set.copyOf(headers);
    }

    /** Fails the next request that names one target, whatever its method, with the given status. */
    public void failNext(io.grpc.Status status) {
        failures.add(status);
    }

    @Override
    public void close() throws Exception {
        server.shutdownNow();
        if (!server.awaitTermination(10, TimeUnit.SECONDS)) {
            throw new IllegalStateException("The local Bigtable service did not terminate.");
        }
    }

    private final class HeaderRecorder implements ServerInterceptor {

        @Override
        public <Q, A> ServerCall.Listener<Q> interceptCall(
                ServerCall<Q, A> call, Metadata metadata, ServerCallHandler<Q, A> next) {
            headers.addAll(metadata.keys());
            return next.startCall(call, metadata);
        }
    }

    private final class Service extends BigtableGrpc.BigtableImplBase {

        /**
         * Refuses a request that does not name exactly one target, as the service does, and answers
         * one a test asked to {@link #failNext(io.grpc.Status) fail}.
         */
        private boolean namesOneTarget(String table, String view, StreamObserver<?> response) {
            return namesOneTarget(table, view, "", response);
        }

        private boolean namesOneTarget(
                String table, String view, String materializedView, StreamObserver<?> response) {
            int named =
                    (table.isEmpty() ? 0 : 1)
                            + (view.isEmpty() ? 0 : 1)
                            + (materializedView.isEmpty() ? 0 : 1);
            if (named != 1) {
                response.onError(
                        io.grpc.Status.INVALID_ARGUMENT
                                .withDescription("expected exactly one of table and view names")
                                .asRuntimeException());
                return false;
            }
            io.grpc.Status failure = failures.poll();
            if (failure != null) {
                response.onError(failure.asRuntimeException());
                return false;
            }
            return true;
        }

        @Override
        public void readRows(ReadRowsRequest request, StreamObserver<ReadRowsResponse> response) {
            requests.add(request);
            if (!namesOneTarget(
                    request.getTableName(),
                    request.getAuthorizedViewName(),
                    request.getMaterializedViewName(),
                    response)) {
                return;
            }
            response.onCompleted();
        }

        @Override
        public void sampleRowKeys(
                SampleRowKeysRequest request, StreamObserver<SampleRowKeysResponse> response) {
            requests.add(request);
            if (!namesOneTarget(
                    request.getTableName(),
                    request.getAuthorizedViewName(),
                    request.getMaterializedViewName(),
                    response)) {
                return;
            }
            response.onNext(
                    SampleRowKeysResponse.newBuilder()
                            .setRowKey(ByteString.EMPTY)
                            .setOffsetBytes(0)
                            .build());
            response.onCompleted();
        }

        @Override
        public void mutateRows(
                MutateRowsRequest request, StreamObserver<MutateRowsResponse> response) {
            requests.add(request);
            if (!namesOneTarget(
                    request.getTableName(), request.getAuthorizedViewName(), response)) {
                return;
            }
            MutateRowsResponse.Builder answer = MutateRowsResponse.newBuilder();
            for (int i = 0; i < request.getEntriesCount(); i++) {
                answer.addEntries(
                        MutateRowsResponse.Entry.newBuilder()
                                .setIndex(i)
                                .setStatus(Status.newBuilder().setCode(Code.OK_VALUE)));
            }
            response.onNext(answer.build());
            response.onCompleted();
        }

        @Override
        public void checkAndMutateRow(
                CheckAndMutateRowRequest request,
                StreamObserver<CheckAndMutateRowResponse> response) {
            requests.add(request);
            if (!namesOneTarget(
                    request.getTableName(), request.getAuthorizedViewName(), response)) {
                return;
            }
            response.onNext(CheckAndMutateRowResponse.newBuilder().build());
            response.onCompleted();
        }

        @Override
        public void readModifyWriteRow(
                ReadModifyWriteRowRequest request,
                StreamObserver<ReadModifyWriteRowResponse> response) {
            requests.add(request);
            if (!namesOneTarget(
                    request.getTableName(), request.getAuthorizedViewName(), response)) {
                return;
            }
            response.onNext(
                    ReadModifyWriteRowResponse.newBuilder()
                            .setRow(Row.newBuilder().setKey(request.getRowKey()))
                            .build());
            response.onCompleted();
        }

        /** Answers one heartbeat and leaves the stream open, as a quiet partition does. */
        @Override
        public void readChangeStream(
                ReadChangeStreamRequest request,
                StreamObserver<ReadChangeStreamResponse> response) {
            requests.add(request);
            if (!namesOneTarget(request.getTableName(), "", response)) {
                return;
            }
            response.onNext(
                    ReadChangeStreamResponse.newBuilder()
                            .setHeartbeat(
                                    ReadChangeStreamResponse.Heartbeat.newBuilder()
                                            .setContinuationToken(
                                                    StreamContinuationToken.newBuilder()
                                                            .setToken("token")
                                                            .setPartition(
                                                                    StreamPartition.newBuilder()
                                                                            .setRowRange(
                                                                                    RowRange
                                                                                            .getDefaultInstance())))
                                            .setEstimatedLowWatermark(
                                                    Timestamp.newBuilder().setSeconds(1)))
                            .build());
        }
    }
}
