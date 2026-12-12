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

package io.github.flink.gcp.connector.pubsub.sink.writer;

import com.google.api.core.ApiFuture;
import com.google.cloud.pubsub.v1.Publisher;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.PublishRequest;
import com.google.pubsub.v1.PublishResponse;
import com.google.pubsub.v1.PubsubMessage;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.pubsub.sink.PubSubPublisherOptions;
import io.github.flink.gcp.connector.pubsub.sink.TopicDestination;
import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import javax.annotation.Nullable;

import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the compression knobs do on the wire: a request goes out gzip-compressed, which gRPC
 * announces in its {@code grpc-encoding} header, only with compression enabled and only when the
 * whole request reaches the threshold. The publisher is built by the production factory, in its
 * emulator mode, against a local Publisher service that records each request and its header; the
 * server decompresses a gzip request itself, so each recorded request is what the publisher sent.
 */
@Timeout(60)
class PublisherCompressionTest {

    private static final Metadata.Key<String> MESSAGE_ENCODING =
            Metadata.Key.of("grpc-encoding", Metadata.ASCII_STRING_MARSHALLER);

    /** The Publish method, declared here: the generated gRPC stubs are not on the classpath. */
    private static final MethodDescriptor<PublishRequest, PublishResponse> PUBLISH =
            MethodDescriptor.<PublishRequest, PublishResponse>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName("google.pubsub.v1.Publisher/Publish")
                    .setRequestMarshaller(
                            ProtoUtils.marshaller(PublishRequest.getDefaultInstance()))
                    .setResponseMarshaller(
                            ProtoUtils.marshaller(PublishResponse.getDefaultInstance()))
                    .build();

    private static final TopicDestination TOPIC = TopicDestination.of("test-project", "t");

    private final List<Received> received = new CopyOnWriteArrayList<>();

    private Server server;

    @BeforeEach
    void startServer() throws Exception {
        ServerServiceDefinition publisher =
                ServerServiceDefinition.builder("google.pubsub.v1.Publisher")
                        .addMethod(
                                PUBLISH,
                                ServerCalls.asyncUnaryCall(
                                        (PublishRequest request,
                                                StreamObserver<PublishResponse> responses) -> {
                                            PublishResponse.Builder response =
                                                    PublishResponse.newBuilder();
                                            for (int i = 0; i < request.getMessagesCount(); i++) {
                                                response.addMessageIds("id-" + i);
                                            }
                                            received.add(new Received(request, ENCODING.get()));
                                            responses.onNext(response.build());
                                            responses.onCompleted();
                                        }))
                        .build();
        server =
                NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                        .addService(ServerInterceptors.intercept(publisher, new EncodingRecorder()))
                        .build()
                        .start();
    }

    @AfterEach
    void stopServer() throws Exception {
        if (server == null) {
            return;
        }
        server.shutdownNow();
        server.awaitTermination(10, TimeUnit.SECONDS);
    }

    @Test
    void aRequestIsNotCompressedByDefault() throws Exception {
        publish(PubSubPublisherOptions.defaults(), message(2_048));

        assertThat(received).singleElement().satisfies(r -> assertThat(r.encoding).isNull());
    }

    /**
     * The threshold is compared with the whole request, not with each message: neither message
     * reaches it alone, and the batch they share does.
     */
    @Test
    void aBatchReachingTheThresholdIsCompressedThoughNoMessageDoes() throws Exception {
        PubSubPublisherOptions options =
                batchingTwo().enableCompression(true).compressionBytesThreshold(1_000).build();

        publish(options, message(600), message(600));

        assertThat(received)
                .singleElement()
                .satisfies(
                        r -> {
                            assertThat(r.request.getMessagesCount()).isEqualTo(2);
                            assertThat(r.request.getSerializedSize()).isGreaterThan(1_000);
                            assertThat(r.encoding).isEqualTo("gzip");
                            // Decompressed by the server, so the payload arrived intact.
                            assertThat(r.request.getMessages(0).getData())
                                    .isEqualTo(message(600).getData());
                        });
    }

    /**
     * One of the messages above, alone: below the configured threshold, though above the SDK's, so
     * this also shows that the configured threshold reached the publisher.
     */
    @Test
    void aRequestBelowTheThresholdIsNotCompressed() throws Exception {
        PubSubPublisherOptions options =
                batchingTwo().enableCompression(true).compressionBytesThreshold(1_000).build();

        publish(options, message(600));

        assertThat(received)
                .singleElement()
                .satisfies(
                        r -> {
                            assertThat(r.request.getSerializedSize()).isBetween(240, 1_000);
                            assertThat(r.encoding).isNull();
                        });
    }

    /**
     * Without a threshold the SDK's own applies: a request just below 240 B goes out plain and one
     * just above it compressed, so a threshold forwarded where none was set fails one of the two.
     */
    @Test
    void compressionAloneUsesTheSdkThreshold() throws Exception {
        PubSubPublisherOptions options = batchingTwo().enableCompression(true).build();

        publish(options, message(150));
        publish(options, message(300));

        assertThat(received).hasSize(2);
        assertThat(received.get(0).request.getSerializedSize()).isLessThan(240);
        assertThat(received.get(0).encoding).isNull();
        assertThat(received.get(1).request.getSerializedSize()).isGreaterThan(240);
        assertThat(received.get(1).encoding).isEqualTo("gzip");
    }

    /**
     * Pins the SDK constant that the reference documentation states as the default threshold, so an
     * SDK upgrade that moves it fails here; the documentation itself is not read.
     */
    @Test
    void theSdkDefaultThresholdIsTheDocumentedOne() throws Exception {
        Field field =
                Publisher.Builder.class.getDeclaredField("DEFAULT_COMPRESSION_BYTES_THRESHOLD");
        field.setAccessible(true);

        assertThat(field.get(null)).isEqualTo(240L);
    }

    /**
     * Batching that closes a request once it holds two messages, so the two published together
     * travel in one request; the byte threshold is well above them and the delay far beyond the
     * test, and a single message leaves on the flush.
     */
    private static PubSubPublisherOptions.Builder batchingTwo() {
        return PubSubPublisherOptions.builder()
                .batchElementCountThreshold(2)
                .batchRequestByteThreshold(100_000)
                .batchDelayThreshold(Duration.ofMinutes(5));
    }

    private void publish(PubSubPublisherOptions options, PubsubMessage... messages)
            throws Exception {
        DefaultPublisherFactory factory =
                new DefaultPublisherFactory(
                        options,
                        ClientEndpoint.emulator(
                                EmulatorEndpoint.parse(
                                        "127.0.0.1:" + server.getPort(), "emulatorEndpoint")));
        try (TopicPublisher publisher = factory.create(TOPIC)) {
            List<ApiFuture<String>> ids = new ArrayList<>();
            for (PubsubMessage message : messages) {
                ids.add(publisher.publish(message));
            }
            publisher.flushOutstanding();
            for (ApiFuture<String> id : ids) {
                id.get(30, TimeUnit.SECONDS);
            }
            publisher.shutdown();
        }
    }

    /** A message whose data is {@code size} bytes of JSON-like, compressible text. */
    private static PubsubMessage message(int size) {
        StringBuilder data = new StringBuilder(size);
        while (data.length() < size) {
            data.append("{\"k\":\"v\"}");
        }
        data.setLength(size);
        return PubsubMessage.newBuilder().setData(ByteString.copyFromUtf8(data.toString())).build();
    }

    /** The encoding header of the call the handler is serving, handed over on the call's thread. */
    private static final ThreadLocal<String> ENCODING = new ThreadLocal<>();

    /**
     * Records the request's {@code grpc-encoding} header for the handler. The listener's {@code
     * onHalfClose}, which runs the unary handler, is on the same thread as the wrapped call.
     */
    private static final class EncodingRecorder implements ServerInterceptor {
        @Override
        public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                ServerCall<ReqT, RespT> call,
                Metadata headers,
                ServerCallHandler<ReqT, RespT> next) {
            String encoding = headers.get(MESSAGE_ENCODING);
            ServerCall.Listener<ReqT> delegate = next.startCall(call, headers);
            return new ForwardingServerCallListener.SimpleForwardingServerCallListener<ReqT>(
                    delegate) {
                @Override
                public void onHalfClose() {
                    ENCODING.set(encoding);
                    try {
                        super.onHalfClose();
                    } finally {
                        ENCODING.remove();
                    }
                }
            };
        }
    }

    private static final class Received {
        final PublishRequest request;
        @Nullable final String encoding;

        Received(PublishRequest request, @Nullable String encoding) {
            this.request = request;
            this.encoding = encoding;
        }
    }
}
