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

package io.github.flink.gcp.connector.pubsub.deadletter;

import com.google.protobuf.ByteString;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.PushConfig;
import com.google.pubsub.v1.SubscriptionName;
import com.google.pubsub.v1.TopicName;
import io.github.flink.gcp.connector.base.failure.DefaultFailureHandlerContext;
import io.github.flink.gcp.connector.base.failure.FailedElement;
import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.pubsub.sink.TopicDestination;
import io.github.flink.gcp.connector.testutils.EventLoopObserver;
import io.github.flink.gcp.connector.testutils.GrpcEventLoopThreads;
import io.github.flink.gcp.connector.testutils.StubWriterInitContext;
import io.github.flink.gcp.connector.testutils.TestSinkWriterMetricGroup;
import io.github.flink.gcp.connector.testutils.pubsub.PubSubEmulatorContainers;
import io.github.flink.gcp.connector.testutils.pubsub.PubSubTestClients;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.PubSubEmulatorContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Round trip for {@link PubSubDeadLetterQueue} against the Pub/Sub emulator: what a handler offers
 * comes back out of a subscription with its payload and its five attributes, and a traced queue's
 * span context with them.
 *
 * <p>Emulator evidence is enough for this one, unusually: nothing here depends on a behaviour the
 * emulator is known to fake — it is a plain publish and pull, with no create-option knob, no
 * ordering and no dead-letter policy involved.
 */
@Testcontainers
@Timeout(180)
class PubSubDeadLetterQueueITCase {

    private static final String PROJECT = "it-project";

    private static final Duration PULL_DEADLINE = Duration.ofSeconds(30);

    @Container
    private static final PubSubEmulatorContainer EMULATOR = PubSubEmulatorContainers.newContainer();

    private static PubSubTestClients clients;

    private static final AtomicInteger NAMES = new AtomicInteger();

    @BeforeAll
    static void createClients() throws IOException {
        clients = PubSubTestClients.forEmulator(EMULATOR.getEmulatorEndpoint());
    }

    @AfterAll
    static void closeClients() {
        if (clients != null) {
            clients.close();
        }
    }

    /** A failed element standing in for another connector's — the case this queue exists for. */
    private static final class StubElement implements FailedElement {

        @Nullable private final ByteString payload;

        private StubElement(@Nullable ByteString payload) {
            this.payload = payload;
        }

        @Override
        public String getConnector() {
            return "bigquery";
        }

        @Override
        public String describeDestination() {
            return "it-project.it_dataset.orders";
        }

        @Override
        @Nullable
        public ByteString getPayloadBytes() {
            return payload;
        }

        @Override
        public String getErrorMessage() {
            return "The row was rejected.";
        }

        @Override
        @Nullable
        public Throwable getCause() {
            return new IllegalStateException("not carried in the envelope");
        }
    }

    @Test
    void offersFlushesAndTheMessagesComeBackOut() throws Exception {
        try (Fixture fixture = newFixture()) {
            Instant before = Instant.now();
            fixture.queue.open(DefaultFailureHandlerContext.of(new StubWriterInitContext(3)));
            fixture.queue.offer(new StubElement(ByteString.copyFromUtf8("row one")));
            fixture.queue.offer(new StubElement(ByteString.copyFromUtf8("row two")));
            assertThat(fixture.queue.getInFlightMessages()).isEqualTo(2);
            fixture.queue.flush();
            // Awaited and released: a flush that left them behind would await the same futures
            // again at the next checkpoint, and grow without bound.
            assertThat(fixture.queue.getInFlightMessages()).isZero();

            List<PubsubMessage> pulled =
                    clients.pullMessagesUntil(fixture.subscriptionPath, 2, PULL_DEADLINE);

            assertThat(pulled).hasSize(2);
            assertThat(pulled)
                    .extracting(message -> message.getData().toStringUtf8())
                    .containsExactlyInAnyOrder("row one", "row two");
            PubsubMessage message = pulled.get(0);
            assertThat(message.getAttributesMap())
                    .containsEntry("dlq-connector", "bigquery")
                    .containsEntry("dlq-destination", "it-project.it_dataset.orders")
                    .containsEntry("dlq-error", "The row was rejected.")
                    .containsEntry("dlq-subtask", "3");
            assertThat(
                            Instant.from(
                                    DateTimeFormatter.ISO_INSTANT.parse(
                                            message.getAttributesMap().get("dlq-timestamp"))))
                    .isBetween(before, Instant.now());
        }
    }

    /**
     * The queue's publisher runs on the connector's own gRPC event-loop group and stops it when the
     * queue closes (ADR-0208, #2263). A group left running by an earlier class in this reused fork
     * would make the checks pass or fail for the wrong reason, so it is ruled out first; the
     * harness's own clients run on gRPC's group, not this one.
     */
    @Test
    void thePublisherRunsOnTheEventLoopGroupAndStopsItOnClose() throws Exception {
        assertThat(
                        EventLoopObserver.awaitNoGroup(
                                GrpcEventLoops::isRunning, Duration.ofSeconds(60)))
                .as(
                        "no lease and no %s* thread before the queue opens: an earlier class in this fork left"
                                + " the group running",
                        GrpcEventLoopThreads.PREFIX)
                .isTrue();
        EventLoopObserver.LoopStarts starts =
                EventLoopObserver.loopStartsFromNow(
                        GrpcEventLoops::isRunning, GrpcEventLoops::loopsStartedWhileRunning);
        Fixture fixture = newFixture();
        try {
            fixture.queue.open(DefaultFailureHandlerContext.of(new StubWriterInitContext(0)));
            fixture.queue.offer(new StubElement(ByteString.copyFromUtf8("event loop")));
            fixture.queue.flush();

            assertThat(starts.anyStarted())
                    .as("a group event loop started while the queue is open")
                    .isTrue();
            assertThat(GrpcEventLoops.isRunning()).as("the queue still holds its lease").isTrue();
        } finally {
            fixture.close();
        }

        assertThat(GrpcEventLoopThreads.awaitNone())
                .as("no %s* thread once the queue closed", GrpcEventLoopThreads.PREFIX)
                .isTrue();
        assertThat(clients.pullMessagesUntil(fixture.subscriptionPath, 1, PULL_DEADLINE))
                .hasSize(1);
    }

    @Test
    void carriesAnElementWhoseSerializationFailedWithEmptyData() throws Exception {
        try (Fixture fixture = newFixture()) {
            fixture.queue.open(DefaultFailureHandlerContext.of(new StubWriterInitContext(0)));
            fixture.queue.offer(new StubElement(null));
            fixture.queue.flush();

            List<PubsubMessage> pulled =
                    clients.pullMessagesUntil(fixture.subscriptionPath, 1, PULL_DEADLINE);

            assertThat(pulled).hasSize(1);
            assertThat(pulled.get(0).getData()).isEqualTo(ByteString.EMPTY);
            assertThat(pulled.get(0).getAttributesMap()).containsEntry("dlq-connector", "bigquery");
        }
    }

    @Test
    void writeThroughPublishesWithoutWaitingForAFlush() throws Exception {
        try (Fixture fixture = newFixture(PubSubDeadLetterQueue.WRITE_THROUGH)) {
            StubWriterInitContext context = new StubWriterInitContext(0);
            fixture.queue.open(DefaultFailureHandlerContext.of(context));
            fixture.queue.offer(new StubElement(ByteString.copyFromUtf8("durable already")));

            // The point of the mode: offer returned only once the publish was acknowledged, so
            // nothing is in flight and the message is already in the topic — and the confirmed
            // count says so without a flush, which is what makes it a confirmation count.
            assertThat(fixture.queue.getInFlightMessages()).isZero();
            assertThat(context.getSinkWriterMetricGroup().counterValue("deadLettersPublished"))
                    .isEqualTo(1);
            assertThat(clients.pullMessagesUntil(fixture.subscriptionPath, 1, PULL_DEADLINE))
                    .hasSize(1);
        }
    }

    /**
     * The metrics against a live topic: the confirmed count moves when the service has answered,
     * which under the default bound is at the flush and not at the offers. The unit tests pin the
     * same rule against fake futures; this one pins it against a real client, where a mutant
     * counting at the hand-off would report two before the flush.
     */
    @Test
    void theConfirmedCountMovesAtTheFlushAndTheGaugeEmpties() throws Exception {
        try (Fixture fixture = newFixture()) {
            StubWriterInitContext context = new StubWriterInitContext(0);
            TestSinkWriterMetricGroup group = context.getSinkWriterMetricGroup();
            fixture.queue.open(DefaultFailureHandlerContext.of(context));

            fixture.queue.offer(new StubElement(ByteString.copyFromUtf8("row one")));
            fixture.queue.offer(new StubElement(ByteString.copyFromUtf8("row two")));

            assertThat(group.<Integer>gaugeValue("inFlightDeadLetters")).isEqualTo(2);
            assertThat(group.counterValue("deadLettersPublished")).isZero();

            fixture.queue.flush();

            assertThat(group.counterValue("deadLettersPublished")).isEqualTo(2);
            assertThat(group.<Integer>gaugeValue("inFlightDeadLetters")).isZero();
            assertThat(clients.pullMessagesUntil(fixture.subscriptionPath, 2, PULL_DEADLINE))
                    .hasSize(2);
        }
    }

    @Test
    void theBoundAwaitsWhileTheDefaultKeepsBuffering() throws Exception {
        try (Fixture bounded = newFixture(2)) {
            bounded.queue.open(DefaultFailureHandlerContext.of(new StubWriterInitContext(0)));
            bounded.queue.offer(new StubElement(ByteString.copyFromUtf8("one")));
            assertThat(bounded.queue.getInFlightMessages()).isEqualTo(1);

            // The second offer reaches the bound and awaits both, so the buffer is empty again.
            bounded.queue.offer(new StubElement(ByteString.copyFromUtf8("two")));
            assertThat(bounded.queue.getInFlightMessages()).isZero();

            bounded.queue.offer(new StubElement(ByteString.copyFromUtf8("three")));
            bounded.queue.flush();
            assertThat(clients.pullMessagesUntil(bounded.subscriptionPath, 3, PULL_DEADLINE))
                    .hasSize(3);
        }
    }

    @Test
    void unboundedBuffersEverythingUntilTheFlush() throws Exception {
        try (Fixture fixture = newFixture(PubSubDeadLetterQueue.UNBOUNDED)) {
            fixture.queue.open(DefaultFailureHandlerContext.of(new StubWriterInitContext(0)));
            for (int i = 0; i < 3; i++) {
                fixture.queue.offer(new StubElement(ByteString.copyFromUtf8("row " + i)));
            }

            // Nothing awaited before the flush, whatever the count: this is the one mode whose
            // memory this queue does not bound.
            assertThat(fixture.queue.getInFlightMessages()).isEqualTo(3);
            fixture.queue.flush();
            assertThat(clients.pullMessagesUntil(fixture.subscriptionPath, 3, PULL_DEADLINE))
                    .hasSize(3);
        }
    }

    /**
     * With tracing enabled the client records a {@code PRODUCER} span per dead letter into the
     * supplied instance and writes its context into the message, beside the envelope's attributes.
     */
    @Test
    void aTracedQueueRecordsTheClientsSpanAndCarriesItsContext() throws Exception {
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        try (OpenTelemetrySdk sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(
                                SdkTracerProvider.builder()
                                        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                                        .build())
                        .build()) {
            try (Fixture fixture =
                    newFixture(
                            PubSubDeadLetterQueue.DEFAULT_MAX_IN_FLIGHT_MESSAGES,
                            builder -> builder.enableOpenTelemetryTracing(() -> sdk))) {
                fixture.queue.open(DefaultFailureHandlerContext.of(new StubWriterInitContext(0)));
                fixture.queue.offer(new StubElement(ByteString.copyFromUtf8("traced")));
                fixture.queue.flush();

                List<PubsubMessage> pulled =
                        clients.pullMessagesUntil(fixture.subscriptionPath, 1, PULL_DEADLINE);

                assertThat(pulled).hasSize(1);
                SpanData producer = awaitProducerSpan(exporter);
                assertThat(pulled.get(0).getAttributesMap())
                        .containsEntry("dlq-connector", "bigquery")
                        .hasEntrySatisfying(
                                "googclient_traceparent",
                                traceparent ->
                                        // W3C form, so that a subscriber can extract the context.
                                        assertThat(traceparent)
                                                .matches(
                                                        "00-"
                                                                + producer.getTraceId()
                                                                + "-"
                                                                + producer.getSpanId()
                                                                + "-[0-9a-f]{2}"));
            }
        }
    }

    /**
     * Left unset, the queue records nothing even where the global instance would record, and writes
     * no trace context into the dead letter: an untraced queue must not fall back to the global.
     */
    @Test
    void anUntracedQueueIgnoresARecordingGlobalInstance() throws Exception {
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        GlobalOpenTelemetry.resetForTest();
        try (OpenTelemetrySdk sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(
                                SdkTracerProvider.builder()
                                        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                                        .build())
                        .buildAndRegisterGlobal()) {
            try (Fixture fixture = newFixture()) {
                fixture.queue.open(DefaultFailureHandlerContext.of(new StubWriterInitContext(0)));
                fixture.queue.offer(new StubElement(ByteString.copyFromUtf8("untraced")));
                fixture.queue.flush();

                List<PubsubMessage> pulled =
                        clients.pullMessagesUntil(fixture.subscriptionPath, 1, PULL_DEADLINE);

                assertThat(pulled).hasSize(1);
                assertThat(pulled.get(0).getAttributesMap())
                        .containsEntry("dlq-connector", "bigquery")
                        .doesNotContainKeys("googclient_traceparent", "googclient_tracestate");
            }
            assertThat(exporter.getFinishedSpanItems()).isEmpty();
        } finally {
            GlobalOpenTelemetry.resetForTest();
        }
    }

    /** The span ends on the client's callback thread, which may run after the flush returns. */
    private static SpanData awaitProducerSpan(InMemorySpanExporter exporter)
            throws InterruptedException {
        long deadline = System.nanoTime() + PULL_DEADLINE.toNanos();
        while (true) {
            for (SpanData span : exporter.getFinishedSpanItems()) {
                if (span.getKind() == SpanKind.PRODUCER) {
                    return span;
                }
            }
            assertThat(System.nanoTime())
                    .as(
                            "no finished PRODUCER span within %s; finished: %s",
                            PULL_DEADLINE, exporter.getFinishedSpanItems())
                    .isLessThan(deadline);
            Thread.sleep(50);
        }
    }

    @Test
    void servesAHandlerThroughSendToDeadLetterQueue() throws Exception {
        Fixture fixture = newFixture();
        FailureHandler<FailedElement> handler = FailureHandler.sendToDeadLetterQueue(fixture.queue);

        // The lifecycle a sink writer drives, through the built-in handler rather than directly.
        handler.open(DefaultFailureHandlerContext.of(new StubWriterInitContext(1)));
        try {
            handler.handle(new StubElement(ByteString.copyFromUtf8("through the handler")));
            handler.flush();
        } finally {
            handler.close();
        }

        assertThat(clients.pullMessagesUntil(fixture.subscriptionPath, 1, PULL_DEADLINE))
                .singleElement()
                .satisfies(
                        message ->
                                assertThat(message.getData().toStringUtf8())
                                        .isEqualTo("through the handler"));
    }

    private Fixture newFixture() {
        return newFixture(PubSubDeadLetterQueue.DEFAULT_MAX_IN_FLIGHT_MESSAGES);
    }

    /** Creates a topic and a subscription of its own, plus a queue publishing to that topic. */
    private Fixture newFixture(int maxInFlightMessages) {
        return newFixture(maxInFlightMessages, UnaryOperator.identity());
    }

    /** As {@link #newFixture(int)}, with further settings applied to the queue's builder. */
    private Fixture newFixture(
            int maxInFlightMessages, UnaryOperator<PubSubDeadLetterQueue.Builder> settings) {
        String name = "dlq-" + NAMES.incrementAndGet();
        TopicDestination topic = TopicDestination.of(PROJECT, name);
        clients.topicAdmin().createTopic(TopicName.of(PROJECT, name));
        String subscriptionPath = SubscriptionName.of(PROJECT, name).toString();
        clients.subscriptionAdmin()
                .createSubscription(
                        SubscriptionName.of(PROJECT, name),
                        TopicName.of(PROJECT, name),
                        PushConfig.getDefaultInstance(),
                        10);
        return new Fixture(
                settings.apply(
                                PubSubDeadLetterQueue.builder()
                                        .topic(topic)
                                        .emulatorEndpoint(EMULATOR.getEmulatorEndpoint())
                                        .maxInFlightMessages(maxInFlightMessages))
                        .build(),
                subscriptionPath);
    }

    /** A queue and the subscription its topic feeds; closes the queue at the end of a test. */
    private static final class Fixture implements AutoCloseable {
        private final PubSubDeadLetterQueue queue;
        private final String subscriptionPath;

        private Fixture(PubSubDeadLetterQueue queue, String subscriptionPath) {
            this.queue = queue;
            this.subscriptionPath = subscriptionPath;
        }

        @Override
        public void close() throws Exception {
            queue.close();
        }
    }
}
