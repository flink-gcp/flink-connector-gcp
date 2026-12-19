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

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.testutils.LogCapture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/** Lifecycle and deletion tests for {@link GcsStagingStorage}. */
class GcsStagingStorageTest {

    private static final String BUCKET = "staging-bucket";

    /**
     * Six attempts a millisecond apart, without jitter so the tests are deterministic. The clients
     * here are built without retries, so every retry a test sees is the deletion's own.
     */
    private static final RetrySchedule RETRIES = new RetrySchedule(1, 1, 6, 0);

    private FakeGcsBatchEndpoint endpoint;
    private GcsStagingStorage storage;

    @BeforeEach
    void setUp() throws IOException {
        endpoint = new FakeGcsBatchEndpoint();
        storage =
                GcsStagingStorage.withClient(
                        StorageOptions.http()
                                .setHost(endpoint.url())
                                .setProjectId("test-project")
                                .setCredentials(NoCredentials.getInstance())
                                .setRetrySettings(ServiceOptions.getNoRetrySettings())
                                .build()
                                .getService());
    }

    @AfterEach
    void tearDown() {
        endpoint.close();
    }

    @Test
    void closingAnInstanceThatNeverBuiltAClientDoesNothing() {
        // Every subtask deserializes an instance whose client is built on first use, and a
        // committer that commits nothing never asks for one. Closing must therefore tolerate the
        // client being absent — Flink calls close() on the writer and the committer either way.
        //
        // This is the whole of what a unit test can say about this close(): on the HTTP transport,
        // closing a real client is the interface's inherited no-op, so there is nothing to observe.
        assertThatCode(new GcsStagingStorage()::close).doesNotThrowAnyException();
    }

    @Test
    void objectsAnEarlierAttemptAlreadyDeletedAreNotFailures() {
        // A commit that re-attaches to a load job an earlier attempt completed deletes the staging
        // objects that attempt most likely deleted already, and the service answers 404 for each.
        endpoint.answer("a.avro", 404);
        endpoint.answer("b.avro", 404);
        endpoint.answer("c.avro", 204);

        StagingStorage.DeletionResult result;
        try (LogCapture logs = LogCapture.of(GcsStagingStorage.class, LogCapture.Level.DEBUG)) {
            result = storage.deleteObjects(uris("a.avro", "b.avro", "c.avro"), RETRIES);

            assertThat(logs.getMessages()).isEmpty();
        }
        assertCounts(result, 1, 2, 0);
        assertThat(result.getFirstFailure()).isNull();
        assertThat(endpoint.deleted()).containsExactly("a.avro", "b.avro", "c.avro");
    }

    @Test
    void aRefusedDeletionIsCountedWithItsCause() {
        endpoint.answer("deleted.avro", 204);
        endpoint.answer("missing.avro", 404);
        endpoint.answer("refused.avro", 403);
        endpoint.answer("throttled.avro", 429);

        StagingStorage.DeletionResult result =
                storage.deleteObjects(
                        uris("deleted.avro", "missing.avro", "throttled.avro", "refused.avro"),
                        RETRIES);

        assertCounts(result, 1, 1, 2);
        // The refusal is reported rather than the throttling, which comes first in the batch but
        // was retried before it failed.
        assertThat(result.getFirstFailure())
                .isInstanceOfSatisfying(
                        StorageException.class,
                        failure -> assertThat(failure.getCode()).isEqualTo(403));
        // A refusal is not retried; the throttled deletion is, until the six attempts are spent.
        assertThat(Collections.frequency(endpoint.deleted(), "refused.avro")).isEqualTo(1);
        assertThat(Collections.frequency(endpoint.deleted(), "throttled.avro")).isEqualTo(6);
        assertThat(endpoint.requestSizes()).containsExactly(4, 1, 1, 1, 1, 1);
    }

    /**
     * The client does not retry the requests inside a batch, so a deletion that fails with a
     * retryable error is sent again, alone, and a deletion that succeeded is not.
     */
    @Test
    void aTransientlyFailedDeletionIsRetried() {
        endpoint.answer("flaky.avro", 503, 204);
        endpoint.answer("ok.avro", 204);

        StagingStorage.DeletionResult result =
                storage.deleteObjects(uris("flaky.avro", "ok.avro"), RETRIES);

        assertCounts(result, 2, 0, 0);
        assertThat(result.getFirstFailure()).isNull();
        assertThat(endpoint.deleted()).containsExactly("flaky.avro", "ok.avro", "flaky.avro");
        assertThat(endpoint.requestSizes()).containsExactly(2, 1);
    }

    /**
     * A failure the service reported after deleting the object anyway leaves nothing for the retry
     * to delete, and the retry counts the object as not found.
     */
    @Test
    void aRetryThatFindsTheObjectGoneCountsItAsNotFound() {
        endpoint.answer("a.avro", 503, 404);

        StagingStorage.DeletionResult result = storage.deleteObjects(uris("a.avro"), RETRIES);

        assertCounts(result, 0, 1, 0);
        assertThat(endpoint.requestSizes()).containsExactly(1, 1);
    }

    @Test
    void aRequestThatFailsAsAWholeWithARetryableErrorIsRetried() {
        endpoint.failRequest(1, 503);
        endpoint.answer("a.avro", 204);
        endpoint.answer("b.avro", 204);

        StagingStorage.DeletionResult result;
        try (LogCapture warnings = LogCapture.of(GcsStagingStorage.class)) {
            result = storage.deleteObjects(uris("a.avro", "b.avro"), RETRIES);

            assertThat(warnings.getMessages())
                    .containsExactly("Could not complete a batched delete of 2 staging objects");
        }
        assertCounts(result, 2, 0, 0);
        assertThat(endpoint.requestSizes()).containsExactly(2, 2);
    }

    /** The retries are bounded by the schedule's attempts, here three. */
    @Test
    void theRetriesStopWhenTheAttemptsAreSpent() {
        endpoint.answer("down.avro", 503);
        endpoint.answer("ok.avro", 204);

        StagingStorage.DeletionResult result =
                storage.deleteObjects(uris("down.avro", "ok.avro"), new RetrySchedule(1, 1, 3, 0));

        assertCounts(result, 1, 0, 1);
        // With no failure that was not retried, the last retryable one is reported.
        assertThat(result.getFirstFailure())
                .isInstanceOfSatisfying(
                        StorageException.class,
                        failure -> assertThat(failure.getCode()).isEqualTo(503));
        assertThat(endpoint.requestSizes()).containsExactly(2, 1, 1);
    }

    /** A schedule that allows a single attempt turns the retries off. */
    @Test
    void aSingleAttemptIsNotRetried() {
        endpoint.answer("down.avro", 503);

        StagingStorage.DeletionResult result =
                storage.deleteObjects(uris("down.avro"), new RetrySchedule(1, 1, 1, 0));

        assertCounts(result, 0, 0, 1);
        assertThat(endpoint.requestSizes()).containsExactly(1);
    }

    /**
     * The call waits between attempts, and an interrupt, which the committer's deleter sends a
     * running batch at close, ends that wait at once rather than after the backoff, and leaves its
     * status set. The interrupt is sent from another thread once the caller is in a timed wait,
     * which the jittered backoff of at least 45 minutes is; the HTTP exchange before it does not
     * wait that way.
     */
    @Test
    @Timeout(30)
    void anInterruptEndsTheWaitForARetry() throws Exception {
        endpoint.answer("down.avro", 503);
        RetrySchedule hourly =
                new RetrySchedule(3_600_000, 3_600_000, 6, RetrySchedule.DEFAULT_JITTER_RATIO);
        Thread caller = Thread.currentThread();
        CompletableFuture<Void> interrupter =
                CompletableFuture.runAsync(
                        () -> {
                            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                            while (caller.getState() != Thread.State.TIMED_WAITING
                                    && System.nanoTime() - deadline < 0) {
                                Thread.onSpinWait();
                            }
                            caller.interrupt();
                        });

        StagingStorage.DeletionResult result;
        try (LogCapture warnings = LogCapture.of(GcsStagingStorage.class)) {
            result = storage.deleteObjects(uris("down.avro"), hourly);

            assertThat(warnings.getMessages())
                    .containsExactly(
                            "Interrupted while waiting to retry the deletion of 1 staging"
                                    + " objects");
        } finally {
            // Cleared before waiting for the interrupter, whose future may not be complete yet and
            // whose get() would otherwise throw on the status the call left set.
            boolean interrupted = Thread.interrupted();
            interrupter.get(10, TimeUnit.SECONDS);
            assertThat(interrupted).as("the interrupt status is left set").isTrue();
        }
        assertCounts(result, 0, 0, 1);
        assertThat(result.getFirstFailure())
                .isInstanceOfSatisfying(
                        StorageException.class,
                        failure -> assertThat(failure.getCode()).isEqualTo(503));
        assertThat(endpoint.requestSizes()).containsExactly(1);
    }

    /**
     * An interrupt already pending, as when the committer's deleter is closed while a serial
     * deletion runs, stops the call before it sends anything; the objects count as not deleted and
     * the interrupt status is left set.
     */
    @Test
    void aPendingInterruptSendsNoBatch() {
        endpoint.answer("a.avro", 204);
        endpoint.answer("b.avro", 204);

        StagingStorage.DeletionResult result;
        boolean interrupted;
        try (LogCapture warnings = LogCapture.of(GcsStagingStorage.class)) {
            Thread.currentThread().interrupt();
            try {
                result = storage.deleteObjects(uris("a.avro", "b.avro"), RETRIES);
            } finally {
                interrupted = Thread.interrupted();
            }

            assertThat(warnings.getMessages())
                    .containsExactly(
                            "Interrupted before a batched delete; 2 staging objects were not"
                                    + " tried");
        }
        assertThat(interrupted).as("the interrupt status is left set").isTrue();
        assertCounts(result, 0, 0, 2);
        assertThat(endpoint.requestSizes()).isEmpty();
    }

    /**
     * A response cut short inside its multipart body leaves the deletions whose parts never arrived
     * without an answer, and those are sent again.
     */
    @Test
    void deletionsAResponseCutShortLeftUnansweredAreRetried() {
        endpoint.answer("a.avro", 204);
        endpoint.answer("b.avro", 204);
        endpoint.answer("c.avro", 204);
        endpoint.cutNextResponseAfter(1);

        StagingStorage.DeletionResult result =
                storage.deleteObjects(uris("a.avro", "b.avro", "c.avro"), RETRIES);

        assertCounts(result, 3, 0, 0);
        assertThat(endpoint.requestSizes()).containsExactly(3, 2);
    }

    /**
     * A response that closes early, with its boundary, fails nothing, but the deletions it left
     * without an answer are sent again all the same.
     */
    @Test
    void deletionsAResponseClosedEarlyLeftUnansweredAreRetried() {
        endpoint.answer("a.avro", 204);
        endpoint.answer("b.avro", 204);
        endpoint.answer("c.avro", 204);
        endpoint.closeNextResponseAfter(1);

        StagingStorage.DeletionResult result =
                storage.deleteObjects(uris("a.avro", "b.avro", "c.avro"), RETRIES);

        assertCounts(result, 3, 0, 0);
        assertThat(endpoint.requestSizes()).containsExactly(3, 2);
    }

    /**
     * A deletion left unanswered by a response that closed early carries no error of its own, so
     * when the attempts run out the result still names the last transient failure seen.
     */
    @Test
    void anUnansweredDeletionKeepsTheLastTransientFailureNamed() {
        endpoint.answer("a.avro", 503);
        endpoint.answer("b.avro", 204);
        endpoint.closeNextResponseAfter(1);

        StagingStorage.DeletionResult result =
                storage.deleteObjects(uris("a.avro", "b.avro"), new RetrySchedule(1, 1, 1, 0));

        assertCounts(result, 0, 0, 2);
        assertThat(result.getFirstFailure())
                .isInstanceOfSatisfying(
                        StorageException.class,
                        failure -> assertThat(failure.getCode()).isEqualTo(503));
    }

    /**
     * A transient failure while the batch is built, such as a credential refresh that cannot reach
     * the token endpoint, leaves every object unsent, and they are all sent again.
     */
    @Test
    void aTransientFailureBuildingTheBatchIsRetried() {
        endpoint.answer("a.avro", 204);
        endpoint.answer("b.avro", 204);
        AtomicInteger refreshes = new AtomicInteger();
        GoogleCredentials flaky =
                new GoogleCredentials() {
                    @Override
                    public AccessToken refreshAccessToken() throws IOException {
                        if (refreshes.getAndIncrement() == 0) {
                            throw new UnknownHostException("oauth2.googleapis.com");
                        }
                        return new AccessToken(
                                "t", new Date(System.currentTimeMillis() + 3_600_000L));
                    }
                };
        GcsStagingStorage staging =
                GcsStagingStorage.withClient(
                        StorageOptions.http()
                                .setHost(endpoint.url())
                                .setProjectId("test-project")
                                .setCredentials(flaky)
                                .setRetrySettings(ServiceOptions.getNoRetrySettings())
                                .build()
                                .getService());

        StagingStorage.DeletionResult result =
                staging.deleteObjects(uris("a.avro", "b.avro"), RETRIES);

        assertCounts(result, 2, 0, 0);
        assertThat(refreshes.get()).isEqualTo(2);
        assertThat(endpoint.requestSizes()).containsExactly(2);
    }

    @Test
    void aFailedRequestCountsEveryObjectItCarriedAsFailed() {
        endpoint.failRequest(1, 400);

        StagingStorage.DeletionResult result;
        try (LogCapture warnings = LogCapture.of(GcsStagingStorage.class)) {
            result = storage.deleteObjects(uris("a.avro", "b.avro"), RETRIES);

            assertThat(warnings.getMessages())
                    .containsExactly("Could not complete a batched delete of 2 staging objects");
            // The request reached the fake and was refused there, not lost on the way to it.
            assertThat(warnings.getEvents().get(0).getThrowable())
                    .isInstanceOfSatisfying(
                            StorageException.class,
                            failure -> assertThat(failure.getCode()).isEqualTo(400));
        }
        assertCounts(result, 0, 0, 2);
        assertThat(endpoint.requestSizes()).containsExactly(2);
    }

    @Test
    void anObjectThatCannotBeNamedFailsItsWholeBatchWithoutThrowing() {
        // Nothing is submitted once one URI of a batch cannot be parsed, so every object in it
        // counts as failed: those before the bad URI and the bad URI itself alike.
        List<String> gcsUris = uris("a.avro");
        gcsUris.add("not-a-gcs-uri");

        StagingStorage.DeletionResult result;
        try (LogCapture warnings = LogCapture.of(GcsStagingStorage.class)) {
            result = storage.deleteObjects(gcsUris, RETRIES);

            assertThat(warnings.getMessages())
                    .containsExactly("Could not complete a batched delete of 2 staging objects");
        }
        assertCounts(result, 0, 0, 2);
        assertThat(endpoint.requestSizes()).isEmpty();
    }

    @Test
    void aResponseCutShortAfterEveryOutcomeReportsNoFailedDeletion() {
        // Every part arrives and says its object was not found, then the response ends before
        // its closing boundary. The request fails, but no object failed to be deleted.
        endpoint.answer("a.avro", 404);
        endpoint.answer("b.avro", 404);
        endpoint.truncateResponses();

        StagingStorage.DeletionResult result;
        try (LogCapture warnings = LogCapture.of(GcsStagingStorage.class)) {
            result = storage.deleteObjects(uris("a.avro", "b.avro"), RETRIES);

            assertThat(warnings.getMessages())
                    .containsExactly("Could not complete a batched delete of 2 staging objects");
        }
        assertCounts(result, 0, 2, 0);
        assertThat(endpoint.deleted()).containsExactly("a.avro", "b.avro");
    }

    @Test
    void aFailedRequestDoesNotStopTheNextOne() {
        // The client splits one batch into requests of 100 itself, but stops at the first request
        // that fails as a whole; the objects in the requests after it must still be deleted.
        List<String> names = new ArrayList<>();
        for (int i = 0; i < 150; i++) {
            String name = "part-" + i + ".avro";
            names.add(name);
            endpoint.answer(name, 204);
        }
        endpoint.failRequest(1, 400);

        StagingStorage.DeletionResult result;
        try (LogCapture warnings = LogCapture.of(GcsStagingStorage.class)) {
            result = storage.deleteObjects(uris(names.toArray(new String[0])), RETRIES);

            assertThat(warnings.getMessages())
                    .containsExactly("Could not complete a batched delete of 100 staging objects");
        }
        assertCounts(result, 50, 0, 100);
        assertThat(endpoint.requestSizes()).containsExactly(100, 50);
        assertThat(endpoint.deleted()).containsExactlyElementsOf(names.subList(100, 150));
    }

    private static void assertCounts(
            StagingStorage.DeletionResult result, int deleted, int notFound, int failed) {
        assertThat(result.getDeleted()).as("deleted").isEqualTo(deleted);
        assertThat(result.getNotFound()).as("not found").isEqualTo(notFound);
        assertThat(result.getFailed()).as("failed").isEqualTo(failed);
    }

    private static List<String> uris(String... names) {
        List<String> uris = new ArrayList<>(names.length);
        for (String name : names) {
            uris.add("gs://" + BUCKET + "/" + name);
        }
        return uris;
    }

    /**
     * The JSON API's batch endpoint, answering each delete with the status configured for its
     * object. Parts are answered in request order, which is how the client pairs them.
     */
    private static final class FakeGcsBatchEndpoint implements AutoCloseable {

        private static final Pattern DELETE_LINE =
                Pattern.compile("^DELETE \\S*/b/" + BUCKET + "/o/([^?\\s]+)", Pattern.MULTILINE);
        private static final String BOUNDARY = "fake_batch_response";

        private final Map<String, Deque<Integer>> statuses = new ConcurrentHashMap<>();
        private final List<String> deleted = new CopyOnWriteArrayList<>();
        private final List<Integer> requestSizes = new CopyOnWriteArrayList<>();
        private final Map<Integer, Integer> failedRequests = new ConcurrentHashMap<>();
        private final HttpServer server;
        private volatile boolean truncateResponses;
        private volatile int cutNextResponseAfter = -1;
        private volatile boolean closeTheCutResponse;

        FakeGcsBatchEndpoint() throws IOException {
            server =
                    HttpServer.create(
                            new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.createContext("/", this::handle);
            server.start();
        }

        String url() {
            // The bound address, not "localhost", which may resolve to another loopback address.
            try {
                // URI brackets an IPv6 literal, which a JVM preferring IPv6 binds to.
                return new URI(
                                "http",
                                null,
                                server.getAddress().getAddress().getHostAddress(),
                                server.getAddress().getPort(),
                                null,
                                null,
                                null)
                        .toString();
            } catch (URISyntaxException e) {
                throw new IllegalStateException(e);
            }
        }

        /**
         * Answers the deletions of the object with the given statuses in turn, repeating the last.
         */
        void answer(String objectName, int... answers) {
            Deque<Integer> queue = new ArrayDeque<>();
            for (int answer : answers) {
                queue.add(answer);
            }
            statuses.put(objectName, queue);
        }

        private int nextStatus(String objectName) {
            Deque<Integer> queue = statuses.get(objectName);
            if (queue == null) {
                return 404;
            }
            synchronized (queue) {
                return queue.size() > 1 ? queue.poll() : queue.peek();
            }
        }

        /** Ends the next response after the given number of parts, inside its multipart body. */
        void cutNextResponseAfter(int parts) {
            cutNextResponseAfter = parts;
        }

        /**
         * Ends the next response after the given number of parts with its closing boundary, so it
         * parses as complete although it answers fewer deletions than were sent.
         */
        void closeNextResponseAfter(int parts) {
            cutNextResponseAfter = parts;
            closeTheCutResponse = true;
        }

        /** Ends every response after its last part, without the closing boundary. */
        void truncateResponses() {
            truncateResponses = true;
        }

        /** Refuses the given request as a whole, counting requests from 1. */
        void failRequest(int ordinal, int status) {
            failedRequests.put(ordinal, status);
        }

        List<String> deleted() {
            return deleted;
        }

        List<Integer> requestSizes() {
            return requestSizes;
        }

        private void handle(HttpExchange exchange) throws IOException {
            String request =
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            List<String> names = new ArrayList<>();
            Matcher matcher = DELETE_LINE.matcher(request);
            while (matcher.find()) {
                names.add(URLDecoder.decode(matcher.group(1), StandardCharsets.UTF_8));
            }
            requestSizes.add(names.size());
            Integer refusal = failedRequests.get(requestSizes.size());
            if (refusal != null) {
                respond(exchange, refusal, "application/json", error(refusal));
                return;
            }
            StringBuilder response = new StringBuilder();
            int cutAfter = cutNextResponseAfter;
            cutNextResponseAfter = -1;
            int parts = 0;
            for (String name : names) {
                if (cutAfter >= 0 && parts++ >= cutAfter) {
                    break;
                }
                deleted.add(name);
                response.append(part(nextStatus(name)));
            }
            if (cutAfter >= 0) {
                if (closeTheCutResponse) {
                    closeTheCutResponse = false;
                    response.append("--").append(BOUNDARY).append("--\r\n");
                }
                respond(
                        exchange,
                        200,
                        "multipart/mixed; boundary=" + BOUNDARY,
                        response.toString());
                return;
            }
            if (!truncateResponses) {
                response.append("--").append(BOUNDARY).append("--\r\n");
            }
            respond(exchange, 200, "multipart/mixed; boundary=" + BOUNDARY, response.toString());
        }

        private static String part(int status) {
            String json = status == 204 ? "" : error(status);
            return "--"
                    + BOUNDARY
                    + "\r\nContent-Type: application/http\r\n\r\nHTTP/1.1 "
                    + status
                    + " Fake\r\nContent-Type: application/json; charset=UTF-8\r\nContent-Length: "
                    + json.getBytes(StandardCharsets.UTF_8).length
                    + "\r\n\r\n"
                    + json
                    + "\r\n";
        }

        private static String error(int status) {
            return "{\"error\":{\"code\":" + status + ",\"message\":\"fake\"}}";
        }

        private static void respond(
                HttpExchange exchange, int status, String contentType, String body)
                throws IOException {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", contentType);
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
