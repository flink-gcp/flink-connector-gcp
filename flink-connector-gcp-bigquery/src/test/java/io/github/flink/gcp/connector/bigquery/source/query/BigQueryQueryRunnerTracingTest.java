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

package io.github.flink.gcp.connector.bigquery.source.query;

import org.apache.flink.util.InstantiationUtil;

import com.google.cloud.bigquery.BigQueryException;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The query runner's tracing: when the supplier is called, what a query job exports, and the
 * submission the client library's tracing breaks, with how the runner counts that submission when
 * untraced. The runner opens its client as in production, against a local HTTP server standing in
 * for BigQuery through the emulator endpoint, so the real client library records the spans and
 * absorbs the conflicts.
 */
class BigQueryQueryRunnerTracingTest {

    private static final String SQL = "SELECT name FROM `p.d.t`";

    /** How many times the supplier ran; the supplier is a static method, so it captures nothing. */
    private static final AtomicInteger SUPPLIER_CALLS = new AtomicInteger();

    /** What the supplier returns, read by the supplier on the thread that opens the client. */
    @Nullable private static OpenTelemetry supplied;

    private final InMemorySpanExporter exporter = InMemorySpanExporter.create();

    private OpenTelemetrySdk sdk;
    private HttpServer server;
    private Script script;

    private static OpenTelemetry counted() {
        SUPPLIER_CALLS.incrementAndGet();
        return supplied;
    }

    @BeforeEach
    void start() throws IOException {
        SUPPLIER_CALLS.set(0);
        sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(
                                SdkTracerProvider.builder()
                                        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                                        .build())
                        .build();
        supplied = sdk;
        script = new Script();
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", script::handle);
        server.start();
    }

    @AfterEach
    void stop() {
        supplied = null;
        server.stop(0);
        sdk.close();
    }

    /**
     * The supplier runs when the client opens, on the first REST call, and not where the runner is
     * built or after it has travelled with the job; the client is then kept, so it runs once.
     */
    @Test
    void theSupplierIsCalledWhenTheClientOpensAndOnlyThen() throws Exception {
        QueryRunner runner =
                InstantiationUtil.clone(runner(BigQueryQueryRunnerTracingTest::counted));
        assertThat(SUPPLIER_CALLS).hasValue(0);

        assertThat(runner.isView(TableDestination.of("p", "d", "t"))).isFalse();
        assertThat(runner.isView(TableDestination.of("p", "d", "t"))).isFalse();

        assertThat(SUPPLIER_CALLS).hasValue(1);
        assertThat(exporter.getFinishedSpanItems())
                .filteredOn(span -> span.getKind() == SpanKind.CLIENT)
                .extracting(SpanData::getName)
                .containsExactly(
                        "com.google.cloud.bigquery.BigQueryRpc.getTable",
                        "com.google.cloud.bigquery.BigQueryRpc.getTable");
    }

    /**
     * An instance that cannot record fails the call before any request, naming the components the
     * module's one set of checks covers, and keeps no client, so the next call asks again.
     */
    @Test
    void anInstanceThatCannotRecordFailsTheCallAndIsAskedForAgain() {
        supplied = OpenTelemetry.noop();
        QueryRunner runner = runner(BigQueryQueryRunnerTracingTest::counted);

        for (int call = 1; call <= 2; call++) {
            assertThatThrownBy(() -> runner.isView(TableDestination.of("p", "d", "t")))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("no-op tracer provider, so the BigQuery client")
                    .hasMessageContaining(
                            "Flink processes that run the job's BigQuery sink writers and"
                                    + " committers and source split enumerators");
            assertThat(SUPPLIER_CALLS).hasValue(call);
        }
        assertThat(script.requests).isEmpty();
    }

    /**
     * A supplier that throws a client exception, even one carrying a conflict's code, fails the
     * submission once: it is not taken for a job that already exists and looked up.
     */
    @Test
    void aSupplierFailureIsNotTakenForAConflict() {
        QueryRunner runner = runner(BigQueryQueryRunnerTracingTest::conflicting);

        assertThatThrownBy(() -> runner.run(new QuerySpec(SQL, "p", "US", null)))
                .isInstanceOf(BigQueryException.class)
                .hasMessage("supplier failed");
        assertThat(SUPPLIER_CALLS).hasValue(1);
        assertThat(script.requests).isEmpty();
    }

    private static OpenTelemetry conflicting() {
        SUPPLIER_CALLS.incrementAndGet();
        throw new BigQueryException(409, "supplier failed");
    }

    /**
     * A query job exports its submission and one look-up per poll, as the sink's load jobs do; no
     * span covers the job's whole run.
     */
    @Test
    void aQueryJobExportsItsSubmissionAndItsPolling() throws Exception {
        QueryRunner runner = runner(BigQueryQueryRunnerTracingTest::counted);

        QueryResult result = runner.run(new QuerySpec(SQL, "p", "US", null));

        assertThat(result.getTable()).isEqualTo(TableDestination.of("p", "_anon", "anon1"));
        List<SpanData> spans = exporter.getFinishedSpanItems();
        assertThat(spans)
                .extracting(SpanData::getName)
                .contains(
                        "com.google.cloud.bigquery.BigQuery.createJob",
                        "com.google.cloud.bigquery.BigQuery.getJob")
                .doesNotContain("com.google.cloud.bigquery.Job.waitFor");
        assertThat(spans)
                .filteredOn(span -> span.getKind() == SpanKind.CLIENT)
                .extracting(SpanData::getName)
                .containsExactly(
                        "com.google.cloud.bigquery.BigQueryRpc.createJob",
                        "com.google.cloud.bigquery.BigQueryRpc.getJob");
    }

    /**
     * A deterministic-id submission whose job another attempt created meanwhile fails while the
     * client traces. The library answers the conflict by fetching the job with only its statistics,
     * which carry no status, and its getJob span then reads the missing status
     * (googleapis/google-cloud-java#15650). The DataStream page documents the failure; when this
     * test fails, the library has stopped reading the status unconditionally and that passage goes.
     */
    @Test
    void aSubmissionThatFindsItsJobAlreadyThereFailsWhileTraced() {
        script.conflicting = true;
        QueryRunner runner = runner(BigQueryQueryRunnerTracingTest::counted);

        assertThatThrownBy(() -> runner.run(reusableSpec()))
                .isInstanceOf(IOException.class)
                .hasMessageStartingWith("Failed to submit the BigQuery query job")
                .rootCause()
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("getStatus()");
    }

    /**
     * The same failure without a deterministic id: the runner names every job it submits, so the
     * library's retry of a submission whose answer was lost after the job was created meets the job
     * and fetches it the same way.
     */
    @Test
    void aRetriedSubmissionThatFindsItsJobFailsWhileTraced() {
        script.failFirstSubmission = true;
        script.conflicting = true;
        QueryRunner runner = runner(BigQueryQueryRunnerTracingTest::counted);

        assertThatThrownBy(() -> runner.run(new QuerySpec(SQL, "p", "US", null)))
                .isInstanceOf(IOException.class)
                .hasMessageStartingWith("Failed to submit the BigQuery query job")
                .rootCause()
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("getStatus()");
        assertThat(script.submittedJobIds).hasSize(2).doesNotContain("");
        assertThat(script.submittedJobIds.get(1))
                .as("the retry names the job the first submission created")
                .isEqualTo(script.submittedJobIds.get(0));
    }

    /**
     * Both cases, untraced: the runner attaches to the job the library fetched, and counts it by
     * whose job it is. Another attempt's job, which carries no label of this submission's, is a
     * reuse; the random id's own retried submission is not (#2572).
     */
    @Test
    void anUntracedSubmissionThatFindsItsJobAlreadyThereAttachesToIt() throws Exception {
        script.conflicting = true;
        QueryResult reused = runner(null).run(reusableSpec());
        assertThat(reused.getTable()).isEqualTo(TableDestination.of("p", "_anon", "anon1"));
        assertThat(reused.isReattached()).isTrue();

        // In a single region, which a look-up naming no location would not find: the library's
        // fetch after the lost answer finds the job only through the location the id carries.
        restart(new Script());
        script.failFirstSubmission = true;
        script.conflicting = true;
        script.location = "us-central1";
        QueryResult retried = runner(null).run(new QuerySpec(SQL, "p", "us-central1", null));
        assertThat(retried.getTable()).isEqualTo(TableDestination.of("p", "_anon", "anon1"));
        assertThat(retried.isReattached()).isFalse();
        assertThat(script.submittedJobIds).hasSize(2).doesNotContain("");
        assertThat(script.submittedJobIds.get(1)).isEqualTo(script.submittedJobIds.get(0));
        assertThat(script.submittedLabels).containsExactly("", "");
    }

    /**
     * A deterministic-id submission whose response was lost, untraced: the library's retry meets
     * the job the first request created and returns it as created, just as it returns another
     * attempt's. The retry sent the same label value, the job reports it, and the query counts as
     * submitted here rather than as a reuse (#2572).
     */
    @Test
    void anUntracedRetriedDeterministicSubmissionIsTheSubmissionsOwn() throws Exception {
        script.failFirstSubmission = true;
        script.conflicting = true;

        QueryResult result = runner(null).run(reusableSpec());

        assertThat(result.isReattached()).isFalse();
        assertThat(script.submittedLabels).hasSize(2);
        assertThat(script.submittedLabels.get(0)).matches("[0-9a-f]{32}");
        assertThat(script.submittedLabels.get(1))
                .as("the library's retry sends the label value unchanged")
                .isEqualTo(script.submittedLabels.get(0));
    }

    private void restart(Script next) {
        script = next;
        server.removeContext("/");
        server.createContext("/", script::handle);
    }

    private QueryRunner runner(@Nullable OpenTelemetrySupplier supplier) {
        return new BigQueryQueryRunner(
                null,
                ClientEndpoint.of(
                        null,
                        EmulatorEndpoint.parse(
                                boundHost() + ":" + server.getAddress().getPort(),
                                "emulatorRestEndpoint")),
                supplier);
    }

    /**
     * The bound address, not "localhost", which may resolve to another loopback address, bracketed
     * when it is an IPv6 literal, which a JVM preferring IPv6 binds to.
     */
    private String boundHost() {
        InetAddress address = server.getAddress().getAddress();
        return address instanceof Inet6Address
                ? "[" + address.getHostAddress() + "]"
                : address.getHostAddress();
    }

    /** A specification carrying the identity, exactly as the enumerator builds one. */
    private static QuerySpec reusableSpec() {
        QuerySpec spec = new QuerySpec(SQL, "p", "US", null);
        return spec.withJobIdentity(
                QueryJobIdentity.of(
                        "pipeline", spec, Duration.ofHours(1), System.currentTimeMillis()));
    }

    /**
     * Answers as BigQuery does: a table that is a table, no job under an id until one is submitted,
     * and a submitted job running, then finished. With {@link #conflicting}, the submission finds
     * the job another attempt created after this one looked, and with {@link #failFirstSubmission}
     * the first submission creates the job but its answer is lost. A look-up that selects fields
     * gets only those, as from the service: a status only when the selection names it. A job
     * outside the {@code US} and {@code EU} multi-regions is found only by a look-up that names its
     * {@link #location}, as from the service, and reports the submission label of the request that
     * created it, another attempt's job none.
     */
    private static final class Script {
        private static final Pattern JOB_ID = Pattern.compile("\"jobId\"\\s*:\\s*\"([^\"]+)\"");
        private static final Pattern LABEL =
                Pattern.compile(
                        "\"" + BigQueryQueryRunner.SUBMISSION_LABEL + "\"\\s*:\\s*\"([^\"]+)\"");

        final List<String> requests = new CopyOnWriteArrayList<>();
        final List<String> submittedJobIds = new CopyOnWriteArrayList<>();
        final List<String> submittedLabels = new CopyOnWriteArrayList<>();
        volatile boolean conflicting;
        volatile boolean failFirstSubmission;
        volatile String location = "US";
        private volatile boolean submitted;
        @Nullable private volatile String createdLabel;

        void handle(HttpExchange exchange) throws IOException {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();
            String query = exchange.getRequestURI().getRawQuery();
            requests.add(method + " " + path);
            String body = body(exchange);
            String label = "";
            if ("POST".equals(method)) {
                Matcher jobId = JOB_ID.matcher(body);
                submittedJobIds.add(jobId.find() ? jobId.group(1) : "");
                Matcher labelled = LABEL.matcher(body);
                label = labelled.find() ? labelled.group(1) : "";
                submittedLabels.add(label);
            }
            if (path.contains("/tables/")) {
                respond(
                        exchange,
                        200,
                        "{\"tableReference\":{\"projectId\":\"p\",\"datasetId\":\"d\","
                                + "\"tableId\":\"t\"},\"type\":\"TABLE\"}");
            } else if ("POST".equals(method) && failFirstSubmission && !submitted) {
                // The job is created, but its answer is lost: the connection closes unanswered.
                submitted = true;
                createdLabel = label;
                exchange.close();
            } else if ("POST".equals(method) && conflicting) {
                submitted = true;
                respond(
                        exchange,
                        409,
                        "{\"error\":{\"code\":409,\"message\":\"Already Exists: Job p:US.x\","
                                + "\"errors\":[{\"reason\":\"duplicate\","
                                + "\"message\":\"Already Exists: Job p:US.x\"}]}}");
            } else if ("POST".equals(method)) {
                submitted = true;
                createdLabel = label;
                respond(exchange, 200, job(path, "RUNNING", true));
            } else if (!submitted || !locates(query)) {
                respond(
                        exchange,
                        404,
                        "{\"error\":{\"code\":404,\"message\":\"Not found\","
                                + "\"errors\":[{\"reason\":\"notFound\"}]}}");
            } else {
                String fields = fields(query);
                respond(
                        exchange,
                        200,
                        job(path, "DONE", fields == null || fields.contains("status")));
            }
        }

        /**
         * Whether a look-up finds the job: in the US or EU multi-region always, as from the
         * service, and elsewhere only when it names the job's location.
         */
        private boolean locates(@Nullable String query) {
            return "US".equals(location)
                    || "EU".equals(location)
                    || location.equals(parameter(query, "location"));
        }

        /** The request body, which the client library gzips. */
        private static String body(HttpExchange exchange) throws IOException {
            InputStream in = exchange.getRequestBody();
            if ("gzip"
                    .equalsIgnoreCase(exchange.getRequestHeaders().getFirst("Content-Encoding"))) {
                in = new GZIPInputStream(in);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }

        @Nullable
        private static String fields(@Nullable String query) {
            return parameter(query, "fields");
        }

        @Nullable
        private static String parameter(@Nullable String query, String name) {
            if (query == null) {
                return null;
            }
            for (String parameter : query.split("&")) {
                if (parameter.startsWith(name + "=")) {
                    return URLDecoder.decode(
                            parameter.substring(name.length() + 1), StandardCharsets.UTF_8);
                }
            }
            return null;
        }

        private String job(String path, String state, boolean withStatus) {
            String id =
                    path.endsWith("/jobs")
                            ? "submitted"
                            : path.substring(path.lastIndexOf('/') + 1);
            String label = createdLabel;
            return "{\"jobReference\":{\"projectId\":\"p\",\"jobId\":\""
                    + id
                    + "\",\"location\":\""
                    + location
                    + "\"},"
                    + "\"configuration\":{"
                    + (label == null || label.isEmpty()
                            ? ""
                            : "\"labels\":{\""
                                    + BigQueryQueryRunner.SUBMISSION_LABEL
                                    + "\":\""
                                    + label
                                    + "\"},")
                    + "\"query\":{\"query\":\"SELECT 1\","
                    + "\"destinationTable\":{\"projectId\":\"p\",\"datasetId\":\"_anon\","
                    + "\"tableId\":\"anon1\"}}},"
                    + (withStatus ? "\"status\":{\"state\":\"" + state + "\"}," : "")
                    + "\"statistics\":{\"creationTime\":\""
                    + System.currentTimeMillis()
                    + "\"}}";
        }

        private static void respond(HttpExchange exchange, int status, String body)
                throws IOException {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }
    }
}
