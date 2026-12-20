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

package io.github.flink.gcp.connector.bigquery.sink.storage;

import com.google.protobuf.Empty;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySink;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySinkBuilder;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.WriteMethod;
import io.github.flink.gcp.connector.bigquery.sink.storage.writer.WriteClientBufferedStreamServiceFactory;
import io.github.flink.gcp.connector.bigquery.sink.tables.BigQueryTableAdmin;
import io.github.flink.gcp.connector.bigquery.sink.tables.RetryingTableAdmin;
import io.github.flink.gcp.connector.bigquery.sink.tables.TableAdmin;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Does each storage sink wrap the admin its writer creates tables through, and on which budget?
 *
 * <p>A seam worth its own test for the reason {@code BigQueryBufferedStreamSinkCommitterTest} gives
 * about the create disposition: every writer test injects its own admin, so a {@code createWriter}
 * that stopped wrapping — or wrapped on the wrong schedule — would leave every unit and emulator
 * test green, and the only thing to notice would be a real-GCP job losing a creation race it
 * usually wins (#383).
 *
 * <p>The attempt budget is set away from its default so the assertion discriminates: it is the one
 * field of the wired schedule that names <em>which</em> schedule was taken.
 */
class BigQueryStorageSinkTableAdminWiringTest {

    private static final TableDestination DESTINATION = TableDestination.of("p", "d", "t");

    private static final int RECOVERY_ATTEMPTS = 7;

    @TempDir Path tempDir;

    @Test
    void theAtLeastOnceSinkPassesCredentialsToItsWriterAndAdmin() {
        String missingPath = tempDir.resolve("missing-at-least-once-key.json").toString();
        BigQueryDefaultStreamSink<String> sink = atLeastOnceSink(missingPath);

        assertSanitizedCredentialFailure(
                () ->
                        sink.createRowAppenderFactory()
                                .create(DESTINATION, Empty.getDescriptor(), null),
                missingPath);
        assertSanitizedCredentialFailure(
                () -> sink.createTableAdmin().getSchema(DESTINATION), missingPath);
    }

    @Test
    void theExactlyOnceSinkPassesCredentialsToItsWriterAndAdmin() {
        String missingPath = tempDir.resolve("missing-exactly-once-key.json").toString();
        BigQueryBufferedStreamSink<String> sink = exactlyOnceSink(missingPath);

        assertSanitizedCredentialFailure(
                () ->
                        sink.getServiceFactory()
                                .create(null, BufferedStreamOptions.builder().build()),
                missingPath);
        assertSanitizedCredentialFailure(
                () -> sink.createTableAdmin().getSchema(DESTINATION), missingPath);
    }

    @Test
    void theAtLeastOnceSinkWrapsOnItsRecoveryBudget() {
        BigQueryDefaultStreamSink<String> sink = atLeastOnceSink(null);

        assertWrappedOnRecovery(sink.createTableAdmin());
    }

    @Test
    void theExactlyOnceSinkWrapsOnItsRecoveryBudget() {
        BigQueryBufferedStreamSink<String> sink = exactlyOnceSink(null);

        assertWrappedOnRecovery(sink.createTableAdmin());
    }

    @Test
    void theAtLeastOnceSinkPassesItsParentProjectToItsAdmin() {
        // The admin runs its CDC statements in this project, which the admin's own test pins.
        BigQueryDefaultStreamSink<String> sink =
                (BigQueryDefaultStreamSink<String>)
                        BigQuerySink.<String>builder()
                                .writeMethod(WriteMethod.STORAGE_API_AT_LEAST_ONCE)
                                .table(DESTINATION)
                                .serializer(new NameValueRowSerializer())
                                .parentProject("jobs-project")
                                .build();

        assertThat(sink.createTableAdmin())
                .asInstanceOf(
                        org.assertj.core.api.InstanceOfAssertFactories.type(
                                RetryingTableAdmin.class))
                .extracting(RetryingTableAdmin::getDelegate)
                .asInstanceOf(
                        org.assertj.core.api.InstanceOfAssertFactories.type(
                                BigQueryTableAdmin.class))
                .extracting(BigQueryTableAdmin::getJobProject)
                .isEqualTo("jobs-project");
    }

    /**
     * The production endpoints reach every client the at-least-once sink opens: the Storage API one
     * its writers' factory, the REST one its admin (ADR-0213).
     */
    @Test
    void theAtLeastOnceSinkSendsEachClientToItsEndpoint() {
        BigQueryDefaultStreamSink<String> sink =
                (BigQueryDefaultStreamSink<String>)
                        withEndpoints(BigQuerySink.<String>builder()).build();

        assertThat(sink.createRowAppenderFactory().getEndpoint()).isEqualTo(STORAGE_API);
        assertThat(delegate(sink.createTableAdmin()).getEndpoint()).isEqualTo(REST);
    }

    /**
     * The exactly-once sink's service factory, which its writers and its committer share, takes the
     * Storage API endpoint, and its admin the REST one.
     */
    @Test
    void theExactlyOnceSinkSendsEachClientToItsEndpoint() {
        BigQueryBufferedStreamSink<String> sink =
                (BigQueryBufferedStreamSink<String>)
                        withEndpoints(BigQuerySink.<String>builder())
                                .writeMethod(WriteMethod.STORAGE_API_EXACTLY_ONCE)
                                .bufferedStreamOptions(BufferedStreamOptions.builder().build())
                                .build();

        assertThat(
                        ((WriteClientBufferedStreamServiceFactory) sink.getServiceFactory())
                                .getEndpoint())
                .isEqualTo(STORAGE_API);
        assertThat(delegate(sink.createTableAdmin()).getEndpoint()).isEqualTo(REST);
    }

    /**
     * The instance each storage sink's writer resolves is the one its admin's client records into.
     */
    @Test
    void eachStorageSinkHandsTheResolvedInstanceToItsAdmin() {
        try (OpenTelemetrySdk sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(SdkTracerProvider.builder().build())
                        .build()) {
            BigQueryDefaultStreamSink<String> atLeastOnce =
                    (BigQueryDefaultStreamSink<String>)
                            BigQuerySink.<String>builder()
                                    .table(DESTINATION)
                                    .serializer(new NameValueRowSerializer())
                                    .enableOpenTelemetryTracing(() -> sdk)
                                    .build();
            BigQueryBufferedStreamSink<String> exactlyOnce =
                    (BigQueryBufferedStreamSink<String>)
                            BigQuerySink.<String>builder()
                                    .writeMethod(WriteMethod.STORAGE_API_EXACTLY_ONCE)
                                    .table(DESTINATION)
                                    .serializer(new NameValueRowSerializer())
                                    .bufferedStreamOptions(BufferedStreamOptions.builder().build())
                                    .enableOpenTelemetryTracing(() -> sdk)
                                    .build();

            assertThat(delegate(atLeastOnce.createTableAdmin()).getOpenTelemetry()).isSameAs(sdk);
            assertThat(delegate(exactlyOnce.createTableAdmin()).getOpenTelemetry()).isSameAs(sdk);
            assertThat(delegate(atLeastOnceSink(null).createTableAdmin()).getOpenTelemetry())
                    .isNull();
            assertThat(delegate(exactlyOnceSink(null).createTableAdmin()).getOpenTelemetry())
                    .isNull();
        }
    }

    private static final ClientEndpoint STORAGE_API =
            ClientEndpoint.service(
                    ServiceEndpoint.parse(
                            "bigquerystorage.us-central1.rep.googleapis.com", "endpoint"));

    private static final ClientEndpoint REST =
            ClientEndpoint.service(
                    ServiceEndpoint.parse("bigquery.us-central1.rep.googleapis.com", "endpoint"));

    private static BigQuerySinkBuilder<String> withEndpoints(BigQuerySinkBuilder<String> builder) {
        return builder.table(DESTINATION)
                .serializer(new NameValueRowSerializer())
                .endpoint("bigquerystorage.us-central1.rep.googleapis.com")
                .restEndpoint("bigquery.us-central1.rep.googleapis.com");
    }

    private static BigQueryTableAdmin delegate(TableAdmin admin) {
        return (BigQueryTableAdmin) ((RetryingTableAdmin) admin).getDelegate();
    }

    private static void assertWrappedOnRecovery(TableAdmin admin) {
        assertThat(admin)
                .isInstanceOf(RetryingTableAdmin.class)
                .asInstanceOf(
                        org.assertj.core.api.InstanceOfAssertFactories.type(
                                RetryingTableAdmin.class))
                .extracting(RetryingTableAdmin::getSchedule)
                .extracting(schedule -> schedule.maxAttempts())
                .isEqualTo(RECOVERY_ATTEMPTS);
    }

    private static BigQueryDefaultStreamSink<String> atLeastOnceSink(String keyFile) {
        io.github.flink.gcp.connector.bigquery.sink.BigQuerySinkBuilder<String> builder =
                BigQuerySink.<String>builder()
                        .writeMethod(WriteMethod.STORAGE_API_AT_LEAST_ONCE)
                        .table(DESTINATION)
                        .serializer(new NameValueRowSerializer())
                        .defaultStreamOptions(
                                DefaultStreamOptions.builder()
                                        .recoveryMaxAttempts(RECOVERY_ATTEMPTS)
                                        .recoveryMaxBackoff(Duration.ofSeconds(3))
                                        .build());
        if (keyFile != null) {
            builder.serviceAccountKeyFile(keyFile);
        }
        return (BigQueryDefaultStreamSink<String>) builder.build();
    }

    private static BigQueryBufferedStreamSink<String> exactlyOnceSink(String keyFile) {
        io.github.flink.gcp.connector.bigquery.sink.BigQuerySinkBuilder<String> builder =
                BigQuerySink.<String>builder()
                        .writeMethod(WriteMethod.STORAGE_API_EXACTLY_ONCE)
                        .table(DESTINATION)
                        .serializer(new NameValueRowSerializer())
                        .bufferedStreamOptions(
                                BufferedStreamOptions.builder()
                                        .recoveryMaxAttempts(RECOVERY_ATTEMPTS)
                                        .recoveryMaxBackoff(Duration.ofSeconds(3))
                                        .build());
        if (keyFile != null) {
            builder.serviceAccountKeyFile(keyFile);
        }
        return (BigQueryBufferedStreamSink<String>) builder.build();
    }

    private static void assertSanitizedCredentialFailure(
            ThrowingOperation operation, String missingPath) {
        assertThatThrownBy(operation::run)
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to load the configured BigQuery service-account key file.")
                .hasNoCause()
                .hasMessageNotContaining(missingPath);
    }

    @FunctionalInterface
    private interface ThrowingOperation {
        void run() throws Exception;
    }
}
