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

package io.github.flink.gcp.connector.spanner.sink;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.util.InstantiationUtil;

import com.google.cloud.spanner.Mutation;
import io.github.flink.gcp.connector.base.failure.FailedElement;
import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.spanner.ClientMetricsProbe;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.sink.serializer.SpannerMutationSerializationSchema;
import io.github.flink.gcp.connector.spanner.sink.writer.DefaultSpannerDatabaseAccessFactory;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.context.propagation.ContextPropagators;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link SpannerSinkBuilder}. */
class SpannerSinkBuilderTest {

    private static final DatabaseDestination DATABASE = DatabaseDestination.of("p", "i", "d");

    @Test
    void theResolvedInstanceReachesTheWritersDatabaseAccess() {
        OpenTelemetry sdk = OpenTelemetry.propagating(ContextPropagators.noop());
        SpannerSinkConfig<String> config =
                ((SpannerMutationsSink<String>)
                                SpannerSink.<String>builder()
                                        .database(DATABASE)
                                        .serializer(serializer())
                                        .build())
                        .getConfig();

        assertThat(SpannerMutationsSink.databaseAccessFactory(config, null, null, sdk))
                .extracting("openTelemetry")
                .isSameAs(sdk);
    }

    @Test
    void carriesTheTracingSupplierThroughJobSubmissionAndRejectsANullOne() throws Exception {
        assertThat(tracing(builder -> builder)).isNull();
        // The no-argument form's supplier is the global one's enum constant, so it is the same
        // object after the round trip.
        assertThat(tracing(SpannerSinkBuilder::enableOpenTelemetryTracing))
                .isSameAs(OpenTelemetrySupplier.global());
        assertThat(
                        tracing(builder -> builder.enableOpenTelemetryTracing(OpenTelemetry::noop))
                                .get())
                .isSameAs(OpenTelemetry.noop());
        assertThatThrownBy(() -> SpannerSink.builder().enableOpenTelemetryTracing(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("openTelemetrySupplier must not be null");
    }

    private static OpenTelemetrySupplier tracing(
            UnaryOperator<SpannerSinkBuilder<String>> customizer) throws Exception {
        return ((SpannerMutationsSink<String>)
                        InstantiationUtil.clone(
                                customizer
                                        .apply(
                                                SpannerSink.<String>builder()
                                                        .database(DATABASE)
                                                        .serializer(serializer()))
                                        .build()))
                .getConfig()
                .getOpenTelemetrySupplier();
    }

    @Test
    void buildsASinkFromTheTwoRequiredOptions() {
        Sink<String> sink =
                SpannerSink.<String>builder().database(DATABASE).serializer(serializer()).build();

        assertThat(sink).isInstanceOf(SpannerMutationsSink.class);
        SpannerSinkConfig<String> config = ((SpannerMutationsSink<String>) sink).getConfig();
        assertThat(config.getDatabase()).isEqualTo(DATABASE);
        assertThat(config.getWriterOptions()).isEqualTo(SpannerWriterOptions.defaults());
        assertThat(config.getEndpoint()).isEqualTo(ClientEndpoint.serviceDefault());
        assertThat(config.getFailedMutationHandler()).hasToString("FailureHandler.failJob()");
    }

    @Test
    void carriesEveryOptionItWasGiven() {
        SpannerWriterOptions options = SpannerWriterOptions.builder().maxBatchMutations(7).build();
        FailureHandler<FailedElement> handler = FailureHandler.logAndDrop();

        Sink<String> sink =
                SpannerSink.<String>builder()
                        .database(DATABASE)
                        .serializer(serializer())
                        .writerOptions(options)
                        .failedMutationHandler(handler)
                        .emulatorEndpoint("localhost:9010")
                        .build();

        SpannerSinkConfig<String> config = ((SpannerMutationsSink<String>) sink).getConfig();
        assertThat(config.getWriterOptions()).isSameAs(options);
        assertThat(config.getFailedMutationHandler()).isSameAs(handler);
        assertThat(config.getEndpoint().getEmulatorEndpoint()).isNotNull();
        assertThat(config.getEndpoint().getEmulatorEndpoint().getTarget())
                .isEqualTo("localhost:9010");
    }

    @Test
    void anEndpointReachesTheWritersDatabaseAccessThroughTheJobGraph() throws Exception {
        Sink<String> sink =
                InstantiationUtil.clone(
                        SpannerSink.<String>builder()
                                .database(DATABASE)
                                .serializer(serializer())
                                .endpoint("spanner.us-central1.rep.googleapis.com")
                                .serviceAccountKeyFile("/key.json")
                                .build());
        SpannerSinkConfig<String> config = ((SpannerMutationsSink<String>) sink).getConfig();
        ClientEndpoint endpoint =
                ClientEndpoint.service(
                        ServiceEndpoint.parse(
                                "spanner.us-central1.rep.googleapis.com", "endpoint"));

        assertThat(config.getEndpoint()).isEqualTo(endpoint);
        assertThat(SpannerMutationsSink.databaseAccessFactory(config, null, null, null))
                .usingRecursiveComparison()
                .isEqualTo(
                        new DefaultSpannerDatabaseAccessFactory(
                                DATABASE,
                                SpannerWriterOptions.defaults(),
                                endpoint,
                                null,
                                true,
                                null,
                                null));
    }

    @Test
    void anEndpointCannotBeCombinedWithAnEmulatorInEitherOrder() {
        assertThatThrownBy(
                        () ->
                                SpannerSink.<String>builder()
                                        .database(DATABASE)
                                        .serializer(serializer())
                                        .endpoint("spanner.us-central1.rep.googleapis.com")
                                        .emulatorEndpoint("localhost:9010")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "endpoint(...) cannot be combined with emulatorEndpoint(...)");
        assertThatThrownBy(
                        () ->
                                SpannerSink.<String>builder()
                                        .database(DATABASE)
                                        .serializer(serializer())
                                        .emulatorEndpoint("localhost:9010")
                                        .endpoint("spanner.us-central1.rep.googleapis.com")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "endpoint(...) cannot be combined with emulatorEndpoint(...)");
        assertThatThrownBy(() -> SpannerSink.<String>builder().endpoint("grpc://localhost:1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("endpoint ");
    }

    @Test
    void serviceAccountKeyFileSurvivesJobSubmissionSerialization() throws Exception {
        Sink<String> sink =
                SpannerSink.<String>builder()
                        .database(DATABASE)
                        .serializer(serializer())
                        .serviceAccountKeyFile("/var/run/secrets/spanner.json")
                        .build();

        Sink<String> restored =
                InstantiationUtil.deserializeObject(
                        InstantiationUtil.serializeObject(sink), getClass().getClassLoader());

        assertThat(((SpannerMutationsSink<String>) restored).getConfig().getServiceAccountKeyFile())
                .isEqualTo("/var/run/secrets/spanner.json");
    }

    @Test
    void rejectsInvalidOrConflictingServiceAccountKeyFile() {
        assertThatThrownBy(() -> SpannerSink.<String>builder().serviceAccountKeyFile(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("serviceAccountKeyFile must not be null");
        assertThatThrownBy(() -> SpannerSink.<String>builder().serviceAccountKeyFile(" \t"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("serviceAccountKeyFile must not be blank");
        assertThatThrownBy(
                        () ->
                                SpannerSink.<String>builder()
                                        .database(DATABASE)
                                        .serializer(serializer())
                                        .serviceAccountKeyFile("key.json")
                                        .emulatorEndpoint("localhost:9010")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("serviceAccountKeyFile(...)")
                .hasMessageContaining("emulatorEndpoint(...)");
    }

    @Test
    void defaultsToFailingTheJobOnAConstraintViolation() {
        Sink<String> sink =
                SpannerSink.<String>builder().database(DATABASE).serializer(serializer()).build();

        assertThat(((SpannerMutationsSink<String>) sink).getConfig().getConstraintViolationPolicy())
                .isEqualTo(ConstraintViolationPolicy.FAIL_JOB);
    }

    @Test
    void carriesTheConstraintViolationPolicyItWasGiven() {
        Sink<String> sink =
                SpannerSink.<String>builder()
                        .database(DATABASE)
                        .serializer(serializer())
                        .constraintViolationPolicy(
                                ConstraintViolationPolicy.ROUTE_TO_FAILURE_HANDLER)
                        .build();

        assertThat(((SpannerMutationsSink<String>) sink).getConfig().getConstraintViolationPolicy())
                .isEqualTo(ConstraintViolationPolicy.ROUTE_TO_FAILURE_HANDLER);
    }

    @Test
    void namesTheMissingOptionAndHowToSetIt() {
        assertThatThrownBy(() -> SpannerSink.<String>builder().serializer(serializer()).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("database(...)");
        assertThatThrownBy(() -> SpannerSink.<String>builder().database(DATABASE).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("serializer(...)");
    }

    @Test
    void rejectsNullOptions() {
        SpannerSinkBuilder<String> builder = SpannerSink.builder();

        assertThatThrownBy(() -> builder.database(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> builder.serializer(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> builder.writerOptions(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> builder.failedMutationHandler(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> builder.constraintViolationPolicy(null))
                .isInstanceOf(NullPointerException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"localhost", "localhost:", "localhost:0", "localhost:70000", " a:1"})
    void rejectsAMalformedEmulatorEndpointWhereItIsTyped(String endpoint) {
        // Parsed at the setter rather than at writer creation, so a typo fails on submission
        // instead of on a task manager.
        assertThatThrownBy(() -> SpannerSink.<String>builder().emulatorEndpoint(endpoint))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("emulatorEndpoint must be host:port, was '" + endpoint + "'");
    }

    @Test
    void acceptsASerializerOfASupertype() {
        SpannerMutationSerializationSchema<Object> wide =
                (element, context) ->
                        Mutation.newInsertOrUpdateBuilder("Orders")
                                .set("Id")
                                .to(element.toString())
                                .build();

        Sink<String> sink =
                SpannerSink.<String>builder().database(DATABASE).serializer(wide).build();

        // The variance is checked by this compiling; the assertion checks the builder carried the
        // schema through rather than wrapping or replacing it.
        assertThat(((SpannerMutationsSink<String>) sink).getConfig().getSerializer())
                .isSameAs(wide);
    }

    private static SpannerMutationSerializationSchema<String> serializer() {
        return (element, context) ->
                Mutation.newInsertOrUpdateBuilder("Orders").set("Id").to(element).build();
    }

    @Test
    void exportsClientMetricsOnlyToCloudMonitoringByDefault() {
        SpannerSinkConfig<String> config =
                ((SpannerMutationsSink<String>)
                                SpannerSink.<String>builder()
                                        .database(DATABASE)
                                        .serializer(serializer())
                                        .build())
                        .getConfig();

        assertThat(config.isExportClientMetricsToFlink()).isFalse();
        assertThat(config.isExportClientMetricsToCloudMonitoring()).isTrue();
    }

    @Test
    void carriesBothClientMetricsChoicesToTheWritersClient() {
        SpannerSinkConfig<String> config =
                ((SpannerMutationsSink<String>)
                                SpannerSink.<String>builder()
                                        .database(DATABASE)
                                        .serializer(serializer())
                                        .emulatorEndpoint("localhost:9010")
                                        .exportClientMetricsToFlink(true)
                                        .exportClientMetricsToCloudMonitoring(false)
                                        .build())
                        .getConfig();
        ClientMetrics metrics = ClientMetricsProbe.create();

        assertThat(config.isExportClientMetricsToFlink()).isTrue();
        assertThat(SpannerMutationsSink.databaseAccessFactory(config, null, metrics, null))
                .usingRecursiveComparison()
                .isEqualTo(
                        new DefaultSpannerDatabaseAccessFactory(
                                DATABASE,
                                SpannerWriterOptions.defaults(),
                                config.getEndpoint(),
                                null,
                                false,
                                metrics,
                                null));
    }
}
