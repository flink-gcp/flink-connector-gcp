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

package io.github.flink.gcp.connector.datastore.sink;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.util.InstantiationUtil;

import com.google.cloud.datastore.Key;
import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.datastore.DatabaseDestination;
import io.github.flink.gcp.connector.datastore.sink.serializer.DatastoreMutationSerializationSchema;
import io.opentelemetry.api.OpenTelemetry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatastoreSinkBuilderTest {

    private static final DatabaseDestination DATABASE = DatabaseDestination.of("p");

    private static final DatastoreMutationSerializationSchema<String> SERIALIZER =
            (element, context) ->
                    DatastoreMutation.delete(Key.newBuilder("p", "K", element).build());

    @Test
    void buildsASinkFromTheTwoRequiredOptions() {
        Sink<String> sink =
                DatastoreSink.<String>builder().database(DATABASE).serializer(SERIALIZER).build();

        DatastoreSinkConfig<String> config = ((DatastoreCommitSink<String>) sink).getConfig();
        assertThat(config.getDatabase()).isEqualTo(DATABASE);
        assertThat(config.getSerializer()).isSameAs(SERIALIZER);
        assertThat(config.getWriterOptions()).isEqualTo(DatastoreWriterOptions.defaults());
        assertThat(config.getFailedMutationHandler().toString())
                .isEqualTo(FailureHandler.failJob().toString());
        assertThat(config.getServiceAccountKeyFile()).isNull();
        assertThat(config.getEndpoint().getEmulatorEndpoint()).isNull();
        assertThat(config.getOpenTelemetrySupplier()).isNull();
    }

    @Test
    void carriesTheTracingSupplierThroughJobSubmission() throws Exception {
        // The no-argument form's supplier is the global one's enum constant, so it is the same
        // object after the round trip.
        Sink<String> global =
                DatastoreSink.<String>builder()
                        .database(DATABASE)
                        .serializer(SERIALIZER)
                        .enableOpenTelemetryTracing()
                        .build();
        Sink<String> custom =
                DatastoreSink.<String>builder()
                        .database(DATABASE)
                        .serializer(SERIALIZER)
                        .enableOpenTelemetryTracing(OpenTelemetry::noop)
                        .build();

        assertThat(
                        ((DatastoreCommitSink<String>) InstantiationUtil.clone(global))
                                .getConfig()
                                .getOpenTelemetrySupplier())
                .isSameAs(OpenTelemetrySupplier.global());
        assertThat(
                        ((DatastoreCommitSink<String>) InstantiationUtil.clone(custom))
                                .getConfig()
                                .getOpenTelemetrySupplier()
                                .get())
                .isSameAs(OpenTelemetry.noop());
    }

    @Test
    void rejectsANullOpenTelemetrySupplier() {
        assertThatThrownBy(() -> DatastoreSink.<String>builder().enableOpenTelemetryTracing(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("openTelemetrySupplier must not be null");
    }

    @Test
    void carriesEveryOptionItWasGivenThroughJobSubmission() throws Exception {
        DatastoreWriterOptions options =
                DatastoreWriterOptions.builder().maxBatchMutations(3).build();
        Sink<String> sink =
                DatastoreSink.<String>builder()
                        .database(DATABASE)
                        .serializer(SERIALIZER)
                        .writerOptions(options)
                        .failedMutationHandler(FailureHandler.logAndDrop())
                        .serviceAccountKeyFile("/keys/sa.json")
                        .build();

        DatastoreSinkConfig<String> config =
                ((DatastoreCommitSink<String>) InstantiationUtil.clone(sink)).getConfig();
        assertThat(config.getWriterOptions()).isEqualTo(options);
        assertThat(config.getServiceAccountKeyFile()).isEqualTo("/keys/sa.json");
        assertThat(config.getFailedMutationHandler().toString())
                .isEqualTo(FailureHandler.logAndDrop().toString());

        Sink<String> emulated =
                DatastoreSink.<String>builder()
                        .database(DATABASE)
                        .serializer(SERIALIZER)
                        .emulatorEndpoint("localhost:8081")
                        .build();
        assertThat(
                        ((DatastoreCommitSink<String>) emulated)
                                .getConfig()
                                .getEndpoint()
                                .getEmulatorEndpoint())
                .isNotNull();
    }

    @Test
    void namesTheMissingOptionAndHowToSetIt() {
        assertThatThrownBy(() -> DatastoreSink.<String>builder().serializer(SERIALIZER).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("database(...)");
        assertThatThrownBy(() -> DatastoreSink.<String>builder().database(DATABASE).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("serializer(...)");
    }

    @Test
    void refusesConflictingAndMalformedOptions() {
        assertThatThrownBy(
                        () ->
                                DatastoreSink.<String>builder()
                                        .database(DATABASE)
                                        .serializer(SERIALIZER)
                                        .serviceAccountKeyFile("/keys/sa.json")
                                        .emulatorEndpoint("localhost:8081")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("cannot be combined");
        assertThatThrownBy(() -> DatastoreSink.<String>builder().emulatorEndpoint("nohost"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("emulatorEndpoint must be host:port, was 'nohost'");
        assertThatThrownBy(() -> DatastoreSink.<String>builder().serviceAccountKeyFile(" "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DatastoreSink.<String>builder().database(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> DatastoreSink.<String>builder().failedMutationHandler(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> DatastoreSink.<String>builder().writerOptions(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void acceptsASerializerOfASupertype() {
        DatastoreMutationSerializationSchema<Object> general =
                (element, context) ->
                        DatastoreMutation.delete(Key.newBuilder("p", "K", "x").build());

        assertThat(DatastoreSink.<String>builder().database(DATABASE).serializer(general).build())
                .isNotNull();
    }

    @Test
    void carriesAProductionEndpointAndRefusesItWithAnEmulator() {
        Sink<String> sink =
                DatastoreSink.<String>builder()
                        .database(DATABASE)
                        .serializer(SERIALIZER)
                        .endpoint("datastore.us-east1.rep.googleapis.com")
                        .build();
        assertThat(
                        ((DatastoreCommitSink<String>) sink)
                                .getConfig()
                                .getEndpoint()
                                .getServiceEndpoint())
                .isEqualTo(ServiceEndpoint.parse("datastore.us-east1.rep.googleapis.com:443", "e"));

        assertThatThrownBy(
                        () ->
                                DatastoreSink.<String>builder()
                                        .database(DATABASE)
                                        .serializer(SERIALIZER)
                                        .endpoint("h.example")
                                        .emulatorEndpoint("localhost:8080")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(
                        "endpoint(...) cannot be combined with emulatorEndpoint(...): the first reaches the"
                                + " service over TLS with credentials, the second an emulator over"
                                + " plaintext without them. Remove one of the two settings.");
        assertThatThrownBy(() -> DatastoreSink.<String>builder().endpoint("h:0"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("endpoint must be host, host:port");
    }
}
