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

package io.github.flink.gcp.connector.base.tracing;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.TracerProvider;
import io.opentelemetry.context.propagation.ContextPropagators;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What {@link ClientTracing} refuses, and what it hands on. */
class ClientTracingTest {

    private static final ClientTracing PUBSUB =
            ClientTracing.of("pubsub", "Pub/Sub", "Pub/Sub sources and sinks");

    private static final ConfigOption<Boolean> TRACING_OPTION =
            ConfigOptions.key("opentelemetry-tracing.enabled").booleanType().noDefaultValue();

    /** Another test in this JVM may have read the global instance, which pins the no-op one. */
    @BeforeEach
    void resetGlobal() {
        GlobalOpenTelemetry.resetForTest();
    }

    @AfterEach
    void resetGlobalAgain() {
        GlobalOpenTelemetry.resetForTest();
    }

    /**
     * A SQL connector jar's relocation is recognised by the module word, and only that module's. In
     * this module the API is not relocated, which is the other half of the check.
     */
    @Test
    void recognisesTheApiTheConnectorsSqlJarRelocates() {
        assertThat(
                        PUBSUB.isRelocated(
                                "io.github.flink.gcp.connector.pubsub.shaded"
                                        + ".io.opentelemetry.api.OpenTelemetry"))
                .isTrue();
        assertThat(PUBSUB.isRelocated("io.opentelemetry.api.OpenTelemetry")).isFalse();
        assertThat(PUBSUB.isRelocated("com.example.shaded.io.opentelemetry.api.OpenTelemetry"))
                .isFalse();
        assertThat(
                        PUBSUB.isRelocated(
                                "io.github.flink.gcp.connector.bigquery.shaded"
                                        + ".io.opentelemetry.api.OpenTelemetry"))
                .isFalse();
        assertThat(PUBSUB.isApiRelocated()).isFalse();
    }

    /** The Firestore jar holds Datastore mode too, under the one relocation root. */
    @Test
    void theRelocationRootIsTheArtifactsNotAPackageRoot() {
        ClientTracing datastore =
                ClientTracing.of("firestore", "Datastore", "Datastore sources and sinks");

        assertThat(
                        datastore.isRelocated(
                                "io.github.flink.gcp.connector.firestore.shaded"
                                        + ".io.opentelemetry.api.OpenTelemetry"))
                .isTrue();
    }

    @Test
    void theRelocationMessageNamesTheSettingAndTheArtifactToUse() {
        assertThat(PUBSUB.relocatedApiMessage("Option 'opentelemetry-tracing.enabled'"))
                .startsWith("Option 'opentelemetry-tracing.enabled' cannot be used with the")
                .contains("flink-sql-connector-gcp-pubsub jar")
                .contains("the Pub/Sub client records its spans into")
                .contains("Use the flink-connector-gcp-pubsub artifact")
                .endsWith(
                        "attach an OpenTelemetry Java agent to the Flink processes that run the"
                                + " job's Pub/Sub sources and sinks.");
    }

    @Test
    void tracingThatIsOffPassesTheAvailabilityChecks() {
        PUBSUB.checkAvailable(null);
        PUBSUB.checkAvailable(null, "enableQueryOpenTelemetryTracing");
        assertThat(PUBSUB.optionRefusal(false, TRACING_OPTION)).isNull();
    }

    /** The refusals themselves need the relocated API, which only the packaged SQL jars have. */
    @Test
    void tracingThatIsOnPassesWhereTheApiIsNotRelocated() {
        PUBSUB.checkAvailable(OpenTelemetrySupplier.global());
        PUBSUB.checkAvailable(OpenTelemetrySupplier.global(), "enableQueryOpenTelemetryTracing");
        assertThat(PUBSUB.optionRefusal(true, TRACING_OPTION)).isNull();
    }

    @Test
    void refusesANullInstance() {
        assertThatThrownBy(() -> PUBSUB.resolve(() -> null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("OpenTelemetrySupplier returned null");
    }

    /** What the global instance is when no agent is attached and nothing registered one. */
    @Test
    void refusesANoOpInstance() {
        assertThatThrownBy(() -> PUBSUB.resolve(OpenTelemetry::noop))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider, so the Pub/Sub client")
                .hasMessageContaining("OpenTelemetry Java agent")
                .hasMessageContaining(
                        "Flink processes that run the job's Pub/Sub sources and sinks");
        assertThatThrownBy(() -> PUBSUB.resolve(OpenTelemetrySupplier.global()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider");
    }

    @Test
    void tracingThatIsOffResolvesToNothing() {
        assertThat(PUBSUB.resolve(null)).isNull();
    }

    @Test
    void handsOnAnInstanceWithATracerProvider() {
        OpenTelemetry instance = withTracerProvider();

        assertThat(PUBSUB.resolve(() -> instance)).isSameAs(instance);
    }

    /** The global instance is wrapped on registration, so only its tracer provider is the same. */
    @Test
    void theGlobalSupplierReadsTheRegisteredGlobalInstance() {
        OpenTelemetry instance = withTracerProvider();
        GlobalOpenTelemetry.set(instance);

        assertThat(PUBSUB.resolve(OpenTelemetrySupplier.global()).getTracerProvider())
                .isSameAs(instance.getTracerProvider());
    }

    /** An instance whose tracer provider is not the no-op one; nothing it hands out records. */
    private static OpenTelemetry withTracerProvider() {
        TracerProvider provider =
                new TracerProvider() {
                    @Override
                    public Tracer get(String instrumentationScopeName) {
                        return TracerProvider.noop().get(instrumentationScopeName);
                    }

                    @Override
                    public Tracer get(String instrumentationScopeName, String version) {
                        return TracerProvider.noop().get(instrumentationScopeName, version);
                    }
                };
        return new OpenTelemetry() {
            @Override
            public TracerProvider getTracerProvider() {
                return provider;
            }

            @Override
            public ContextPropagators getPropagators() {
                return ContextPropagators.noop();
            }
        };
    }
}
