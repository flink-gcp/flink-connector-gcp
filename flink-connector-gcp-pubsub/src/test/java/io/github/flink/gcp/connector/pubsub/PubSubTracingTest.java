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

package io.github.flink.gcp.connector.pubsub;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What {@link PubSubTracing} refuses, and what it hands on. */
class PubSubTracingTest {

    private OpenTelemetrySdk sdk;

    /** Another test in this JVM may have read the global instance, which pins the no-op one. */
    @BeforeEach
    void resetGlobal() {
        GlobalOpenTelemetry.resetForTest();
    }

    @AfterEach
    void closeSdk() {
        GlobalOpenTelemetry.resetForTest();
        if (sdk != null) {
            sdk.close();
        }
    }

    /**
     * The SQL connector jar's relocation is recognised by the connector's own package. In this
     * module the API is not relocated, which is the other half of the check.
     */
    @Test
    void recognisesTheApiTheSqlConnectorJarRelocates() {
        assertThat(
                        PubSubTracing.isRelocated(
                                "io.github.flink.gcp.connector.pubsub.shaded"
                                        + ".io.opentelemetry.api.OpenTelemetry"))
                .isTrue();
        assertThat(PubSubTracing.isRelocated("io.opentelemetry.api.OpenTelemetry")).isFalse();
        assertThat(
                        PubSubTracing.isRelocated(
                                "com.example.shaded.io.opentelemetry.api.OpenTelemetry"))
                .isFalse();
        assertThat(PubSubTracing.isApiRelocated()).isFalse();
    }

    @Test
    void theRelocationMessageNamesTheSettingAndTheArtifactToUse() {
        assertThat(PubSubTracing.relocatedApiMessage("Option 'opentelemetry-tracing.enabled'"))
                .startsWith("Option 'opentelemetry-tracing.enabled' cannot be used with the")
                .contains("flink-sql-connector-gcp-pubsub jar")
                .contains("Use the flink-connector-gcp-pubsub artifact");
    }

    @Test
    void refusesANullInstance() {
        assertThatThrownBy(() -> PubSubTracing.resolve(() -> null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("OpenTelemetrySupplier returned null");
    }

    /** What the global instance is when no agent is attached and nothing registered one. */
    @Test
    void refusesANoOpInstance() {
        assertThatThrownBy(() -> PubSubTracing.resolve(OpenTelemetry::noop))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider")
                .hasMessageContaining("OpenTelemetry Java agent");
        assertThatThrownBy(() -> PubSubTracing.resolve(OpenTelemetrySupplier.global()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider");
    }

    @Test
    void handsOnAnInstanceWithATracerProvider() {
        sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(SdkTracerProvider.builder().build())
                        .build();

        assertThat(PubSubTracing.resolve(() -> sdk)).isSameAs(sdk);
    }

    /** The global instance is wrapped on registration, so only its tracer provider is the SDK's. */
    @Test
    void theGlobalSupplierReadsTheRegisteredGlobalInstance() {
        sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(SdkTracerProvider.builder().build())
                        .build();
        GlobalOpenTelemetry.set(sdk);

        assertThat(PubSubTracing.resolve(OpenTelemetrySupplier.global()).getTracerProvider())
                .isSameAs(sdk.getTracerProvider());
    }
}
