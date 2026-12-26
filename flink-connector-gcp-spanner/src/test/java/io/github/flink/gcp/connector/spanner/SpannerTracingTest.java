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

package io.github.flink.gcp.connector.spanner;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.spanner.SpannerOptions;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.Date;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The tracing framework the connector chooses and the instance its settings carry (ADR-0228). */
class SpannerTracingTest {

    private static final DatabaseDestination DATABASE =
            DatabaseDestination.of("my-project", "my-instance", "my-db");

    /** One SDK for the whole class: the tests only compare it by identity and never export. */
    private static final OpenTelemetry SDK =
            OpenTelemetrySdk.builder()
                    .setTracerProvider(SdkTracerProvider.builder().build())
                    .build();

    @BeforeEach
    @AfterEach
    void startOver() {
        TracingFramework.reset();
        GlobalOpenTelemetry.resetForTest();
    }

    @Test
    void openCensusAlreadyInUseRefusesTracingBeforeTheSupplierIsCalled() {
        SpannerOptions.enableOpenCensusTraces();
        AtomicInteger calls = new AtomicInteger();
        OpenTelemetrySupplier supplier =
                () -> {
                    calls.incrementAndGet();
                    return SDK;
                };

        assertThatThrownBy(() -> SpannerTracing.resolve(supplier))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(
                        "OpenTelemetry tracing is enabled, but the Spanner client library already"
                                + " uses OpenCensus for its traces, a choice it makes once per"
                                + " class loader and never changes. Code outside this connector"
                                + " built SpannerOptions, or called"
                                + " SpannerOptions.enableOpenCensusTraces(), before any of its"
                                + " clients opened. Call SpannerOptions.enableOpenTelemetryTraces()"
                                + " before that code runs, or leave tracing off.");
        assertThat(calls).hasValue(0);
    }

    /** The case the message names first: nobody chose OpenCensus, a plain build() did. */
    @Test
    void plainOptionsBuiltFirstLeaveTracingRefused() {
        SpannerOptions.newBuilder()
                .setProjectId("p")
                .setCredentials(credentials())
                // The environment can turn this on, and the library would then choose
                // OpenTelemetry.
                .setEnableBuiltInTracing(false)
                .build();

        assertThatThrownBy(() -> SpannerTracing.resolve(() -> SDK))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("already uses OpenCensus");
    }

    @Test
    void withTracingOffTheConnectorWorksUnderOpenCensus() {
        SpannerOptions.enableOpenCensusTraces();

        assertThat(SpannerTracing.resolve(null)).isNull();
        assertThat(settings(null).getOpenTelemetry()).isSameAs(OpenTelemetry.noop());
    }

    /** A job without tracing must not take it from another job of the same class loader. */
    @Test
    void anUntracedClientOpenedFirstLeavesTracingAvailable() {
        settings(null);

        assertThat(SpannerTracing.resolve(() -> SDK)).isSameAs(SDK);
    }

    @Test
    void aNoOpInstanceIsRefused() {
        assertThatThrownBy(() -> SpannerTracing.resolve(OpenTelemetry::noop))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider");
    }

    /**
     * Reading the global instance when none is registered registers the no-op one, and a later
     * registration then throws, which is what an untraced client must not cause.
     */
    @Test
    void untracedSettingsDoNotRegisterTheGlobalInstance() {
        SpannerOptions settings = settings(null);

        assertThat(settings.getOpenTelemetry()).isSameAs(OpenTelemetry.noop());
        assertThatCode(() -> GlobalOpenTelemetry.set(SDK)).doesNotThrowAnyException();
    }

    @Test
    void theSettingsCarryTheInstanceInAndOutOfTheEmulatorMode() {
        assertThat(settings(SDK).getOpenTelemetry()).isSameAs(SDK);
        assertThat(
                        SpannerClients.settings(
                                        DATABASE,
                                        ClientEndpoint.serviceDefault(),
                                        credentials(),
                                        null,
                                        true,
                                        null,
                                        SDK)
                                .getOpenTelemetry())
                .isSameAs(SDK);
    }

    /** The test switch rebuilds the options, and a copy of them carries no instance. */
    @Test
    void theTestSwitchsRebuiltSettingsKeepTheInstance() {
        SpannerClients.bypassEmulatorModeForTesting(true);
        try {
            assertThat(settings(SDK).getOpenTelemetry()).isSameAs(SDK);
            assertThat(settings(null).getOpenTelemetry()).isSameAs(OpenTelemetry.noop());
        } finally {
            SpannerClients.bypassEmulatorModeForTesting(false);
        }
    }

    private static SpannerOptions settings(@Nullable OpenTelemetry openTelemetry) {
        return SpannerClients.settings(
                DATABASE,
                ClientEndpoint.emulator(EmulatorEndpoint.parse("localhost:9010", "endpoint")),
                null,
                null,
                true,
                null,
                openTelemetry);
    }

    private static GoogleCredentials credentials() {
        return GoogleCredentials.create(new AccessToken("token", new Date(Long.MAX_VALUE)));
    }
}
