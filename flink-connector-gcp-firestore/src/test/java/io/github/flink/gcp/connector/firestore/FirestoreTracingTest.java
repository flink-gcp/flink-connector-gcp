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

package io.github.flink.gcp.connector.firestore;

import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The Native-mode refusal of the client library's own tracing switch (ADR-0227). */
class FirestoreTracingTest {

    /** One SDK for the whole class: the tests only compare it by identity and never export. */
    private static final OpenTelemetry SDK =
            OpenTelemetrySdk.builder()
                    .setTracerProvider(SdkTracerProvider.builder().build())
                    .build();

    /**
     * The values the library reads as off, in any case, refuse tracing before the supplier is
     * called: a supplier of the global instance would otherwise register the no-op one.
     */
    @ParameterizedTest
    @ValueSource(strings = {"false", "FALSE", "off", "Off"})
    void theLibrarysOffSwitchRefusesTracingBeforeTheSupplierIsCalled(String value) {
        AtomicInteger calls = new AtomicInteger();
        OpenTelemetrySupplier supplier =
                () -> {
                    calls.incrementAndGet();
                    return SDK;
                };

        assertThatThrownBy(() -> FirestoreTracing.resolve(supplier, switchSetTo(value)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(
                        "OpenTelemetry tracing is enabled, but FIRESTORE_ENABLE_TRACING is set to '"
                                + value
                                + "' in this process's environment, and the Firestore client"
                                + " library then records no spans into any instance. Unset the"
                                + " variable, or leave tracing off.");
        assertThat(calls).hasValue(0);
    }

    /**
     * Any other value, unset included, leaves the library's tracing on, as the library reads it.
     */
    @ParameterizedTest
    @ValueSource(strings = {"true", "on", " false", "off ", "0", "no", ""})
    void anyOtherValueLeavesTracingToTheSupplier(String value) {
        assertThat(FirestoreTracing.resolve(() -> SDK, switchSetTo(value))).isSameAs(SDK);
        assertThat(FirestoreTracing.resolve(() -> SDK, variable -> null)).isSameAs(SDK);
    }

    /** With tracing off the variable is the library's business alone, and nothing is resolved. */
    @Test
    void withTracingOffTheSwitchIsNotRead() {
        assertThat(
                        FirestoreTracing.resolve(
                                null,
                                variable -> {
                                    throw new AssertionError("read " + variable);
                                }))
                .isNull();
    }

    /** The shared checks still apply once the switch passes. */
    @Test
    void aNoOpInstanceIsStillRefused() {
        assertThatThrownBy(() -> FirestoreTracing.resolve(OpenTelemetry::noop, variable -> null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider");
    }

    /**
     * The variable is the one the library reads; a renamed one would leave the check guarding
     * nothing.
     */
    @Test
    void theVariableIsTheOneTheLibraryReads() {
        assertThat(FirestoreTracing.ENABLE_TRACING_VARIABLE)
                .isEqualTo(com.google.cloud.firestore.telemetry.TraceUtil.ENABLE_TRACING_ENV_VAR);
    }

    private static UnaryOperator<String> switchSetTo(String value) {
        return variable -> FirestoreTracing.ENABLE_TRACING_VARIABLE.equals(variable) ? value : null;
    }
}
