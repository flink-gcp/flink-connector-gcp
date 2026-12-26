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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.ConfigOption;

import io.github.flink.gcp.connector.base.tracing.ClientTracing;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.opentelemetry.api.OpenTelemetry;

import javax.annotation.Nullable;

import java.util.function.UnaryOperator;

/**
 * The Native-mode connector's client-tracing checks (ADR-0214, ADR-0227): the shared ones, and a
 * refusal of the client library's own environment switch while tracing is enabled.
 */
@Internal
public final class FirestoreTracing {

    /**
     * The shared checks, naming the Firestore artifacts and the components that resolve the
     * supplier. Private, so that every owner resolves through {@link
     * #resolve(OpenTelemetrySupplier)} and none skips the environment switch.
     */
    private static final ClientTracing TRACING =
            ClientTracing.of(
                    "firestore",
                    "Firestore",
                    "Firestore Native-mode source readers, lookups and sink writers");

    /**
     * The environment variable through which the client library turns its tracing off, whatever
     * instance it is given (google-cloud-firestore 3.55.0, {@code TraceUtil.getInstance}).
     */
    @VisibleForTesting static final String ENABLE_TRACING_VARIABLE = "FIRESTORE_ENABLE_TRACING";

    private FirestoreTracing() {}

    /**
     * Refuses tracing in the SQL connector jar, as {@link
     * ClientTracing#checkAvailable(OpenTelemetrySupplier)} does.
     *
     * @param supplier the configured supplier, or {@code null} when tracing is off
     * @throws IllegalStateException if tracing is on in the SQL connector jar
     */
    public static void checkAvailable(@Nullable OpenTelemetrySupplier supplier) {
        TRACING.checkAvailable(supplier);
    }

    /**
     * Explains why the table option cannot turn tracing on in the SQL connector jar, as {@link
     * ClientTracing#optionRefusal(boolean, ConfigOption)} does.
     *
     * @param enabled whether the option turns tracing on
     * @param option the table's Boolean option that turns tracing on
     * @return the message, or {@code null} when the option is accepted
     */
    @Nullable
    public static String optionRefusal(boolean enabled, ConfigOption<Boolean> option) {
        return TRACING.optionRefusal(enabled, option);
    }

    /**
     * Refuses tracing the client library would turn off, then calls the supplier and refuses an
     * instance that cannot record spans, as {@link ClientTracing#resolve(OpenTelemetrySupplier)}
     * does.
     *
     * @param supplier the configured supplier, or {@code null} when tracing is off
     * @return the instance to hand to {@link FirestoreClients}, or {@code null} when tracing is off
     * @throws IllegalStateException if {@value #ENABLE_TRACING_VARIABLE} turns the library's
     *     tracing off in this process, or the supplier returns {@code null} or a no-op instance
     */
    @Nullable
    public static OpenTelemetry resolve(@Nullable OpenTelemetrySupplier supplier) {
        return resolve(supplier, System::getenv);
    }

    /**
     * Checked before the supplier is called, so that a component that cannot record spans neither
     * reads the global instance, which would register the no-op one when nothing else has, nor
     * starts an SDK the supplier builds. The values are the library's: {@code false} or {@code off}
     * in any case, untrimmed.
     */
    @VisibleForTesting
    @Nullable
    static OpenTelemetry resolve(
            @Nullable OpenTelemetrySupplier supplier, UnaryOperator<String> environment) {
        if (supplier == null) {
            return null;
        }
        String switchValue = environment.apply(ENABLE_TRACING_VARIABLE);
        if (turnsTracingOff(switchValue)) {
            throw new IllegalStateException(
                    "OpenTelemetry tracing is enabled, but "
                            + ENABLE_TRACING_VARIABLE
                            + " is set to '"
                            + switchValue
                            + "' in this process's environment, and the Firestore client library"
                            + " then records no spans into any instance. Unset the variable, or"
                            + " leave tracing off.");
        }
        return TRACING.resolve(supplier);
    }

    /**
     * Whether a value of {@value #ENABLE_TRACING_VARIABLE} turns the library's tracing off, as the
     * library reads it: {@code false} or {@code off} in any case, untrimmed.
     *
     * @param value the variable's value, or {@code null} when it is unset
     * @return whether the library records no spans
     */
    @VisibleForTesting
    static boolean turnsTracingOff(@Nullable String value) {
        return value != null && (value.equalsIgnoreCase("false") || value.equalsIgnoreCase("off"));
    }
}
