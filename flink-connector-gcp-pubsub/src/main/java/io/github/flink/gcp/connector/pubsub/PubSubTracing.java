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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.TracerProvider;

import javax.annotation.Nullable;

/**
 * The checks that keep the client library's OpenTelemetry tracing from being enabled and then
 * producing nothing (ADR-0214).
 *
 * <p>Two such cases are refused. In the {@code flink-sql-connector-gcp-pubsub} jar the
 * OpenTelemetry API is relocated, so neither an OpenTelemetry Java agent nor any SDK outside the
 * jar can supply the instance the client records into; that is refused before the job is submitted.
 * Elsewhere the instance can still turn out to be the no-op one, which is known only on the
 * TaskManager, so the writer or reader refuses it there.
 */
@Internal
public final class PubSubTracing {

    private PubSubTracing() {}

    /**
     * Whether the OpenTelemetry API this class links against is the copy the SQL connector jar
     * relocates under the connector's package.
     *
     * <p>The prefix is assembled at run time from this class's package, which the jar does not
     * relocate. A literal naming the API's own package would not work: the shade plugin rewrites
     * string constants that start with a relocated package along with the classes, so the
     * comparison would hold in the jar too.
     *
     * @return {@code true} in the SQL connector jar
     */
    public static boolean isApiRelocated() {
        return isRelocated(OpenTelemetry.class.getName());
    }

    @VisibleForTesting
    static boolean isRelocated(String apiClassName) {
        return apiClassName.startsWith(PubSubTracing.class.getPackageName() + ".shaded.");
    }

    /**
     * Explains why tracing cannot be enabled in the SQL connector jar, naming the setting that
     * enabled it.
     *
     * @param setting the builder method or the option key the caller used
     * @return the message
     */
    public static String relocatedApiMessage(String setting) {
        return String.format(
                "%s cannot be used with the flink-sql-connector-gcp-pubsub jar. The jar relocates"
                        + " the OpenTelemetry API, so neither an OpenTelemetry Java agent nor an"
                        + " SDK outside the jar can supply the instance the Pub/Sub client records"
                        + " its spans into, and the client would record none. Use the"
                        + " flink-connector-gcp-pubsub artifact with its dependencies instead, and"
                        + " attach an OpenTelemetry Java agent to the TaskManagers.",
                setting);
    }

    /**
     * Refuses tracing in the SQL connector jar, naming the builder method; a {@code null} supplier
     * means tracing is off and passes.
     *
     * @param supplier the configured supplier, or {@code null} when tracing is off
     * @throws IllegalStateException if tracing is on in the SQL connector jar
     */
    public static void checkAvailable(@Nullable OpenTelemetrySupplier supplier) {
        if (supplier != null && isApiRelocated()) {
            throw new IllegalStateException(relocatedApiMessage("enableOpenTelemetryTracing(...)"));
        }
    }

    /**
     * Calls the supplier and refuses an instance that cannot record spans.
     *
     * <p>A no-op tracer provider is what the global instance is when nothing registered one: no
     * agent is attached and no SDK was set as the global before this ran. Tracing was asked for
     * explicitly, so the writer or reader fails rather than running without spans.
     *
     * @param supplier the configured supplier, or {@code null} when tracing is off
     * @return the instance to hand to the client library, or {@code null} when tracing is off
     * @throws IllegalStateException if the supplier returns {@code null} or a no-op instance
     */
    @Nullable
    public static OpenTelemetry resolve(@Nullable OpenTelemetrySupplier supplier) {
        if (supplier == null) {
            return null;
        }
        OpenTelemetry openTelemetry = supplier.get();
        if (openTelemetry == null) {
            throw new IllegalStateException(
                    "OpenTelemetry tracing is enabled, but the OpenTelemetrySupplier returned"
                            + " null.");
        }
        if (openTelemetry.getTracerProvider() == TracerProvider.noop()) {
            throw new IllegalStateException(
                    "OpenTelemetry tracing is enabled, but the OpenTelemetry instance has a no-op"
                            + " tracer provider, so the Pub/Sub client would record no spans."
                            + " With the global instance, attach an OpenTelemetry Java agent to"
                            + " the TaskManagers, or register a global instance there before the"
                            + " job's Pub/Sub sources and sinks start. With an"
                            + " OpenTelemetrySupplier, return an instance built with a tracer"
                            + " provider.");
        }
        return openTelemetry;
    }

    /** {@link OpenTelemetrySupplier#global()}, as a singleton that survives serialization. */
    enum GlobalOpenTelemetrySupplier implements OpenTelemetrySupplier {
        INSTANCE;

        @Override
        public OpenTelemetry get() {
            return GlobalOpenTelemetry.get();
        }
    }
}
