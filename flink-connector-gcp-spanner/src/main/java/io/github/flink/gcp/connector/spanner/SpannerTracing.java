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

import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.ConfigOption;

import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.SpannerOptions;
import io.github.flink.gcp.connector.base.tracing.ClientTracing;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;

import javax.annotation.Nullable;

/**
 * The connector's client-tracing checks (ADR-0214, ADR-0228): the shared ones, and the choice of
 * tracing framework the client library makes once per loaded copy of {@link SpannerOptions}.
 *
 * <p>The library sends spans to OpenTelemetry only after {@link
 * SpannerOptions#enableOpenTelemetryTraces()}, and the first options built without that call fix
 * the choice to OpenCensus unless the library's built-in tracing is on (google-cloud-spanner
 * 6.130.0). So the connector makes it before every client, tracing or not: otherwise a client that
 * does not trace, started first, would leave every later one unable to.
 */
@Internal
public final class SpannerTracing {

    private static final ClientTracing TRACING =
            ClientTracing.of(
                    "spanner", "Spanner", "Spanner source readers, lookups and sink writers");

    private SpannerTracing() {}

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
     * Refuses tracing the client library would send to OpenCensus, then calls the supplier and
     * refuses an instance that cannot record spans, as {@link
     * ClientTracing#resolve(OpenTelemetrySupplier)} does.
     *
     * <p>The framework is checked before the supplier is called, so that a component that cannot
     * record spans neither reads the global instance nor starts an SDK the supplier builds.
     *
     * @param supplier the configured supplier, or {@code null} when tracing is off
     * @return the instance to hand to {@link SpannerClients}, or {@code null} when tracing is off
     * @throws IllegalStateException if the library's tracing framework is already OpenCensus, or
     *     the supplier returns {@code null} or a no-op instance
     */
    @Nullable
    public static OpenTelemetry resolve(@Nullable OpenTelemetrySupplier supplier) {
        if (supplier != null && !selectOpenTelemetry()) {
            throw new IllegalStateException(
                    "OpenTelemetry tracing is enabled, but the Spanner client library already uses"
                            + " OpenCensus for its traces, a choice it makes once per class loader"
                            + " and never changes. Code outside this connector built SpannerOptions,"
                            + " or called SpannerOptions.enableOpenCensusTraces(), before any of its"
                            + " clients opened. Call SpannerOptions.enableOpenTelemetryTraces()"
                            + " before that code runs, or leave tracing off.");
        }
        return TRACING.resolve(supplier);
    }

    /**
     * Makes the root context current, so that a client call made before the returned scope closes
     * does not see the caller's span.
     *
     * <p>The library takes the current span as the span of a batch transaction, and of the query it
     * reads a database's dialect with ({@link #dialect(DatabaseClient)}), and ends it with them
     * (measured with google-cloud-spanner 6.130.0). It reads that span from the context whatever
     * instance the client was given, so without this a client that does not trace would end a span
     * of the application or of an OpenTelemetry Java agent.
     *
     * @return the scope to close, on the same thread, after the call
     */
    public static Scope leaveCallersSpan() {
        return Context.root().makeCurrent();
    }

    /**
     * Reads the database's dialect without ending the caller's span; see {@link
     * #leaveCallersSpan()}.
     *
     * @param client the client of the database
     * @return the dialect, which the client reads once and keeps
     */
    public static Dialect dialect(DatabaseClient client) {
        try (Scope ignored = leaveCallersSpan()) {
            return client.getDialect();
        }
    }

    /**
     * Makes OpenTelemetry the library's tracing framework, unless the choice was already made.
     *
     * @return whether the library's framework is OpenTelemetry
     */
    static boolean selectOpenTelemetry() {
        try {
            SpannerOptions.enableOpenTelemetryTraces();
            return true;
        } catch (IllegalStateException e) {
            // The library's only answer to a choice of OpenCensus already made. A client that does
            // not trace works under either framework, so only resolve(...) turns it into a failure.
            return false;
        }
    }
}
