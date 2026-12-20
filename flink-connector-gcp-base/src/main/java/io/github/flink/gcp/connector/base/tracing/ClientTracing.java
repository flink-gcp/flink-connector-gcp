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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.util.Preconditions;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.TracerProvider;

import javax.annotation.Nullable;

/**
 * The checks that keep a connector's client-library OpenTelemetry tracing from being enabled and
 * then producing nothing (ADR-0214), for one connector.
 *
 * <p>Two such cases are refused. In a {@code flink-sql-connector-gcp-*} jar the OpenTelemetry API
 * is relocated, so neither an OpenTelemetry Java agent nor any SDK outside the jar can supply the
 * instance the client records into; that is refused before the job is submitted. Elsewhere the
 * instance can still turn out to be the no-op one, which is known only in the Flink process that
 * runs the component resolving the supplier, a TaskManager or the JobManager, so that component
 * refuses it there.
 *
 * <p>Applying the instance to a client's settings stays with each connector, because every client
 * library takes it differently, and so do the builder methods and the table option that enable
 * tracing.
 *
 * <p>This class names no table-layer type. The builders call it, and a DataStream job's classpath
 * need not hold {@code flink-table-common}, which the connectors declare as provided; a thrown
 * {@code ValidationException} here made this class fail to load there, and with it every builder's
 * {@code build()}, tracing or not.
 */
@Internal
public final class ClientTracing {

    /**
     * The package every connector's root package sits under. A SQL connector jar relocates only
     * {@code io.github.flink.gcp.connector.base} beneath it, so the shade plugin, which rewrites
     * string constants that start with a relocated package, leaves this one alone.
     */
    private static final String CONNECTOR_PACKAGE = "io.github.flink.gcp.connector";

    private final String module;
    private final String client;
    private final String components;

    private ClientTracing(String module, String client, String components) {
        this.module = module;
        this.client = client;
        this.components = components;
    }

    /**
     * Describes one connector to the checks.
     *
     * @param module the word that names the connector's artifacts and its SQL jar's relocation
     *     root, such as {@code pubsub} for {@code flink-connector-gcp-pubsub}
     * @param client the client library's name in messages, such as {@code Pub/Sub}
     * @param components the components that resolve the supplier, in messages that name the Flink
     *     processes running them, such as {@code Pub/Sub sources and sinks}
     * @return the checks for that connector
     */
    public static ClientTracing of(String module, String client, String components) {
        return new ClientTracing(
                Preconditions.checkNotNull(module, "module must not be null"),
                Preconditions.checkNotNull(client, "client must not be null"),
                Preconditions.checkNotNull(components, "components must not be null"));
    }

    /**
     * Whether the OpenTelemetry API this class links against is the copy the connector's SQL jar
     * relocates under {@code io.github.flink.gcp.connector.<module>.shaded}.
     *
     * <p>A literal naming the API's own package would not work: the shade plugin rewrites string
     * constants that start with a relocated package, so the comparison would hold in the jar too.
     * The connector's own package is not derived from a class either: a SQL jar relocates this base
     * module as well, and one jar can hold two connector roots, as the Firestore jar holds
     * Datastore mode.
     *
     * @return {@code true} in the connector's SQL jar
     */
    @VisibleForTesting
    boolean isApiRelocated() {
        return isRelocated(OpenTelemetry.class.getName());
    }

    @VisibleForTesting
    boolean isRelocated(String apiClassName) {
        return apiClassName.startsWith(CONNECTOR_PACKAGE + "." + module + ".shaded.");
    }

    /**
     * Explains why tracing cannot be enabled in the connector's SQL jar, naming the setting that
     * enabled it.
     *
     * @param setting the builder method or the option the caller used
     * @return the message
     */
    @VisibleForTesting
    String relocatedApiMessage(String setting) {
        return String.format(
                "%s cannot be used with the flink-sql-connector-gcp-%s jar. The jar relocates"
                        + " the OpenTelemetry API, so neither an OpenTelemetry Java agent nor an"
                        + " SDK outside the jar can supply the instance the %s client records"
                        + " its spans into, and the client would record none. Use the"
                        + " flink-connector-gcp-%s artifact with its dependencies instead, and"
                        + " attach an OpenTelemetry Java agent to the Flink processes that run the"
                        + " job's %s.",
                setting, module, client, module, components);
    }

    /**
     * Refuses tracing in the connector's SQL jar, naming the builder methods {@code
     * enableOpenTelemetryTracing}, the name every connector gives them (ADR-0137); a {@code null}
     * supplier means tracing is off and passes.
     *
     * @param supplier the configured supplier, or {@code null} when tracing is off
     * @throws IllegalStateException if tracing is on in the connector's SQL jar
     */
    public void checkAvailable(@Nullable OpenTelemetrySupplier supplier) {
        checkAvailable(supplier, "enableOpenTelemetryTracing");
    }

    /**
     * Refuses tracing in the connector's SQL jar, naming the given builder methods, for a builder
     * whose methods name what they trace as well; a {@code null} supplier means tracing is off and
     * passes.
     *
     * @param supplier the configured supplier, or {@code null} when tracing is off
     * @param method the name of the builder methods that enabled tracing, without parentheses
     * @throws IllegalStateException if tracing is on in the connector's SQL jar
     */
    public void checkAvailable(@Nullable OpenTelemetrySupplier supplier, String method) {
        Preconditions.checkNotNull(method, "method must not be null");
        if (supplier != null && isApiRelocated()) {
            throw new IllegalStateException(relocatedApiMessage(method + "(...)"));
        }
    }

    /**
     * Explains why the connector's table option cannot turn tracing on in its SQL jar, for the
     * table factory to raise as a {@code ValidationException} before the job is submitted. The
     * builders refuse it too, but under their method's name, and only at plan-to-runtime
     * translation.
     *
     * @param enabled whether the option turns tracing on
     * @param option the connector's Boolean option that turns tracing on
     * @return the message, or {@code null} when the option is accepted
     */
    @Nullable
    public String optionRefusal(boolean enabled, ConfigOption<Boolean> option) {
        if (enabled && isApiRelocated()) {
            return relocatedApiMessage(String.format("Option '%s' = 'true'", option.key()));
        }
        return null;
    }

    /**
     * Calls the supplier and refuses an instance that cannot record spans.
     *
     * <p>A no-op tracer provider is what the global instance is when nothing registered one: no
     * agent is attached and no SDK was set as the global before this ran. Tracing was asked for
     * explicitly, so the component fails rather than running without spans.
     *
     * @param supplier the configured supplier, or {@code null} when tracing is off
     * @return the instance to hand to the client library, or {@code null} when tracing is off
     * @throws IllegalStateException if the supplier returns {@code null} or a no-op instance
     */
    @Nullable
    public OpenTelemetry resolve(@Nullable OpenTelemetrySupplier supplier) {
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
                    String.format(
                            "OpenTelemetry tracing is enabled, but the OpenTelemetry instance has"
                                    + " a no-op tracer provider, so the %s client would record no"
                                    + " spans. With the global instance, attach an OpenTelemetry"
                                    + " Java agent to the Flink processes that run the job's %s,"
                                    + " or register a global instance in them before those"
                                    + " components start. With an OpenTelemetrySupplier, return"
                                    + " an instance built with a tracer provider.",
                            client, components));
        }
        return openTelemetry;
    }
}
