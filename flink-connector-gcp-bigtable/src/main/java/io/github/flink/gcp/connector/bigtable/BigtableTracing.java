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

package io.github.flink.gcp.connector.bigtable;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;

import com.google.api.gax.rpc.LibraryMetadata;
import com.google.api.gax.tracing.ApiTracerContext;
import com.google.api.gax.tracing.ApiTracerFactory;
import com.google.api.gax.tracing.OpenTelemetryTracingFactory;
import io.github.flink.gcp.connector.base.tracing.ClientTracing;
import io.opentelemetry.api.OpenTelemetry;

/**
 * The Bigtable connector's client-tracing checks (ADR-0214) and the tracer factory its data clients
 * record spans through (ADR-0230).
 *
 * <p>The data client uses a tracer factory as it was set, without the context gax would give it,
 * and {@link OpenTelemetryTracingFactory} records nothing without one
 * (googleapis/google-cloud-java#15653). So the factory gets its context here. The data client also
 * calls the tracer ahead of the recorder that feeds the Flink client metrics, in the thread that
 * completes the call, and catches nothing, so the factory is wrapped in {@link
 * IsolatedTracerFactory}.
 */
@Internal
public final class BigtableTracing {

    /** The checks, naming the Bigtable artifacts and the components that resolve the supplier. */
    public static final ClientTracing TRACING =
            ClientTracing.of(
                    "bigtable",
                    "Bigtable",
                    "Bigtable source readers, lookups, sink writers and committers, and async"
                            + " functions");

    /**
     * The artifact the client's generated stub settings declare; the instrumentation scope of the
     * spans.
     */
    @VisibleForTesting static final String ARTIFACT = "com.google.cloud:google-cloud-bigtable";

    private BigtableTracing() {}

    /**
     * Returns the factory a data client records spans into the given instance through.
     *
     * <p>The context names no client version, which the library exposes only as a mutable field,
     * and no server address, which the client resolves after its settings are built.
     *
     * <p>An instance that throws when asked for its tracer fails this call, and with it the
     * client's creation, rather than leaving the client untraced.
     *
     * @param openTelemetry the instance the owning component resolved
     * @return the factory, whose failures do not reach the client's calls
     */
    static ApiTracerFactory tracerFactory(OpenTelemetry openTelemetry) {
        return new IsolatedTracerFactory(
                new OpenTelemetryTracingFactory(openTelemetry)
                        .withContext(
                                ApiTracerContext.newBuilder()
                                        .setLibraryMetadata(
                                                LibraryMetadata.newBuilder()
                                                        .setArtifactName(ARTIFACT)
                                                        .build())
                                        .setServiceName("bigtable")
                                        .setTransport(ApiTracerContext.Transport.GRPC)
                                        .build()));
    }
}
