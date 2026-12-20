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

import org.apache.flink.annotation.Public;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;

import java.io.Serializable;

/**
 * Supplies the {@link OpenTelemetry} instance a connector's client library records its spans into
 * when the connector enables OpenTelemetry tracing.
 *
 * <p>The supplier is serialized with the job and called at most once for each runtime component
 * that owns the connector's clients, in the Flink process that runs that component, as that
 * connector's builder documents: a TaskManager for a source reader, a sink writer or a committer,
 * and the JobManager for a source's split enumerator. Return a shared instance, such as one held in
 * a static field: every such component calls the supplier, and the connector never closes what it
 * returns, so building a new SDK on each call would leave its exporter running once the component
 * is gone.
 *
 * <p>A static field in the job jar lives as long as the job's class loader. On a session cluster
 * that loader is released when the job ends while an export thread the SDK started keeps running,
 * so shut such an SDK down in each process that created one when that process releases the job's
 * class loader, or use an OpenTelemetry Java agent, whose SDK belongs to the process it is attached
 * to.
 */
@Public
@FunctionalInterface
public interface OpenTelemetrySupplier extends Serializable {

    /**
     * Returns the instance the client library records its spans into.
     *
     * @return the OpenTelemetry instance; never {@code null}
     */
    OpenTelemetry get();

    /**
     * Returns a supplier of {@link GlobalOpenTelemetry#get()}, read in the Flink process that calls
     * it. An OpenTelemetry Java agent attached to that process provides that instance, as does a
     * global instance registered there before the component that calls the supplier starts.
     *
     * @return the supplier of the global instance
     */
    static OpenTelemetrySupplier global() {
        return GlobalOpenTelemetrySupplier.INSTANCE;
    }
}
