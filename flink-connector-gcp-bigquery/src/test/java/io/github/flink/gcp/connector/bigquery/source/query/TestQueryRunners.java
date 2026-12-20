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

package io.github.flink.gcp.connector.bigquery.source.query;

import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;

import javax.annotation.Nullable;

/** Test access to internal properties of production query runners. */
public final class TestQueryRunners {

    private TestQueryRunners() {}

    /** Returns the configured emulator endpoint target. */
    public static String emulatorEndpoint(QueryRunner runner) {
        return ((BigQueryQueryRunner) runner).endpoint().getEmulatorEndpoint().getTarget();
    }

    /** Returns where a production runner sends its REST calls. */
    public static ClientEndpoint endpoint(QueryRunner runner) {
        return ((BigQueryQueryRunner) runner).endpoint();
    }

    /** Returns the supplier a production runner's client records into, or {@code null}. */
    @Nullable
    public static OpenTelemetrySupplier openTelemetrySupplier(QueryRunner runner) {
        return ((BigQueryQueryRunner) runner).openTelemetrySupplier();
    }
}
