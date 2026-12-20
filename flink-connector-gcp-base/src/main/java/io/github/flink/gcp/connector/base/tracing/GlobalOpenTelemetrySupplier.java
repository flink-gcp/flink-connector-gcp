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

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;

/**
 * The supplier {@link OpenTelemetrySupplier#global()} returns. It holds no state: each call reads
 * the global instance of the OpenTelemetry API this class links against, in the TaskManager or the
 * JobManager the supplier has travelled to with the job.
 *
 * <p>It is an enum so that it stays one object across serialization. Java deserializes an enum
 * constant to the constant itself, so the copy a Flink process receives is {@code global()}'s own
 * object and can be compared with it by identity, as the builder tests do after a serialization
 * round trip.
 */
@Internal
enum GlobalOpenTelemetrySupplier implements OpenTelemetrySupplier {
    INSTANCE;

    @Override
    public OpenTelemetry get() {
        return GlobalOpenTelemetry.get();
    }
}
