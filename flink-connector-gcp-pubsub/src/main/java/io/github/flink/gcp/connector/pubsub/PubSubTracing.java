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

import io.github.flink.gcp.connector.base.tracing.ClientTracing;

/** The Pub/Sub connector's client-tracing checks (ADR-0214). */
@Internal
public final class PubSubTracing {

    /** The checks, naming the Pub/Sub artifacts and the components that resolve the supplier. */
    public static final ClientTracing TRACING =
            ClientTracing.of("pubsub", "Pub/Sub", "Pub/Sub sources, sinks and dead-letter queues");

    private PubSubTracing() {}
}
