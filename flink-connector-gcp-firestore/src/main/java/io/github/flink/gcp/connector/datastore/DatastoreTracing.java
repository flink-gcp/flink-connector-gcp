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

package io.github.flink.gcp.connector.datastore;

import org.apache.flink.annotation.Internal;

import io.github.flink.gcp.connector.base.tracing.ClientTracing;

/**
 * The Datastore-mode connector's client-tracing checks (ADR-0214, ADR-0224). The module word is
 * {@code firestore}: Datastore mode ships in the Firestore artifacts, and its SQL jar relocates
 * under the Firestore root.
 */
@Internal
public final class DatastoreTracing {

    /** The checks, naming the Firestore artifacts and the components that resolve the supplier. */
    public static final ClientTracing TRACING =
            ClientTracing.of(
                    "firestore",
                    "Datastore",
                    "Datastore-mode source readers, lookups and sink writers");

    private DatastoreTracing() {}
}
