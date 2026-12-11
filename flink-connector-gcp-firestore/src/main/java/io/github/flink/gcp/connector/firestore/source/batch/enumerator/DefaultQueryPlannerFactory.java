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

package io.github.flink.gcp.connector.firestore.source.batch.enumerator;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;

import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;

/**
 * Mints {@link ClientQueryPlanner}s.
 *
 * <p>A named class rather than a lambda, because it travels in the job graph and {@code
 * docs/adr/0125} keeps connector-minted serializable lambdas out of it.
 */
@Internal
public final class DefaultQueryPlannerFactory implements QueryPlannerFactory {

    private static final long serialVersionUID = 1L;

    private final ClientEndpoint endpoint;

    /**
     * Creates the factory.
     *
     * @param endpoint where the clients send their calls
     */
    public DefaultQueryPlannerFactory(ClientEndpoint endpoint) {
        this.endpoint = endpoint;
    }

    /** Returns where the planners this factory mints send their calls. */
    @VisibleForTesting
    public ClientEndpoint getEndpoint() {
        return endpoint;
    }

    @Override
    public QueryPlanner create() {
        return new ClientQueryPlanner(endpoint);
    }
}
