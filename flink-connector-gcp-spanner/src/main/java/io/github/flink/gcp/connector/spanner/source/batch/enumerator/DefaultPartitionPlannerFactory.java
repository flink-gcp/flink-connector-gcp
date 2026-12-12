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

package io.github.flink.gcp.connector.spanner.source.batch.enumerator;

import org.apache.flink.annotation.Internal;

import com.google.spanner.v1.DirectedReadOptions;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;

import javax.annotation.Nullable;

/**
 * Mints {@link BatchClientPartitionPlanner}s.
 *
 * <p>A named class rather than a lambda, because it travels in the job graph and {@code
 * docs/adr/0125} keeps connector-minted serializable lambdas out of it.
 *
 * <p>It holds exactly what the planner's own immutable fields hold, so what a job graph carries is
 * unchanged by the indirection: the database and, for a test or a local run, the emulator endpoint.
 */
@Internal
public final class DefaultPartitionPlannerFactory implements PartitionPlannerFactory {

    private static final long serialVersionUID = 1L;

    private final DatabaseDestination database;
    private final ClientEndpoint endpoint;
    private final boolean exportClientMetricsToCloudMonitoring;
    @Nullable private final DirectedReadOptions directedReadOptions;

    /**
     * Creates the factory with the Cloud Monitoring choice and the directed-read options.
     *
     * @param database the database to read
     * @param endpoint the endpoint the client reaches: the default, a configured one, or an
     *     emulator
     * @param exportClientMetricsToCloudMonitoring whether each planner's client keeps its built-in
     *     Cloud Monitoring export
     * @param directedReadOptions the replicas or regions each planner's reads go to, or {@code
     *     null} to leave the routing to Spanner
     */
    public DefaultPartitionPlannerFactory(
            DatabaseDestination database,
            ClientEndpoint endpoint,
            boolean exportClientMetricsToCloudMonitoring,
            @Nullable DirectedReadOptions directedReadOptions) {
        this.database = database;
        this.endpoint = endpoint;
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
        this.directedReadOptions = directedReadOptions;
    }

    @Override
    public PartitionPlanner create() {
        return new BatchClientPartitionPlanner(
                database, endpoint, exportClientMetricsToCloudMonitoring, directedReadOptions);
    }
}
