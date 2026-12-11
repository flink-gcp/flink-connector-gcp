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
import org.apache.flink.util.Preconditions;

import com.google.spanner.v1.DirectedReadOptions;
import com.google.spanner.v1.DirectedReadOptions.ReplicaSelection;

import java.util.List;

/**
 * Checks the directed-read options a source routes its reads with.
 *
 * <p>The checks refuse a value that routes nothing: one that selects neither {@code
 * includeReplicas} nor {@code excludeReplicas}, and one whose selected list is empty. Spanner
 * serves a read with either of the first two as if no option had been set (measured 2026-12-11,
 * #2012), and an empty exclude list excludes nothing, so nothing else would say that the job's
 * routing never took effect. A selection that names neither a location nor a replica type is left
 * to Spanner, which refuses it with {@code INVALID_ARGUMENT}. Whether a location belongs to the
 * database's instance configuration is not checked either: only an instance-admin call could answer
 * it, and Spanner serves a read that names a location outside the configuration from another region
 * instead of failing it.
 *
 * <p>At the module root because every source of this module takes the value: the bounded source,
 * the change-stream source, and the Table API lookup.
 */
@Internal
public final class DirectedReadOptionsChecks {

    private DirectedReadOptionsChecks() {}

    /**
     * Checks that directed-read options select at least one replica.
     *
     * @param options the options to check
     * @param name the name to report the options under
     * @return the options
     * @throws IllegalArgumentException if the options select no replica list or an empty one
     */
    public static DirectedReadOptions checkRoutes(DirectedReadOptions options, String name) {
        Preconditions.checkNotNull(options, "%s must not be null", name);
        List<ReplicaSelection> selections;
        switch (options.getReplicasCase()) {
            case INCLUDE_REPLICAS:
                selections = options.getIncludeReplicas().getReplicaSelectionsList();
                break;
            case EXCLUDE_REPLICAS:
                selections = options.getExcludeReplicas().getReplicaSelectionsList();
                break;
            default:
                throw new IllegalArgumentException(
                        name + " must set includeReplicas or excludeReplicas.");
        }
        Preconditions.checkArgument(
                !selections.isEmpty(),
                "%s must name at least one replica selection in %s.",
                name,
                options.getReplicasCase() == DirectedReadOptions.ReplicasCase.INCLUDE_REPLICAS
                        ? "includeReplicas"
                        : "excludeReplicas");
        return options;
    }
}
