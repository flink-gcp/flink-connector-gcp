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

import com.google.spanner.v1.DirectedReadOptions;
import com.google.spanner.v1.DirectedReadOptions.IncludeReplicas;
import com.google.spanner.v1.DirectedReadOptions.ReplicaSelection;

/** Directed-read options the tests route by. */
public final class TestDirectedReads {

    /** Includes the read-only replicas of us-east1, with Spanner's failover left on. */
    public static final DirectedReadOptions US_EAST1_READ_ONLY =
            DirectedReadOptions.newBuilder()
                    .setIncludeReplicas(
                            IncludeReplicas.newBuilder()
                                    .addReplicaSelections(
                                            ReplicaSelection.newBuilder()
                                                    .setLocation("us-east1")
                                                    .setType(ReplicaSelection.Type.READ_ONLY)))
                    .build();

    /** {@link #US_EAST1_READ_ONLY} in the protobuf JSON form the Table API takes. */
    public static final String US_EAST1_READ_ONLY_JSON =
            "{\"includeReplicas\":{\"replicaSelections\":"
                    + "[{\"location\":\"us-east1\",\"type\":\"READ_ONLY\"}]}}";

    private TestDirectedReads() {}
}
