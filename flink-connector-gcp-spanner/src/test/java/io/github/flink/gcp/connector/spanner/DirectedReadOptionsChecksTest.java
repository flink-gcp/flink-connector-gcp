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
import com.google.spanner.v1.DirectedReadOptions.ExcludeReplicas;
import com.google.spanner.v1.DirectedReadOptions.IncludeReplicas;
import com.google.spanner.v1.DirectedReadOptions.ReplicaSelection;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DirectedReadOptionsChecks}. */
class DirectedReadOptionsChecksTest {

    private static final String NAME = "directedReadOptions";

    @Test
    void acceptsAnIncludeOrAnExcludeListThatSelectsAReplica() {
        DirectedReadOptions exclude =
                DirectedReadOptions.newBuilder()
                        .setExcludeReplicas(
                                ExcludeReplicas.newBuilder()
                                        .addReplicaSelections(
                                                ReplicaSelection.newBuilder()
                                                        .setLocation("leader")))
                        .build();

        assertThat(
                        DirectedReadOptionsChecks.checkRoutes(
                                TestDirectedReads.US_EAST1_READ_ONLY, NAME))
                .isSameAs(TestDirectedReads.US_EAST1_READ_ONLY);
        assertThat(DirectedReadOptionsChecks.checkRoutes(exclude, NAME)).isSameAs(exclude);
    }

    @Test
    void refusesAValueThatSelectsNeitherList() {
        // Measured 2026-12-11 (#2012): Spanner serves such a read as an undirected one.
        assertThatThrownBy(
                        () ->
                                DirectedReadOptionsChecks.checkRoutes(
                                        DirectedReadOptions.getDefaultInstance(), NAME))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(NAME + " must set includeReplicas or excludeReplicas.");
    }

    @Test
    void refusesAnEmptyList() {
        // Measured 2026-12-11 (#2012): an empty include list is served as an undirected read too.
        assertThatThrownBy(
                        () ->
                                DirectedReadOptionsChecks.checkRoutes(
                                        DirectedReadOptions.newBuilder()
                                                .setIncludeReplicas(
                                                        IncludeReplicas.newBuilder()
                                                                .setAutoFailoverDisabled(true))
                                                .build(),
                                        NAME))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(NAME + " must name at least one replica selection in includeReplicas.");
        assertThatThrownBy(
                        () ->
                                DirectedReadOptionsChecks.checkRoutes(
                                        DirectedReadOptions.newBuilder()
                                                .setExcludeReplicas(ExcludeReplicas.newBuilder())
                                                .build(),
                                        NAME))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(NAME + " must name at least one replica selection in excludeReplicas.");
    }

    @Test
    void leavesAnEmptySelectionToSpannerWhichRefusesIt() {
        // Measured 2026-12-11 (#2012): INVALID_ARGUMENT "Must provide either replica location or
        // type", so a check here would only repeat a loud failure (ADR-0127).
        DirectedReadOptions emptySelection =
                DirectedReadOptions.newBuilder()
                        .setIncludeReplicas(
                                IncludeReplicas.newBuilder()
                                        .addReplicaSelections(
                                                ReplicaSelection.getDefaultInstance()))
                        .build();

        assertThat(DirectedReadOptionsChecks.checkRoutes(emptySelection, NAME))
                .isSameAs(emptySelection);
    }

    @Test
    void rejectsNull() {
        assertThatThrownBy(() -> DirectedReadOptionsChecks.checkRoutes(null, NAME))
                .isInstanceOf(NullPointerException.class)
                .hasMessage(NAME + " must not be null");
    }
}
