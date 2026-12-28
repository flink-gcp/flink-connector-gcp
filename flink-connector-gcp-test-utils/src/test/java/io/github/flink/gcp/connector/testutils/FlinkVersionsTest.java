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

package io.github.flink.gcp.connector.testutils;

import org.apache.flink.table.api.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Both sides of a version boundary, whichever Flink the build put on the classpath. */
class FlinkVersionsTest {

    // 1.20 has the larger minor, which a comparison of the minor alone would put above 2.3.
    @ParameterizedTest
    @ValueSource(strings = {"1.20.6", "1.20", "1.20.6-SNAPSHOT", "2.0.0", "2.2.1", "2.2-SNAPSHOT"})
    void aVersionBelowTheBoundaryIsNotAtLeastIt(String version) {
        assertThat(FlinkVersions.isAtLeast(version, 2, 3)).isFalse();
    }

    // 2.10.0 sorts before 2.3.0 as a string.
    @ParameterizedTest
    @ValueSource(
            strings = {"2.3", "2.3.0", "2.3.1", "2.3-SNAPSHOT", "2.4-SNAPSHOT", "2.10.0", "3.0.0"})
    void aVersionFromTheBoundaryOnwardsIsAtLeastIt(String version) {
        assertThat(FlinkVersions.isAtLeast(version, 2, 3)).isTrue();
    }

    @Test
    void anUnreadableVersionFailsRatherThanAssumingASide() {
        for (String version : new String[] {null, "unknown", "2"}) {
            assertThatThrownBy(() -> FlinkVersions.isAtLeast(version, 2, 3))
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("'" + version + "'")
                    .hasMessageContaining(DataTypes.class.getName());
        }
    }

    @Test
    void theFlinkOnThisClasspathIsReadFromItsManifest() {
        String version = DataTypes.class.getPackage().getImplementationVersion();
        assertThat(version).as("Flink's Implementation-Version manifest entry").isNotNull();
        assertThat(FlinkVersions.isAtLeast(1, 20)).isTrue();
        assertThat(FlinkVersions.isAtLeast(2, 3)).isEqualTo(FlinkVersions.isAtLeast(version, 2, 3));
    }
}
