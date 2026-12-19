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

package io.github.flink.gcp.connector.bigtable;

import com.google.cloud.bigtable.data.v2.models.AuthorizedViewId;
import com.google.cloud.bigtable.data.v2.models.MaterializedViewId;
import com.google.cloud.bigtable.data.v2.models.TableId;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What each kind of read target addresses, and how it names itself in a message. */
class BigtableReadTargetTest {

    private static final TableDestination TABLE = TableDestination.of("p", "i", "t");

    @Test
    void eachTargetBuildsItsOwnRequestTarget() {
        assertThat(BigtableReadTarget.table(TABLE, null).toTargetId()).isEqualTo(TableId.of("t"));
        assertThat(BigtableReadTarget.table(TABLE, "v").toTargetId())
                .isEqualTo(AuthorizedViewId.of("t", "v"));
        assertThat(BigtableReadTarget.materializedView("p", "i", "mv").toTargetId())
                .isEqualTo(MaterializedViewId.of("mv"));
    }

    @Test
    void aMaterializedViewHasNoTableAndNamesItsInstance() {
        BigtableReadTarget view = BigtableReadTarget.materializedView("p", "i", "mv");

        assertThat(view.isMaterializedView()).isTrue();
        assertThat(view.getTable()).isNull();
        assertThat(view.getAuthorizedViewId()).isNull();
        assertThat(view.getProject()).isEqualTo("p");
        assertThat(view.getInstance()).isEqualTo("i");
        assertThat(view).hasToString("p.i materialized view mv");
        assertThat(BigtableReadTarget.table(TABLE, "v"))
                .hasToString("p.i.t through authorized view v");
    }

    @Test
    void comparesEveryComponent() {
        assertThat(BigtableReadTarget.materializedView("p", "i", "mv"))
                .isEqualTo(BigtableReadTarget.materializedView("p", "i", "mv"))
                .hasSameHashCodeAs(BigtableReadTarget.materializedView("p", "i", "mv"))
                .isNotEqualTo(BigtableReadTarget.materializedView("p", "i", "other"))
                .isNotEqualTo(BigtableReadTarget.table(TableDestination.of("p", "i", "mv"), null));
        assertThat(BigtableReadTarget.table(TABLE, "v"))
                .isNotEqualTo(BigtableReadTarget.table(TABLE, null));
    }

    @Test
    void refusesAComponentThatIsNotAPathSegment() {
        assertThatThrownBy(() -> BigtableReadTarget.materializedView("p", "i", "a/b"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("materializedViewId must not contain '/'");
        assertThatThrownBy(() -> BigtableReadTarget.materializedView("p", "..", "mv"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("instance");
    }
}
