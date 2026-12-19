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

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.Preconditions;

import com.google.cloud.bigtable.data.v2.models.MaterializedViewId;
import com.google.cloud.bigtable.data.v2.models.TargetId;
import io.github.flink.gcp.connector.base.options.ResourceNames;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Objects;

/**
 * What a read addresses: a table, a table through one of its authorized views, or a continuous
 * materialized view.
 *
 * <p>The scan source's sample and split reads, the lookup's point reads and the {@code FULL}
 * cache's load all address one of these, and every one builds its request target through {@link
 * #toTargetId()}. A materialized view is not a view of one table: it belongs to its instance, is
 * defined by a query, and is read-only, so it replaces the table rather than sitting beside it as
 * an authorized view does ({@code docs/adr/0223}). The writes and the Change Streams requests
 * address a {@link TableDestination}, which a materialized view never reaches. The Change Streams
 * source wraps its table in one of these only where a shared helper takes one, to report its
 * lineage and to build its client, and builds its requests from the table itself.
 */
@Internal
public final class BigtableReadTarget implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String project;
    private final String instance;
    @Nullable private final TableDestination table;
    @Nullable private final String authorizedViewId;
    @Nullable private final String materializedViewId;

    private BigtableReadTarget(
            String project,
            String instance,
            @Nullable TableDestination table,
            @Nullable String authorizedViewId,
            @Nullable String materializedViewId) {
        this.project = project;
        this.instance = instance;
        this.table = table;
        this.authorizedViewId = authorizedViewId;
        this.materializedViewId = materializedViewId;
    }

    /**
     * Returns the target for a table, read directly or through one of its authorized views.
     *
     * @param table the table, or the authorized view's parent table
     * @param authorizedViewId the authorized view id, or {@code null} to read the table
     * @return the target
     */
    public static BigtableReadTarget table(
            TableDestination table, @Nullable String authorizedViewId) {
        Preconditions.checkNotNull(table, "table must not be null");
        return new BigtableReadTarget(
                table.getProject(), table.getInstance(), table, authorizedViewId, null);
    }

    /**
     * Returns the target for a continuous materialized view.
     *
     * @param project the Google Cloud project id
     * @param instance the Bigtable instance id
     * @param materializedViewId the materialized view id
     * @return the target
     * @throws IllegalArgumentException if a component is null or blank, has leading or trailing
     *     whitespace, contains {@code '/'}, or is exactly {@code .} or {@code ..}
     */
    public static BigtableReadTarget materializedView(
            String project, String instance, String materializedViewId) {
        return new BigtableReadTarget(
                ResourceNames.checkComponent(project, "project"),
                ResourceNames.checkComponent(instance, "instance"),
                null,
                null,
                checkMaterializedViewId(materializedViewId));
    }

    /**
     * Returns the materialized view id, having checked it can be composed into the view's resource
     * path unchanged: the client concatenates it after {@code /materializedViews/}, so a {@code
     * '/'} inside it would address a different resource (ADR-0127).
     *
     * @param materializedViewId the configured id
     * @return the id
     * @throws IllegalArgumentException if the id is null or blank, has leading or trailing
     *     whitespace, contains {@code '/'}, or is exactly {@code .} or {@code ..}
     */
    public static String checkMaterializedViewId(String materializedViewId) {
        return ResourceNames.checkComponent(materializedViewId, "materializedViewId");
    }

    /** Returns the Google Cloud project id. */
    public String getProject() {
        return project;
    }

    /** Returns the Bigtable instance id. */
    public String getInstance() {
        return instance;
    }

    /** Returns the table read, or {@code null} when the target is a materialized view. */
    @Nullable
    public TableDestination getTable() {
        return table;
    }

    /** Returns the authorized view the table is read through, or {@code null}. */
    @Nullable
    public String getAuthorizedViewId() {
        return authorizedViewId;
    }

    /** Returns the materialized view read, or {@code null} when the target is a table. */
    @Nullable
    public String getMaterializedViewId() {
        return materializedViewId;
    }

    /** Returns whether the target is a continuous materialized view. */
    public boolean isMaterializedView() {
        return materializedViewId != null;
    }

    /** Returns the client's target for a read request. */
    public TargetId toTargetId() {
        return isMaterializedView()
                ? MaterializedViewId.of(materializedViewId)
                : BigtableTargets.of(table, authorizedViewId);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        BigtableReadTarget that = (BigtableReadTarget) o;
        return project.equals(that.project)
                && instance.equals(that.instance)
                && Objects.equals(table, that.table)
                && Objects.equals(authorizedViewId, that.authorizedViewId)
                && Objects.equals(materializedViewId, that.materializedViewId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(project, instance, table, authorizedViewId, materializedViewId);
    }

    /**
     * Returns the target for a log line or a failure message: {@code project.instance.table},
     * followed by the authorized view when one is configured, or {@code project.instance} and the
     * materialized view.
     */
    @Override
    public String toString() {
        return isMaterializedView()
                ? project + "." + instance + " materialized view " + materializedViewId
                : BigtableTargets.describe(table, authorizedViewId);
    }
}
