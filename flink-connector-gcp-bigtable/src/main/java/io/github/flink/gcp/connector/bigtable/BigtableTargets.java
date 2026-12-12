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

import com.google.cloud.bigtable.data.v2.models.AuthorizedViewId;
import com.google.cloud.bigtable.data.v2.models.TableId;
import com.google.cloud.bigtable.data.v2.models.TargetId;
import io.github.flink.gcp.connector.base.options.ResourceNames;

import javax.annotation.Nullable;

/**
 * The one place a request's table and optional authorized view become the client's {@link
 * TargetId}.
 *
 * <p>Every data request an authorized view can reach builds its target through {@link
 * #of(TableDestination, String)}: the bounded source's row-key sample and split reads, the lookup's
 * point reads and full-cache load, the MutateRows batcher, and the single-row {@code
 * CheckAndMutateRow} and {@code ReadModifyWriteRow} requests. A request that built its own {@link
 * TableId} would address the parent table while the rest of the job addressed the view, which a
 * principal granted only the view could not do and a principal granted the table would do silently
 * ({@code docs/adr/0217}).
 */
@Internal
public final class BigtableTargets {

    private BigtableTargets() {}

    /**
     * Returns the target a request addresses: the authorized view when one is configured, the table
     * otherwise.
     *
     * @param table the table, or the authorized view's parent table
     * @param authorizedViewId the authorized view id, or {@code null} to address the table
     * @return the client's target
     */
    public static TargetId of(TableDestination table, @Nullable String authorizedViewId) {
        TableId tableId = TableId.of(table.getTable());
        return authorizedViewId == null ? tableId : AuthorizedViewId.of(tableId, authorizedViewId);
    }

    /**
     * Returns the target for a log line or a failure message: {@code project.instance.table},
     * followed by the authorized view when one is configured.
     *
     * @param table the table, or the authorized view's parent table
     * @param authorizedViewId the authorized view id, or {@code null} for the table
     * @return the description
     */
    public static String describe(TableDestination table, @Nullable String authorizedViewId) {
        return authorizedViewId == null
                ? table.toString()
                : table + " through authorized view " + authorizedViewId;
    }

    /**
     * Returns the authorized view id, having checked it can be composed into the view's resource
     * path unchanged. The client concatenates it after {@code /authorizedViews/}, so a {@code '/'}
     * inside it would address a different resource (ADR-0127). The builders and the Table option
     * check it here, so a bad value reads the same on each; the Table option names its key in front
     * of this sentence.
     *
     * @param authorizedViewId the configured id
     * @return the id
     * @throws IllegalArgumentException if the id is null or blank, has leading or trailing
     *     whitespace, contains {@code '/'}, or is exactly {@code .} or {@code ..}
     */
    public static String checkAuthorizedViewId(String authorizedViewId) {
        return ResourceNames.checkComponent(authorizedViewId, "authorizedViewId");
    }
}
