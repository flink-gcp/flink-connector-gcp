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
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.streaming.api.lineage.LineageVertex;
import org.apache.flink.streaming.api.lineage.SourceLineageVertex;

import io.github.flink.gcp.connector.base.lineage.ResourceIdentifier;
import io.github.flink.gcp.connector.base.lineage.internal.LineageIdentifiers;
import io.github.flink.gcp.connector.base.lineage.internal.LineageMetadata;
import io.github.flink.gcp.connector.bigtable.sink.DestinationResolver;
import io.github.flink.gcp.connector.bigtable.sink.FixedDestinationResolver;

import javax.annotation.Nullable;

import java.util.List;

/** Configured table identities shared by the Bigtable sources and sink families. */
@Internal
public final class BigtableLineage {
    private BigtableLineage() {}

    /**
     * Reports what the source reads, with its actual boundedness: the configured table and the
     * authorized view it is read through if any, or the materialized view.
     */
    public static SourceLineageVertex source(
            BigtableReadTarget target, Boundedness boundedness, LineageMetadata lineage) {
        ResourceIdentifier resource =
                target.isMaterializedView()
                        ? LineageIdentifiers.bigtableMaterializedView(
                                target.getProject(),
                                target.getInstance(),
                                target.getMaterializedViewId())
                        : resource(target.getTable(), target.getAuthorizedViewId());
        return lineage.source(boundedness, resource.namespace(), List.of(resource));
    }

    /**
     * Inspects a fixed resolver without evaluating a destination against a record, and records the
     * authorized view the sink writes through, if any.
     */
    public static LineageVertex sink(
            DestinationResolver<?> resolver,
            @Nullable String authorizedViewId,
            LineageMetadata lineage) {
        List<ResourceIdentifier> resources =
                resolver instanceof FixedDestinationResolver
                        ? List.of(
                                resource(
                                        ((FixedDestinationResolver) resolver).getDestination(),
                                        authorizedViewId))
                        : List.of();
        return lineage.sink(
                resources.isEmpty() ? "bigtable" : resources.get(0).namespace(), resources);
    }

    private static ResourceIdentifier resource(
            TableDestination table, @Nullable String authorizedViewId) {
        return LineageIdentifiers.bigtableTable(
                table.getProject(), table.getInstance(), table.getTable(), authorizedViewId);
    }
}
