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

package io.github.flink.gcp.connector.base.lineage.internal;

import org.apache.flink.annotation.Internal;

import io.github.flink.gcp.connector.base.lineage.ResourceIdentifier;

import javax.annotation.Nullable;

import java.util.HashMap;
import java.util.Map;

/**
 * Canonical names from already parsed resource components. These factories perform no resource
 * discovery, service-name validation, case folding, or identifier parsing.
 */
@Internal
public final class LineageIdentifiers {

    private LineageIdentifiers() {}

    /** Names a configured BigQuery table or explicitly named view without discovering its type. */
    public static ResourceIdentifier bigQueryTable(String project, String dataset, String table) {
        return new ResourceIdentifier(
                "bigquery-table",
                "bigquery",
                project + "." + dataset + "." + table,
                Map.of("project", project, "dataset", dataset, "table", table));
    }

    /** Names a configured Pub/Sub topic. */
    public static ResourceIdentifier pubSubTopic(String project, String topic) {
        return new ResourceIdentifier(
                "pubsub-topic",
                "pubsub",
                "topic:" + project + ":" + topic,
                Map.of("project", project, "topic", topic));
    }

    /** Names a configured Pub/Sub subscription without looking up its topic. */
    public static ResourceIdentifier pubSubSubscription(String project, String subscription) {
        return new ResourceIdentifier(
                "pubsub-subscription",
                "pubsub",
                "subscription:" + project + ":" + subscription,
                Map.of("project", project, "subscription", subscription));
    }

    /**
     * Names a configured Bigtable table. A read or write through one of the table's authorized
     * views keeps the table's dataset name, so it joins the table's other readers and writers, and
     * records the view in the identity, so two views of one table stay distinct.
     *
     * @param project the project id
     * @param instance the instance id
     * @param table the table id
     * @param authorizedView the authorized view the table is read or written through, or {@code
     *     null}
     * @return the identifier
     */
    public static ResourceIdentifier bigtableTable(
            String project, String instance, String table, @Nullable String authorizedView) {
        Map<String, String> identity = new HashMap<>();
        identity.put("project", project);
        identity.put("instance", instance);
        identity.put("table", table);
        if (authorizedView != null) {
            identity.put("authorizedView", authorizedView);
        }
        return new ResourceIdentifier(
                "bigtable-table", "bigtable://" + project + "/" + instance, table, identity);
    }

    /**
     * Names a configured Bigtable continuous materialized view. A view belongs to its instance, not
     * to a table, and the connector does not read the query that defines it, so the source tables
     * it is computed from are not discovered.
     *
     * @param project the project id
     * @param instance the instance id
     * @param materializedView the materialized view id
     * @return the identifier
     */
    public static ResourceIdentifier bigtableMaterializedView(
            String project, String instance, String materializedView) {
        return new ResourceIdentifier(
                "bigtable-materialized-view",
                "bigtable://" + project + "/" + instance,
                "materializedViews/" + materializedView,
                Map.of(
                        "project",
                        project,
                        "instance",
                        instance,
                        "materializedView",
                        materializedView));
    }

    /**
     * Names a Spanner table using the connector's existing identifier parser output, while
     * retaining the original configured schema and table syntax in the physical identity. A null or
     * empty parsed schema omits the schema segment in the canonical name. Pass null for an absent
     * configured schema; a non-null configured value is retained verbatim.
     */
    public static ResourceIdentifier spannerTable(
            String project,
            String instance,
            String database,
            @Nullable String schema,
            String table,
            @Nullable String configuredSchema,
            String configuredTable) {
        Map<String, String> identity = new HashMap<>();
        identity.put("project", project);
        identity.put("instance", instance);
        identity.put("database", database);
        identity.put("table", configuredTable);
        if (configuredSchema != null) {
            identity.put("schema", configuredSchema);
        }
        return new ResourceIdentifier(
                "spanner-table",
                "spanner://" + project + ":" + instance,
                database + "." + (schema == null || schema.isEmpty() ? "" : schema + ".") + table,
                identity);
    }

    /** Names a configured Change Stream, without discovering the tables it watches. */
    public static ResourceIdentifier spannerChangeStream(
            String project, String instance, String database, String stream) {
        return new ResourceIdentifier(
                "spanner-change-stream",
                "spanner://" + project + ":" + instance,
                database + "/changeStreams/" + stream,
                Map.of(
                        "project",
                        project,
                        "instance",
                        instance,
                        "database",
                        database,
                        "stream",
                        stream));
    }

    /**
     * Names a configured Firestore collection by its path relative to the database, such as {@code
     * users} or {@code users/alice/orders}: the documents directly in it, not those of its
     * subcollections. No document id or query filter is reported.
     */
    public static ResourceIdentifier firestoreCollection(
            String project, String database, String collection) {
        return new ResourceIdentifier(
                "firestore-collection",
                "firestore://" + project + "/" + database,
                collection,
                Map.of("project", project, "database", database, "collection", collection));
    }

    /**
     * Names a configured Firestore collection group: every collection with that id, at any depth,
     * in one database. No document path or query filter is reported.
     */
    public static ResourceIdentifier firestoreCollectionGroup(
            String project, String database, String collectionGroup) {
        return new ResourceIdentifier(
                "firestore-collection-group",
                "firestore://" + project + "/" + database,
                collectionGroup,
                Map.of(
                        "project",
                        project,
                        "database",
                        database,
                        "collectionGroup",
                        collectionGroup));
    }

    /**
     * Names a configured Datastore kind in one namespace of a Firestore database in Datastore mode.
     * No key, ancestor or query filter is reported.
     *
     * <p>The namespace is part of the canonical namespace, not of the name, because a kind may
     * contain {@code '/'} and a namespace may not: {@code datastore://{project}/{database}} for the
     * default namespace, followed by {@code /{namespace}} for any other. The empty namespace, the
     * default, is absent from the identity.
     */
    public static ResourceIdentifier datastoreKind(
            String project, String database, String namespace, String kind) {
        Map<String, String> identity = new HashMap<>();
        identity.put("project", project);
        identity.put("database", database);
        identity.put("kind", kind);
        if (!namespace.isEmpty()) {
            identity.put("namespace", namespace);
        }
        return new ResourceIdentifier(
                "datastore-kind",
                "datastore://"
                        + project
                        + "/"
                        + database
                        + (namespace.isEmpty() ? "" : "/" + namespace),
                kind,
                identity);
    }

    /** Names a configured Cloud Tasks queue, without reporting task URLs or request payloads. */
    public static ResourceIdentifier cloudTasksQueue(
            String project, String location, String queue) {
        return new ResourceIdentifier(
                "cloudtasks-queue",
                "cloudtasks://" + project + "/" + location,
                queue,
                Map.of("project", project, "location", location, "queue", queue));
    }
}
