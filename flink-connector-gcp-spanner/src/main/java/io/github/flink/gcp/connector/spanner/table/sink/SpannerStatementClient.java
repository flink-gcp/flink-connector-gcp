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

package io.github.flink.gcp.connector.spanner.table.sink;

import org.apache.flink.annotation.Internal;

import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerClients;
import io.github.flink.gcp.connector.spanner.SpannerCredentials;
import io.github.flink.gcp.connector.spanner.SpannerTableName;
import io.github.flink.gcp.connector.spanner.SpannerTypeSpelling;
import io.github.flink.gcp.connector.spanner.table.SpannerTableEndpoint;
import io.github.flink.gcp.connector.spanner.table.SpannerTableSchemaConverter;
import io.github.flink.gcp.connector.spanner.table.catalog.SpannerInformationSchema;

import javax.annotation.Nullable;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Function;

/**
 * The single calls a SQL statement makes to its table's database from the process that submits it,
 * while it is planned or in place of a job.
 */
@Internal
final class SpannerStatementClient {

    private final DatabaseDestination database;
    private final SpannerTableName table;
    @Nullable private final String endpoint;
    @Nullable private final String emulatorEndpoint;
    @Nullable private final String serviceAccountKeyFile;
    private final boolean exportClientMetricsToCloudMonitoring;

    SpannerStatementClient(
            DatabaseDestination database,
            String table,
            Dialect dialect,
            @Nullable String endpoint,
            @Nullable String emulatorEndpoint,
            @Nullable String serviceAccountKeyFile,
            boolean exportClientMetricsToCloudMonitoring) {
        this.database = database;
        // From the API name, which splits a legacy "schema.table" that the factory's own name keeps
        // whole.
        this.table = SpannerTableName.ofApiName(table, dialect);
        this.endpoint = endpoint;
        this.emulatorEndpoint = emulatorEndpoint;
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
    }

    /** Returns the table, with the parts of its name that a SQL statement quotes. */
    SpannerTableName table() {
        return table;
    }

    /** Opens a client, makes the call and closes the client. */
    <T> T call(Function<DatabaseClient, T> call) throws Exception {
        // The client and its lease live for this one call: nothing would close a client kept by a
        // planner-side sink.
        try (GrpcEventLoops.LeasedClient<Spanner> spanner =
                SpannerClients.open(
                        database,
                        SpannerClients.settings(
                                database,
                                SpannerTableEndpoint.of(endpoint, emulatorEndpoint),
                                SpannerCredentials.load(serviceAccountKeyFile),
                                null,
                                exportClientMetricsToCloudMonitoring,
                                null,
                                null))) {
            return call.apply(
                    spanner.client()
                            .getDatabaseClient(
                                    DatabaseId.of(
                                            database.getProject(),
                                            database.getInstance(),
                                            database.getDatabase())));
        }
    }

    /**
     * Returns the table's columns as Spanner declares them, or none if it has no such table.
     *
     * @throws Exception if the columns cannot be read
     */
    Columns columns() throws Exception {
        return call(
                client -> {
                    Columns columns = new Columns(table.dialect());
                    try (ResultSet rows =
                            client.singleUse()
                                    .executeQuery(
                                            SpannerInformationSchema.columnsOf(
                                                    table.dialect(),
                                                    table.schema(),
                                                    table.table()))) {
                        while (rows.next()) {
                            columns.add(
                                    rows.getString(2),
                                    SpannerTypeSpelling.parse(rows.getString(3), table.dialect()),
                                    "NO".equals(rows.getString(4)),
                                    rows.isNull(7) ? null : rows.getLong(7));
                        }
                    }
                    return columns;
                });
    }

    /** The columns of a table as Spanner declares them, by their names in the dialect's rules. */
    static final class Columns {
        private final Dialect dialect;
        private final Map<String, SpannerTypeSpelling> types = new HashMap<>();
        private final Set<String> notNull = new HashSet<>();
        private final SortedMap<Long, String> primaryKey = new TreeMap<>();

        Columns(Dialect dialect) {
            this.dialect = dialect;
        }

        void add(
                String name,
                SpannerTypeSpelling type,
                boolean isNotNull,
                @Nullable Long keyPosition) {
            if (keyPosition != null) {
                primaryKey.put(keyPosition, name);
            }
            String key = SpannerTableName.catalogIdentifierKey(name, dialect);
            types.put(key, type);
            if (isNotNull) {
                notNull.add(key);
            }
        }

        /** Returns whether Spanner has no such table. */
        boolean isEmpty() {
            return types.isEmpty();
        }

        /** Returns whether Spanner has the column and keeps {@code NULL} out of it. */
        boolean isNotNull(String name) {
            return notNull.contains(SpannerTableName.catalogIdentifierKey(name, dialect));
        }

        /** Returns the names of the primary-key columns in the order of the key. */
        List<String> primaryKey() {
            return List.copyOf(primaryKey.values());
        }

        /** Returns whether the names are those of the primary key, in its order. */
        boolean isPrimaryKey(List<String> names) {
            return keys(names).equals(keys(primaryKey()));
        }

        private List<String> keys(List<String> names) {
            return names.stream()
                    .map(name -> SpannerTableName.catalogIdentifierKey(name, dialect))
                    .toList();
        }

        /** Returns whether the column has the scalar type the Flink table maps it to. */
        boolean hasDeclaredType(SpannerTableSchemaConverter.Column column) {
            SpannerTypeSpelling type =
                    types.get(SpannerTableName.catalogIdentifierKey(column.getName(), dialect));
            return type != null
                    && !type.isArray()
                    && type.kind().name().equals(column.getSpannerType().getCode().name());
        }
    }
}
