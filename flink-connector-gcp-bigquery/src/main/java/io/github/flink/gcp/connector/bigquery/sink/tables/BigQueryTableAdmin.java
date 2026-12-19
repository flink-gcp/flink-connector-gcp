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

package io.github.flink.gcp.connector.bigquery.sink.tables;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.Preconditions;

import com.google.api.gax.rpc.FixedHeaderProvider;
import com.google.cloud.NoCredentials;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.Clustering;
import com.google.cloud.bigquery.EncryptionConfiguration;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.PrimaryKey;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableConstraints;
import com.google.cloud.bigquery.TableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.TimePartitioning;
import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.bigquery.BigQueryCredentials;
import io.github.flink.gcp.connector.bigquery.sink.CdcTableOptions;
import io.github.flink.gcp.connector.bigquery.sink.CdcTableReconciliationPolicy;
import io.github.flink.gcp.connector.bigquery.sink.CreateDisposition;
import io.github.flink.gcp.connector.bigquery.sink.TableCreateOptions;
import io.github.flink.gcp.connector.bigquery.sink.TableCreateOptionsProvider;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.opentelemetry.api.OpenTelemetry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Default {@link TableAdmin} backed by the BigQuery REST client.
 *
 * <p>The client is created lazily on the first use, so jobs whose destination tables all exist and
 * never evolve their schemas never construct it. HTTP conflicts on creation (409, the table was
 * created concurrently — for example by a parallel subtask) are treated as success; a creation that
 * lost the same race to the per-table metadata-update quota instead ({@link #isRetriable}) is typed
 * as a {@link RetriableTableAdminException} for the caller to repeat.
 *
 * <p>Schema updates are etag-conditioned: {@link #getSchema} snapshots the REST {@code Table}
 * (which carries the etag), and {@link #updateSchema} sends a {@code tables.patch} carrying only
 * the merged schema, with the snapshot's etag as an {@code If-Match} precondition, so BigQuery
 * rejects the update when the table changed since the snapshot and no other table attribute is ever
 * written. Lost races — the precondition failing, a concurrent-modification conflict, or the
 * per-table metadata-update quota (about five updates per ten seconds) being momentarily exceeded —
 * are reported as {@code false} for the caller to re-read and retry. The updated schema is
 * assembled by <em>merging</em> the proposed Storage-form schema onto the snapshot's REST fields,
 * so REST-only column attributes the Storage form cannot represent (policy tags, collation, ...)
 * are preserved for existing columns.
 *
 * <p>CDC creation uses the same REST client for schema, primary key, and provisioning labels.
 * Because BigQuery does not store {@code maxStaleness} from Tables API writes, a configured value
 * is applied through GoogleSQL and verified through {@code INFORMATION_SCHEMA.TABLE_OPTIONS} before
 * the provisioning label becomes complete.
 *
 * <p>(The lost-race handling follows the coordinator-free concurrent-update pattern of the
 * Aiven/kafka-connect-bigquery connector, reimplemented independently; see the module README's
 * provenance section.)
 */
@Internal
public class BigQueryTableAdmin implements TableAdmin {

    private static final Logger LOG = LoggerFactory.getLogger(BigQueryTableAdmin.class);

    static final int HTTP_CONFLICT = 409;
    static final int HTTP_NOT_FOUND = 404;
    static final int HTTP_PRECONDITION_FAILED = 412;
    static final int HTTP_TOO_MANY_REQUESTS = 429;

    /** The header that makes a write conditional on the table's etag. */
    private static final String IF_MATCH_HEADER = "If-Match";

    /** Error reason of a failed etag precondition. */
    private static final String REASON_CONDITION_NOT_MET = "conditionNotMet";

    /** Error reason of the per-table metadata-update quota. */
    static final String REASON_RATE_LIMIT_EXCEEDED = "rateLimitExceeded";

    /**
     * The instrumentation scope of the tracer the REST clients record with: the package the client
     * library names its spans after.
     */
    static final String INSTRUMENTATION_SCOPE = "com.google.cloud.bigquery";

    private BigQuery client;

    @Nullable private final String serviceAccountKeyFile;
    private final ClientEndpoint endpoint;
    @Nullable private final String location;
    @Nullable private final String jobProject;
    @Nullable private final OpenTelemetry openTelemetry;
    private final BigQueryCdcTableService cdcService;
    private final CdcTableProvisioner cdcTableProvisioner;

    /** Creates an admin using application-default credentials. */
    public BigQueryTableAdmin() {
        this(null, ClientEndpoint.serviceDefault(), null, null);
    }

    /**
     * Creates an admin with optional runtime-loaded production credentials.
     *
     * @param serviceAccountKeyFile the configured key-file path, or {@code null} for ADC
     * @param endpoint where the REST calls go: the default endpoint, a production endpoint or an
     *     emulator
     */
    public BigQueryTableAdmin(@Nullable String serviceAccountKeyFile, ClientEndpoint endpoint) {
        this(serviceAccountKeyFile, endpoint, null, null);
    }

    /**
     * Creates an admin with optional credentials, REST endpoint, query-job location, and query-job
     * project.
     *
     * @param serviceAccountKeyFile the configured key-file path, or {@code null} for ADC
     * @param endpoint where the REST calls go: the default endpoint, a production endpoint or an
     *     emulator
     * @param location the location the CDC statements run in, or {@code null} to let the service
     *     infer it
     * @param jobProject the project the CDC statements run in and are billed to, or {@code null}
     *     for each destination's own project
     */
    public BigQueryTableAdmin(
            @Nullable String serviceAccountKeyFile,
            ClientEndpoint endpoint,
            @Nullable String location,
            @Nullable String jobProject) {
        this(serviceAccountKeyFile, endpoint, location, jobProject, null);
    }

    /**
     * Creates an admin with optional credentials, REST endpoint, query-job location, query-job
     * project and tracing.
     *
     * @param serviceAccountKeyFile the configured key-file path, or {@code null} for ADC
     * @param endpoint where the REST calls go: the default endpoint, a production endpoint or an
     *     emulator
     * @param location the location the CDC statements run in, or {@code null} to let the service
     *     infer it
     * @param jobProject the project the CDC statements run in and are billed to, or {@code null}
     *     for each destination's own project
     * @param openTelemetry the instance the client records its spans into, or {@code null} for no
     *     tracing
     */
    public BigQueryTableAdmin(
            @Nullable String serviceAccountKeyFile,
            ClientEndpoint endpoint,
            @Nullable String location,
            @Nullable String jobProject,
            @Nullable OpenTelemetry openTelemetry) {
        this(null, serviceAccountKeyFile, endpoint, location, jobProject, openTelemetry);
    }

    /**
     * Creates an admin using the given client.
     *
     * @param client the BigQuery REST client
     */
    public BigQueryTableAdmin(BigQuery client) {
        this(client, null, ClientEndpoint.serviceDefault(), null, null, null);
    }

    /** Creates an admin using the given client whose CDC statements run in {@code jobProject}. */
    @VisibleForTesting
    BigQueryTableAdmin(BigQuery client, @Nullable String jobProject) {
        this(client, null, ClientEndpoint.serviceDefault(), null, jobProject, null);
    }

    private BigQueryTableAdmin(
            @Nullable BigQuery client,
            @Nullable String serviceAccountKeyFile,
            ClientEndpoint endpoint,
            @Nullable String location,
            @Nullable String jobProject,
            @Nullable OpenTelemetry openTelemetry) {
        this.client = client;
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.endpoint = Preconditions.checkNotNull(endpoint, "endpoint must not be null");
        this.location = location;
        this.jobProject = jobProject;
        this.openTelemetry = openTelemetry;
        this.cdcService = new BigQueryCdcTableService(this::client, location, jobProject);
        this.cdcTableProvisioner = new CdcTableProvisioner(cdcService);
    }

    /** Returns the configured key-file path, or {@code null} for ADC. */
    @VisibleForTesting
    @Nullable
    public String getServiceAccountKeyFile() {
        return serviceAccountKeyFile;
    }

    /** Returns the injected REST client, or {@code null} before a lazily configured one is used. */
    @VisibleForTesting
    @Nullable
    public BigQuery getClient() {
        return client;
    }

    /** Returns where this admin's lazily opened REST client sends its calls. */
    @VisibleForTesting
    public ClientEndpoint getEndpoint() {
        return endpoint;
    }

    /** Returns the project the CDC statements run in, or {@code null} for each destination's. */
    @VisibleForTesting
    @Nullable
    public String getJobProject() {
        return jobProject;
    }

    /** Returns the CDC half this admin provisions CDC tables through. */
    @VisibleForTesting
    BigQueryCdcTableService cdcService() {
        return cdcService;
    }

    @Override
    public void create(TableDestination destination, TableSchema schema, TableCreateOptions options)
            throws IOException {
        TableInfo tableInfo = buildTableInfo(destination, schema, options);
        try {
            client(destination).create(tableInfo);
            LOG.info("Created BigQuery table {} with options {}", destination, options);
        } catch (BigQueryException e) {
            if (e.getCode() == HTTP_CONFLICT) {
                LOG.info("BigQuery table {} already exists, not creating it", destination);
                return;
            }
            throw toFailure(destination, e);
        }
    }

    @Override
    public long prepareTemporaryTable(
            TableDestination table,
            Schema schema,
            TableLayout layout,
            @Nullable String kmsKeyName,
            Duration expiration)
            throws IOException {
        BigQuery bigQuery = client(table);
        long expirationTime = System.currentTimeMillis() + expiration.toMillis();
        try {
            Table created =
                    bigQuery.create(
                            temporaryTableInfo(table, schema, layout, kmsKeyName, expirationTime));
            LOG.info(
                    "Created temporary BigQuery table {} with layout {}, expiring at {}",
                    table,
                    layout,
                    Instant.ofEpochMilli(expirationTime));
            return creationTimeOf(table, created);
        } catch (BigQueryException e) {
            if (e.getCode() != HTTP_CONFLICT) {
                throw toFailure(table, e);
            }
        }
        // An earlier attempt of this commit created it: extend it, and report which incarnation it
        // is. Only the expiration is sent; `tables.patch` leaves every omitted attribute as it is.
        Table extended;
        try {
            extended =
                    bigQuery.update(
                            TableInfo.newBuilder(
                                            toTableId(table),
                                            StandardTableDefinition.newBuilder().build())
                                    .setExpirationTime(expirationTime)
                                    .build());
        } catch (BigQueryException e) {
            throw toFailure(
                    "Failed to extend the expiration of temporary BigQuery table " + table, e);
        }
        LOG.info(
                "Extended temporary BigQuery table {} to expire at {}",
                table,
                Instant.ofEpochMilli(expirationTime));
        return creationTimeOf(table, extended);
    }

    @Override
    public boolean extendTemporaryTable(TableDestination table, Duration expiration)
            throws IOException {
        long expirationTime = System.currentTimeMillis() + expiration.toMillis();
        try {
            // Only the expiration is sent; `tables.patch` leaves every omitted attribute as it is.
            client(table)
                    .update(
                            TableInfo.newBuilder(
                                            toTableId(table),
                                            StandardTableDefinition.newBuilder().build())
                                    .setExpirationTime(expirationTime)
                                    .build());
        } catch (BigQueryException e) {
            if (e.getCode() == HTTP_NOT_FOUND) {
                return false;
            }
            throw toFailure(
                    "Failed to extend the expiration of temporary BigQuery table " + table, e);
        }
        LOG.info(
                "Extended temporary BigQuery table {} to expire at {}",
                table,
                Instant.ofEpochMilli(expirationTime));
        return true;
    }

    /** The table {@link #prepareTemporaryTable} creates. */
    @VisibleForTesting
    static TableInfo temporaryTableInfo(
            TableDestination table,
            Schema schema,
            TableLayout layout,
            @Nullable String kmsKeyName,
            long expirationTime) {
        StandardTableDefinition.Builder definition =
                StandardTableDefinition.newBuilder().setSchema(schema);
        if (layout.getTemporaryTimePartitioning() != null) {
            definition.setTimePartitioning(layout.getTemporaryTimePartitioning());
        }
        if (layout.getRangePartitioning() != null) {
            definition.setRangePartitioning(layout.getRangePartitioning());
        }
        if (layout.getClustering() != null) {
            definition.setClustering(layout.getClustering());
        }
        TableInfo.Builder info =
                TableInfo.newBuilder(toTableId(table), definition.build())
                        .setExpirationTime(expirationTime);
        if (kmsKeyName != null) {
            info.setEncryptionConfiguration(encryptionConfiguration(kmsKeyName));
        }
        return info.build();
    }

    private static long creationTimeOf(TableDestination table, @Nullable Table resource)
            throws IOException {
        if (resource == null || resource.getCreationTime() == null) {
            throw new IOException(
                    "BigQuery returned no creation time for temporary table " + table);
        }
        return resource.getCreationTime();
    }

    @Override
    public boolean ensureCdcTable(
            TableDestination destination,
            TableSchema schema,
            TableCreateOptionsProvider createOptionsProvider,
            CdcTableOptions cdcOptions,
            CreateDisposition createDisposition,
            CdcTableReconciliationPolicy reconciliationPolicy)
            throws IOException {
        return cdcTableProvisioner.ensure(
                destination,
                schema,
                createOptionsProvider,
                cdcOptions,
                createDisposition,
                reconciliationPolicy);
    }

    /**
     * Types a failed creation for the caller: {@link RetriableTableAdminException} when repeating
     * the call can fix it, a plain {@link IOException} when it cannot.
     *
     * @param destination the table the creation was for
     * @param e the failure from the client
     * @return the failure to throw
     */
    @VisibleForTesting
    static IOException toFailure(TableDestination destination, BigQueryException e) {
        return toFailure("Failed to create BigQuery table " + destination, e);
    }

    private static IOException toFailure(String message, BigQueryException e) {
        return isRetriable(e)
                ? new RetriableTableAdminException(message, e)
                : new IOException(message, e);
    }

    /**
     * Whether repeating a REST call that failed this way can succeed.
     *
     * <p>Three sources, and the client library is only the first of them. {@link
     * BigQueryException#isRetryable()} is the SDK's own verdict — server errors and the network
     * failures it wraps — and is borrowed rather than restated so a client release that widens it
     * widens this too. HTTP 429 is the standard rate-limit code. And the {@code rateLimitExceeded}
     * reason is BigQuery's per-table metadata-update quota, the same one {@link #isLostRace}
     * already names for schema updates: one constant, now two consumers, because creating and
     * updating a table spend the same budget.
     *
     * <p><b>The client does not retry any of this itself.</b> {@code BigQueryImpl.create} does run
     * under {@code runWithRetries}, but the handler it runs under consults {@code isRetryable()},
     * whose {@code RETRYABLE_ERRORS} set is {@code 500/502/503/504} alone (checked against
     * google-cloud-bigquery 2.68.0) — so a rate-limited creation surfaces to the caller on the
     * first attempt. Measured 2026-08-08 by racing sixteen concurrent creations of one missing
     * table: five answered {@code 403}, reason {@code rateLimitExceeded}, "Exceeded rate limits:
     * too many table update operations for this table", with {@code isRetryable()} reporting {@code
     * false}.
     *
     * <p>{@code quotaExceeded} is deliberately absent, on the widen-only-what-was-observed rule the
     * missing-table verdict was written under (ADR-0030): what the measurement answered was {@code
     * rateLimitExceeded}, and no creation here has been seen to answer the other reason. BigQuery
     * attaches it to quotas that refill on boundaries longer than any connector budget as well as
     * to rates, so accepting it unmeasured would risk turning a failure that is immediate and names
     * its own reason into a budget exhaustion that does not.
     *
     * @param e the failure from the client
     * @return whether the call may be repeated
     */
    @VisibleForTesting
    static boolean isRetriable(BigQueryException e) {
        if (e.isRetryable() || e.getCode() == HTTP_TOO_MANY_REQUESTS) {
            return true;
        }
        return REASON_RATE_LIMIT_EXCEEDED.equals(reasonOf(e));
    }

    @Override
    public TableSchemaSnapshot getSchema(TableDestination destination) throws IOException {
        Table table;
        try {
            table = client(destination).getTable(toTableId(destination));
        } catch (BigQueryException e) {
            throw new IOException("Failed to read the schema of BigQuery table " + destination, e);
        }
        if (table == null) {
            return null;
        }
        Schema schema = table.<TableDefinition>getDefinition().getSchema();
        if (schema == null) {
            throw new IOException("BigQuery table " + destination + " has no schema");
        }
        try {
            return TableSchemaSnapshot.of(BigQuerySchemaConverter.toStorageSchema(schema), table);
        } catch (RuntimeException e) {
            // For example a column type the converter does not support.
            throw new IOException(
                    "Failed to convert the schema of BigQuery table "
                            + destination
                            + " to its Storage API form",
                    e);
        }
    }

    @Override
    public List<PrimaryKeyColumn> getPrimaryKey(TableDestination destination) throws IOException {
        Table table;
        try {
            table = client(destination).getTable(toTableId(destination));
        } catch (BigQueryException e) {
            // Typed like the creation path's failures, so that the retrying admin repeats a
            // rate-limited or server-side read rather than failing the activation it sits on.
            throw toFailure("Failed to read the primary key of BigQuery table " + destination, e);
        }
        if (table == null) {
            throw new IOException("BigQuery table " + destination + " does not exist");
        }
        TableConstraints constraints = table.getTableConstraints();
        if (constraints == null
                || constraints.getPrimaryKey() == null
                || constraints.getPrimaryKey().getColumns() == null) {
            return new ArrayList<>();
        }
        Schema schema = table.<TableDefinition>getDefinition().getSchema();
        FieldList fields = schema == null ? null : schema.getFields();
        List<PrimaryKeyColumn> key = new ArrayList<>();
        for (String column : constraints.getPrimaryKey().getColumns()) {
            Field field = fields == null ? null : topLevelField(fields, column);
            if (field == null) {
                throw new IOException(
                        "BigQuery table "
                                + destination
                                + " declares primary-key column "
                                + column
                                + ", which its schema does not have");
            }
            key.add(
                    new PrimaryKeyColumn(
                            field.getName(),
                            field.getType().getStandardType(),
                            field.getCollation(),
                            declaredScale(field)));
        }
        return key;
    }

    /**
     * The scale of a parameterized decimal column: {@code NUMERIC(P)} declares a precision and no
     * scale, which BigQuery reads as a scale of zero.
     */
    @Nullable
    private static Long declaredScale(Field field) {
        if (field.getScale() != null) {
            return field.getScale();
        }
        return field.getPrecision() != null ? Long.valueOf(0L) : null;
    }

    /** Finds a top-level column by name; BigQuery column names compare case-insensitively. */
    @Nullable
    private static Field topLevelField(FieldList fields, String name) {
        for (Field field : fields) {
            if (field.getName().equalsIgnoreCase(name)) {
                return field;
            }
        }
        return null;
    }

    @Override
    public boolean updateSchema(
            TableDestination destination, TableSchemaSnapshot base, TableSchema proposed)
            throws IOException {
        try {
            patchSchema(destination, base, proposed);
            LOG.info("Updated the schema of BigQuery table {}", destination);
            return true;
        } catch (BigQueryException e) {
            if (isLostRace(e)) {
                LOG.info(
                        "A schema update of BigQuery table {} lost a race and will be retried"
                                + " from a fresh read (cause: {})",
                        destination,
                        e.toString());
                return false;
            }
            throw new IOException(
                    "Failed to update the schema of BigQuery table " + destination, e);
        }
    }

    /**
     * Sends the request behind {@link #updateSchema}: a {@code tables.patch} carrying only the
     * schema merged from {@code base} and {@code proposed}, conditioned on {@code base}'s etag.
     *
     * <p>Separate so a real-service test can read the service's answer, which {@link #updateSchema}
     * folds into {@code false} for a precondition failure and a metadata-quota rejection alike.
     *
     * @param destination the table to update
     * @param base the snapshot the proposal was derived from
     * @param proposed the proposed schema, in Storage API form
     * @throws IOException if the snapshot cannot be updated through this path
     * @throws BigQueryException if the service rejects the update
     */
    @VisibleForTesting
    void patchSchema(TableDestination destination, TableSchemaSnapshot base, TableSchema proposed)
            throws IOException {
        Table baseTable = base.getTable();
        if (baseTable == null) {
            throw new IOException(
                    "The schema snapshot of BigQuery table "
                            + destination
                            + " carries no table resource to update");
        }
        TableDefinition definition = baseTable.getDefinition();
        if (!(definition instanceof StandardTableDefinition)) {
            throw new IOException(
                    "Cannot update the schema of BigQuery table "
                            + destination
                            + ": only standard tables are supported, found "
                            + definition.getType());
        }
        Schema existingSchema = definition.getSchema();
        Schema mergedSchema =
                existingSchema == null
                        ? StorageSchemaConverter.toBigQuerySchema(proposed)
                        : mergeSchema(existingSchema, proposed);
        // Only the schema: `tables.patch` leaves every omitted attribute as it is, where writing
        // back the snapshot's would revert a concurrent change to the description, labels or
        // expiration.
        TableInfo schemaOnly =
                TableInfo.of(toTableId(destination), StandardTableDefinition.of(mergedSchema));
        conditionedOn(client(destination), baseTable.getEtag()).update(schemaOnly);
    }

    /**
     * Returns a client whose requests are conditional on the given etag.
     *
     * <p>The client library sends no {@code If-Match} header of its own, and BigQuery ignores an
     * {@code etag} in a {@code tables.patch} body — a stale one is applied — so the precondition
     * travels as a header on every request of a client derived for this one update. Deriving the
     * client rather than hand-building the request keeps the library's serialization of the schema,
     * the only one that carries every REST field attribute {@link #mergeSchema} preserves.
     *
     * <p>The derived client carries the original's credentials, host, transport and retry settings,
     * but not its header provider, which this one replaces. {@link BigQueryOptions#toBuilder()}
     * does not copy the BigQuery-specific options either (location, OpenTelemetry tracing, result
     * retry algorithm, ...). Of those the connector's clients set only tracing, which is copied
     * here, so the patch is traced when the original's calls are; merging the original header
     * provider would need the {@code @InternalApi} {@code getMergedHeaderProvider}.
     *
     * <p>A {@code null} etag returns the client unchanged and the update is unconditional. BigQuery
     * returns an etag with every table; the emulator the integration tests use returns none.
     *
     * @param client the client to derive from
     * @param etag the etag the update is conditional on, or {@code null}
     * @return the conditioned client
     */
    @VisibleForTesting
    static BigQuery conditionedOn(BigQuery client, @Nullable String etag) {
        if (etag == null) {
            return client;
        }
        BigQueryOptions original = client.getOptions();
        return original.toBuilder()
                .setHeaderProvider(FixedHeaderProvider.create(IF_MATCH_HEADER, etag))
                .setEnableOpenTelemetryTracing(original.isOpenTelemetryTracingEnabled())
                .setOpenTelemetryTracer(original.getOpenTelemetryTracer())
                .build()
                .getService();
    }

    /**
     * Merges a proposed Storage-form schema onto the existing REST schema it was derived from:
     * fields already present keep their REST {@code Field} — including attributes the Storage form
     * cannot represent, such as policy tags and collation — with only a {@code REQUIRED} → {@code
     * NULLABLE} relaxation applied when the proposal asks for it (and struct subfields merged
     * recursively); proposed-only fields are appended in Storage-converted form.
     */
    @VisibleForTesting
    static Schema mergeSchema(Schema existing, TableSchema proposed) {
        return Schema.of(mergeFields(existing.getFields(), proposed.getFieldsList()));
    }

    private static List<Field> mergeFields(
            FieldList existing, List<TableFieldSchema> proposedFields) {
        Map<String, Field> existingByName = new HashMap<>();
        for (Field field : existing) {
            existingByName.put(field.getName().toLowerCase(Locale.ROOT), field);
        }
        List<Field> merged = new ArrayList<>(proposedFields.size());
        for (TableFieldSchema proposed : proposedFields) {
            Field existingField = existingByName.get(proposed.getName().toLowerCase(Locale.ROOT));
            if (existingField == null) {
                merged.add(StorageSchemaConverter.toBigQueryField(proposed));
                continue;
            }
            Field.Builder builder = existingField.toBuilder();
            if (existingField.getMode() == Field.Mode.REQUIRED
                    && proposed.getMode() == TableFieldSchema.Mode.NULLABLE) {
                builder.setMode(Field.Mode.NULLABLE);
            }
            if (proposed.getType() == TableFieldSchema.Type.STRUCT
                    && existingField.getType() == LegacySQLTypeName.RECORD) {
                builder.setType(
                        LegacySQLTypeName.RECORD,
                        FieldList.of(
                                mergeFields(
                                        existingField.getSubFields(), proposed.getFieldsList())));
            }
            merged.add(builder.build());
        }
        return merged;
    }

    /**
     * Whether a schema-update failure means the update lost a race (concurrent change or metadata
     * quota) rather than being invalid: an etag-precondition failure, a conflict, or the per-table
     * metadata-update rate limit.
     *
     * <p>BigQuery's {@code 400 invalid} for a schema that lacks a column added since the read
     * ("Provided Schema does not match Table") is deliberately absent: the {@code If-Match}
     * precondition answers such a stale update first, with {@code 412}.
     */
    @VisibleForTesting
    static boolean isLostRace(BigQueryException e) {
        if (e.getCode() == HTTP_CONFLICT || e.getCode() == HTTP_PRECONDITION_FAILED) {
            return true;
        }
        String reason = reasonOf(e);
        return REASON_CONDITION_NOT_MET.equals(reason) || REASON_RATE_LIMIT_EXCEEDED.equals(reason);
    }

    /**
     * The error reason the service attached, preferring the structured error's over the exception's
     * own — the client populates one or the other depending on how the failure was constructed.
     */
    @Nullable
    private static String reasonOf(BigQueryException e) {
        return e.getError() != null ? e.getError().getReason() : e.getReason();
    }

    /**
     * Converts a destination to the REST client's table id.
     *
     * @param destination the destination
     * @return the table id
     */
    public static TableId toTableId(TableDestination destination) {
        return TableId.of(
                destination.getProject(), destination.getDataset(), destination.getTable());
    }

    /**
     * Converts creation options to the REST client's partitioning spec.
     *
     * @param options the creation options
     * @return the partitioning, or {@code null} when none is configured
     */
    private static TimePartitioning toTimePartitioning(TableCreateOptions options) {
        if (options.getTimePartitioningType() == null) {
            return null;
        }
        TimePartitioning.Builder partitioning =
                TimePartitioning.newBuilder(
                        TimePartitioning.Type.valueOf(options.getTimePartitioningType().name()));
        if (options.getTimePartitioningField() != null) {
            partitioning.setField(options.getTimePartitioningField());
        }
        if (options.getTimePartitioningExpirationMs() != null) {
            partitioning.setExpirationMs(options.getTimePartitioningExpirationMs());
        }
        return partitioning.build();
    }

    /**
     * Converts creation options to the REST client's clustering spec.
     *
     * @param options the creation options
     * @return the clustering, or {@code null} when none is configured
     */
    private static Clustering toClustering(TableCreateOptions options) {
        if (options.getClusteredFields().isEmpty()) {
            return null;
        }
        return Clustering.newBuilder().setFields(options.getClusteredFields()).build();
    }

    @VisibleForTesting
    static TableInfo buildTableInfo(
            TableDestination destination, TableSchema schema, TableCreateOptions options) {
        StandardTableDefinition.Builder definition =
                StandardTableDefinition.newBuilder()
                        .setSchema(StorageSchemaConverter.toBigQuerySchema(schema));
        TimePartitioning partitioning = toTimePartitioning(options);
        if (partitioning != null) {
            definition.setTimePartitioning(partitioning);
        }
        Clustering clustering = toClustering(options);
        if (clustering != null) {
            definition.setClustering(clustering);
        }
        TableInfo.Builder table = TableInfo.newBuilder(toTableId(destination), definition.build());
        if (options.isRequirePartitionFilter()) {
            // The table-level field: TimePartitioning's own is deprecated in the REST API.
            table.setRequirePartitionFilter(true);
        }
        if (options.getDescription() != null) {
            table.setDescription(options.getDescription());
        }
        if (!options.getLabels().isEmpty()) {
            table.setLabels(options.getLabels());
        }
        if (options.getKmsKeyName() != null) {
            table.setEncryptionConfiguration(encryptionConfiguration(options.getKmsKeyName()));
        }
        return table.build();
    }

    /**
     * The encryption configuration naming {@code kmsKeyName}, for a table, a load or copy job, or a
     * query's result.
     *
     * @param kmsKeyName the Cloud KMS key's resource name
     * @return the configuration
     */
    public static EncryptionConfiguration encryptionConfiguration(String kmsKeyName) {
        return EncryptionConfiguration.newBuilder().setKmsKeyName(kmsKeyName).build();
    }

    @VisibleForTesting
    static TableInfo buildTableInfo(
            TableDestination destination,
            TableSchema schema,
            TableCreateOptions createOptions,
            CdcTableOptions cdcOptions) {
        TableInfo.Builder table = buildTableInfo(destination, schema, createOptions).toBuilder();
        if (!cdcOptions.getPrimaryKeyColumns().isEmpty()) {
            table.setTableConstraints(
                    TableConstraints.newBuilder()
                            .setPrimaryKey(
                                    PrimaryKey.newBuilder()
                                            .setColumns(cdcOptions.getPrimaryKeyColumns())
                                            .build())
                            .build());
        }
        return table.build();
    }

    private BigQuery client(TableDestination destination) throws IOException {
        if (client == null) {
            client =
                    restClient(
                            serviceAccountKeyFile,
                            endpoint,
                            destination.getProject(),
                            openTelemetry);
        }
        return client;
    }

    /**
     * Builds a BigQuery REST client: the emulator's when the endpoint is one, otherwise one
     * carrying the key file's credentials, otherwise one on application-default credentials, either
     * of the last two sent to a configured production endpoint when one is given.
     *
     * <p>Public because the source's query runner and the catalog open their REST clients the same
     * way, and one spelling of the branches is one thing to keep true. It reaches no published
     * surface: this class is {@code @Internal}.
     *
     * <p>The project is the client's in every branch, not only the emulator's. Every request made
     * through these clients names its project in full, so it changes no request; what it removes is
     * the builder's own failure where the environment names no project — no {@code
     * GOOGLE_CLOUD_PROJECT}, no gcloud configuration, and credentials that carry none, as an
     * authorized user's or an external account's do — which told a caller that had configured a
     * project to configure one.
     *
     * @param serviceAccountKeyFile the configured key-file path, or {@code null} for ADC
     * @param endpoint where the client's calls go
     * @param project the project the client's requests name; see {@link #emulatorOptions}
     * @return the client
     * @throws IOException if the configured key file cannot be loaded
     */
    public static BigQuery restClient(
            @Nullable String serviceAccountKeyFile, ClientEndpoint endpoint, String project)
            throws IOException {
        return restClient(serviceAccountKeyFile, endpoint, project, null);
    }

    /**
     * Builds a BigQuery REST client as {@link #restClient(String, ClientEndpoint, String)} does,
     * recording its spans into the given instance.
     *
     * @param serviceAccountKeyFile the configured key-file path, or {@code null} for ADC
     * @param endpoint where the client's calls go
     * @param project the project the client's requests name; see {@link #emulatorOptions}
     * @param openTelemetry the instance the client records its spans into, or {@code null} for no
     *     tracing
     * @return the client
     * @throws IOException if the configured key file cannot be loaded
     */
    public static BigQuery restClient(
            @Nullable String serviceAccountKeyFile,
            ClientEndpoint endpoint,
            String project,
            @Nullable OpenTelemetry openTelemetry)
            throws IOException {
        if (endpoint.isEmulator()) {
            return emulatorOptions(endpoint.getEmulatorEndpoint(), project, openTelemetry)
                    .getService();
        }
        return productionOptions(
                        serviceAccountKeyFile,
                        endpoint.getServiceEndpoint(),
                        project,
                        openTelemetry)
                .getService();
    }

    /**
     * Builds the options of a production REST client, the non-emulator branch of {@link
     * #restClient(String, ClientEndpoint, String, OpenTelemetry)}.
     *
     * <p>A configured endpoint is the client's host, {@code https://host:port}, after which the
     * library puts its {@code bigquery/v2} path; the client reaches it over TLS with the same
     * credentials it would send to the default endpoint (ADR-0213). Every request the library
     * builds, and the label update {@link BigQueryCdcTableService} builds itself from the host,
     * goes there.
     *
     * <p>Public for the FILE_LOADS committer, whose job client may leave the project to the
     * library.
     *
     * @param serviceAccountKeyFile the configured key-file path, or {@code null} for ADC
     * @param endpoint the configured production endpoint, or {@code null} for the API's default
     * @param project the project the client's requests name, or {@code null} for the one the
     *     library resolves from the environment and the credentials
     * @param openTelemetry the instance the client records its spans into, or {@code null} for no
     *     tracing
     * @return the options
     * @throws IOException if the configured key file cannot be loaded
     * @throws IllegalArgumentException if no project is given and the library resolves none
     */
    public static BigQueryOptions productionOptions(
            @Nullable String serviceAccountKeyFile,
            @Nullable ServiceEndpoint endpoint,
            @Nullable String project,
            @Nullable OpenTelemetry openTelemetry)
            throws IOException {
        BigQueryOptions.Builder options = BigQueryOptions.newBuilder();
        enableTracing(options, openTelemetry);
        if (project != null) {
            options.setProjectId(project);
        }
        if (endpoint != null) {
            options.setHost(endpoint.getHttpsUrl());
        }
        if (serviceAccountKeyFile != null) {
            options.setCredentials(BigQueryCredentials.load(serviceAccountKeyFile));
        }
        return options.build();
    }

    /**
     * Builds the options of a client talking to a BigQuery emulator with no credentials.
     *
     * <p>The emulator serves plain HTTP, and {@code setHost} takes a URL where the gRPC side takes
     * a bare {@code host:port} — hence the scheme here rather than in the configured value.
     *
     * <p>The project id is <em>required</em> rather than informative: {@link BigQueryOptions}
     * refuses to build without one it can determine, and an emulator offers no environment to
     * determine it from — so leaving it unset fails wherever no gcloud configuration exists, a CI
     * runner say, while passing on a developer's machine. Which project it is does not matter,
     * since every request made here names its table in full (see {@link #toTableId}); that is also
     * why one cached client stays correct across destinations in several projects.
     *
     * <p>The emulator branch of {@link #restClient(String, ClientEndpoint, String, OpenTelemetry)};
     * visible for its test.
     *
     * @param endpoint the emulator's REST endpoint
     * @param project the project id to satisfy the builder with
     * @param openTelemetry the instance the client records its spans into, or {@code null} for no
     *     tracing
     * @return the options
     */
    @VisibleForTesting
    static BigQueryOptions emulatorOptions(
            EmulatorEndpoint endpoint, String project, @Nullable OpenTelemetry openTelemetry) {
        BigQueryOptions.Builder options =
                BigQueryOptions.newBuilder()
                        .setHost("http://" + endpoint.getTarget())
                        .setProjectId(project)
                        .setCredentials(NoCredentials.getInstance());
        enableTracing(options, openTelemetry);
        return options.build();
    }

    /**
     * Turns on the client library's tracing into the given instance; a {@code null} one leaves both
     * settings at their defaults, off.
     *
     * <p>The library records only when the flag is on and a tracer is set, and does nothing,
     * without a sign, when only the flag is: both are set together here, from one instance.
     */
    private static void enableTracing(
            BigQueryOptions.Builder options, @Nullable OpenTelemetry openTelemetry) {
        if (openTelemetry != null) {
            options.setEnableOpenTelemetryTracing(true)
                    .setOpenTelemetryTracer(openTelemetry.getTracer(INSTRUMENTATION_SCOPE));
        }
    }
}
