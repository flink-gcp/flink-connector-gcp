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

package io.github.flink.gcp.connector.bigquery.table;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.MemorySize;

import io.github.flink.gcp.connector.bigquery.sink.CdcTableReconciliationPolicy;
import io.github.flink.gcp.connector.bigquery.sink.CreateDisposition;
import io.github.flink.gcp.connector.bigquery.sink.MissingValueInterpretation;
import io.github.flink.gcp.connector.bigquery.sink.OrderingMode;
import io.github.flink.gcp.connector.bigquery.sink.TableCreateOptions;
import io.github.flink.gcp.connector.bigquery.sink.WriteDisposition;
import io.github.flink.gcp.connector.bigquery.sink.WriteMethod;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.AvroCompression;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.ParquetCompression;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.StagingFormat;
import io.github.flink.gcp.connector.bigquery.source.QueryPriority;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * The {@code WITH} options of the {@code bigquery} table connector.
 *
 * <p>Four rules this class follows, and the reasons they are rules rather than habits:
 *
 * <ol>
 *   <li><b>The DataStream APIs are the source of truth.</b> Runtime options map onto those
 *       builders; destination parts are assembled together, and {@code scan.parent-project}
 *       overrides the {@code project} fallback passed to {@code
 *       BigQuerySourceBuilder.parentProject(...)}.
 *   <li><b>Every option is declared without a Flink default.</b> Direction-specific requirements
 *       and the parent-project fallback remain explicit in the factory rather than being hidden in
 *       the configuration object. No default is restated in a description either — a declared one,
 *       a derived one, or the value absence selects: {@code reference/bigquery.md} carries a
 *       default with its derivation, and a test rejects the restatement phrases.
 *   <li><b>Byte-valued options are {@code MemorySize}</b>, converted to a {@code long} in the
 *       mapper that applies them, so the type never reaches the connector's public API.
 *   <li><b>There is no {@code format} option.</b> A Pub/Sub message has an opaque payload, so a
 *       format decides its bytes; a BigQuery row is structured and the DDL schema <em>is</em> the
 *       schema, so the connector supplies its own {@code RowData} converter and serializer.
 * </ol>
 *
 * <p>The enum-valued options accept the spellings their enums' {@code toString()} return, which are
 * hyphenated lower case: Flink matches an enum option case-insensitively on {@code toString()} and
 * normalizes nothing else.
 */
@PublicEvolving
public final class BigQueryConnectorOptions {

    // ------------------------------------------------------------------------
    //  Destination
    // ------------------------------------------------------------------------

    /**
     * The Google Cloud project owning the destination table. Given as a bare project id, not a
     * resource path.
     */
    public static final ConfigOption<String> PROJECT =
            ConfigOptions.key("project")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The Google Cloud project owning the destination table. Given as a"
                                    + " bare project id, not a resource path.");

    /**
     * The BigQuery dataset holding the direct source or destination table, as a bare dataset id.
     * Not required for a source query.
     */
    public static final ConfigOption<String> DATASET =
            ConfigOptions.key("dataset")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The BigQuery dataset holding the direct source or destination table,"
                                    + " as a bare dataset id. Not required for a source query.");

    /**
     * The direct source or destination table, as a bare table id. Not required for a source query.
     * One destination per SQL table: per-record routing has no SQL surface and stays on the
     * DataStream API.
     */
    public static final ConfigOption<String> TABLE =
            ConfigOptions.key("table")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The direct source or destination table, as a bare table id. Not"
                                    + " required for a source query. One destination per SQL"
                                    + " table: per-record routing has no SQL surface and stays on"
                                    + " the DataStream API.");

    /**
     * A production endpoint for the Storage Read and Write API, reached over TLS with the table's
     * credentials in place of the default endpoint: a regional endpoint such as
     * 'bigquerystorage.us-central1.rep.googleapis.com', or a Private Service Connect endpoint.
     * Written as host, host:port, https://host or https://host:port, with 443 when no port is
     * given. A source query, view materialization and a Storage Write API sink also require
     * 'rest-endpoint'. A 'file-loads' sink opens no Storage API client: it accepts this option
     * without effect beside 'rest-endpoint' and 'sink.file-loads.staging-endpoint', and refuses it
     * alone. Rejected beside 'emulator-endpoint' or 'emulator-rest-endpoint'.
     */
    public static final ConfigOption<String> ENDPOINT =
            ConfigOptions.key("endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A production endpoint for the Storage Read and Write API,"
                                    + " reached over TLS with the table's credentials in place of"
                                    + " the default endpoint: a regional endpoint such as"
                                    + " 'bigquerystorage.us-central1.rep.googleapis.com', or a"
                                    + " Private Service Connect endpoint. Written as host,"
                                    + " host:port, https://host or https://host:port, with 443"
                                    + " when no port is given. A source query, view"
                                    + " materialization and a Storage Write API sink also require"
                                    + " 'rest-endpoint'. A 'file-loads' sink opens no Storage API"
                                    + " client: it accepts this option without effect beside"
                                    + " 'rest-endpoint' and 'sink.file-loads.staging-endpoint',"
                                    + " and refuses it alone. Rejected beside 'emulator-endpoint'"
                                    + " or 'emulator-rest-endpoint'.");

    /**
     * A production endpoint for the BigQuery API (REST), reached over TLS with the table's
     * credentials in place of the default endpoint: a regional endpoint such as
     * 'bigquery.us-central1.rep.googleapis.com', or a Private Service Connect endpoint. It serves
     * source queries and view materialization, and sink table metadata, CDC tables and 'file-loads'
     * jobs. Written as 'endpoint' is. A source query, view materialization and a Storage Write API
     * sink require 'endpoint' beside it, and a 'file-loads' sink requires
     * 'sink.file-loads.staging-endpoint'. A direct table scan makes no REST call and leaves it
     * unused, but refuses it without 'endpoint'. Rejected beside 'emulator-endpoint' or
     * 'emulator-rest-endpoint'.
     */
    public static final ConfigOption<String> REST_ENDPOINT =
            ConfigOptions.key("rest-endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A production endpoint for the BigQuery API (REST), reached"
                                    + " over TLS with the table's credentials in place of the"
                                    + " default endpoint: a regional endpoint such as"
                                    + " 'bigquery.us-central1.rep.googleapis.com', or a Private"
                                    + " Service Connect endpoint. It serves source queries and"
                                    + " view materialization, and sink table metadata, CDC tables"
                                    + " and 'file-loads' jobs. Written as 'endpoint' is. A source"
                                    + " query, view materialization and a Storage Write API sink"
                                    + " require 'endpoint' beside it, and a 'file-loads' sink"
                                    + " requires 'sink.file-loads.staging-endpoint'. A direct"
                                    + " table scan makes no REST call and leaves it unused, but"
                                    + " refuses it without 'endpoint'. Rejected beside"
                                    + " 'emulator-endpoint' or 'emulator-rest-endpoint'.");

    /**
     * A BigQuery emulator's gRPC endpoint as 'host:port', for Storage Read or Write API traffic.
     * Connects over plaintext without credentials, so it is for testing only.
     */
    public static final ConfigOption<String> EMULATOR_ENDPOINT =
            ConfigOptions.key("emulator-endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A BigQuery emulator's gRPC endpoint as 'host:port', for Storage Read"
                                    + " or Write API traffic. Connects over plaintext without"
                                    + " credentials, so it is for testing only.");

    /**
     * A BigQuery emulator's REST endpoint as 'host:port', for source query or view materialization
     * and sink table metadata. Separate from 'emulator-endpoint' because BigQuery serves the two
     * transports on different ports.
     */
    public static final ConfigOption<String> EMULATOR_REST_ENDPOINT =
            ConfigOptions.key("emulator-rest-endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A BigQuery emulator's REST endpoint as 'host:port', for source query"
                                    + " or view materialization and sink table metadata. Separate"
                                    + " from 'emulator-endpoint' because BigQuery serves the two"
                                    + " transports on different ports.");

    /**
     * A path at which the same service-account JSON key is available to every Job Manager and Task
     * Manager that opens a BigQuery or Cloud Storage client.
     */
    public static final ConfigOption<String> SERVICE_ACCOUNT_KEY_FILE =
            ConfigOptions.key("service-account-key-file")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A path at which the same service-account JSON key is available to"
                                    + " every Job Manager and Task Manager that opens a BigQuery"
                                    + " or Cloud Storage client.");

    // ------------------------------------------------------------------------
    //  Scan
    // ------------------------------------------------------------------------

    /**
     * The project that owns and is billed for the Storage Read session; set it when reading a table
     * owned by another project.
     */
    public static final ConfigOption<String> SCAN_PARENT_PROJECT =
            ConfigOptions.key("scan.parent-project")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The project that owns and is billed for the Storage Read session;"
                                    + " set it when reading a table owned by another project.");

    /**
     * A GoogleSQL query whose result is read instead of the configured table. Dataset and table are
     * not required.
     */
    public static final ConfigOption<String> SCAN_QUERY =
            ConfigOptions.key("scan.query")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A GoogleSQL query whose result is read instead of the configured"
                                    + " table. Dataset and table are not required.");

    /**
     * Whether a configured table that is a logical or materialized view is materialized through a
     * query before it is read.
     */
    public static final ConfigOption<Boolean> SCAN_MATERIALIZE_VIEWS =
            ConfigOptions.key("scan.materialize-views")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether a configured table that is a logical or materialized view is"
                                    + " materialized through a query before it is read.");

    /**
     * The location in which a source query job runs. Required with scan.query or
     * scan.materialize-views.
     */
    public static final ConfigOption<String> SCAN_QUERY_LOCATION =
            ConfigOptions.key("scan.query-location")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The location in which a source query job runs. Required with"
                                    + " scan.query or scan.materialize-views.");

    /** The dataset receiving a source query's temporary result table. */
    public static final ConfigOption<String> SCAN_QUERY_RESULT_DATASET =
            ConfigOptions.key("scan.query-result-dataset")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The dataset receiving a source query's temporary result table.");

    /**
     * The Cloud KMS key that encrypts a source query's result table, as its resource name
     * projects/PROJECT/locations/LOCATION/keyRings/RING/cryptoKeys/KEY.
     */
    public static final ConfigOption<String> SCAN_QUERY_RESULT_KMS_KEY_NAME =
            ConfigOptions.key("scan.query-result-kms-key-name")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The Cloud KMS key that encrypts a source query's result table, as its"
                                    + " resource name"
                                    + " projects/PROJECT/locations/LOCATION/keyRings/RING/cryptoKeys/KEY.");

    /**
     * The priority a source query job runs at, 'interactive' or 'batch'. A batch query may wait in
     * BigQuery's query queue longer than an interactive one, up to the project's batch queue
     * timeout.
     */
    public static final ConfigOption<QueryPriority> SCAN_QUERY_PRIORITY =
            ConfigOptions.key("scan.query-priority")
                    .enumType(QueryPriority.class)
                    .noDefaultValue()
                    .withDescription(
                            "The priority a source query job runs at, 'interactive' or 'batch'. A"
                                    + " batch query may wait in BigQuery's query queue longer than"
                                    + " an interactive one, up to the project's batch queue"
                                    + " timeout.");

    /** How long a re-planned source may reattach to the same query job. */
    public static final ConfigOption<Duration> SCAN_REUSE_QUERY_RESULT_WITHIN =
            ConfigOptions.key("scan.reuse-query-result-within")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "How long a re-planned source may reattach to the same query job.");

    /**
     * Whether the BigQuery client library records OpenTelemetry spans for the REST calls that run
     * the source's scan.query or scan.materialize-views, such as the query job and its polling,
     * into the global OpenTelemetry instance of the JobManager, such as an OpenTelemetry Java
     * agent's. Turning it on is refused for a direct table read, which makes no REST call. Not
     * available in the flink-sql-connector-gcp-bigquery jar.
     */
    public static final ConfigOption<Boolean> SCAN_QUERY_OPENTELEMETRY_TRACING_ENABLED =
            ConfigOptions.key("scan.query-opentelemetry-tracing.enabled")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the BigQuery client library records OpenTelemetry spans for"
                                    + " the REST calls that run the source's scan.query or"
                                    + " scan.materialize-views, such as the query job and its"
                                    + " polling, into the global OpenTelemetry instance of the"
                                    + " JobManager, such as an OpenTelemetry Java agent's. Turning"
                                    + " it on is refused for a direct table read, which makes no"
                                    + " REST call. Not available in the"
                                    + " flink-sql-connector-gcp-bigquery jar.");

    /**
     * A BigQuery Storage Read row restriction, written as a WHERE clause without the WHERE keyword.
     */
    public static final ConfigOption<String> SCAN_ROW_RESTRICTION =
            ConfigOptions.key("scan.row-restriction")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A BigQuery Storage Read row restriction, written as a WHERE clause"
                                    + " without the WHERE keyword.");

    /** An ISO-8601 instant at which the configured table is read through BigQuery time travel. */
    public static final ConfigOption<String> SCAN_SNAPSHOT_TIME =
            ConfigOptions.key("scan.snapshot-time")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "An ISO-8601 instant at which the configured table is read through"
                                    + " BigQuery time travel.");

    /** An upper bound on Storage Read streams. */
    public static final ConfigOption<Integer> SCAN_MAX_STREAM_COUNT =
            ConfigOptions.key("scan.max-stream-count")
                    .intType()
                    .noDefaultValue()
                    .withDescription("An upper bound on Storage Read streams.");

    /** The preferred minimum number of Storage Read streams. */
    public static final ConfigOption<Integer> SCAN_PREFERRED_MIN_STREAM_COUNT =
            ConfigOptions.key("scan.preferred-min-stream-count")
                    .intType()
                    .noDefaultValue()
                    .withDescription("The preferred minimum number of Storage Read streams.");

    /** The most decoded rows one source fetch hands to the task thread. */
    public static final ConfigOption<Integer> SCAN_MAX_RECORDS_PER_FETCH =
            ConfigOptions.key("scan.max-records-per-fetch")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The most decoded rows one source fetch hands to the task thread.");

    /** The target serialized Avro bytes one source fetch hands to the task thread. */
    public static final ConfigOption<MemorySize> SCAN_MAX_BYTES_PER_FETCH =
            ConfigOptions.key("scan.max-bytes-per-fetch")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "The target serialized Avro bytes one source fetch hands to the task"
                                    + " thread.");

    /** The maximum consecutive Storage Read attempts without progress. */
    public static final ConfigOption<Integer> SCAN_RETRY_MAX_ATTEMPTS =
            ConfigOptions.key("scan.retry.max-attempts")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The maximum consecutive Storage Read attempts without progress.");

    // ------------------------------------------------------------------------
    //  Sink — shared
    // ------------------------------------------------------------------------

    /**
     * Which write path the sink uses. Each carries its own tuning family — 'sink.default-stream.*'
     * with 'sink.ordering-mode', 'sink.buffered-stream.*' and 'sink.file-loads.*' — and a key of a
     * family this option does not select is rejected rather than ignored.
     */
    public static final ConfigOption<WriteMethod> SINK_WRITE_METHOD =
            ConfigOptions.key("sink.write-method")
                    .enumType(WriteMethod.class)
                    .noDefaultValue()
                    .withDescription(
                            "Which write path the sink uses. Each carries its own tuning family —"
                                    + " 'sink.default-stream.*' with 'sink.ordering-mode',"
                                    + " 'sink.buffered-stream.*' and 'sink.file-loads.*' — and a"
                                    + " key of a family this option does not select is rejected"
                                    + " rather than ignored.");

    /** Whether a missing destination table is created from the DDL schema or fails the job. */
    public static final ConfigOption<CreateDisposition> SINK_CREATE_DISPOSITION =
            ConfigOptions.key("sink.create-disposition")
                    .enumType(CreateDisposition.class)
                    .noDefaultValue()
                    .withDescription(
                            "Whether a missing destination table is created from the DDL schema or"
                                    + " fails the job.");

    /**
     * The BigQuery location of the destination table, for example 'US' or 'asia-northeast1'.
     * Setting it avoids a metadata lookup when a write connection is opened and locates CDC
     * maximum-staleness jobs; under FILE_LOADS it is the location load jobs run in.
     */
    public static final ConfigOption<String> SINK_LOCATION =
            ConfigOptions.key("sink.location")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The BigQuery location of the destination table, for example 'US' or"
                                    + " 'asia-northeast1'. Setting it avoids a metadata lookup"
                                    + " when a write connection is opened and locates CDC"
                                    + " maximum-staleness jobs; under FILE_LOADS it is the"
                                    + " location load jobs run in.");

    /**
     * The project the sink's BigQuery jobs run in and are billed to: FILE_LOADS load, copy and
     * query jobs, and CDC maximum-staleness statements. Storage Write API writes create no jobs.
     */
    public static final ConfigOption<String> SINK_PARENT_PROJECT =
            ConfigOptions.key("sink.parent-project")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The project the sink's BigQuery jobs run in and are billed to:"
                                    + " FILE_LOADS load, copy and query jobs, and CDC"
                                    + " maximum-staleness statements. Storage Write API writes"
                                    + " create no jobs.");

    /**
     * Whether the BigQuery client library records OpenTelemetry spans for the sink's REST calls,
     * such as table creation, schema updates and FILE_LOADS jobs, into the global OpenTelemetry
     * instance of each TaskManager, such as an OpenTelemetry Java agent's. Not available in the
     * flink-sql-connector-gcp-bigquery jar.
     */
    public static final ConfigOption<Boolean> SINK_OPENTELEMETRY_TRACING_ENABLED =
            ConfigOptions.key("sink.opentelemetry-tracing.enabled")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the BigQuery client library records OpenTelemetry spans for"
                                    + " the sink's REST calls, such as table creation, schema"
                                    + " updates and FILE_LOADS jobs, into the global OpenTelemetry"
                                    + " instance of each TaskManager, such as an OpenTelemetry Java"
                                    + " agent's. Not available in the"
                                    + " flink-sql-connector-gcp-bigquery jar.");

    /**
     * Whether the default-stream sink writes the table changelog as BigQuery CDC UPSERT and DELETE
     * mutations. Requires a declared primary key, a sequence metadata column and
     * storage-api-at-least-once. With create-if-needed, the sink creates and verifies the CDC table
     * before writing.
     */
    public static final ConfigOption<Boolean> SINK_CDC_ENABLED =
            ConfigOptions.key("sink.cdc.enabled")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the default-stream sink writes the table changelog as"
                                    + " BigQuery CDC UPSERT and DELETE mutations. Requires a"
                                    + " declared primary key, a sequence metadata column and"
                                    + " storage-api-at-least-once. With create-if-needed, the sink"
                                    + " creates and verifies the CDC table before writing.");

    /**
     * The Debezium MySQL source UUIDs in causal order. The first UUID has epoch one; append a new
     * UUID after a non-interleaved failover, and never edit or reorder existing entries.
     */
    public static final ConfigOption<List<String>> SINK_CDC_DEBEZIUM_MYSQL_SOURCE_UUIDS =
            ConfigOptions.key("sink.cdc.debezium-mysql.source-uuids")
                    .stringType()
                    .asList()
                    .noDefaultValue()
                    .withDescription(
                            "The Debezium MySQL source UUIDs in causal order. The first UUID has"
                                    + " epoch one; append a new UUID after a non-interleaved"
                                    + " failover, and never edit or reorder existing entries.");

    /**
     * The TiCDC cluster ID whose commit timestamp oracle values order this table, as the
     * changefeed's server reports it in 'cluster_id'. A row change reporting another cluster is
     * rejected rather than ordered against an unrelated oracle. TiCDC defaults this identifier to
     * 'default', so give each TiCDC cluster its own before routing more than one into one table.
     */
    public static final ConfigOption<String> SINK_CDC_TICDC_CLUSTER_ID =
            ConfigOptions.key("sink.cdc.ticdc.cluster-id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The TiCDC cluster ID whose commit timestamp oracle values order this"
                                    + " table, as the changefeed's server reports it in"
                                    + " 'cluster_id'. A row change reporting another cluster is"
                                    + " rejected rather than ordered against an unrelated oracle."
                                    + " TiCDC defaults this identifier to 'default', so give each"
                                    + " TiCDC cluster its own before routing more than one into"
                                    + " one table.");

    /** The maximum staleness the sink manages for a CDC table through verified DDL. */
    public static final ConfigOption<Duration> SINK_CDC_MAX_STALENESS =
            ConfigOptions.key("sink.cdc.max-staleness")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The maximum staleness the sink manages for a CDC table through"
                                    + " verified DDL.");

    /**
     * Whether the desired CDC table state has maximum staleness disabled. Mutually exclusive with
     * 'sink.cdc.max-staleness'.
     */
    public static final ConfigOption<Boolean> SINK_CDC_CLEAR_MAX_STALENESS =
            ConfigOptions.key("sink.cdc.clear-max-staleness")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the desired CDC table state has maximum staleness disabled."
                                    + " Mutually exclusive with 'sink.cdc.max-staleness'.");

    /** Whether an existing CDC table is only verified or has mutable CDC properties reconciled. */
    public static final ConfigOption<CdcTableReconciliationPolicy> SINK_CDC_TABLE_RECONCILIATION =
            ConfigOptions.key("sink.cdc.table-reconciliation")
                    .enumType(CdcTableReconciliationPolicy.class)
                    .noDefaultValue()
                    .withDescription(
                            "Whether an existing CDC table is only verified or has mutable"
                                    + " CDC properties reconciled.");

    /**
     * Whether the sink may add columns to the destination table when the DDL schema carries a
     * column the table does not.
     */
    public static final ConfigOption<Boolean> SINK_SCHEMA_UPDATE_ALLOW_NEW_FIELDS =
            ConfigOptions.key("sink.schema-update.allow-new-fields")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the sink may add columns to the destination table when the"
                                    + " DDL schema carries a column the table does not.");

    /**
     * Whether the sink may relax a REQUIRED column of the destination table to NULLABLE. BigQuery
     * cannot walk the reverse change back.
     */
    public static final ConfigOption<Boolean> SINK_SCHEMA_UPDATE_ALLOW_FIELD_RELAXATION =
            ConfigOptions.key("sink.schema-update.allow-field-relaxation")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the sink may relax a REQUIRED column of the destination table"
                                    + " to NULLABLE. BigQuery cannot walk the reverse change back.");

    // ------------------------------------------------------------------------
    //  Sink — table creation
    // ------------------------------------------------------------------------

    /** The granularity a created table is time-partitioned at. */
    public static final ConfigOption<TableCreateOptions.TimePartitioningType>
            SINK_TABLE_CREATE_TIME_PARTITIONING_TYPE =
                    ConfigOptions.key("sink.table-create.time-partitioning.type")
                            .enumType(TableCreateOptions.TimePartitioningType.class)
                            .noDefaultValue()
                            .withDescription(
                                    "The granularity a created table is time-partitioned at.");

    /**
     * The TIMESTAMP, DATE or DATETIME column a created table is partitioned on. Requires
     * 'sink.table-create.time-partitioning.type'.
     */
    public static final ConfigOption<String> SINK_TABLE_CREATE_TIME_PARTITIONING_FIELD =
            ConfigOptions.key("sink.table-create.time-partitioning.field")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The TIMESTAMP, DATE or DATETIME column a created table is partitioned"
                                    + " on. Requires"
                                    + " 'sink.table-create.time-partitioning.type'.");

    /**
     * How long BigQuery keeps a partition of a created table. Requires
     * 'sink.table-create.time-partitioning.type'.
     */
    public static final ConfigOption<Duration> SINK_TABLE_CREATE_TIME_PARTITIONING_EXPIRATION =
            ConfigOptions.key("sink.table-create.time-partitioning.expiration")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "How long BigQuery keeps a partition of a created table. Requires"
                                    + " 'sink.table-create.time-partitioning.type'.");

    /**
     * Whether a created table requires every query to filter on its partitioning. Requires
     * 'sink.table-create.time-partitioning.type' when true, and cannot be true with
     * 'sink.cdc.enabled'.
     */
    public static final ConfigOption<Boolean> SINK_TABLE_CREATE_REQUIRE_PARTITION_FILTER =
            ConfigOptions.key("sink.table-create.require-partition-filter")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether a created table requires every query to filter on its"
                                    + " partitioning. Requires"
                                    + " 'sink.table-create.time-partitioning.type' when true, and"
                                    + " cannot be true with 'sink.cdc.enabled'.");

    /**
     * The columns a created table is clustered on, in precedence order. BigQuery takes at most
     * four, and they must be top-level columns of the table.
     */
    public static final ConfigOption<List<String>> SINK_TABLE_CREATE_CLUSTERED_FIELDS =
            ConfigOptions.key("sink.table-create.clustered-fields")
                    .stringType()
                    .asList()
                    .noDefaultValue()
                    .withDescription(
                            "The columns a created table is clustered on, in precedence order."
                                    + " BigQuery takes at most four, and they must be top-level"
                                    + " columns of the table.");

    /** The description of a created table. */
    public static final ConfigOption<String> SINK_TABLE_CREATE_DESCRIPTION =
            ConfigOptions.key("sink.table-create.description")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The description of a created table.");

    /**
     * The Cloud KMS key that encrypts a created table, as its resource name
     * projects/PROJECT/locations/LOCATION/keyRings/RING/cryptoKeys/KEY. FILE_LOADS states the
     * destination's own key on the jobs that fill its temporary tables.
     */
    public static final ConfigOption<String> SINK_TABLE_CREATE_KMS_KEY_NAME =
            ConfigOptions.key("sink.table-create.kms-key-name")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The Cloud KMS key that encrypts a created table, as its resource name"
                                    + " projects/PROJECT/locations/LOCATION/keyRings/RING/cryptoKeys/KEY."
                                    + " FILE_LOADS states the destination's own key on the jobs"
                                    + " that fill its temporary tables.");

    /**
     * The labels of a created table, as a map from label key to value. The key 'flink_gcp_cdc' is
     * reserved for CDC table provisioning.
     */
    public static final ConfigOption<Map<String, String>> SINK_TABLE_CREATE_LABELS =
            ConfigOptions.key("sink.table-create.labels")
                    .mapType()
                    .noDefaultValue()
                    .withDescription(
                            "The labels of a created table, as a map from label key to value. The"
                                    + " key 'flink_gcp_cdc' is reserved for CDC table"
                                    + " provisioning.");

    // ------------------------------------------------------------------------
    //  Sink — schema derivation from the DDL row type
    // ------------------------------------------------------------------------

    /**
     * Whether a column declared NOT NULL derives a REQUIRED BigQuery column. Off, every derived
     * column is NULLABLE — REQUIRED is the mode BigQuery cannot walk back, so it is opted into
     * rather than inferred.
     */
    public static final ConfigOption<Boolean> SINK_DERIVE_REQUIRED_COLUMNS =
            ConfigOptions.key("sink.derive-required-columns")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether a column declared NOT NULL derives a REQUIRED BigQuery"
                                    + " column. Off, every derived column is NULLABLE — REQUIRED is"
                                    + " the mode BigQuery cannot walk back, so it is opted into"
                                    + " rather than inferred.");

    /**
     * Dotted paths of STRING or ROW columns to derive as BigQuery JSON columns, for example
     * 'payload' or 'event.body'. A map value's path segment is 'value'.
     */
    public static final ConfigOption<List<String>> SINK_JSON_FIELD_PATHS =
            ConfigOptions.key("sink.json-field-paths")
                    .stringType()
                    .asList()
                    .noDefaultValue()
                    .withDescription(
                            "Dotted paths of STRING or ROW columns to derive as BigQuery JSON"
                                    + " columns, for example 'payload' or 'event.body'. A map"
                                    + " value's path segment is 'value'.");

    /**
     * Dotted paths of STRING columns to derive as BigQuery GEOGRAPHY columns. The values are passed
     * through unvalidated, as on every other write path.
     */
    public static final ConfigOption<List<String>> SINK_GEOGRAPHY_FIELD_PATHS =
            ConfigOptions.key("sink.geography-field-paths")
                    .stringType()
                    .asList()
                    .noDefaultValue()
                    .withDescription(
                            "Dotted paths of STRING columns to derive as BigQuery GEOGRAPHY"
                                    + " columns. The values are passed through unvalidated, as on"
                                    + " every other write path.");

    // ------------------------------------------------------------------------
    //  Sink — STORAGE_API_AT_LEAST_ONCE tuning
    // ------------------------------------------------------------------------

    /**
     * The size at which the sink splits a batch into several append requests, below the Storage
     * Write API's own request limit.
     */
    public static final ConfigOption<MemorySize> SINK_DEFAULT_STREAM_MAX_APPEND_REQUEST_BYTES =
            ConfigOptions.key("sink.default-stream.max-append-request-bytes")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "The size at which the sink splits a batch into several append"
                                    + " requests, below the Storage Write API's own request limit.");

    /**
     * The first backoff of the connector's own repair loop, which reopens a write connection after
     * a transient failure.
     */
    public static final ConfigOption<Duration> SINK_DEFAULT_STREAM_RECOVERY_INITIAL_BACKOFF =
            ConfigOptions.key("sink.default-stream.recovery.initial-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The first backoff of the connector's own repair loop, which reopens a"
                                    + " write connection after a transient failure.");

    /** The ceiling that repair loop's backoff grows to. */
    public static final ConfigOption<Duration> SINK_DEFAULT_STREAM_RECOVERY_MAX_BACKOFF =
            ConfigOptions.key("sink.default-stream.recovery.max-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The ceiling that repair loop's backoff grows to.");

    /** How many times that repair loop reopens a connection before the job fails. */
    public static final ConfigOption<Integer> SINK_DEFAULT_STREAM_RECOVERY_MAX_ATTEMPTS =
            ConfigOptions.key("sink.default-stream.recovery.max-attempts")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "How many times that repair loop reopens a connection before the job"
                                    + " fails.");

    /**
     * The first delay of the client library's own in-stream append retries, a layer below the
     * repair loop above.
     */
    public static final ConfigOption<Duration> SINK_DEFAULT_STREAM_RETRY_INITIAL_DELAY =
            ConfigOptions.key("sink.default-stream.retry.initial-delay")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The first delay of the client library's own in-stream append retries,"
                                    + " a layer below the repair loop above.");

    /** The factor those in-stream retry delays grow by. */
    public static final ConfigOption<Double> SINK_DEFAULT_STREAM_RETRY_DELAY_MULTIPLIER =
            ConfigOptions.key("sink.default-stream.retry.delay-multiplier")
                    .doubleType()
                    .noDefaultValue()
                    .withDescription("The factor those in-stream retry delays grow by.");

    /** The ceiling those in-stream retry delays grow to. */
    public static final ConfigOption<Duration> SINK_DEFAULT_STREAM_RETRY_MAX_DELAY =
            ConfigOptions.key("sink.default-stream.retry.max-delay")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The ceiling those in-stream retry delays grow to.");

    /** How many times the client library retries one append. */
    public static final ConfigOption<Integer> SINK_DEFAULT_STREAM_RETRY_MAX_ATTEMPTS =
            ConfigOptions.key("sink.default-stream.retry.max-attempts")
                    .intType()
                    .noDefaultValue()
                    .withDescription("How many times the client library retries one append.");

    /**
     * The wall-clock budget the client library spends retrying one append, whichever attempt it is
     * on.
     */
    public static final ConfigOption<Duration> SINK_DEFAULT_STREAM_RETRY_MAX_DURATION =
            ConfigOptions.key("sink.default-stream.retry.max-duration")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The wall-clock budget the client library spends retrying one append,"
                                    + " whichever attempt it is on.");

    /**
     * How many appends may be in flight on one connection before the client library blocks.
     * JVM-global in effect: the first writer's value wins for the whole connection pool.
     */
    public static final ConfigOption<Integer> SINK_DEFAULT_STREAM_MAX_INFLIGHT_REQUESTS =
            ConfigOptions.key("sink.default-stream.max-inflight-requests")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "How many appends may be in flight on one connection before the client"
                                    + " library blocks. JVM-global in effect: the first writer's"
                                    + " value wins for the whole connection pool.");

    /** The same bound measured in bytes, and JVM-global in the same way. */
    public static final ConfigOption<MemorySize> SINK_DEFAULT_STREAM_MAX_INFLIGHT_BYTES =
            ConfigOptions.key("sink.default-stream.max-inflight-bytes")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "The same bound measured in bytes, and JVM-global in the same way.");

    /**
     * The connection pool's floor per region. Applied once per JVM, by whichever sink opens a
     * connection first.
     */
    public static final ConfigOption<Integer> SINK_DEFAULT_STREAM_MIN_CONNECTIONS_PER_REGION =
            ConfigOptions.key("sink.default-stream.min-connections-per-region")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The connection pool's floor per region. Applied once per JVM, by"
                                    + " whichever sink opens a connection first.");

    /** The connection pool's ceiling per region. */
    public static final ConfigOption<Integer> SINK_DEFAULT_STREAM_MAX_CONNECTIONS_PER_REGION =
            ConfigOptions.key("sink.default-stream.max-connections-per-region")
                    .intType()
                    .noDefaultValue()
                    .withDescription("The connection pool's ceiling per region.");

    /**
     * How long a destination may go unwritten before its write connection is closed. Set a large
     * duration to disable the sweep.
     */
    public static final ConfigOption<Duration> SINK_DEFAULT_STREAM_DESTINATION_IDLE_TIMEOUT =
            ConfigOptions.key("sink.default-stream.destination-idle-timeout")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "How long a destination may go unwritten before its write connection"
                                    + " is closed. Set a large duration to disable the sweep.");

    /**
     * A periodic flush, for jobs whose checkpoint interval is long or absent. A mitigation only:
     * the delivery guarantee still rests on checkpointing.
     */
    public static final ConfigOption<Duration> SINK_DEFAULT_STREAM_FLUSH_INTERVAL =
            ConfigOptions.key("sink.default-stream.flush-interval")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "A periodic flush, for jobs whose checkpoint interval is long or"
                                    + " absent. A mitigation only: the delivery guarantee still"
                                    + " rests on checkpointing.");

    /**
     * Whether the sink reports its write metrics per destination table as well as in total. One SQL
     * table writes to one destination, so this mainly adds the table name to the metric group.
     */
    public static final ConfigOption<Boolean> SINK_DEFAULT_STREAM_METRICS_PER_DESTINATION =
            ConfigOptions.key("sink.default-stream.metrics.per-destination")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the sink reports its write metrics per destination table as"
                                    + " well as in total. One SQL table writes to one destination,"
                                    + " so this mainly adds the table name to the metric group.");

    /**
     * What BigQuery writes into a column whose value is NULL: 'null-value' writes NULL, or no
     * elements in an ARRAY column, and 'default-value' writes the column's default expression, or
     * what 'null-value' writes when the column declares none.
     */
    public static final ConfigOption<MissingValueInterpretation>
            SINK_DEFAULT_STREAM_MISSING_VALUE_INTERPRETATION =
                    ConfigOptions.key("sink.default-stream.missing-value-interpretation")
                            .enumType(MissingValueInterpretation.class)
                            .noDefaultValue()
                            .withDescription(
                                    "What BigQuery writes into a column whose value is NULL:"
                                            + " 'null-value' writes NULL, or no elements in an"
                                            + " ARRAY column, and 'default-value'"
                                            + " writes the column's default expression, or what"
                                            + " 'null-value' writes when the column declares"
                                            + " none.");

    /**
     * Per-column overrides of 'sink.default-stream.missing-value-interpretation', as a map from
     * top-level column name to 'null-value' or 'default-value'.
     */
    public static final ConfigOption<Map<String, String>>
            SINK_DEFAULT_STREAM_MISSING_VALUE_INTERPRETATIONS =
                    ConfigOptions.key("sink.default-stream.missing-value-interpretations")
                            .mapType()
                            .noDefaultValue()
                            .withDescription(
                                    "Per-column overrides of"
                                            + " 'sink.default-stream.missing-value-interpretation',"
                                            + " as a map from top-level column name to"
                                            + " 'null-value' or 'default-value'.");

    /**
     * Whether the sink commits the table's append requests in the order the sink subtask sent them.
     * 'per-table' sends an append request only after the previous one has committed or been
     * repaired, at one round trip per request, and under CDC also ends a request before a row whose
     * primary key it already holds; 'none' does not order them. Applies to the
     * 'storage-api-at-least-once' write method, with or without CDC.
     */
    public static final ConfigOption<OrderingMode> SINK_ORDERING_MODE =
            ConfigOptions.key("sink.ordering-mode")
                    .enumType(OrderingMode.class)
                    .noDefaultValue()
                    .withDescription(
                            "Whether the sink commits the table's append requests in the order"
                                    + " the sink subtask sent them. 'per-table' sends an append"
                                    + " request only after the previous one has committed or been"
                                    + " repaired, at one round trip per request, and under CDC"
                                    + " also ends a request before a row whose primary key it"
                                    + " already holds; 'none' does not order them."
                                    + " Applies to the 'storage-api-at-least-once' write method,"
                                    + " with or without CDC.");

    // ------------------------------------------------------------------------
    //  Sink — STORAGE_API_EXACTLY_ONCE tuning
    // ------------------------------------------------------------------------

    /**
     * The size at which the sink splits a batch into several append requests, below the Storage
     * Write API's own request limit.
     */
    public static final ConfigOption<MemorySize> SINK_BUFFERED_STREAM_MAX_APPEND_REQUEST_BYTES =
            ConfigOptions.key("sink.buffered-stream.max-append-request-bytes")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "The size at which the sink splits a batch into several append"
                                    + " requests, below the Storage Write API's own request limit.");

    /**
     * How long a checkpoint-clean destination may go unwritten before its local appender and writer
     * state are dropped. A later row creates a new buffered stream.
     */
    public static final ConfigOption<Duration> SINK_BUFFERED_STREAM_DESTINATION_IDLE_TIMEOUT =
            ConfigOptions.key("sink.buffered-stream.destination-idle-timeout")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "How long a checkpoint-clean destination may go unwritten before its"
                                    + " local appender and writer state are dropped. A later row"
                                    + " creates a new buffered stream.");

    /**
     * The first backoff of the connector's own recovery schedule, which creates the stream after a
     * table auto-creation, re-appends after a transient failure, drives the restore probe and
     * retries a commit flush that failed transiently or, under CREATE_IF_NEEDED, with a status that
     * may mask a table not yet propagated.
     */
    public static final ConfigOption<Duration> SINK_BUFFERED_STREAM_RECOVERY_INITIAL_BACKOFF =
            ConfigOptions.key("sink.buffered-stream.recovery.initial-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The first backoff of the connector's own recovery schedule, which"
                                    + " creates the stream after a table auto-creation,"
                                    + " re-appends after a transient failure, drives the restore"
                                    + " probe and retries a commit flush that failed transiently"
                                    + " or, under CREATE_IF_NEEDED, with a status that may mask a"
                                    + " table not yet propagated.");

    /** The ceiling that recovery schedule's backoff grows to. */
    public static final ConfigOption<Duration> SINK_BUFFERED_STREAM_RECOVERY_MAX_BACKOFF =
            ConfigOptions.key("sink.buffered-stream.recovery.max-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The ceiling that recovery schedule's backoff grows to.");

    /** How many attempts that recovery schedule makes before the job fails. */
    public static final ConfigOption<Integer> SINK_BUFFERED_STREAM_RECOVERY_MAX_ATTEMPTS =
            ConfigOptions.key("sink.buffered-stream.recovery.max-attempts")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "How many attempts that recovery schedule makes before the job fails.");

    /**
     * The first delay of the client library's own in-stream append retries, a layer below the
     * recovery schedule above.
     */
    public static final ConfigOption<Duration> SINK_BUFFERED_STREAM_RETRY_INITIAL_DELAY =
            ConfigOptions.key("sink.buffered-stream.retry.initial-delay")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The first delay of the client library's own in-stream append retries,"
                                    + " a layer below the recovery schedule above.");

    /** The factor those in-stream retry delays grow by. */
    public static final ConfigOption<Double> SINK_BUFFERED_STREAM_RETRY_DELAY_MULTIPLIER =
            ConfigOptions.key("sink.buffered-stream.retry.delay-multiplier")
                    .doubleType()
                    .noDefaultValue()
                    .withDescription("The factor those in-stream retry delays grow by.");

    /** The ceiling those in-stream retry delays grow to. */
    public static final ConfigOption<Duration> SINK_BUFFERED_STREAM_RETRY_MAX_DELAY =
            ConfigOptions.key("sink.buffered-stream.retry.max-delay")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The ceiling those in-stream retry delays grow to.");

    /** How many times the client library retries one append. */
    public static final ConfigOption<Integer> SINK_BUFFERED_STREAM_RETRY_MAX_ATTEMPTS =
            ConfigOptions.key("sink.buffered-stream.retry.max-attempts")
                    .intType()
                    .noDefaultValue()
                    .withDescription("How many times the client library retries one append.");

    /**
     * The wall-clock budget the client library spends retrying one append, whichever attempt it is
     * on.
     */
    public static final ConfigOption<Duration> SINK_BUFFERED_STREAM_RETRY_MAX_DURATION =
            ConfigOptions.key("sink.buffered-stream.retry.max-duration")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The wall-clock budget the client library spends retrying one append,"
                                    + " whichever attempt it is on.");

    /**
     * What BigQuery writes into a column whose value is NULL: 'null-value' writes NULL, or no
     * elements in an ARRAY column, and 'default-value' writes the column's default expression, or
     * what 'null-value' writes when the column declares none.
     */
    public static final ConfigOption<MissingValueInterpretation>
            SINK_BUFFERED_STREAM_MISSING_VALUE_INTERPRETATION =
                    ConfigOptions.key("sink.buffered-stream.missing-value-interpretation")
                            .enumType(MissingValueInterpretation.class)
                            .noDefaultValue()
                            .withDescription(
                                    "What BigQuery writes into a column whose value is NULL:"
                                            + " 'null-value' writes NULL, or no elements in an"
                                            + " ARRAY column, and 'default-value'"
                                            + " writes the column's default expression, or what"
                                            + " 'null-value' writes when the column declares"
                                            + " none.");

    /**
     * Per-column overrides of 'sink.buffered-stream.missing-value-interpretation', as a map from
     * top-level column name to 'null-value' or 'default-value'.
     */
    public static final ConfigOption<Map<String, String>>
            SINK_BUFFERED_STREAM_MISSING_VALUE_INTERPRETATIONS =
                    ConfigOptions.key("sink.buffered-stream.missing-value-interpretations")
                            .mapType()
                            .noDefaultValue()
                            .withDescription(
                                    "Per-column overrides of"
                                            + " 'sink.buffered-stream.missing-value-interpretation',"
                                            + " as a map from top-level column name to"
                                            + " 'null-value' or 'default-value'.");

    // ------------------------------------------------------------------------
    //  Sink — FILE_LOADS tuning
    // ------------------------------------------------------------------------

    /**
     * The Cloud Storage path staged files are written under, of the form gs://bucket or
     * gs://bucket/prefix. Required under the 'file-loads' write method and rejected under the
     * others.
     */
    public static final ConfigOption<String> SINK_FILE_LOADS_STAGING_PATH =
            ConfigOptions.key("sink.file-loads.staging-path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The Cloud Storage path staged files are written under, of the form"
                                    + " gs://bucket or gs://bucket/prefix. Required under the"
                                    + " 'file-loads' write method and rejected under the others.");

    /**
     * A production endpoint for Cloud Storage, reached over TLS with the table's credentials in
     * place of the default endpoint for uploading and deleting staged files: a regional endpoint
     * such as 'storage.us-central1.rep.googleapis.com', or a Private Service Connect endpoint.
     * Written as 'endpoint' is, and requires 'rest-endpoint'. With it set, staged files are deleted
     * one request per object, since regional endpoints refuse batch requests. Rejected under write
     * methods other than 'file-loads'.
     */
    public static final ConfigOption<String> SINK_FILE_LOADS_STAGING_ENDPOINT =
            ConfigOptions.key("sink.file-loads.staging-endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A production endpoint for Cloud Storage, reached over TLS with the"
                                    + " table's credentials in place of the default endpoint for uploading"
                                    + " and deleting staged files: a regional endpoint such as"
                                    + " 'storage.us-central1.rep.googleapis.com', or a Private Service"
                                    + " Connect endpoint. Written as 'endpoint' is, and requires"
                                    + " 'rest-endpoint'. With it set, staged files are deleted one request"
                                    + " per object, since regional endpoints refuse batch requests."
                                    + " Rejected under write methods other than 'file-loads'.");

    /**
     * The dataset holding temporary tables when a load is too large for one job or replacement rows
     * span staging formats. Each temporary table carries its own expiration, so one a hard failure
     * orphans is removed without a default table expiration on the dataset.
     */
    public static final ConfigOption<String> SINK_FILE_LOADS_TEMP_DATASET =
            ConfigOptions.key("sink.file-loads.temp-dataset")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The dataset holding temporary tables when a load is too large for one"
                                    + " job or replacement rows span staging formats. Each"
                                    + " temporary table carries its own expiration, so one a hard"
                                    + " failure orphans is removed without a default table"
                                    + " expiration on the dataset.");

    /**
     * How long a temporary table lives after a commit attempt creates or extends it. A table that
     * expires before a retry is created and filled anew from the staged files.
     */
    public static final ConfigOption<Duration> SINK_FILE_LOADS_TEMP_TABLE_EXPIRATION =
            ConfigOptions.key("sink.file-loads.temp-table-expiration")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "How long a temporary table lives after a commit attempt creates or"
                                    + " extends it. A table that expires before a retry is created"
                                    + " and filled anew from the staged files.");

    /**
     * How loaded rows land in a table that already holds data. Streaming execution accepts
     * 'write-append' only, since every checkpoint commits its own staged files. In batch,
     * 'write-truncate-data' replaces rows while preserving the destination schema and constraints.
     */
    public static final ConfigOption<WriteDisposition> SINK_FILE_LOADS_WRITE_DISPOSITION =
            ConfigOptions.key("sink.file-loads.write-disposition")
                    .enumType(WriteDisposition.class)
                    .noDefaultValue()
                    .withDescription(
                            "How loaded rows land in a table that already holds data. Streaming"
                                    + " execution accepts 'write-append' only, since every"
                                    + " checkpoint commits its own staged files. In batch,"
                                    + " 'write-truncate-data' replaces rows while preserving the"
                                    + " destination schema and constraints.");

    /**
     * The smallest checkpoint interval streaming execution accepts, checked when the job graph is
     * built. BigQuery allows 1,500 modifications per standard destination table per day, and each
     * checkpoint issues a direct load or an overflow copy, so lowering this is an explicit opt-in
     * for a job whose daily count stays safe.
     */
    public static final ConfigOption<Duration> SINK_FILE_LOADS_MIN_CHECKPOINT_INTERVAL =
            ConfigOptions.key("sink.file-loads.min-checkpoint-interval")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The smallest checkpoint interval streaming execution accepts, checked"
                                    + " when the job graph is built. BigQuery allows 1,500"
                                    + " modifications per standard destination table per day, and"
                                    + " each checkpoint issues a direct load or an overflow copy,"
                                    + " so lowering this is an explicit opt-in for a job whose daily"
                                    + " count stays safe.");

    /**
     * The size at which an open staging file is finished and the next one opened. Raise it for a
     * very large volume to one destination, which the 10,000-URI per-load-job cap would otherwise
     * push onto the temporary-table plus copy path; lowering it buys little, because measured load
     * time climbs steeply below about 8 MiB per file.
     */
    public static final ConfigOption<MemorySize> SINK_FILE_LOADS_MAX_STAGING_FILE_BYTES =
            ConfigOptions.key("sink.file-loads.max-staging-file-bytes")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "The size at which an open staging file is finished and the next one"
                                    + " opened. Raise it for a very large volume to one destination,"
                                    + " which the 10,000-URI per-load-job cap would otherwise push"
                                    + " onto the temporary-table plus copy path; lowering it buys"
                                    + " little, because measured load time climbs steeply below"
                                    + " about 8 MiB per file.");

    /**
     * The most staged bytes a commit groups into one load job, whole files at a time, so a staged
     * file larger than it still loads alone. When a destination's files of one staging format take
     * more than one load job in one commit, they load through temporary tables, whose loads run
     * concurrently, and one final copy, or under write-truncate-data one query, into the
     * destination, which still counts as one modification of that table. Lower it where one load
     * job per destination cannot keep up with the volume a commit brings; accepts 1 GiB through 11
     * TiB.
     */
    public static final ConfigOption<MemorySize> SINK_FILE_LOADS_MAX_LOAD_JOB_BYTES =
            ConfigOptions.key("sink.file-loads.max-load-job-bytes")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "The most staged bytes a commit groups into one load job, whole"
                                    + " files at a time, so a staged file larger than it still"
                                    + " loads alone. When a destination's files of one staging"
                                    + " format take more than one load job in one commit, they load"
                                    + " through temporary tables, whose loads run concurrently, and"
                                    + " one final copy, or under write-truncate-data one query, into"
                                    + " the destination, which still counts as one modification of"
                                    + " that table. Lower it where one load job per destination cannot"
                                    + " keep up with the volume a commit brings; accepts 1 GiB"
                                    + " through 11 TiB.");

    /**
     * The maximum number of destination files each writer subtask holds open. Opening another
     * destination finishes and evicts the least recently used file.
     */
    public static final ConfigOption<Integer> SINK_FILE_LOADS_MAX_OPEN_DESTINATIONS =
            ConfigOptions.key("sink.file-loads.max-open-destinations")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The maximum number of destination files each writer subtask holds"
                                    + " open. Opening another destination finishes and evicts the"
                                    + " least recently used file.");

    /**
     * The size of the Cloud Storage upload chunk each open staging file buffers before sending it.
     * Every open destination file holds one chunk, and a larger chunk saves resumable-upload round
     * trips but not transfer time. The value must be a multiple of 256 KiB.
     */
    public static final ConfigOption<MemorySize> SINK_FILE_LOADS_STAGING_UPLOAD_CHUNK_BYTES =
            ConfigOptions.key("sink.file-loads.staging-upload-chunk-bytes")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "The size of the Cloud Storage upload chunk each open staging"
                                    + " file buffers before sending it. Every open destination file"
                                    + " holds one chunk, and a larger chunk saves resumable-upload"
                                    + " round trips but not transfer time. The value must be a"
                                    + " multiple of 256 KiB.");

    /**
     * Whether each writer subtask uploads its staging files on a background staging uploader: one
     * thread per writer that sends full upload chunks and finalizes size-rolled, evicted and idle
     * files in order while the task thread keeps encoding.
     */
    public static final ConfigOption<Boolean> SINK_FILE_LOADS_BACKGROUND_STAGING_UPLOAD_ENABLED =
            ConfigOptions.key("sink.file-loads.background-staging-upload.enabled")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether each writer subtask uploads its staging files on a"
                                    + " background staging uploader: one thread per writer that"
                                    + " sends full upload chunks and finalizes size-rolled, evicted"
                                    + " and idle files in order while the task thread keeps"
                                    + " encoding.");

    /**
     * How many upload operations each writer subtask's background staging uploader may hold, queued
     * or running; the task thread blocks once this many are. An operation is one full upload chunk,
     * or a closing file's finalization with its last chunk. Rejected when
     * sink.file-loads.background-staging-upload.enabled is false.
     */
    public static final ConfigOption<Integer> SINK_FILE_LOADS_IN_FLIGHT_MAX_UPLOAD_OPERATIONS =
            ConfigOptions.key("sink.file-loads.in-flight.max-upload-operations")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "How many upload operations each writer subtask's background"
                                    + " staging uploader may hold, queued or running; the task thread"
                                    + " blocks once this many are. An operation is one full upload"
                                    + " chunk, or a closing file's finalization with its last chunk."
                                    + " Rejected when"
                                    + " sink.file-loads.background-staging-upload.enabled is"
                                    + " false.");

    /**
     * How many delete batches of at most 100 staging files the committer sends to Cloud Storage at
     * once when it deletes a commit's staged files. Every deletion counts as one object write
     * against the staging bucket's request rate, which the writers' uploads share.
     */
    public static final ConfigOption<Integer>
            SINK_FILE_LOADS_MAX_CONCURRENT_STAGING_DELETE_BATCHES =
                    ConfigOptions.key("sink.file-loads.max-concurrent-staging-delete-batches")
                            .intType()
                            .noDefaultValue()
                            .withDescription(
                                    "How many delete batches of at most 100 staging files the"
                                            + " committer sends to Cloud Storage at once when it"
                                            + " deletes a commit's staged files. Every deletion"
                                            + " counts as one object write against the staging"
                                            + " bucket's request rate, which the writers' uploads"
                                            + " share.");

    /**
     * Whether a commit returns before its staged files are deleted: the committer hands them to a
     * background deletion once the commit's jobs have succeeded, and the next commit waits for it.
     */
    public static final ConfigOption<Boolean> SINK_FILE_LOADS_BACKGROUND_STAGING_DELETE_ENABLED =
            ConfigOptions.key("sink.file-loads.background-staging-delete.enabled")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether a commit returns before its staged files are deleted: the"
                                    + " committer hands them to a background deletion once the"
                                    + " commit's jobs have succeeded, and the next commit waits"
                                    + " for it.");

    /**
     * The maximum number of staging files each writer subtask retains for the next commit,
     * including files that are still open. It must be at least
     * sink.file-loads.max-open-destinations. Reaching the limit fails the task before another file
     * is opened.
     */
    public static final ConfigOption<Integer> SINK_FILE_LOADS_MAX_PENDING_FILES =
            ConfigOptions.key("sink.file-loads.max-pending-files")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The maximum number of staging files each writer subtask retains for"
                                    + " the next commit, including files that are still open."
                                    + " It must be at least"
                                    + " sink.file-loads.max-open-destinations."
                                    + " Reaching the limit fails the task before another file is"
                                    + " opened.");

    /**
     * How long an inactive destination file remains open before the writer finishes it and releases
     * its conversion state.
     */
    public static final ConfigOption<Duration> SINK_FILE_LOADS_DESTINATION_IDLE_TIMEOUT =
            ConfigOptions.key("sink.file-loads.destination-idle-timeout")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "How long an inactive destination file remains open before the writer"
                                    + " finishes it and releases its conversion state.");

    /**
     * The largest serialized protobuf row accepted by the staging writer. Larger rows are routed to
     * the configured failure handler before a destination file is opened.
     */
    public static final ConfigOption<MemorySize> SINK_FILE_LOADS_MAX_SERIALIZED_ROW_BYTES =
            ConfigOptions.key("sink.file-loads.max-serialized-row-bytes")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "The largest serialized protobuf row accepted by the staging writer."
                                    + " Larger rows are routed to the configured failure handler"
                                    + " before a destination file is opened.");

    /**
     * The file format rows are staged in before loading. Avro is the recommended value; Parquet is
     * opt-in, needs dependencies this connector does not ship, cannot carry a JSON column (such a
     * destination falls back to Avro), and loads several times more slowly below 256 MiB of input
     * per load job.
     */
    public static final ConfigOption<StagingFormat> SINK_FILE_LOADS_STAGING_FORMAT =
            ConfigOptions.key("sink.file-loads.staging-format")
                    .enumType(StagingFormat.class)
                    .noDefaultValue()
                    .withDescription(
                            "The file format rows are staged in before loading. Avro is the"
                                    + " recommended value; Parquet is opt-in, needs"
                                    + " dependencies this connector does not ship, cannot carry a"
                                    + " JSON column (such a destination falls back to Avro), and"
                                    + " loads several times more slowly below 256 MiB of input per"
                                    + " load job.");

    /**
     * How Parquet staging files are compressed. Rejected when the staging format is Avro, whose
     * codec 'sink.file-loads.avro-compression' sets. 'none' is the only value that needs no Hadoop
     * runtime, and it stages substantially more bytes than Avro does.
     */
    public static final ConfigOption<ParquetCompression> SINK_FILE_LOADS_PARQUET_COMPRESSION =
            ConfigOptions.key("sink.file-loads.parquet-compression")
                    .enumType(ParquetCompression.class)
                    .noDefaultValue()
                    .withDescription(
                            "How Parquet staging files are compressed. Rejected when the staging"
                                    + " format is Avro, whose codec"
                                    + " 'sink.file-loads.avro-compression' sets. 'none' is the only"
                                    + " value that needs no Hadoop runtime, and it stages"
                                    + " substantially more bytes than Avro does.");

    /**
     * How Avro staging files are compressed. Rejected when the staging format is Parquet. 'none'
     * spends the least CPU on the writer and stages the most bytes.
     */
    public static final ConfigOption<AvroCompression> SINK_FILE_LOADS_AVRO_COMPRESSION =
            ConfigOptions.key("sink.file-loads.avro-compression")
                    .enumType(AvroCompression.class)
                    .noDefaultValue()
                    .withDescription(
                            "How Avro staging files are compressed. Rejected when the staging"
                                    + " format is Parquet. 'none' spends the least CPU on the"
                                    + " writer and stages the most bytes.");

    /**
     * The zstandard level of every staging file written with zstandard, Avro or Parquet. A negative
     * level is a fast level: less CPU, more bytes. Rejected when the selected codec is 'none', and
     * for 0.
     */
    public static final ConfigOption<Integer> SINK_FILE_LOADS_ZSTD_LEVEL =
            ConfigOptions.key("sink.file-loads.zstd-level")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The zstandard level of every staging file written with zstandard,"
                                    + " Avro or Parquet. A negative level is a fast level: less"
                                    + " CPU, more bytes. Rejected when the selected codec is"
                                    + " 'none', and for 0.");

    /**
     * The first backoff between polls of a submitted load, copy, or terminal query job. The longer
     * it is, the later a commit may notice that a short job it waits for has finished. Lowering it
     * can shorten such a commit, at the cost of more jobs.get calls.
     */
    public static final ConfigOption<Duration> SINK_FILE_LOADS_LOAD_JOB_POLL_INITIAL_BACKOFF =
            ConfigOptions.key("sink.file-loads.load-job-poll.initial-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The first backoff between polls of a submitted load, copy, or terminal"
                                    + " query job. The longer it is, the later a commit may notice"
                                    + " that a short job it waits for has finished. Lowering it can"
                                    + " shorten such a commit, at the cost of more jobs.get calls.");

    /**
     * The ceiling those poll backoffs grow to. The longer it is, the later a commit may notice that
     * a long job it waits for has finished. Lowering it can shorten such a commit, at the cost of
     * more jobs.get calls.
     */
    public static final ConfigOption<Duration> SINK_FILE_LOADS_LOAD_JOB_POLL_MAX_BACKOFF =
            ConfigOptions.key("sink.file-loads.load-job-poll.max-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The ceiling those poll backoffs grow to. The longer it is, the later a"
                                    + " commit may notice that a long job it waits for has"
                                    + " finished. Lowering it can shorten such a commit, at the cost"
                                    + " of more jobs.get calls.");

    /**
     * The first backoff after losing an etag race while reconciling a destination table's schema.
     */
    public static final ConfigOption<Duration> SINK_FILE_LOADS_SCHEMA_RECONCILE_INITIAL_BACKOFF =
            ConfigOptions.key("sink.file-loads.schema-reconcile.initial-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The first backoff after losing an etag race while reconciling a"
                                    + " destination table's schema.");

    /** The ceiling that reconcile backoff grows to. */
    public static final ConfigOption<Duration> SINK_FILE_LOADS_SCHEMA_RECONCILE_MAX_BACKOFF =
            ConfigOptions.key("sink.file-loads.schema-reconcile.max-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The ceiling that reconcile backoff grows to.");

    /**
     * How many attempts a schema reconciliation makes. Only a lost race consumes one, so raise it
     * when something outside this job updates the same table concurrently.
     */
    public static final ConfigOption<Integer> SINK_FILE_LOADS_SCHEMA_RECONCILE_MAX_ATTEMPTS =
            ConfigOptions.key("sink.file-loads.schema-reconcile.max-attempts")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "How many attempts a schema reconciliation makes. Only a lost race"
                                    + " consumes one, so raise it when something outside this job"
                                    + " updates the same table concurrently.");

    /**
     * The first delay of the Cloud Storage client's retries of the calls that upload a staged file.
     * The client does not retry a transiently failed deletion; the sink.file-loads.staging-delete.*
     * options govern those retries.
     */
    public static final ConfigOption<Duration> SINK_FILE_LOADS_STAGING_RETRY_INITIAL_DELAY =
            ConfigOptions.key("sink.file-loads.staging-retry.initial-delay")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The first delay of the Cloud Storage client's retries of the calls"
                                    + " that upload a staged file. The client does not retry a"
                                    + " transiently failed deletion; the"
                                    + " sink.file-loads.staging-delete.* options govern those"
                                    + " retries.");

    /** The factor those staging retry delays grow by. */
    public static final ConfigOption<Double> SINK_FILE_LOADS_STAGING_RETRY_DELAY_MULTIPLIER =
            ConfigOptions.key("sink.file-loads.staging-retry.delay-multiplier")
                    .doubleType()
                    .noDefaultValue()
                    .withDescription("The factor those staging retry delays grow by.");

    /** The ceiling those staging retry delays grow to. */
    public static final ConfigOption<Duration> SINK_FILE_LOADS_STAGING_RETRY_MAX_DELAY =
            ConfigOptions.key("sink.file-loads.staging-retry.max-delay")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The ceiling those staging retry delays grow to.");

    /** How many attempts the Cloud Storage client makes at one upload call, the first included. */
    public static final ConfigOption<Integer> SINK_FILE_LOADS_STAGING_RETRY_MAX_ATTEMPTS =
            ConfigOptions.key("sink.file-loads.staging-retry.max-attempts")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "How many attempts the Cloud Storage client makes at one upload call,"
                                    + " the first included.");

    /**
     * The wall-clock budget the Cloud Storage client spends retrying one upload call, whichever
     * attempt it is on, checked between attempts. Zero means no time limit.
     */
    public static final ConfigOption<Duration> SINK_FILE_LOADS_STAGING_RETRY_TOTAL_TIMEOUT =
            ConfigOptions.key("sink.file-loads.staging-retry.total-timeout")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The wall-clock budget the Cloud Storage client spends retrying one"
                                    + " upload call, whichever attempt it is on, checked between"
                                    + " attempts. Zero means no time limit.");

    /**
     * The first backoff before the committer sends again the deletions of staged files that failed
     * transiently after a commit.
     */
    public static final ConfigOption<Duration> SINK_FILE_LOADS_STAGING_DELETE_INITIAL_BACKOFF =
            ConfigOptions.key("sink.file-loads.staging-delete.initial-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The first backoff before the committer sends again the deletions of"
                                    + " staged files that failed transiently after a commit.");

    /** The ceiling that deletion backoff grows to. */
    public static final ConfigOption<Duration> SINK_FILE_LOADS_STAGING_DELETE_MAX_BACKOFF =
            ConfigOptions.key("sink.file-loads.staging-delete.max-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The ceiling that deletion backoff grows to.");

    /**
     * How many attempts the committer makes at deleting a delete batch's staged files, the first
     * included. A synchronous deletion holds the commit back while it retries.
     */
    public static final ConfigOption<Integer> SINK_FILE_LOADS_STAGING_DELETE_MAX_ATTEMPTS =
            ConfigOptions.key("sink.file-loads.staging-delete.max-attempts")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "How many attempts the committer makes at deleting a delete batch's"
                                    + " staged files, the first included. A synchronous deletion"
                                    + " holds the commit back while it retries.");

    /**
     * Whether the sink reports its write metrics per destination table as well as in total. One SQL
     * table writes to one destination, so this mainly adds the table name to the metric group.
     */
    public static final ConfigOption<Boolean> SINK_FILE_LOADS_METRICS_PER_DESTINATION =
            ConfigOptions.key("sink.file-loads.metrics.per-destination")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the sink reports its write metrics per destination table as"
                                    + " well as in total. One SQL table writes to one destination,"
                                    + " so this mainly adds the table name to the metric group.");

    private BigQueryConnectorOptions() {}
}
