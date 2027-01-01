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

package io.github.flink.gcp.connector.spanner.table;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.MemorySize;

import com.google.cloud.spanner.Dialect;
import io.github.flink.gcp.connector.spanner.SpannerRpcPriority;
import io.github.flink.gcp.connector.spanner.sink.OrderingMode;
import io.github.flink.gcp.connector.spanner.source.PartitionHandoff;
import io.github.flink.gcp.connector.spanner.source.SpannerChangeStreamSourceBuilder;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * The {@code WITH} options of the {@code spanner} table connector.
 *
 * <p>A mapped option is declared without a default — its default lives on the connector's own
 * builder and is applied by not calling the setter. A test records the exceptions: table-owned
 * selectors the factory reads with {@code get()}, and three change-stream knobs whose {@code
 * defaultValue()} references the builder's own constant. No description restates a default — a
 * builder's, an option's own {@code defaultValue()}, or the value absence selects: the reference
 * and table docs pages carry a default with its derivation, and a test rejects the restatement
 * phrases. A failure absence selects ("unset fails the source") is a contract, not a default, and
 * stays.
 *
 * <p>No key starts with {@code schema}. Flink drops such an option when it rebuilds a table from a
 * catalog that stores the table as properties, because the serialized table schema uses those keys.
 * The options first published under a {@code schema}-prefixed key still accept it as a deprecated
 * key: it works in a {@code WITH} clause, but such a catalog can lose it.
 */
@PublicEvolving
public final class SpannerConnectorOptions {

    /** The Google Cloud project containing the Spanner instance. */
    public static final ConfigOption<String> PROJECT =
            ConfigOptions.key("project")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The Google Cloud project containing the Spanner instance.");

    /** The Spanner instance containing the database. */
    public static final ConfigOption<String> INSTANCE =
            ConfigOptions.key("instance")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The Spanner instance containing the database.");

    /** The Spanner database containing the table. */
    public static final ConfigOption<String> DATABASE =
            ConfigOptions.key("database")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The Spanner database containing the table.");

    /** The Spanner table receiving or supplying rows. */
    public static final ConfigOption<String> TABLE =
            ConfigOptions.key("table")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The Spanner table receiving or supplying rows.");

    /** The named schema containing the table. */
    public static final ConfigOption<String> NAMED_SCHEMA =
            ConfigOptions.key("named-schema")
                    .stringType()
                    .noDefaultValue()
                    .withDeprecatedKeys("schema")
                    .withDescription("The named schema containing the table.");

    /** The database dialect: GOOGLE_STANDARD_SQL or POSTGRESQL. */
    public static final ConfigOption<Dialect> DIALECT =
            ConfigOptions.key("dialect")
                    .enumType(Dialect.class)
                    .defaultValue(Dialect.GOOGLE_STANDARD_SQL)
                    .withDescription("The database dialect: GOOGLE_STANDARD_SQL or POSTGRESQL.");

    /**
     * The production endpoint the connector's clients reach over TLS with their credentials, in
     * place of the default one: a regional or Private Service Connect endpoint, written as host,
     * host:port, https://host or https://host:port.
     */
    public static final ConfigOption<String> ENDPOINT =
            ConfigOptions.key("endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The production endpoint the connector's clients reach over TLS with"
                                    + " their credentials, in place of the default one: a regional"
                                    + " or Private Service Connect endpoint, written as host,"
                                    + " host:port, https://host or https://host:port.");

    /** The host:port of a Spanner emulator. */
    public static final ConfigOption<String> EMULATOR_ENDPOINT =
            ConfigOptions.key("emulator-endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The host:port of a Spanner emulator.");

    /** The service-account JSON key-file path available to each runtime process. */
    public static final ConfigOption<String> SERVICE_ACCOUNT_KEY_FILE =
            ConfigOptions.key("service-account-key-file")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The service-account JSON key-file path available to each runtime process.");

    /**
     * Whether the Spanner client's own metrics, per RPC method, are exported through Flink's metric
     * system as rpcMethod.METHOD.* series of the sink writer, the scan's enumerator and readers, or
     * the lookup function.
     */
    public static final ConfigOption<Boolean> CLIENT_METRICS_EXPORT_TO_FLINK =
            ConfigOptions.key("client-metrics.export-to-flink")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the Spanner client's own metrics, per RPC method, are exported"
                                    + " through Flink's metric system as rpcMethod.METHOD.* series"
                                    + " of the sink writer, the scan's enumerator and readers, or"
                                    + " the lookup function.");

    /**
     * Whether the Spanner client takes part in its built-in export of client-side metrics to Cloud
     * Monitoring.
     */
    public static final ConfigOption<Boolean> CLIENT_METRICS_EXPORT_TO_CLOUD_MONITORING =
            ConfigOptions.key("client-metrics.export-to-cloud-monitoring")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the Spanner client takes part in its built-in export of"
                                    + " client-side metrics to Cloud Monitoring.");

    /**
     * Whether the Spanner client records OpenTelemetry spans for the calls the scan's readers, a
     * lookup and the sink's writers make, into the global OpenTelemetry instance of each
     * TaskManager, such as an OpenTelemetry Java agent's. The scan's planning and coordination on
     * the JobManager are not traced. Not available in the flink-sql-connector-gcp-spanner jar.
     */
    public static final ConfigOption<Boolean> OPENTELEMETRY_TRACING_ENABLED =
            ConfigOptions.key("opentelemetry-tracing.enabled")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the Spanner client records OpenTelemetry spans for the calls"
                                    + " the scan's readers, a lookup and the sink's writers make, into the"
                                    + " global OpenTelemetry instance of each TaskManager, such as an"
                                    + " OpenTelemetry Java agent's. The scan's planning and coordination on"
                                    + " the JobManager are not traced. Not available in the"
                                    + " flink-sql-connector-gcp-spanner jar.");

    /**
     * The replicas or regions every read of a scan, change-stream scan, or lookup goes to, as
     * DirectedReadOptions in protobuf JSON.
     */
    public static final ConfigOption<String> DIRECTED_READ =
            ConfigOptions.key("directed-read")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The replicas or regions every read of a scan, change-stream scan, or"
                                    + " lookup goes to, as DirectedReadOptions in protobuf JSON.");

    /** Field paths whose STRING values use Spanner JSON. */
    public static final ConfigOption<List<String>> JSON_FIELD_PATHS =
            ConfigOptions.key("json-field-paths")
                    .stringType()
                    .asList()
                    .noDefaultValue()
                    .withDeprecatedKeys("schema.json-field-paths")
                    .withDescription("Field paths whose STRING values use Spanner JSON.");

    /** Field paths whose STRING values use native Spanner UUID. */
    public static final ConfigOption<List<String>> UUID_FIELD_PATHS =
            ConfigOptions.key("uuid-field-paths")
                    .stringType()
                    .asList()
                    .noDefaultValue()
                    .withDeprecatedKeys("schema.uuid-field-paths")
                    .withDescription("Field paths whose STRING values use native Spanner UUID.");

    /** Columns Spanner generates, which reads return and writes leave out of their mutations. */
    public static final ConfigOption<List<String>> GENERATED_COLUMNS =
            ConfigOptions.key("generated-columns")
                    .stringType()
                    .asList()
                    .noDefaultValue()
                    .withDescription(
                            "Columns Spanner generates, which reads return and writes leave out of"
                                    + " their mutations.");

    /** Field paths to fully qualified Spanner PROTO type names. */
    public static final ConfigOption<Map<String, String>> PROTO_TYPE_NAMES =
            ConfigOptions.key("proto-type-names")
                    .mapType()
                    .noDefaultValue()
                    .withDeprecatedKeys("schema.proto-type-names")
                    .withDescription("Field paths to fully qualified Spanner PROTO type names.");

    /** Field paths to fully qualified Spanner ENUM type names. */
    public static final ConfigOption<Map<String, String>> ENUM_TYPE_NAMES =
            ConfigOptions.key("enum-type-names")
                    .mapType()
                    .noDefaultValue()
                    .withDeprecatedKeys("schema.enum-type-names")
                    .withDescription("Field paths to fully qualified Spanner ENUM type names.");

    /** The secondary index used by bounded table scans. */
    public static final ConfigOption<String> SCAN_INDEX =
            ConfigOptions.key("scan.index")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The secondary index used by bounded table scans.");

    /**
     * The source mode: bounded reads the current table, while change-stream reads its CDC records.
     */
    public static final ConfigOption<ScanMode> SCAN_MODE =
            ConfigOptions.key("scan.mode")
                    .enumType(ScanMode.class)
                    .defaultValue(ScanMode.BOUNDED)
                    .withDescription(
                            "The source mode: bounded reads the current table, while change-stream reads its CDC records.");

    /** The Spanner change stream read in change-stream mode. */
    public static final ConfigOption<String> SCAN_CHANGE_STREAM_NAME =
            ConfigOptions.key("scan.change-stream.name")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The Spanner change stream read in change-stream mode.");

    /**
     * Full includes UPDATE_BEFORE rows, upsert emits inserts, update-after rows and key-only
     * deletes, and debezium emits one Debezium envelope per mod as an insert.
     */
    public static final ConfigOption<ChangeStreamChangelogMode> SCAN_CHANGE_STREAM_CHANGELOG_MODE =
            ConfigOptions.key("scan.change-stream.changelog-mode")
                    .enumType(ChangeStreamChangelogMode.class)
                    .noDefaultValue()
                    .withDescription(
                            "Full includes UPDATE_BEFORE rows, upsert emits inserts, update-after rows and key-only deletes, and debezium emits one Debezium envelope per mod as an insert.");

    /**
     * The prefix of the top-level columns that copy the primary-key fields of the Debezium images:
     * the prefix followed by an image field's name declares a copy of that field. Valid only with
     * scan.change-stream.changelog-mode=debezium.
     */
    public static final ConfigOption<String> SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX =
            ConfigOptions.key("scan.change-stream.debezium.key-prefix")
                    .stringType()
                    .defaultValue("key_")
                    .withDescription(
                            "The prefix of the top-level columns that copy the primary-key fields"
                                    + " of the Debezium images: the prefix followed by an image"
                                    + " field's name declares a copy of that field. Valid only"
                                    + " with scan.change-stream.changelog-mode=debezium.");

    /**
     * The physical TIMESTAMP_LTZ(9) column the change-stream source fills with the record's commit
     * timestamp on every row it emits, a key-only delete included. The column is not a watched
     * table column.
     */
    public static final ConfigOption<String> SCAN_CHANGE_STREAM_COMMIT_TIMESTAMP_COLUMN =
            ConfigOptions.key("scan.change-stream.commit-timestamp-column")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The physical TIMESTAMP_LTZ(9) column the change-stream source fills"
                                    + " with the record's commit timestamp on every row it emits,"
                                    + " a key-only delete included. The column is not a watched"
                                    + " table column.");

    /**
     * The physical STRING column the change-stream source fills with the record's sequence on every
     * row it emits, a key-only delete included. The column is not a watched table column.
     */
    public static final ConfigOption<String> SCAN_CHANGE_STREAM_SEQUENCE_COLUMN =
            ConfigOptions.key("scan.change-stream.sequence-column")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The physical STRING column the change-stream source fills with the"
                                    + " record's sequence on every row it emits, a key-only"
                                    + " delete included. The column is not a watched table"
                                    + " column.");

    /**
     * The physical INT column the change-stream source fills with the mod's zero-based position in
     * its record on every row it emits, a key-only delete included. The column is not a watched
     * table column.
     */
    public static final ConfigOption<String> SCAN_CHANGE_STREAM_MOD_NUMBER_COLUMN =
            ConfigOptions.key("scan.change-stream.mod-number-column")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The physical INT column the change-stream source fills with the"
                                    + " mod's zero-based position in its record on every row it"
                                    + " emits, a key-only delete included. The column is not a"
                                    + " watched table column.");

    /** Where a new change-stream source starts: earliest, latest, or timestamp. */
    public static final ConfigOption<ChangeStreamStartMode> SCAN_STARTUP_MODE =
            ConfigOptions.key("scan.startup.mode")
                    .enumType(ChangeStreamStartMode.class)
                    .defaultValue(ChangeStreamStartMode.LATEST)
                    .withDescription(
                            "Where a new change-stream source starts: earliest, latest, or timestamp.");

    /** The Unix epoch timestamp in milliseconds used with scan.startup.mode=timestamp. */
    public static final ConfigOption<Long> SCAN_STARTUP_TIMESTAMP_MILLIS =
            ConfigOptions.key("scan.startup.timestamp-millis")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "The Unix epoch timestamp in milliseconds used with scan.startup.mode=timestamp.");

    /** Where to resume when restored state has expired; unset fails the source instead. */
    public static final ConfigOption<ChangeStreamStartMode> SCAN_RESUME_FALLBACK_MODE =
            ConfigOptions.key("scan.resume-fallback.mode")
                    .enumType(ChangeStreamStartMode.class)
                    .noDefaultValue()
                    .withDescription(
                            "Where to resume when restored state has expired; unset fails the source instead.");

    /** The Unix epoch timestamp in milliseconds used with scan.resume-fallback.mode=timestamp. */
    public static final ConfigOption<Long> SCAN_RESUME_FALLBACK_TIMESTAMP_MILLIS =
            ConfigOptions.key("scan.resume-fallback.timestamp-millis")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "The Unix epoch timestamp in milliseconds used with scan.resume-fallback.mode=timestamp.");

    /**
     * The Unix epoch timestamp in milliseconds of the last commit a change-stream source reads
     * before it finishes; requires scan.mode=change-stream.
     */
    public static final ConfigOption<Long> SCAN_BOUNDED_TIMESTAMP_MILLIS =
            ConfigOptions.key("scan.bounded.timestamp-millis")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "The Unix epoch timestamp in milliseconds of the last commit a change-stream source reads before it finishes; requires scan.mode=change-stream.");

    /** The retention assumed when the change stream has no explicit retention option. */
    public static final ConfigOption<Duration> SCAN_CHANGE_STREAM_ABSENT_RETENTION_FALLBACK =
            ConfigOptions.key("scan.change-stream.absent-retention-fallback")
                    .durationType()
                    .defaultValue(
                            SpannerChangeStreamSourceBuilder.DEFAULT_ABSENT_RETENTION_FALLBACK)
                    .withDescription(
                            "The retention assumed when the change stream has no explicit retention option.");

    /** The service heartbeat interval for change-stream queries. */
    public static final ConfigOption<Duration> SCAN_CHANGE_STREAM_HEARTBEAT_INTERVAL =
            ConfigOptions.key("scan.change-stream.heartbeat-interval")
                    .durationType()
                    .defaultValue(SpannerChangeStreamSourceBuilder.DEFAULT_HEARTBEAT_INTERVAL)
                    .withDescription("The service heartbeat interval for change-stream queries.");

    /** The maximum concurrent change-stream partition queries opened by one source subtask. */
    public static final ConfigOption<Integer> SCAN_MAX_CONCURRENT_QUERIES_PER_SUBTASK =
            ConfigOptions.key("scan.max-concurrent-queries-per-subtask")
                    .intType()
                    .defaultValue(
                            SpannerChangeStreamSourceBuilder
                                    .DEFAULT_MAX_CONCURRENT_QUERIES_PER_SUBTASK)
                    .withDescription(
                            "The maximum concurrent change-stream partition queries opened by one source subtask.");

    /**
     * When a change-stream child partition starts after its parents finish: after-checkpoint waits
     * for a checkpoint taken after they finished, which keeps one key's changes in commit order
     * across a partition split or merge, while immediate starts it at once.
     */
    public static final ConfigOption<PartitionHandoff> SCAN_CHANGE_STREAM_PARTITION_HANDOFF =
            ConfigOptions.key("scan.change-stream.partition-handoff")
                    .enumType(PartitionHandoff.class)
                    .noDefaultValue()
                    .withDescription(
                            "When a change-stream child partition starts after its parents finish:"
                                    + " after-checkpoint waits for a checkpoint taken after they"
                                    + " finished, which keeps one key's changes in commit order"
                                    + " across a partition split or merge, while immediate starts"
                                    + " it at once.");

    /**
     * How long the change-stream source waits for a completed checkpoint before it logs a warning:
     * a child partition held this long starts without one, and once this long has passed since the
     * source started, the source watermark follows the readers' current positions and a finished
     * partition is final at once, until a checkpoint completes. Zero waits indefinitely, so a job
     * without checkpointing then never starts a held child and does not advance its watermark
     * before the source ends.
     */
    public static final ConfigOption<Duration> SCAN_FIRST_CHECKPOINT_TIMEOUT =
            ConfigOptions.key("scan.first-checkpoint-timeout")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "How long the change-stream source waits for a completed checkpoint"
                                    + " before it logs a warning: a child partition held this long starts"
                                    + " without one, and once this long has passed since the source"
                                    + " started, the source watermark follows the readers' current"
                                    + " positions and a finished partition is final at once, until a"
                                    + " checkpoint completes. Zero waits indefinitely, so a job without"
                                    + " checkpointing then never starts a held child and does not advance"
                                    + " its watermark before the source ends.");

    /** The desired maximum number of read partitions. */
    public static final ConfigOption<Long> SCAN_PARTITION_MAX_PARTITIONS =
            ConfigOptions.key("scan.partition.max-partitions")
                    .longType()
                    .noDefaultValue()
                    .withDescription("The desired maximum number of read partitions.");

    /** The desired size of one read partition. */
    public static final ConfigOption<MemorySize> SCAN_PARTITION_SIZE_BYTES =
            ConfigOptions.key("scan.partition.size-bytes")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription("The desired size of one read partition.");

    /** The maximum rows one bounded-scan fetch hands to Flink's element queue. */
    public static final ConfigOption<Integer> SCAN_MAX_ROWS_PER_FETCH =
            ConfigOptions.key("scan.max-rows-per-fetch")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The maximum rows one bounded-scan fetch hands to Flink's element queue.");

    /** The target maximum decoded input bytes one bounded-scan fetch hands to Flink. */
    public static final ConfigOption<MemorySize> SCAN_MAX_BYTES_PER_FETCH =
            ConfigOptions.key("scan.max-bytes-per-fetch")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "The target maximum decoded input bytes one bounded-scan fetch hands to Flink.");

    /** Whether reads use Spanner Data Boost compute. */
    public static final ConfigOption<Boolean> SCAN_DATA_BOOST_ENABLED =
            ConfigOptions.key("scan.data-boost-enabled")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription("Whether reads use Spanner Data Boost compute.");

    /** The LOW, MEDIUM, or HIGH priority of scan RPCs. */
    public static final ConfigOption<SpannerRpcPriority> SCAN_RPC_PRIORITY =
            ConfigOptions.key("scan.rpc-priority")
                    .enumType(SpannerRpcPriority.class)
                    .noDefaultValue()
                    .withDescription("The LOW, MEDIUM, or HIGH priority of scan RPCs.");

    /** An RFC 3339 timestamp at which to read the table. */
    public static final ConfigOption<String> SCAN_TIMESTAMP_BOUND_READ_TIMESTAMP =
            ConfigOptions.key("scan.timestamp-bound.read-timestamp")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("An RFC 3339 timestamp at which to read the table.");

    /** How stale the read snapshot must be. */
    public static final ConfigOption<Duration> SCAN_TIMESTAMP_BOUND_EXACT_STALENESS =
            ConfigOptions.key("scan.timestamp-bound.exact-staleness")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("How stale the read snapshot must be.");

    /** Whether lookups use Spanner's asynchronous read API. */
    public static final ConfigOption<Boolean> LOOKUP_ASYNC =
            ConfigOptions.key("lookup.async")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Whether lookups use Spanner's asynchronous read API.");

    /** The maximum mutation cells in one BatchWrite request. */
    public static final ConfigOption<Integer> SINK_BUFFER_FLUSH_MAX_CELLS =
            ConfigOptions.key("sink.buffer-flush.max-cells")
                    .intType()
                    .noDefaultValue()
                    .withDescription("The maximum mutation cells in one BatchWrite request.");

    /** The maximum mutations in one BatchWrite request. */
    public static final ConfigOption<Integer> SINK_BUFFER_FLUSH_MAX_MUTATIONS =
            ConfigOptions.key("sink.buffer-flush.max-mutations")
                    .intType()
                    .noDefaultValue()
                    .withDescription("The maximum mutations in one BatchWrite request.");

    /** The maximum estimated mutation bytes in one request. */
    public static final ConfigOption<MemorySize> SINK_BUFFER_FLUSH_MAX_SIZE =
            ConfigOptions.key("sink.buffer-flush.max-size")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription("The maximum estimated mutation bytes in one request.");

    /** The LOW, MEDIUM, or HIGH priority of sink RPCs. */
    public static final ConfigOption<SpannerRpcPriority> SINK_RPC_PRIORITY =
            ConfigOptions.key("sink.rpc-priority")
                    .enumType(SpannerRpcPriority.class)
                    .noDefaultValue()
                    .withDescription("The LOW, MEDIUM, or HIGH priority of sink RPCs.");

    /** Whether the sink's writes are excluded from change streams that set allow_txn_exclusion. */
    public static final ConfigOption<Boolean> SINK_EXCLUDE_TXN_FROM_CHANGE_STREAMS =
            ConfigOptions.key("sink.exclude-txn-from-change-streams")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the sink's writes are excluded from change streams that set"
                                    + " allow_txn_exclusion.");

    /** The transaction tag the sink's writes carry. */
    public static final ConfigOption<String> SINK_TRANSACTION_TAG =
            ConfigOptions.key("sink.transaction-tag")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The transaction tag the sink's writes carry.");

    /** The timeout for one complete BatchWrite RPC attempt. */
    public static final ConfigOption<Duration> SINK_BATCH_WRITE_TIMEOUT =
            ConfigOptions.key("sink.batch-write.timeout")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The timeout for one complete BatchWrite RPC attempt.");

    /** The first delay in the sink's transient-failure retry loop. */
    public static final ConfigOption<Duration> SINK_RECOVERY_INITIAL_BACKOFF =
            ConfigOptions.key("sink.recovery.initial-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The first delay in the sink's transient-failure retry loop.");

    /** The maximum delay in the sink's retry loop. */
    public static final ConfigOption<Duration> SINK_RECOVERY_MAX_BACKOFF =
            ConfigOptions.key("sink.recovery.max-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The maximum delay in the sink's retry loop.");

    /** The maximum BatchWrite attempts before the job fails. */
    public static final ConfigOption<Integer> SINK_RECOVERY_MAX_ATTEMPTS =
            ConfigOptions.key("sink.recovery.max-attempts")
                    .intType()
                    .noDefaultValue()
                    .withDescription("The maximum BatchWrite attempts before the job fails.");

    /**
     * Whether mutations of one row are applied in the order the sink subtask received them.
     * 'per-key' sends the batch before a mutation whose row it already holds, at one request per
     * mutation of a row written many times in a row; 'none' does not order them within a request.
     */
    public static final ConfigOption<OrderingMode> SINK_ORDERING_MODE =
            ConfigOptions.key("sink.ordering-mode")
                    .enumType(OrderingMode.class)
                    .noDefaultValue()
                    .withDescription(
                            "Whether mutations of one row are applied in the order the sink"
                                    + " subtask received them. 'per-key' sends the batch before a"
                                    + " mutation whose row it already holds, at one request per"
                                    + " mutation of a row written many times in a row; 'none' does"
                                    + " not order them within a request.");

    private SpannerConnectorOptions() {}
}
