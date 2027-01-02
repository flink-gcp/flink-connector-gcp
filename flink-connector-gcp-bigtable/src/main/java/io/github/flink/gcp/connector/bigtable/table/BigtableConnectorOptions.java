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

package io.github.flink.gcp.connector.bigtable.table;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.MemorySize;

import io.github.flink.gcp.connector.bigtable.sink.BigtableDeliveryGuarantee;
import io.github.flink.gcp.connector.bigtable.sink.CreateDisposition;
import io.github.flink.gcp.connector.bigtable.sink.OrderingMode;
import io.github.flink.gcp.connector.bigtable.sink.TimestampGranularity;
import io.github.flink.gcp.connector.bigtable.sink.conditional.EmptyBranchPolicy;
import io.github.flink.gcp.connector.bigtable.source.PartitionHandoff;

import java.time.Duration;
import java.util.List;

/**
 * The {@code WITH} options of the {@code bigtable} table connector.
 *
 * <p>Four rules this class follows, the first three shared with the sibling connectors' table
 * layers and the fourth this connector's own:
 *
 * <ol>
 *   <li><b>One option per builder setter.</b> The DataStream API is the source of truth; this layer
 *       only maps onto it, and {@code BigtableOptionParityTest} asserts the two sets match across
 *       every surface a DDL can reach.
 *   <li><b>Every option is declared without a default</b>, and the factory applies it with {@code
 *       getOptional(...).ifPresent(...)}, so "absent from the DDL" and "left at the connector's
 *       default" are the same state. Options the <em>table layer itself</em> owns have no connector
 *       default to copy: some define a Table API default, while {@link
 *       #SCAN_CHANGE_STREAM_CHANGELOG_MODE} is deliberately required so selecting either Change
 *       Streams interpretation stays explicit. The parity test records that separate partition
 *       rather than treating any of its options as builder setters. No default is restated in a
 *       description either — a builder's, a table-owned option's own {@code defaultValue()}, or the
 *       value absence selects: the reference and table docs pages carry a default with its
 *       derivation, and a test rejects the restatement phrases.
 *   <li><b>Byte-valued options are {@code MemorySize}</b>, converted to a {@code long} in the
 *       mapper that applies them, so the type never reaches the connector's public API.
 *   <li><b>A bounded row has no {@code format} option.</b> Its rowkey, family, and qualifier schema
 *       uses the HBase ecosystem's encodings. The selected-cell Change Streams mode is the narrow
 *       exception: one opaque cell contains a complete row and therefore takes {@link
 *       #VALUE_FORMAT}.
 * </ol>
 *
 * <p>An enum-valued option accepts the spelling its enum's {@code toString()} returns. Connector
 * enums override it when the DDL needs hyphenated lower case; otherwise they retain the constant's
 * spelling, as imported Flink lookup enums do. Flink matches enum options case-insensitively and
 * normalizes nothing else.
 */
@PublicEvolving
public final class BigtableConnectorOptions {
    /** Selects eager writes or checkpoint-owned row mutations protected by retained markers. */
    public static final ConfigOption<BigtableDeliveryGuarantee> SINK_DELIVERY_GUARANTEE =
            ConfigOptions.key("sink.delivery-guarantee")
                    .enumType(BigtableDeliveryGuarantee.class)
                    .noDefaultValue()
                    .withDescription(
                            "Selects eager writes or checkpoint-owned row mutations protected by retained markers.");

    /** The reserved raw column family without a GC rule that retains replay markers. */
    public static final ConfigOption<String> SINK_STAGED_MARKER_FAMILY =
            ConfigOptions.key("sink.staged.marker-family")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The reserved raw column family without a GC rule that retains replay markers.");

    /** The maximum number of entries staged by one writer between checkpoint preparations. */
    public static final ConfigOption<Integer> SINK_STAGED_MAX_ENTRIES =
            ConfigOptions.key("sink.staged.max-entries")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The maximum number of entries staged by one writer between checkpoint preparations.");

    /**
     * The maximum serialized request bytes plus 256 accounting bytes per entry staged by one
     * writer.
     */
    public static final ConfigOption<MemorySize> SINK_STAGED_MAX_BYTES =
            ConfigOptions.key("sink.staged.max-bytes")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "The maximum serialized request bytes plus 256 accounting bytes per entry staged by one writer.");

    // ------------------------------------------------------------------------
    //  Destination
    // ------------------------------------------------------------------------

    /**
     * The Google Cloud project owning the Bigtable instance. Given as a bare project id, not a
     * resource path.
     */
    public static final ConfigOption<String> PROJECT =
            ConfigOptions.key("project")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The Google Cloud project owning the Bigtable instance. Given as a"
                                    + " bare project id, not a resource path.");

    /** The Bigtable instance, as a bare instance id. */
    public static final ConfigOption<String> INSTANCE =
            ConfigOptions.key("instance")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The Bigtable instance, as a bare instance id.");

    /**
     * The table, as a bare table id. One table per SQL table: per-record routing has no SQL surface
     * and stays on the DataStream API. Required, except that a table read from a materialized view
     * sets 'materialized-view-id' instead.
     */
    public static final ConfigOption<String> TABLE =
            ConfigOptions.key("table")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The table, as a bare table id. One table per SQL table: per-record"
                                    + " routing has no SQL surface and stays on the DataStream"
                                    + " API. Required, except that a table read from a"
                                    + " materialized view sets 'materialized-view-id' instead.");

    /**
     * A continuous materialized view of the instance to read instead of 'table', as a bare view id.
     * Every scan and lookup then addresses the view, so its data requests need permissions on the
     * view alone. A view is read-only and is read as its cells are stored: the columns may be only
     * BOOLEAN, BIGINT, DOUBLE, character strings and binary strings, and an empty cell or one
     * holding 'null-string-literal' is a value, not a SQL NULL. Not valid with 'table', with
     * 'authorized-view-id', with 'scan.mode' = 'change-stream', or for a table that is written to.
     */
    public static final ConfigOption<String> MATERIALIZED_VIEW_ID =
            ConfigOptions.key("materialized-view-id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A continuous materialized view of the instance to read instead of"
                                    + " 'table', as a bare view id. Every scan and lookup then"
                                    + " addresses the view, so its data requests need permissions"
                                    + " on the view alone. A view is read-only and is read as its"
                                    + " cells are stored: the columns may be only BOOLEAN, BIGINT,"
                                    + " DOUBLE, character strings and binary strings, and an empty"
                                    + " cell or one holding 'null-string-literal' is a value, not a"
                                    + " SQL NULL. Not valid with 'table', with"
                                    + " 'authorized-view-id', with 'scan.mode' = 'change-stream',"
                                    + " or for a table that is written to.");

    /**
     * An authorized view of 'table' to read and write through, as a bare view id. Every scan,
     * lookup and write then addresses the view, so its data requests need permissions on the view
     * alone. Not valid with 'scan.mode' = 'change-stream', with 'sink.create-disposition' =
     * 'create-if-needed', with 'sink.write-mode' = 'aggregate', or with 'sink.delivery-guarantee' =
     * 'exactly-once'.
     */
    public static final ConfigOption<String> AUTHORIZED_VIEW_ID =
            ConfigOptions.key("authorized-view-id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "An authorized view of 'table' to read and write through, as a bare"
                                    + " view id. Every scan, lookup and write then addresses the"
                                    + " view, so its data requests need permissions on the view"
                                    + " alone. Not valid with 'scan.mode' = 'change-stream', with"
                                    + " 'sink.create-disposition' = 'create-if-needed', with"
                                    + " 'sink.write-mode' = 'aggregate', or with"
                                    + " 'sink.delivery-guarantee' = 'exactly-once'.");

    /**
     * A production endpoint for the Bigtable Data API, reached over TLS with the table's
     * credentials in place of the default endpoint: a regional endpoint such as
     * 'bigtable.us-central1.rep.googleapis.com', or a Private Service Connect endpoint. Written as
     * host, host:port, https://host or https://host:port, with 443 when no port is given. A Change
     * Streams source and a sink with 'sink.write-mode' 'upsert', 'keep-latest' or 'aggregate' also
     * require 'admin-endpoint'. Rejected beside 'emulator-endpoint'.
     */
    public static final ConfigOption<String> ENDPOINT =
            ConfigOptions.key("endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A production endpoint for the Bigtable Data API, reached over"
                                    + " TLS with the table's credentials in place of the default"
                                    + " endpoint: a regional endpoint such as"
                                    + " 'bigtable.us-central1.rep.googleapis.com', or a Private"
                                    + " Service Connect endpoint. Written as host, host:port,"
                                    + " https://host or https://host:port, with 443 when no port is"
                                    + " given. A Change Streams source and a sink with"
                                    + " 'sink.write-mode' 'upsert', 'keep-latest' or 'aggregate' also"
                                    + " require 'admin-endpoint'. Rejected beside"
                                    + " 'emulator-endpoint'.");

    /**
     * A production endpoint for the Bigtable Admin API, reached over TLS with the table's
     * credentials in place of the default endpoint: a Private Service Connect endpoint, or
     * 'bigtableadmin.googleapis.com' beside a regional 'endpoint', since the Admin API has no
     * regional endpoint. Written in the forms 'endpoint' takes. Required with 'endpoint' by a
     * Change Streams source, which checks its application profile and reads the stream's retention,
     * and by a sink with 'sink.write-mode' 'upsert', 'keep-latest' or 'aggregate', which may create
     * or check its table. Other reads and writes open no Admin API client and accept it beside
     * 'endpoint' without effect. Rejected without 'endpoint', and beside 'emulator-endpoint'.
     */
    public static final ConfigOption<String> ADMIN_ENDPOINT =
            ConfigOptions.key("admin-endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A production endpoint for the Bigtable Admin API, reached over"
                                    + " TLS with the table's credentials in place of the default"
                                    + " endpoint: a Private Service Connect endpoint, or"
                                    + " 'bigtableadmin.googleapis.com' beside a regional 'endpoint',"
                                    + " since the Admin API has no regional endpoint. Written in the"
                                    + " forms 'endpoint' takes. Required with 'endpoint' by a Change"
                                    + " Streams source, which checks its application profile and"
                                    + " reads the stream's retention, and by a sink with"
                                    + " 'sink.write-mode' 'upsert', 'keep-latest' or 'aggregate',"
                                    + " which may create or check its table. Other reads and writes"
                                    + " open no Admin API client and accept it beside 'endpoint'"
                                    + " without effect. Rejected without 'endpoint', and beside"
                                    + " 'emulator-endpoint'.");

    /**
     * A Bigtable emulator's endpoint as 'host:port'. Connects over plaintext without credentials,
     * so it is for testing only.
     */
    public static final ConfigOption<String> EMULATOR_ENDPOINT =
            ConfigOptions.key("emulator-endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A Bigtable emulator's endpoint as 'host:port'. Connects over"
                                    + " plaintext without credentials, so it is for testing"
                                    + " only.");

    /**
     * A service-account JSON key-file path read by each Bigtable runtime component that opens a
     * client. Cannot be combined with emulator-endpoint.
     */
    public static final ConfigOption<String> SERVICE_ACCOUNT_KEY_FILE =
            ConfigOptions.key("service-account-key-file")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A service-account JSON key-file path read by each Bigtable runtime"
                                    + " component that opens a client. Cannot be combined with"
                                    + " emulator-endpoint.");

    /**
     * Whether the Bigtable client's own metrics, per RPC method, are exported through Flink's
     * metric system as rpcMethod.METHOD.* series of the component that owns the client: the writer
     * or committer, the scan and Change Streams readers and enumerators, and a NONE or PARTIAL
     * lookup. A FULL lookup cache exports nothing to Flink, which gives its loader no metric group.
     */
    public static final ConfigOption<Boolean> CLIENT_METRICS_EXPORT_TO_FLINK =
            ConfigOptions.key("client-metrics.export-to-flink")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the Bigtable client's own metrics, per RPC method, are"
                                    + " exported through Flink's metric system as"
                                    + " rpcMethod.METHOD.* series of the component that owns the"
                                    + " client: the writer or committer, the scan and Change"
                                    + " Streams readers and enumerators, and a NONE or PARTIAL"
                                    + " lookup. A FULL lookup cache exports nothing to Flink,"
                                    + " which gives its loader no metric group.");

    /**
     * Whether the Bigtable client keeps exporting its built-in client-side metrics to Cloud
     * Monitoring. Turning it off also removes the exporter's platform detection when a client
     * closes. Applies to every client the table's source, sink and lookups build, except the source
     * enumerators' clients, which never export.
     */
    public static final ConfigOption<Boolean> CLIENT_METRICS_EXPORT_TO_CLOUD_MONITORING =
            ConfigOptions.key("client-metrics.export-to-cloud-monitoring")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the Bigtable client keeps exporting its built-in client-side"
                                    + " metrics to Cloud Monitoring. Turning it off also removes"
                                    + " the exporter's platform detection when a client closes."
                                    + " Applies to every client the table's source, sink and"
                                    + " lookups build, except the source enumerators' clients,"
                                    + " which never export.");

    /**
     * Whether the Bigtable data client records OpenTelemetry spans for the calls the scan and
     * Change Streams readers, a lookup, and the sink's writers or committers make, into the global
     * OpenTelemetry instance of each TaskManager, such as an OpenTelemetry Java agent's. Calls made
     * on the JobManager and through the Admin API are not traced. Not available in the
     * flink-sql-connector-gcp-bigtable jar.
     */
    public static final ConfigOption<Boolean> OPENTELEMETRY_TRACING_ENABLED =
            ConfigOptions.key("opentelemetry-tracing.enabled")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the Bigtable data client records OpenTelemetry spans for the"
                                    + " calls the scan and Change Streams readers, a lookup, and"
                                    + " the sink's writers or committers make, into the global"
                                    + " OpenTelemetry instance of each TaskManager, such as an"
                                    + " OpenTelemetry Java agent's. Calls made on the JobManager"
                                    + " and through the Admin API are not traced. Not available in"
                                    + " the flink-sql-connector-gcp-bigtable jar.");

    // ------------------------------------------------------------------------
    //  Cell encoding
    // ------------------------------------------------------------------------

    /**
     * The cell value that stands for a null in a character-string column. Every other type writes a
     * null as an empty cell, which a string cannot use because an empty string is a legitimate
     * value. This option and its default are the HBase connector's, so a table written by either is
     * readable by the other.
     */
    public static final ConfigOption<String> NULL_STRING_LITERAL =
            ConfigOptions.key("null-string-literal")
                    .stringType()
                    .defaultValue("null")
                    .withDescription(
                            "The cell value that stands for a null in a character-string column."
                                    + " Every other type writes a null as an empty cell, which a"
                                    + " string cannot use because an empty string is a legitimate"
                                    + " value. This option and its default are the HBase"
                                    + " connector's, so a table written by either is readable by"
                                    + " the other.");

    /**
     * What a read does with a fixed-width cell or row key longer than the declared type's layout —
     * the integral, floating-point, temporal and interval types. IGNORE decodes the declared width
     * and discards the rest, which is HBase's rule; REJECT fails the read instead, so a value
     * written under a different encoding cannot silently decode as its prefix. A BOOLEAN value of
     * any size but one byte fails under either setting, which is also HBase's rule; a nullable
     * column's empty cell stays a SQL NULL ahead of any decoder. Governs every decode path — scans,
     * lookups and the selected-cell primary key — and is refused in the envelope Change Streams
     * mode, which decodes no cell.
     */
    public static final ConfigOption<TrailingBytes> DECODE_TRAILING_BYTES =
            ConfigOptions.key("decode.trailing-bytes")
                    .enumType(TrailingBytes.class)
                    .defaultValue(TrailingBytes.IGNORE)
                    .withDescription(
                            "What a read does with a fixed-width cell or row key longer than the"
                                    + " declared type's layout — the integral, floating-point,"
                                    + " temporal and interval types. IGNORE decodes the declared"
                                    + " width and discards the rest, which is HBase's rule;"
                                    + " REJECT fails the read instead, so a value written"
                                    + " under a different encoding cannot silently decode as its"
                                    + " prefix. A BOOLEAN value of any size but one byte fails"
                                    + " under either setting, which is also HBase's rule; a"
                                    + " nullable column's empty cell stays a SQL NULL ahead of"
                                    + " any decoder. Governs every decode"
                                    + " path — scans, lookups and the selected-cell primary key —"
                                    + " and is refused in the envelope Change Streams mode, which"
                                    + " decodes no cell.");

    // ------------------------------------------------------------------------
    //  Scan
    // ------------------------------------------------------------------------

    /**
     * Whether the source reads the current table through a bounded scan or reads mutations through
     * Bigtable Change Streams.
     */
    public static final ConfigOption<ScanMode> SCAN_MODE =
            ConfigOptions.key("scan.mode")
                    .enumType(ScanMode.class)
                    .defaultValue(ScanMode.BOUNDED)
                    .withDescription(
                            "Whether the source reads the current table through a bounded scan or"
                                    + " reads mutations through Bigtable Change Streams.");

    /**
     * The app profile the scan reads under. Separate from 'sink.app-profile-id' because a Data
     * Boost profile reads and cannot write, so one table legitimately scans and writes under
     * different profiles.
     */
    public static final ConfigOption<String> SCAN_APP_PROFILE_ID =
            ConfigOptions.key("scan.app-profile-id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The app profile the scan reads under. Separate from"
                                    + " 'sink.app-profile-id' because a Data Boost profile reads"
                                    + " and cannot write, so one table legitimately scans and"
                                    + " writes under different profiles.");

    /**
     * The maximum number of input rows one fetch hands to Flink's element queue. Applies only to
     * bounded scans.
     */
    public static final ConfigOption<Integer> SCAN_MAX_ROWS_PER_FETCH =
            ConfigOptions.key("scan.max-rows-per-fetch")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The maximum number of input rows one fetch hands to Flink's element"
                                    + " queue. Applies only to bounded scans.");

    /**
     * The target maximum estimated bytes one fetch hands to Flink's element queue. The estimate
     * covers decoded row keys, cell values, and cell metadata. A single row larger than the target
     * is handed over alone. Applies only to bounded scans.
     */
    public static final ConfigOption<MemorySize> SCAN_MAX_BYTES_PER_FETCH =
            ConfigOptions.key("scan.max-bytes-per-fetch")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "The target maximum estimated bytes one fetch hands to Flink's"
                                    + " element queue. The estimate covers decoded row"
                                    + " keys, cell values, and cell metadata. A single row"
                                    + " larger than the target is handed over alone."
                                    + " Applies only to bounded scans.");

    /**
     * How scan row-key prefixes and range bounds are represented. UTF8 preserves the original text
     * behavior. BASE64 accepts only canonical padded RFC 4648 standard Base64 and decodes it to the
     * exact row-key bytes.
     */
    public static final ConfigOption<RowKeyEncoding> SCAN_ROW_KEY_ENCODING =
            ConfigOptions.key("scan.row-key-encoding")
                    .enumType(RowKeyEncoding.class)
                    .defaultValue(RowKeyEncoding.UTF8)
                    .withDescription(
                            "How scan row-key prefixes and range bounds are represented. UTF8"
                                    + " preserves the original text behavior. BASE64 accepts only"
                                    + " canonical padded RFC 4648 standard Base64 and decodes it"
                                    + " to the exact row-key bytes.");

    /**
     * Scan only the rows whose key starts with one of these prefixes. Repeatable — the list
     * separator is ';' — and additive with every configured range: overlapping selections are
     * merged, so no row is read twice. 'scan.row-key-encoding' controls whether each element is
     * UTF-8 text or Base64.
     */
    public static final ConfigOption<List<String>> SCAN_ROW_PREFIX =
            ConfigOptions.key("scan.row-prefix")
                    .stringType()
                    .asList()
                    .noDefaultValue()
                    .withDescription(
                            "Scan only the rows whose key starts with one of these prefixes."
                                    + " Repeatable — the list separator is ';' — and additive with"
                                    + " every configured range: overlapping selections are merged, so"
                                    + " no row is read twice. 'scan.row-key-encoding' controls"
                                    + " whether each element is UTF-8 text or Base64.");

    /**
     * Scan from this row key, inclusive. 'scan.row-key-encoding' controls whether it is UTF-8 text
     * or Base64. May be given without 'scan.row-range.end-open', which leaves the range open above.
     * Additional ranges use 'scan.row-ranges'.
     */
    public static final ConfigOption<String> SCAN_ROW_RANGE_START_CLOSED =
            ConfigOptions.key("scan.row-range.start-closed")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Scan from this row key, inclusive. 'scan.row-key-encoding' controls"
                                    + " whether it is UTF-8 text or Base64. May be given without"
                                    + " 'scan.row-range.end-open', which leaves the range open"
                                    + " above. Additional ranges use 'scan.row-ranges'.");

    /**
     * Scan up to this row key, exclusive. 'scan.row-key-encoding' controls whether it is UTF-8 text
     * or Base64. May be given without 'scan.row-range.start-closed', which leaves the range open
     * below.
     */
    public static final ConfigOption<String> SCAN_ROW_RANGE_END_OPEN =
            ConfigOptions.key("scan.row-range.end-open")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Scan up to this row key, exclusive. 'scan.row-key-encoding' controls"
                                    + " whether it is UTF-8 text or Base64. May be given without"
                                    + " 'scan.row-range.start-closed', which leaves the range open"
                                    + " below.");

    /**
     * A semicolon-separated union of closed-start, open-end row-key ranges, for example
     * '[a,m);[q,)'. Either endpoint may be omitted, but not both. Backslash escapes '\', ';', ',',
     * '[', ']', '(' and ')' inside an endpoint. The ranges are additive with 'scan.row-prefix' and
     * 'scan.row-range.*', and 'scan.row-key-encoding' controls how each endpoint is decoded.
     */
    public static final ConfigOption<String> SCAN_ROW_RANGES =
            ConfigOptions.key("scan.row-ranges")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A semicolon-separated union of closed-start, open-end row-key"
                                    + " ranges, for example '[a,m);[q,)'. Either endpoint may be"
                                    + " omitted, but not both. Backslash escapes '\\', ';', ',',"
                                    + " '[', ']', '(' and ')' inside an endpoint. The ranges are"
                                    + " additive with 'scan.row-prefix' and 'scan.row-range.*',"
                                    + " and 'scan.row-key-encoding' controls how each endpoint is"
                                    + " decoded.");

    /**
     * The physical changelog representation for Change Streams. 'envelope' emits one insert-only
     * generic mutation envelope per Bigtable mutation. 'selected-cell' decodes a complete logical
     * row from one configured cell and emits keyed upserts and deletes. 'debezium' emits
     * insert-only Debezium-compatible records built from the input
     * 'scan.change-stream.debezium.input-mode' selects.
     */
    public static final ConfigOption<ChangeStreamChangelogMode> SCAN_CHANGE_STREAM_CHANGELOG_MODE =
            ConfigOptions.key("scan.change-stream.changelog-mode")
                    .enumType(ChangeStreamChangelogMode.class)
                    .noDefaultValue()
                    .withDescription(
                            "The physical changelog representation for Change Streams."
                                    + " 'envelope' emits one insert-only generic mutation"
                                    + " envelope per Bigtable mutation. 'selected-cell' decodes a"
                                    + " complete logical row from one configured cell and emits"
                                    + " keyed upserts and deletes. 'debezium' emits insert-only"
                                    + " Debezium-compatible records built from the input"
                                    + " 'scan.change-stream.debezium.input-mode' selects.");

    /**
     * What the Debezium-compatible records of 'scan.change-stream.changelog-mode' = 'debezium' are
     * built from. 'envelope' wraps every mutation's generic envelope as a create record.
     * 'selected-cell' turns the selected-cell producer protocol's replacements and deletes into
     * update and delete records. Required in that mode and refused in every other.
     */
    public static final ConfigOption<ChangeStreamDebeziumInputMode>
            SCAN_CHANGE_STREAM_DEBEZIUM_INPUT_MODE =
                    ConfigOptions.key("scan.change-stream.debezium.input-mode")
                            .enumType(ChangeStreamDebeziumInputMode.class)
                            .noDefaultValue()
                            .withDescription(
                                    "What the Debezium-compatible records of"
                                            + " 'scan.change-stream.changelog-mode' = 'debezium'"
                                            + " are built from. 'envelope' wraps every mutation's"
                                            + " generic envelope as a create record."
                                            + " 'selected-cell' turns the selected-cell producer"
                                            + " protocol's replacements and deletes into update"
                                            + " and delete records. Required in that mode and"
                                            + " refused in every other.");

    /**
     * The prefix of the top-level column that copies the row-key field of the images under
     * 'scan.change-stream.debezium.input-mode' = 'selected-cell': the prefix followed by an image
     * field's name declares that field as the one that receives the row key. Refused for the
     * 'envelope' input, which takes no key copy, and in every mode but 'debezium'.
     */
    public static final ConfigOption<String> SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX =
            ConfigOptions.key("scan.change-stream.debezium.key-prefix")
                    .stringType()
                    .defaultValue("key_")
                    .withDescription(
                            "The prefix of the top-level column that copies the row-key field of"
                                    + " the images under 'scan.change-stream.debezium.input-mode'"
                                    + " = 'selected-cell': the prefix followed by an image field's"
                                    + " name declares that field as the one that receives the row"
                                    + " key. Refused for the 'envelope' input, which takes no key"
                                    + " copy, and in every mode but 'debezium'.");

    /** The column family holding the selected-cell mode's complete serialized logical row. */
    public static final ConfigOption<String> SCAN_CHANGE_STREAM_SELECTED_CELL_FAMILY =
            ConfigOptions.key("scan.change-stream.selected-cell.family")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The column family holding the selected-cell mode's complete"
                                    + " serialized logical row.");

    /**
     * The selected cell's qualifier as canonical padded RFC 4648 standard Base64. An empty decoded
     * qualifier is valid.
     */
    public static final ConfigOption<String> SCAN_CHANGE_STREAM_SELECTED_CELL_QUALIFIER_BASE64 =
            ConfigOptions.key("scan.change-stream.selected-cell.qualifier-base64")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The selected cell's qualifier as canonical padded RFC 4648 standard"
                                    + " Base64. An empty decoded qualifier is valid.");

    /**
     * The only source cluster allowed to mutate the selected cell. A matching record is required so
     * cross-cluster conflicts cannot reorder the keyed changelog. Only user mutations are compared:
     * a garbage-collection mutation has no source cluster and is not compared.
     */
    public static final ConfigOption<String> SCAN_CHANGE_STREAM_SELECTED_CELL_SOURCE_CLUSTER_ID =
            ConfigOptions.key("scan.change-stream.selected-cell.source-cluster-id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The only source cluster allowed to mutate the selected cell. A"
                                    + " matching record is required so cross-cluster conflicts"
                                    + " cannot reorder the keyed changelog. Only user mutations"
                                    + " are compared: a garbage-collection mutation has no"
                                    + " source cluster and is not compared.");

    /**
     * What a garbage-collection mutation that deletes the selected column or family emits. IGNORE
     * emits nothing, so a row whose selected cell garbage collection removed stays downstream until
     * a later write or delete of its key. DELETE emits a delete for every such collection,
     * including one that removes an older version below a version that stays, which deletes
     * downstream a row the table still holds.
     */
    public static final ConfigOption<SelectedCellGarbageCollection>
            SCAN_CHANGE_STREAM_SELECTED_CELL_GARBAGE_COLLECTION =
                    ConfigOptions.key("scan.change-stream.selected-cell.garbage-collection")
                            .enumType(SelectedCellGarbageCollection.class)
                            .defaultValue(SelectedCellGarbageCollection.IGNORE)
                            .withDescription(
                                    "What a garbage-collection mutation that deletes the selected"
                                            + " column or family emits. IGNORE emits nothing, so a"
                                            + " row whose selected cell garbage collection removed"
                                            + " stays downstream"
                                            + " until a later write or delete of its key. DELETE"
                                            + " emits a delete for every such collection,"
                                            + " including one that removes an older version below"
                                            + " a version that stays, which deletes downstream a"
                                            + " row the table still holds.");

    /**
     * The physical TIMESTAMP_LTZ(9) column the selected-cell source fills with the mutation's
     * commit timestamp on every row it emits, a key-only delete included. The format does not
     * decode this column.
     */
    public static final ConfigOption<String> SCAN_CHANGE_STREAM_COMMIT_TIMESTAMP_COLUMN =
            ConfigOptions.key("scan.change-stream.commit-timestamp-column")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The physical TIMESTAMP_LTZ(9) column the selected-cell source fills"
                                    + " with the mutation's commit timestamp on every row it"
                                    + " emits, a key-only delete included. The format does not"
                                    + " decode this column.");

    /**
     * The physical INT column the selected-cell source fills with the mutation's tie breaker on
     * every row it emits, a key-only delete included. The format does not decode this column.
     */
    public static final ConfigOption<String> SCAN_CHANGE_STREAM_TIE_BREAKER_COLUMN =
            ConfigOptions.key("scan.change-stream.tie-breaker-column")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The physical INT column the selected-cell source fills with the"
                                    + " mutation's tie breaker on every row it emits, a key-only"
                                    + " delete included. The format does not decode this"
                                    + " column.");

    /**
     * The Flink decoding format for the selected cell's complete logical row. In selected-cell
     * mode, the mutation row key supplies the declared primary key, so the format decodes every
     * other physical column except the commit-timestamp and tie-breaker columns. Under the Debezium
     * selected-cell input, the row key fills the row-key image field, and the format decodes the
     * other image fields.
     */
    public static final ConfigOption<String> VALUE_FORMAT =
            ConfigOptions.key("value.format")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The Flink decoding format for the selected cell's complete logical"
                                    + " row. In selected-cell mode, the mutation row key supplies"
                                    + " the declared primary key, so the format decodes every"
                                    + " other physical column except the commit-timestamp and"
                                    + " tie-breaker columns. Under the Debezium selected-cell"
                                    + " input, the row key fills the row-key image field, and the"
                                    + " format decodes the other image fields.");

    /** Where a fresh Change Streams source starts. */
    public static final ConfigOption<ChangeStreamStartMode> SCAN_STARTUP_MODE =
            ConfigOptions.key("scan.startup.mode")
                    .enumType(ChangeStreamStartMode.class)
                    .noDefaultValue()
                    .withDescription("Where a fresh Change Streams source starts.");

    /** The epoch-millisecond instant used by scan.startup.mode = timestamp. */
    public static final ConfigOption<Long> SCAN_STARTUP_TIMESTAMP_MILLIS =
            ConfigOptions.key("scan.startup.timestamp-millis")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "The epoch-millisecond instant used by scan.startup.mode = timestamp.");

    /**
     * An explicit start position used only when a restored Change Streams continuation has expired.
     * Unset fails the restore.
     */
    public static final ConfigOption<ChangeStreamStartMode> SCAN_RESUME_FALLBACK_MODE =
            ConfigOptions.key("scan.resume-fallback.mode")
                    .enumType(ChangeStreamStartMode.class)
                    .noDefaultValue()
                    .withDescription(
                            "An explicit start position used only when a restored Change Streams"
                                    + " continuation has expired. Unset fails the restore.");

    /** The epoch-millisecond instant used by scan.resume-fallback.mode = timestamp. */
    public static final ConfigOption<Long> SCAN_RESUME_FALLBACK_TIMESTAMP_MILLIS =
            ConfigOptions.key("scan.resume-fallback.timestamp-millis")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "The epoch-millisecond instant used by scan.resume-fallback.mode ="
                                    + " timestamp.");

    /**
     * When a change-stream partition's successors start after it closes: after-checkpoint waits for
     * a checkpoint taken after the close, which keeps one row key's changes in commit order across
     * a partition split or merge, while immediate starts them at once.
     */
    public static final ConfigOption<PartitionHandoff> SCAN_CHANGE_STREAM_PARTITION_HANDOFF =
            ConfigOptions.key("scan.change-stream.partition-handoff")
                    .enumType(PartitionHandoff.class)
                    .noDefaultValue()
                    .withDescription(
                            "When a change-stream partition's successors start after it closes:"
                                    + " after-checkpoint waits for a checkpoint taken after the close,"
                                    + " which keeps one row key's changes in commit order across a"
                                    + " partition split or merge, while immediate starts them at"
                                    + " once.");

    /**
     * How long a closed change-stream partition, or a successor held for one, waits for a completed
     * checkpoint: once one has waited this long with none completed, the source logs a warning,
     * every close is final at once and its successors start at once, so a region failover does not
     * read it again, until a checkpoint completes. Zero waits until one completes.
     */
    public static final ConfigOption<Duration> SCAN_FIRST_CHECKPOINT_TIMEOUT =
            ConfigOptions.key("scan.first-checkpoint-timeout")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "How long a closed change-stream partition, or a successor held for"
                                    + " one, waits for a completed checkpoint: once one has waited this"
                                    + " long with none completed, the source logs a warning, every close"
                                    + " is final at once and its successors start at once, so a region"
                                    + " failover does not read it again, until a checkpoint completes."
                                    + " Zero waits until one completes.");

    /**
     * Stop a Change Streams source after this epoch-millisecond instant. Requires scan.mode =
     * change-stream; scan.mode = bounded instead selects a finite scan of the current table.
     */
    public static final ConfigOption<Long> SCAN_BOUNDED_TIMESTAMP_MILLIS =
            ConfigOptions.key("scan.bounded.timestamp-millis")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "Stop a Change Streams source after this epoch-millisecond instant."
                                    + " Requires scan.mode = change-stream; scan.mode = bounded"
                                    + " instead selects a finite scan of the current table.");

    /** The maximum open Change Streams partition reads in each source subtask. */
    public static final ConfigOption<Integer> SCAN_MAX_CONCURRENT_STREAMS_PER_SUBTASK =
            ConfigOptions.key("scan.max-concurrent-streams-per-subtask")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The maximum open Change Streams partition reads in each source"
                                    + " subtask.");

    // ------------------------------------------------------------------------
    //  Lookup
    // ------------------------------------------------------------------------

    /**
     * Whether point lookups use Bigtable's asynchronous read API. Full caching is scan-backed and
     * therefore supports synchronous lookup only.
     */
    public static final ConfigOption<Boolean> LOOKUP_ASYNC =
            ConfigOptions.key("lookup.async")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether point lookups use Bigtable's asynchronous read API. Full"
                                    + " caching is scan-backed and therefore supports synchronous"
                                    + " lookup only.");

    // ------------------------------------------------------------------------
    //  Sink
    // ------------------------------------------------------------------------

    /** Maps each aggregate column family to int64-sum, int64-min, int64-max or int64-hll. */
    public static final ConfigOption<java.util.Map<String, String>>
            SINK_AGGREGATE_COLUMN_FAMILY_TYPES =
                    ConfigOptions.key("sink.aggregate.column-family-types")
                            .mapType()
                            .noDefaultValue()
                            .withDescription(
                                    "Maps each aggregate column family to int64-sum, int64-min, int64-max or int64-hll.");

    /**
     * The destination-side write operation: 'upsert', atomic whole-row 'insert-if-absent', atomic
     * replacement of written cells with 'keep-latest', 'append', 'increment', DDL-defined
     * conditional commands with 'conditional', or integer contributions with 'aggregate'.
     */
    public static final ConfigOption<WriteMode> SINK_WRITE_MODE =
            ConfigOptions.key("sink.write-mode")
                    .enumType(WriteMode.class)
                    .defaultValue(WriteMode.UPSERT)
                    .withDescription(
                            "The destination-side write operation: 'upsert', atomic whole-row 'insert-if-absent', atomic replacement of written cells with 'keep-latest', 'append', 'increment', DDL-defined conditional commands with 'conditional', or integer contributions with 'aggregate'.");

    /**
     * The policy when a successful conditional request selects an empty mutation branch: 'ignore'
     * or 'fail'.
     */
    public static final ConfigOption<EmptyBranchPolicy> SINK_CONDITIONAL_EMPTY_BRANCH_POLICY =
            ConfigOptions.key("sink.conditional.empty-branch-policy")
                    .enumType(EmptyBranchPolicy.class)
                    .noDefaultValue()
                    .withDescription(
                            "The policy when a successful conditional request selects an empty mutation branch: 'ignore' or 'fail'.");

    /** The top-level physical input column encoding the conditional request row key. */
    public static final ConfigOption<String> SINK_CONDITIONAL_ROW_KEY_COLUMN =
            ConfigOptions.key("sink.conditional.row-key-column")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The top-level physical input column encoding the conditional request row key.");

    /** The conditional predicate: row-exists, cell-exists or latest-cell-value-equals. */
    public static final ConfigOption<String> SINK_CONDITIONAL_PREDICATE =
            ConfigOptions.key("sink.conditional.predicate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The conditional predicate: row-exists, cell-exists or latest-cell-value-equals.");

    /** The fixed column family selected by the conditional predicate. */
    public static final ConfigOption<String> SINK_CONDITIONAL_PREDICATE_FAMILY =
            ConfigOptions.key("sink.conditional.predicate.family")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The fixed column family selected by the conditional predicate.");

    /** The UTF-8 column qualifier selected by the conditional predicate. */
    public static final ConfigOption<String> SINK_CONDITIONAL_PREDICATE_QUALIFIER =
            ConfigOptions.key("sink.conditional.predicate.qualifier")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The UTF-8 column qualifier selected by the conditional predicate.");

    /** The canonical padded Base64 column qualifier selected by the conditional predicate. */
    public static final ConfigOption<String> SINK_CONDITIONAL_PREDICATE_QUALIFIER_BASE64 =
            ConfigOptions.key("sink.conditional.predicate.qualifier-base64")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The canonical padded Base64 column qualifier selected by the conditional predicate.");

    /** The top-level physical input column encoding the predicate comparison value. */
    public static final ConfigOption<String> SINK_CONDITIONAL_PREDICATE_VALUE_COLUMN =
            ConfigOptions.key("sink.conditional.predicate.value-column")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The top-level physical input column encoding the predicate comparison value.");

    /** The UTF-8 literal bytes used as the predicate comparison value. */
    public static final ConfigOption<String> SINK_CONDITIONAL_PREDICATE_VALUE_UTF8 =
            ConfigOptions.key("sink.conditional.predicate.value-utf8")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The UTF-8 literal bytes used as the predicate comparison value.");

    /** The canonical padded Base64 literal bytes used as the predicate comparison value. */
    public static final ConfigOption<String> SINK_CONDITIONAL_PREDICATE_VALUE_BASE64 =
            ConfigOptions.key("sink.conditional.predicate.value-base64")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The canonical padded Base64 literal bytes used as the predicate comparison value.");

    /** The signed int64 literal encoded as eight big-endian bytes for predicate comparison. */
    public static final ConfigOption<String> SINK_CONDITIONAL_PREDICATE_VALUE_INT64 =
            ConfigOptions.key("sink.conditional.predicate.value-int64")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The signed int64 literal encoded as eight big-endian bytes for predicate comparison.");

    /**
     * Ordered mutations when the predicate matches, using expanded keys such as
     * sink.conditional.then.0.operation.
     */
    public static final ConfigOption<java.util.Map<String, String>> SINK_CONDITIONAL_THEN =
            ConfigOptions.key("sink.conditional.then")
                    .mapType()
                    .noDefaultValue()
                    .withDescription(
                            "Ordered mutations when the predicate matches, using expanded keys such as sink.conditional.then.0.operation.");

    /**
     * Ordered mutations when the predicate misses, using expanded keys such as
     * sink.conditional.otherwise.0.operation.
     */
    public static final ConfigOption<java.util.Map<String, String>> SINK_CONDITIONAL_OTHERWISE =
            ConfigOptions.key("sink.conditional.otherwise")
                    .mapType()
                    .noDefaultValue()
                    .withDescription(
                            "Ordered mutations when the predicate misses, using expanded keys such as sink.conditional.otherwise.0.operation.");

    /** The deadline for a single conditional or read-modify-write RPC, with no retry. */
    public static final ConfigOption<Duration> SINK_REQUEST_TIMEOUT =
            ConfigOptions.key("sink.request-timeout")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The deadline for a single conditional or read-modify-write RPC, with no retry.");

    /**
     * The maximum number of conditional or read-modify-write requests in flight per writer subtask.
     */
    public static final ConfigOption<Integer> SINK_IN_FLIGHT_MAX_REQUESTS =
            ConfigOptions.key("sink.in-flight.max-requests")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The maximum number of conditional or read-modify-write requests in flight per writer subtask.");

    /**
     * The app profile the writes are attributed to. Named for the sink rather than shared, because
     * a Data Boost profile reads and cannot write, so one table legitimately scans and writes under
     * different profiles.
     */
    public static final ConfigOption<String> SINK_APP_PROFILE_ID =
            ConfigOptions.key("sink.app-profile-id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The app profile the writes are attributed to. Named for the"
                                    + " sink rather than shared, because a Data Boost profile"
                                    + " reads and cannot write, so one table legitimately scans"
                                    + " and writes under different profiles.");

    /**
     * Whether a missing table is created with the column families the DDL declares, or the write
     * fails. Creating requires at least one 'sink.table-create.gc-rule.*' key.
     */
    public static final ConfigOption<CreateDisposition> SINK_CREATE_DISPOSITION =
            ConfigOptions.key("sink.create-disposition")
                    .enumType(CreateDisposition.class)
                    .noDefaultValue()
                    .withDescription(
                            "Whether a missing table is created with the column families the DDL"
                                    + " declares, or the write fails. Creating requires at least"
                                    + " one 'sink.table-create.gc-rule.*' key.");

    /**
     * What changelog mode the sink advertises when the requested input contains inserts alone.
     * 'upsert' exposes Flink conflict strategies. 'insert-only' keeps a plain INSERT portable when
     * an ON CONFLICT clause is unavailable, but disables that clause for the statement.
     */
    public static final ConfigOption<InsertOnlyInputMode> SINK_INSERT_ONLY_INPUT_MODE =
            ConfigOptions.key("sink.insert-only-input-mode")
                    .enumType(InsertOnlyInputMode.class)
                    .defaultValue(InsertOnlyInputMode.UPSERT)
                    .withDescription(
                            "What changelog mode the sink advertises when the requested input"
                                    + " contains inserts alone. 'upsert' exposes Flink conflict"
                                    + " strategies. 'insert-only' keeps a plain"
                                    + " INSERT portable when an ON CONFLICT clause is unavailable,"
                                    + " but disables that clause for the statement.");

    /**
     * Whether a writable 'timestamp' metadata value loses its sub-millisecond part before being
     * sent. The connector never changes an explicit timestamp without an opt-in, and a table with
     * millisecond granularity, the default, rejects a value with a sub-millisecond part.
     */
    public static final ConfigOption<Boolean> SINK_CELL_TIMESTAMP_TRUNCATE_TO_MILLIS =
            ConfigOptions.key("sink.cell-timestamp.truncate-to-millis")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether a writable 'timestamp' metadata value loses its"
                                    + " sub-millisecond part before being sent. The connector"
                                    + " never changes an explicit timestamp without an opt-in,"
                                    + " and a table with millisecond granularity, the default,"
                                    + " rejects a value with a sub-millisecond part.");

    /**
     * What a write does with the qualifiers of a MAP column family that the written map does not
     * contain. 'merge' writes each entry as a cell and leaves every other qualifier as it is.
     * 'replace' deletes the family and writes the entries in the same row mutation, so the family
     * reads back as the written map. Applies to upsert and keep-latest writes of a table that
     * declares a MAP column family.
     */
    public static final ConfigOption<MapFamilyUpdateMode> SINK_MAP_FAMILY_UPDATE_MODE =
            ConfigOptions.key("sink.map-family.update-mode")
                    .enumType(MapFamilyUpdateMode.class)
                    .defaultValue(MapFamilyUpdateMode.MERGE)
                    .withDescription(
                            "What a write does with the qualifiers of a MAP column family that"
                                    + " the written map does not contain. 'merge' writes each entry"
                                    + " as a cell and leaves every other qualifier as it is."
                                    + " 'replace' deletes the family and writes the entries in the"
                                    + " same row mutation, so the family reads back as the written"
                                    + " map. Applies to upsert and keep-latest writes of a table"
                                    + " that declares a MAP column family.");

    /**
     * The garbage-collection rule a created column family takes: keep at most this many versions of
     * a cell. Applied to every family the DDL declares, and combined with
     * 'sink.table-create.gc-rule.max-age' as a union when both are set. A rule tree of the shape
     * the DataStream API's GcRule can express has no flat DDL form; a family needing one is created
     * out of band.
     */
    public static final ConfigOption<Integer> SINK_TABLE_CREATE_GC_RULE_MAX_VERSIONS =
            ConfigOptions.key("sink.table-create.gc-rule.max-versions")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The garbage-collection rule a created column family takes: keep at"
                                    + " most this many versions of a cell. Applied to every family"
                                    + " the DDL declares, and combined with"
                                    + " 'sink.table-create.gc-rule.max-age' as a union when both"
                                    + " are set. A rule tree of the shape the DataStream API's"
                                    + " GcRule can express has no flat DDL form; a family needing"
                                    + " one is created out of band.");

    /**
     * The garbage-collection rule a created column family takes: drop a cell older than this.
     * Applied to every family the DDL declares, and combined with
     * 'sink.table-create.gc-rule.max-versions' as a union when both are set.
     */
    public static final ConfigOption<Duration> SINK_TABLE_CREATE_GC_RULE_MAX_AGE =
            ConfigOptions.key("sink.table-create.gc-rule.max-age")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The garbage-collection rule a created column family takes: drop a"
                                    + " cell older than this. Applied to every family the DDL"
                                    + " declares, and combined with"
                                    + " 'sink.table-create.gc-rule.max-versions' as a union when"
                                    + " both are set.");

    /**
     * The cell-timestamp granularity a created table takes: 'millis' or 'micros'. Bigtable fixes it
     * when the table is created, so an existing table keeps its own. 'micros' needs an Enterprise
     * Plus instance, and such a table cannot back a continuous materialized view or a logical view.
     * The sink's writer-clock timestamps are stored at the table's granularity either way.
     */
    public static final ConfigOption<TimestampGranularity> SINK_TABLE_CREATE_TIMESTAMP_GRANULARITY =
            ConfigOptions.key("sink.table-create.timestamp-granularity")
                    .enumType(TimestampGranularity.class)
                    .noDefaultValue()
                    .withDescription(
                            "The cell-timestamp granularity a created table takes: 'millis' or"
                                    + " 'micros'. Bigtable fixes it when the table is created, so"
                                    + " an existing table keeps its own. 'micros' needs an"
                                    + " Enterprise Plus instance, and such a table cannot back a"
                                    + " continuous materialized view or a logical view. The sink's"
                                    + " writer-clock timestamps are stored at the table's"
                                    + " granularity either way.");

    /**
     * How many entries the client batches before sending a MutateRows request. One entry is one
     * row's mutations, not one mutation.
     */
    public static final ConfigOption<Long> SINK_BATCHING_ELEMENT_COUNT_THRESHOLD =
            ConfigOptions.key("sink.batching.element-count-threshold")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "How many entries the client batches before sending a MutateRows"
                                    + " request. One entry is one row's mutations, not one"
                                    + " mutation.");

    /** How many bytes of entries the client batches before sending a MutateRows request. */
    public static final ConfigOption<MemorySize> SINK_BATCHING_REQUEST_BYTE_THRESHOLD =
            ConfigOptions.key("sink.batching.request-byte-threshold")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "How many bytes of entries the client batches before sending a"
                                    + " MutateRows request.");

    /**
     * Caps the entries the writer holds unacknowledged. At the cap the writer yields to the task
     * mailbox rather than blocking, so keeping it below the client's own flow-control budget is
     * what keeps checkpoints progressing.
     */
    public static final ConfigOption<Integer> SINK_IN_FLIGHT_MAX_ENTRIES =
            ConfigOptions.key("sink.in-flight.max-entries")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Caps the entries the writer holds unacknowledged. At the cap the"
                                    + " writer yields to the task mailbox rather than blocking, so"
                                    + " keeping it below the client's own flow-control budget is"
                                    + " what keeps checkpoints progressing.");

    /** Caps the bytes the writer holds unacknowledged. */
    public static final ConfigOption<MemorySize> SINK_IN_FLIGHT_MAX_BYTES =
            ConfigOptions.key("sink.in-flight.max-bytes")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription("Caps the bytes the writer holds unacknowledged.");

    /**
     * How many confirmed row-level rejections in a row a dropping failure policy tolerates before
     * the job fails, or -1 for no bound. A SQL table has no failure-policy option, so its sink
     * always fails the job on the first confirmed rejection and this option cannot take effect; it
     * exists so that the DDL surface stays one key per writer knob.
     */
    public static final ConfigOption<Integer> SINK_MAX_CONSECUTIVE_REJECTIONS =
            ConfigOptions.key("sink.max-consecutive-rejections")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "How many confirmed row-level rejections in a row a dropping failure"
                                    + " policy tolerates before the job fails, or -1 for no bound."
                                    + " A SQL table has no failure-policy option, so its sink"
                                    + " always fails the job on the first confirmed rejection and"
                                    + " this option cannot take effect; it exists so that the"
                                    + " DDL surface stays one key per writer knob.");

    /**
     * The first wait of the budget the sink spends repairing a missing table or column family. It
     * does not retry what the client already retries.
     */
    public static final ConfigOption<Duration> SINK_RECOVERY_INITIAL_BACKOFF =
            ConfigOptions.key("sink.recovery.initial-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The first wait of the budget the sink spends repairing a missing"
                                    + " table or column family. It does not retry what the client"
                                    + " already retries.");

    /** The longest wait that repair budget grows to. */
    public static final ConfigOption<Duration> SINK_RECOVERY_MAX_BACKOFF =
            ConfigOptions.key("sink.recovery.max-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The longest wait that repair budget grows to.");

    /** How many repair attempts that budget allows. */
    public static final ConfigOption<Integer> SINK_RECOVERY_MAX_ATTEMPTS =
            ConfigOptions.key("sink.recovery.max-attempts")
                    .intType()
                    .noDefaultValue()
                    .withDescription("How many repair attempts that budget allows.");

    /** How long a table's batcher is kept after its last write before the writer closes it. */
    public static final ConfigOption<Duration> SINK_DESTINATION_IDLE_TIMEOUT =
            ConfigOptions.key("sink.destination-idle-timeout")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "How long a table's batcher is kept after its last write before the"
                                    + " writer closes it.");

    /**
     * Caps the open-or-closing Bigtable instance clients held by one writer subtask. At capacity
     * the writer safely drains outstanding mutations and evicts the least recently used instance.
     * Client creation waits interruptibly until physical close frees a slot. A Table sink names one
     * instance, so every positive value is inert there; the key preserves one-to-one parity with
     * the writer options.
     */
    public static final ConfigOption<Integer> SINK_MAX_ACTIVE_INSTANCES =
            ConfigOptions.key("sink.max-active-instances")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Caps the open-or-closing Bigtable instance clients held by one writer"
                                    + " subtask. At capacity the writer safely drains outstanding"
                                    + " mutations and evicts the least recently used instance."
                                    + " Client creation waits interruptibly until physical close"
                                    + " frees a slot. A Table sink names one instance, so every"
                                    + " positive value is inert there; the key preserves one-to-one"
                                    + " parity with the writer options.");

    /** Whether the writer also reports its counters per destination table. */
    public static final ConfigOption<Boolean> SINK_METRICS_PER_DESTINATION =
            ConfigOptions.key("sink.metrics.per-destination")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the writer also reports its counters per destination table.");

    /**
     * Whether writes to one row are applied in the order the sink subtask received them. 'per-key'
     * holds a write until the row's earlier write is answered, at one round trip per held write;
     * 'none' does not order them.
     */
    public static final ConfigOption<OrderingMode> SINK_ORDERING_MODE =
            ConfigOptions.key("sink.ordering-mode")
                    .enumType(OrderingMode.class)
                    .noDefaultValue()
                    .withDescription(
                            "Whether writes to one row are applied in the order the sink subtask"
                                    + " received them. 'per-key' holds a write until the row's"
                                    + " earlier write is answered, at one round trip per held"
                                    + " write; 'none' does not order them.");

    private BigtableConnectorOptions() {}
}
