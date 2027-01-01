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

import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.abilities.SupportsReadingMetadata;
import org.apache.flink.table.connector.source.abilities.SupportsSourceWatermark;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.utils.FactoryMocks;
import org.apache.flink.table.runtime.connector.sink.SinkRuntimeProviderContext;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;
import org.apache.flink.table.types.DataType;

import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Mutation;
import io.github.flink.gcp.connector.base.lineage.internal.TableLineageSink;
import io.github.flink.gcp.connector.base.lineage.internal.TableLineageSource;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerRpcPriority;
import io.github.flink.gcp.connector.spanner.TestDirectedReads;
import io.github.flink.gcp.connector.spanner.sink.OrderingMode;
import io.github.flink.gcp.connector.spanner.sink.SpannerMutationsSink;
import io.github.flink.gcp.connector.spanner.sink.SpannerSinkConfig;
import io.github.flink.gcp.connector.spanner.source.PartitionHandoff;
import io.github.flink.gcp.connector.spanner.source.SpannerChangeStreamSource;
import io.github.flink.gcp.connector.spanner.source.SpannerChangeStreamSourceConfig;
import io.github.flink.gcp.connector.spanner.source.SpannerSourceConfig;
import io.github.flink.gcp.connector.spanner.source.TestSources;
import io.github.flink.gcp.connector.spanner.source.batch.SpannerBatchReadSource;
import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;
import io.github.flink.gcp.connector.spanner.source.changestream.Mod;
import io.github.flink.gcp.connector.spanner.source.changestream.ModType;
import io.github.flink.gcp.connector.spanner.source.changestream.ValueCaptureType;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.spanner.table.sink.RowDataSerializationSchema;
import io.github.flink.gcp.connector.spanner.table.sink.SpannerDynamicSink;
import io.github.flink.gcp.connector.spanner.table.source.SpannerChangeStreamDynamicSource;
import io.github.flink.gcp.connector.spanner.table.source.SpannerDynamicSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

class SpannerDynamicTableFactoryTest {

    private static final String REGIONAL_ENDPOINT = "spanner.us-central1.rep.googleapis.com";

    private static final ResolvedSchema SCHEMA =
            ResolvedSchema.of(
                    Column.physical("id", DataTypes.BIGINT().notNull()),
                    Column.physical("name", DataTypes.STRING()));

    /**
     * Every option change-stream mode owns, one legal value each. Bounded mode rejects all of them,
     * and so does a sink: neither can act on one, and accepting it silently is what lets a copied
     * setting plan successfully while doing nothing. Adding one to {@code
     * rejectChangeStreamOptions} without adding it here leaves it untested in <em>both</em>
     * directions rather than failing.
     */
    private static final Map<String, String> CHANGE_STREAM_OWNED_OPTIONS =
            Map.ofEntries(
                    Map.entry("scan.change-stream.name", "people_changes"),
                    Map.entry("scan.change-stream.changelog-mode", "full"),
                    Map.entry("scan.change-stream.commit-timestamp-column", "commit_ts"),
                    Map.entry("scan.change-stream.sequence-column", "record_sequence"),
                    Map.entry("scan.change-stream.mod-number-column", "mod_number"),
                    Map.entry("scan.change-stream.debezium.key-prefix", "pk_"),
                    Map.entry("scan.startup.mode", "latest"),
                    Map.entry("scan.startup.timestamp-millis", "1000"),
                    Map.entry("scan.resume-fallback.mode", "earliest"),
                    Map.entry("scan.resume-fallback.timestamp-millis", "1000"),
                    Map.entry("scan.bounded.timestamp-millis", "2000"),
                    Map.entry("scan.change-stream.absent-retention-fallback", "3 d"),
                    Map.entry("scan.change-stream.heartbeat-interval", "2 s"),
                    Map.entry("scan.max-concurrent-queries-per-subtask", "4"),
                    Map.entry("scan.change-stream.partition-handoff", "immediate"),
                    Map.entry("scan.first-checkpoint-timeout", "5 min"));

    private static Map<String, String> options() {
        Map<String, String> options = new HashMap<>();
        options.put("connector", SpannerDynamicTableFactory.IDENTIFIER);
        options.put("project", "my-project");
        options.put("instance", "my-instance");
        options.put("database", "my-database");
        options.put("table", "people");
        return options;
    }

    private static ResolvedSchema withPrimaryKey() {
        return new ResolvedSchema(
                SCHEMA.getColumns(),
                Collections.emptyList(),
                UniqueConstraint.primaryKey("pk", Arrays.asList("id")));
    }

    private static DynamicTableSink sink(ResolvedSchema schema, Map<String, String> options) {
        return FactoryMocks.createTableSink(schema, options);
    }

    private static SpannerMutationsSink<?> built(
            ResolvedSchema schema, Map<String, String> options) {
        Sink<?> sink =
                ((SinkV2Provider)
                                sink(schema, options)
                                        .getSinkRuntimeProvider(
                                                new SinkRuntimeProviderContext(false)))
                        .createSink();
        return (SpannerMutationsSink<?>) ((TableLineageSink<?>) sink).delegate();
    }

    @Test
    void buildsTheConnectorsOwnSinkFromMinimalOptions() {
        DynamicTableSink dynamic = sink(SCHEMA, options());
        SpannerMutationsSink<?> sink = built(SCHEMA, options());

        assertThat(dynamic).isInstanceOf(SpannerDynamicSink.class);
        assertThat(sink.getConfig().getDatabase())
                .isEqualTo(DatabaseDestination.of("my-project", "my-instance", "my-database"));
        assertThat(sink.getConfig().getWriterOptions().getMaxBatchCells()).isEqualTo(5_000);
    }

    @Test
    void qualifiesNamedSchemaSinksAndScans() throws Exception {
        Map<String, String> options = options();
        options.put("named-schema", "analytics");

        SpannerMutationsSink<?> sink = built(SCHEMA, options);
        Mutation mutation =
                ((RowDataSerializationSchema) sink.getConfig().getSerializer())
                        .serialize(GenericRowData.of(1L, null), null);
        SpannerSourceConfig<?> source = builtSource(SCHEMA, options);

        assertThat(mutation.getTable()).isEqualTo("analytics.people");
        assertThat(source.getReadOperation().getTable()).isEqualTo("analytics.people");
    }

    @Test
    void theDeprecatedSchemaKeyStillQualifiesSinksAndScans() throws Exception {
        // 1.0.0 and 1.1.0 published the key as "schema"; a WITH clause that still writes it keeps
        // working (issue #1617), beside a former marker key as a 1.1.0 DDL would have it. A catalog
        // that persists the table as properties can still lose it.
        Map<String, String> options = options();
        options.put("schema", "analytics");
        options.put("schema.json-field-paths", "name");

        SpannerMutationsSink<?> sink = built(SCHEMA, options);
        Mutation mutation =
                ((RowDataSerializationSchema) sink.getConfig().getSerializer())
                        .serialize(GenericRowData.of(1L, null), null);
        SpannerSourceConfig<?> source = builtSource(SCHEMA, options);

        assertThat(mutation.getTable()).isEqualTo("analytics.people");
        assertThat(source.getReadOperation().getTable()).isEqualTo("analytics.people");
    }

    @Test
    void theDeprecatedSchemaPrefixedMarkerKeysStillMarkTheirFields() {
        // Each marker on a field of the wrong carrier type: the rejection proves the marker
        // reached the type mapping under its old key, on both paths. A map option also reads one
        // key.name entry per field, which must not count as setting the option twice.
        Map<String, String> markers =
                Map.of(
                        "schema.json-field-paths", "id",
                        "schema.uuid-field-paths", "id",
                        "schema.proto-type-names", "id:example.Event",
                        "schema.proto-type-names.id", "example.Event",
                        "schema.enum-type-names", "name:example.Status");
        Map<String, String> expected =
                Map.of(
                        "schema.json-field-paths", "JSON must be declared as STRING",
                        "schema.uuid-field-paths", "UUID must be declared as STRING",
                        "schema.proto-type-names", "PROTO must be declared as BYTES",
                        "schema.proto-type-names.id", "PROTO must be declared as BYTES",
                        "schema.enum-type-names", "ENUM must be declared as BIGINT");
        markers.forEach(
                (key, value) -> {
                    Map<String, String> options = options();
                    options.put(key, value);
                    assertThatThrownBy(() -> sink(SCHEMA, options))
                            .as(key)
                            .hasStackTraceContaining(expected.get(key));
                    assertThatThrownBy(() -> source(SCHEMA, options))
                            .as(key)
                            .hasStackTraceContaining(expected.get(key));
                });
    }

    @Test
    void theUnreleasedSchemaGeneratedColumnsKeyIsNotAccepted() {
        // generated-columns arrived with the catalog and was renamed before any release carried
        // its schema-prefixed spelling, so that spelling is an unknown option.
        Map<String, String> options = options();
        options.put("schema.generated-columns", "name");

        assertThatThrownBy(() -> sink(SCHEMA, options))
                .hasStackTraceContaining("Unsupported options:\n\nschema.generated-columns");
        assertThatThrownBy(() -> source(SCHEMA, options))
                .hasStackTraceContaining("Unsupported options:\n\nschema.generated-columns");
    }

    @Test
    void rejectsAnOptionSetUnderBothItsKeyAndItsDeprecatedKey() {
        // Flink would read the current key and drop the deprecated one without a word; two
        // schema values would address two different tables.
        Map<String, Map<String, String>> conflicts =
                Map.of(
                        "named-schema",
                        Map.of("named-schema", "analytics", "schema", "sales"),
                        "json-field-paths",
                        Map.of("json-field-paths", "name", "schema.json-field-paths", "name"),
                        "uuid-field-paths",
                        Map.of("uuid-field-paths", "name", "schema.uuid-field-paths", "name"),
                        "proto-type-names",
                        // A map option also reads one key.name entry per field.
                        Map.of(
                                "proto-type-names.id",
                                "example.Event",
                                "schema.proto-type-names",
                                "name:example.Other"),
                        "enum-type-names",
                        Map.of(
                                "enum-type-names",
                                "id:example.Status",
                                "schema.enum-type-names.id",
                                "example.Status"));
        conflicts.forEach(
                (key, spellings) -> {
                    Map<String, String> options = options();
                    options.putAll(spellings);
                    String deprecated = key.equals("named-schema") ? "schema" : "schema." + key;
                    String message =
                            key
                                    + " and its deprecated key "
                                    + deprecated
                                    + " are both set; set only one of them";
                    assertThatThrownBy(() -> sink(SCHEMA, options))
                            .as(key)
                            .hasStackTraceContaining(message);
                    assertThatThrownBy(() -> source(SCHEMA, options))
                            .as(key)
                            .hasStackTraceContaining(message);
                });
    }

    @Test
    void namesAMalformedSchemaByTheKeyTheDdlWrote() {
        // The value reaches the name parser through either key, so the rejection must say which
        // one: a DDL that wrote only "schema" has no named-schema to correct.
        for (String key : Arrays.asList("named-schema", "schema")) {
            Map<String, String> options = options();
            options.put(key, "sales.eu");
            String message = ": " + key + " must be one non-blank GoogleSQL identifier";
            assertThatThrownBy(() -> sink(SCHEMA, options))
                    .as(key)
                    .hasStackTraceContaining(message);
            assertThatThrownBy(() -> source(SCHEMA, options))
                    .as(key)
                    .hasStackTraceContaining(message);
        }
    }

    @Test
    void aDeprecatedMarkerKeyDoesNotCountAsTheDeprecatedSchemaKey() {
        // "schema" is a string option, so a schema.json-field-paths entry is not a value for it:
        // the current schema key beside an old marker key is not a conflict.
        Map<String, String> options = options();
        options.put("named-schema", "analytics");
        options.put("schema.json-field-paths", "name");

        assertThat(builtSource(SCHEMA, options).getReadOperation().getTable())
                .isEqualTo("analytics.people");
    }

    @Test
    void appliesPostgresqlIdentifierFoldingToNamedSchemaPaths() {
        Map<String, String> options = options();
        options.put("dialect", Dialect.POSTGRESQL.name());
        options.put("named-schema", "Analytics");
        options.put("table", "People");
        options.put("scan.index", "ByName");

        SpannerSourceConfig<?> source = builtSource(SCHEMA, options);

        assertThat(source.getReadOperation().toString())
                .contains("analytics.people")
                .contains("analytics.byname");
    }

    @Test
    void rejectsMalformedNamedSchemaComponentsDuringFactoryValidation() {
        Map<String, String> multipartTable = options();
        multipartTable.put("named-schema", "analytics");
        multipartTable.put("table", "analytics.people");
        assertThatThrownBy(() -> source(SCHEMA, multipartTable))
                .hasStackTraceContaining("table must be one non-blank GoogleSQL identifier");

        Map<String, String> multipartIndex = options();
        multipartIndex.put("named-schema", "analytics");
        multipartIndex.put("scan.index", "analytics.by_name");
        assertThatThrownBy(() -> source(SCHEMA, multipartIndex))
                .hasStackTraceContaining("scan.index must be one non-blank GoogleSQL identifier");
    }

    @Test
    void rejectsWhitespaceThatTrimDoesNotStrip() {
        // U+2028 is the value that tells the two blank idioms apart: Character.isWhitespace calls
        // it whitespace, and String.trim() leaves it alone because it sits above U+0020. The
        // "  " assertions elsewhere in this class pass under either idiom; these two fail if the
        // checks behind them return to trim().isEmpty(). SpannerIdentifier has no test class of
        // its own and is reached only this way.
        Map<String, String> blankTable = options();
        blankTable.put("named-schema", "analytics");
        blankTable.put("table", "\u2028");
        assertThatThrownBy(() -> source(SCHEMA, blankTable))
                .hasStackTraceContaining("table must be one non-blank GoogleSQL identifier");

        Map<String, String> blankKeyFile = options();
        blankKeyFile.put("service-account-key-file", "\u2028");
        assertThatThrownBy(() -> source(SCHEMA, blankKeyFile))
                .hasStackTraceContaining("service-account-key-file must not be blank");
    }

    @Test
    void mapsEveryWriterOptionAndTheEndpoint() {
        Map<String, String> options = options();
        options.put("sink.buffer-flush.max-cells", "100");
        options.put("sink.buffer-flush.max-mutations", "90");
        options.put("sink.buffer-flush.max-size", "2 mb");
        options.put("sink.rpc-priority", "low");
        options.put("sink.exclude-txn-from-change-streams", "true");
        options.put("sink.transaction-tag", "flink-backfill");
        options.put("sink.batch-write.timeout", "17 s");
        options.put("sink.recovery.initial-backoff", "2 s");
        options.put("sink.recovery.max-backoff", "8 s");
        options.put("sink.recovery.max-attempts", "4");
        options.put("sink.ordering-mode", "per-key");
        options.put("emulator-endpoint", "localhost:9010");

        SpannerMutationsSink<?> sink = built(withPrimaryKey(), options);

        assertThat(sink.getConfig().getWriterOptions().getMaxBatchCells()).isEqualTo(100);
        assertThat(sink.getConfig().getWriterOptions().getMaxBatchMutations()).isEqualTo(90);
        assertThat(sink.getConfig().getWriterOptions().getMaxBatchBytes())
                .isEqualTo(2L * 1024 * 1024);
        assertThat(sink.getConfig().getWriterOptions().getRpcPriority())
                .isEqualTo(SpannerRpcPriority.LOW);
        assertThat(sink.getConfig().getWriterOptions().isExcludeTxnFromChangeStreams()).isTrue();
        assertThat(sink.getConfig().getWriterOptions().getTransactionTag())
                .isEqualTo("flink-backfill");
        assertThat(sink.getConfig().getWriterOptions().getBatchWriteTimeout())
                .isEqualTo(Duration.ofSeconds(17));
        assertThat(sink.getConfig().getWriterOptions().getRecoveryInitialBackoff())
                .isEqualTo(Duration.ofSeconds(2));
        assertThat(sink.getConfig().getWriterOptions().getRecoveryMaxBackoff())
                .isEqualTo(Duration.ofSeconds(8));
        assertThat(sink.getConfig().getWriterOptions().getRecoveryMaxAttempts()).isEqualTo(4);
        assertThat(sink.getConfig().getWriterOptions().getOrderingMode())
                .isEqualTo(OrderingMode.PER_KEY);
        assertThat(sink.getConfig().getEndpoint().getEmulatorEndpoint())
                .isEqualTo(EmulatorEndpoint.parse("localhost:9010", "emulatorEndpoint"));
    }

    @Test
    void mapsTheCredentialPathToSinkAndScan() {
        Map<String, String> options = options();
        options.put("service-account-key-file", "/var/run/secrets/spanner.json");

        assertThat(built(SCHEMA, options).getConfig().getServiceAccountKeyFile())
                .isEqualTo("/var/run/secrets/spanner.json");
        assertThat(builtSource(SCHEMA, options).getServiceAccountKeyFile())
                .isEqualTo("/var/run/secrets/spanner.json");
    }

    @Test
    void mapsBothClientMetricsOptionsToTheSinkAndTheScans() {
        Map<String, String> options = options();
        options.put("client-metrics.export-to-flink", "true");
        options.put("client-metrics.export-to-cloud-monitoring", "false");
        Map<String, String> changeStream = changeStreamOptions("full");
        changeStream.put("client-metrics.export-to-flink", "true");
        changeStream.put("client-metrics.export-to-cloud-monitoring", "false");

        SpannerSinkConfig<?> sink = built(SCHEMA, options).getConfig();
        assertThat(sink.isExportClientMetricsToFlink()).isTrue();
        assertThat(sink.isExportClientMetricsToCloudMonitoring()).isFalse();
        SpannerSourceConfig<?> scan = builtSource(SCHEMA, options);
        assertThat(scan.isExportClientMetricsToFlink()).isTrue();
        assertThat(scan.getPlannerFactory())
                .extracting("exportClientMetricsToCloudMonitoring")
                .isEqualTo(false);
        assertThat(scan.getOpener())
                .extracting("exportClientMetricsToCloudMonitoring")
                .isEqualTo(false);
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) source(SCHEMA, changeStream))
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        SpannerChangeStreamSourceConfig<?> changes =
                TestSources.changeStreamConfig(runtimeSource(provider.createSource()));
        assertThat(changes.isExportClientMetricsToFlink()).isTrue();
        assertThat(changes.getCoordinatorClientFactory())
                .extracting("exportClientMetricsToCloudMonitoring")
                .isEqualTo(false);
        assertThat(changes.getQueryClientFactory())
                .extracting("exportClientMetricsToCloudMonitoring")
                .isEqualTo(false);
    }

    @Test
    void mapsTheEndpointToTheSinkTheScanAndTheChangeStream() {
        ClientEndpoint endpoint =
                ClientEndpoint.service(ServiceEndpoint.parse(REGIONAL_ENDPOINT, "endpoint"));
        Map<String, String> options = options();
        options.put("endpoint", REGIONAL_ENDPOINT);
        options.put("service-account-key-file", "/key.json");
        Map<String, String> changeStream = changeStreamOptions("full");
        changeStream.put("endpoint", REGIONAL_ENDPOINT);

        assertThat(built(SCHEMA, options).getConfig().getEndpoint()).isEqualTo(endpoint);
        SpannerSourceConfig<?> scan = builtSource(SCHEMA, options);
        assertThat(scan.getPlannerFactory()).extracting("endpoint").isEqualTo(endpoint);
        assertThat(scan.getOpener()).extracting("endpoint").isEqualTo(endpoint);
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) source(SCHEMA, changeStream))
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        SpannerChangeStreamSourceConfig<?> changes =
                TestSources.changeStreamConfig(runtimeSource(provider.createSource()));
        assertThat(changes.getCoordinatorClientFactory())
                .extracting("endpoint")
                .isEqualTo(endpoint);
        assertThat(changes.getQueryClientFactory()).extracting("endpoint").isEqualTo(endpoint);
    }

    @Test
    void copiesAndComparesTheEndpoint() {
        Map<String, String> options = options();
        options.put("endpoint", REGIONAL_ENDPOINT);
        Map<String, String> changeStream = changeStreamOptions("full");
        changeStream.put("endpoint", REGIONAL_ENDPOINT);

        DynamicTableSink sink = sink(SCHEMA, options);
        DynamicTableSource scan = source(SCHEMA, options);
        DynamicTableSource changes = source(SCHEMA, changeStream);

        assertThat(sink.copy()).isEqualTo(sink).isNotEqualTo(sink(SCHEMA, options()));
        assertThat(scan.copy()).isEqualTo(scan).isNotEqualTo(source(SCHEMA, options()));
        assertThat(changes.copy())
                .isEqualTo(changes)
                .isNotEqualTo(source(SCHEMA, changeStreamOptions("full")));
    }

    /**
     * The pair is refused before either value is parsed, so a malformed value in it does not answer
     * instead.
     */
    @Test
    void refusesAnEndpointBesideAnEmulatorEndpointOnEveryPath() {
        String message = "Options 'endpoint' and 'emulator-endpoint' cannot be combined";
        Map<String, String> bounded = options();
        bounded.put("endpoint", "http://malformed");
        bounded.put("emulator-endpoint", "localhost:9010");
        assertThatThrownBy(() -> sink(SCHEMA, bounded))
                .as("sink")
                .rootCause()
                .hasMessageContaining(message);
        assertThatThrownBy(() -> source(SCHEMA, bounded))
                .as("bounded scan and lookup")
                .rootCause()
                .hasMessageContaining(message);
        Map<String, String> changeStream = changeStreamOptions("full");
        changeStream.put("endpoint", REGIONAL_ENDPOINT);
        changeStream.put("emulator-endpoint", "localhost");
        assertThatThrownBy(() -> source(SCHEMA, changeStream))
                .as("change stream")
                .rootCause()
                .hasMessageContaining(message);
    }

    @Test
    void rejectsAMalformedEndpointUnderItsKeyOnEveryPath() {
        String message = "endpoint must not be an http:// endpoint, was 'http://localhost:9010'";
        Map<String, String> bounded = options();
        bounded.put("endpoint", "http://localhost:9010");
        assertThatThrownBy(() -> sink(SCHEMA, bounded)).as("sink").hasStackTraceContaining(message);
        assertThatThrownBy(() -> source(SCHEMA, bounded))
                .as("bounded scan and lookup")
                .hasStackTraceContaining(message);
        Map<String, String> changeStream = changeStreamOptions("full");
        changeStream.put("endpoint", "http://localhost:9010");
        assertThatThrownBy(() -> source(SCHEMA, changeStream))
                .as("change stream")
                .hasStackTraceContaining(message);
    }

    @Test
    void refusesAnOptionOutrightBeforeReportingTheServiceEndpointShape() {
        Map<String, String> changeStream = changeStreamOptions("full");
        changeStream.put("scan.index", "idx");
        changeStream.put("endpoint", "http://localhost");
        assertThatThrownBy(() -> source(SCHEMA, changeStream))
                .as("a bounded-only option on a change-stream source")
                .rootCause()
                .hasMessageContaining("scan.index is incompatible with scan.mode=change-stream")
                .hasMessageNotContaining("http://");

        Map<String, String> written = options();
        written.put("scan.change-stream.name", "people_changes");
        written.put("endpoint", "http://localhost");
        assertThatThrownBy(() -> sink(SCHEMA, written))
                .as("a change-stream option on a sink")
                .rootCause()
                .hasMessageContaining("scan.change-stream.name is incompatible with a sink")
                .hasMessageNotContaining("http://");
    }

    @Test
    void theTracingOptionReachesTheSinkAndTheScansAndIsKeptByACopy() {
        Map<String, String> options = options();
        options.put("opentelemetry-tracing.enabled", "true");
        Map<String, String> changeStream = changeStreamOptions("full");
        changeStream.put("opentelemetry-tracing.enabled", "true");

        assertThat(built(SCHEMA, options).getConfig().getOpenTelemetrySupplier())
                .isSameAs(OpenTelemetrySupplier.global());
        assertThat(builtSource(SCHEMA, options).getOpenTelemetrySupplier())
                .isSameAs(OpenTelemetrySupplier.global());
        assertThat(changeStreamSupplier(changeStream)).isSameAs(OpenTelemetrySupplier.global());

        DynamicTableSink sink = sink(SCHEMA, options);
        assertThat(sink.copy())
                .isEqualTo(sink)
                .hasSameHashCodeAs(sink)
                .isNotEqualTo(sink(SCHEMA, options()));
        DynamicTableSource scan = source(SCHEMA, options);
        assertThat(scan.copy())
                .isEqualTo(scan)
                .hasSameHashCodeAs(scan)
                .isNotEqualTo(source(SCHEMA, options()));
        DynamicTableSource changes = source(SCHEMA, changeStream);
        assertThat(changes.copy())
                .isEqualTo(changes)
                .hasSameHashCodeAs(changes)
                .isNotEqualTo(source(SCHEMA, changeStreamOptions("full")));
    }

    @Test
    void withoutTheTracingOptionNoDirectionHasASupplier() {
        Map<String, String> off = options();
        off.put("opentelemetry-tracing.enabled", "false");
        for (Map<String, String> options : Arrays.asList(options(), off)) {
            assertThat(built(SCHEMA, options).getConfig().getOpenTelemetrySupplier()).isNull();
            assertThat(builtSource(SCHEMA, options).getOpenTelemetrySupplier()).isNull();
        }
        assertThat(changeStreamSupplier(changeStreamOptions("full"))).isNull();
    }

    private static OpenTelemetrySupplier changeStreamSupplier(Map<String, String> options) {
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) source(SCHEMA, options))
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        return TestSources.changeStreamConfig(runtimeSource(provider.createSource()))
                .getOpenTelemetrySupplier();
    }

    @Test
    void copiesAndComparesTheClientMetricsOptions() {
        Map<String, String> options = options();
        options.put("client-metrics.export-to-flink", "true");
        Map<String, String> changeStream = changeStreamOptions("full");
        changeStream.put("client-metrics.export-to-cloud-monitoring", "false");

        DynamicTableSink sink = sink(SCHEMA, options);
        DynamicTableSource scan = source(SCHEMA, options);
        DynamicTableSource changes = source(SCHEMA, changeStream);

        assertThat(sink.copy()).isEqualTo(sink).isNotEqualTo(sink(SCHEMA, options()));
        assertThat(scan.copy()).isEqualTo(scan).isNotEqualTo(source(SCHEMA, options()));
        assertThat(changes.copy())
                .isEqualTo(changes)
                .isNotEqualTo(source(SCHEMA, changeStreamOptions("full")));
    }

    @Test
    void leavesTheClientMetricsAtTheirDefaultsWhenTheTableIsSilent() {
        SpannerSinkConfig<?> sink = built(SCHEMA, options()).getConfig();

        assertThat(sink.isExportClientMetricsToFlink()).isFalse();
        assertThat(sink.isExportClientMetricsToCloudMonitoring()).isTrue();
        assertThat(builtSource(SCHEMA, options()).isExportClientMetricsToFlink()).isFalse();
    }

    @Test
    void rejectsInvalidCredentialOptionsForSinkAndSource() {
        Map<String, String> blank = options();
        blank.put("service-account-key-file", "  ");
        assertThatThrownBy(() -> sink(SCHEMA, blank))
                .hasStackTraceContaining("service-account-key-file must not be blank");
        assertThatThrownBy(() -> source(SCHEMA, blank))
                .hasStackTraceContaining("service-account-key-file must not be blank");

        Map<String, String> conflict = options();
        conflict.put("service-account-key-file", "key.json");
        conflict.put("emulator-endpoint", "localhost:9010");
        assertThatThrownBy(() -> sink(SCHEMA, conflict))
                .hasStackTraceContaining(
                        "service-account-key-file cannot be combined with emulator-endpoint");
        assertThatThrownBy(() -> source(SCHEMA, conflict))
                .hasStackTraceContaining(
                        "service-account-key-file cannot be combined with emulator-endpoint");
    }

    /**
     * The bounded-source arm is the lookup arm: {@code createDynamicTableSource} is the only entry
     * point for a lookup table, because {@code SpannerDynamicSource} serves both {@code
     * ScanTableSource} and {@code LookupTableSource}. So this covers the case issue #1013 is about
     * — a table joined as a lookup dimension, which used to carry the value to a TaskManager and
     * parse it there.
     *
     * <p>The change-stream arm is driven because the call sits before the mode branch and must stay
     * there: pushing it into the bounded branch is what this arm fails on.
     *
     * <p>Two values, not a catalogue. {@code "localhost"} exercises the shape, and {@code ""} the
     * one thing that is this layer's rather than the parser's: whether an option written {@code ''}
     * arrives as present-and-empty rather than absent, so the check sees it at all. The rejection
     * set itself belongs to {@code EmulatorEndpointTest}.
     */
    @Test
    void rejectsAMalformedEmulatorEndpointOnEveryPath() {
        for (String malformed : new String[] {"localhost", ""}) {
            String message = "emulator-endpoint must be host:port, was '" + malformed + "'";

            Map<String, String> bounded = options();
            bounded.put("emulator-endpoint", malformed);
            assertThatThrownBy(() -> sink(SCHEMA, bounded))
                    .as("sink, '%s'", malformed)
                    .hasStackTraceContaining(message);
            assertThatThrownBy(() -> source(SCHEMA, bounded))
                    .as("bounded scan and lookup, '%s'", malformed)
                    .hasStackTraceContaining(message);

            Map<String, String> changeStream = changeStreamOptions("full");
            changeStream.put("emulator-endpoint", malformed);
            assertThatThrownBy(() -> source(SCHEMA, changeStream))
                    .as("change stream, '%s'", malformed)
                    .hasStackTraceContaining(message);
        }
    }

    /**
     * Pins the endpoint parse behind every check that refuses an option outright. An emulator
     * endpoint is itself legal in every Spanner mode, so what would be pre-empted here is another
     * option's removal message — and a DDL told to remove {@code scan.index} is not helped by an
     * answer about the endpoint's shape.
     *
     * <p>Asserted on the root cause and on a phrase, and paired with the negative: with the parse
     * moved above {@code validateSourceMode} or {@code rejectChangeStreamOptions} the root cause
     * becomes the {@code IllegalArgumentException}, whose message these phrases do not appear in.
     *
     * <p>Green on {@code origin/main} by construction. It guards the ordering, not the fix.
     */
    @Test
    void refusesAnOptionOutrightBeforeReportingTheEndpointShape() {
        Map<String, String> changeStream = changeStreamOptions("full");
        changeStream.put("scan.index", "idx");
        changeStream.put("emulator-endpoint", "localhost");
        assertThatThrownBy(() -> source(SCHEMA, changeStream))
                .as("a bounded-only option on a change-stream source")
                .rootCause()
                .hasMessageContaining("scan.index is incompatible with scan.mode=change-stream")
                .hasMessageNotContaining("must be host:port");

        Map<String, String> written = options();
        written.put("scan.change-stream.name", "people_changes");
        written.put("emulator-endpoint", "localhost");
        assertThatThrownBy(() -> sink(SCHEMA, written))
                .as("a change-stream option on a sink")
                .rootCause()
                .hasMessageContaining("scan.change-stream.name is incompatible with a sink")
                .hasMessageNotContaining("must be host:port");
    }

    /**
     * A change-stream DDL declares the watched table's own columns, so nothing in the sink's schema
     * would object. Both changelog modes are driven because upsert additionally declares a primary
     * key, which makes it the shape an upsert sink is happiest with.
     *
     * <p>The bare case matters most: {@code changeStreamOptions} always adds {@code
     * scan.change-stream.name}, so without it a check keying off that key instead of the mode would
     * pass the other two.
     */
    @Test
    void rejectsAChangeStreamTableAsASink() {
        Map<String, String> bare = options();
        bare.put("scan.mode", "change-stream");
        assertThatThrownBy(() -> sink(SCHEMA, bare))
                .as("scan.mode alone")
                .hasStackTraceContaining(
                        "scan.mode=change-stream selects a source-only table and cannot be written"
                                + " to");

        assertThatThrownBy(() -> sink(SCHEMA, changeStreamOptions("full")))
                .as("full")
                .hasStackTraceContaining(
                        "scan.mode=change-stream selects a source-only table and cannot be written"
                                + " to");

        assertThatThrownBy(() -> sink(withPrimaryKey(), changeStreamOptions("upsert")))
                .as("upsert")
                .hasStackTraceContaining(
                        "scan.mode=change-stream selects a source-only table and cannot be written"
                                + " to");
    }

    @Test
    void rejectsChangeStreamOptionsOnASinkInsteadOfIgnoringThem() {
        for (Map.Entry<String, String> entry : CHANGE_STREAM_OWNED_OPTIONS.entrySet()) {
            Map<String, String> options = options();
            options.put(entry.getKey(), entry.getValue());
            assertThatThrownBy(() -> sink(SCHEMA, options))
                    .as(entry.getKey())
                    .hasStackTraceContaining(entry.getKey() + " is incompatible with a sink");
        }
    }

    /**
     * The boundary the source-only rule does not cross: one table is legitimately scanned, looked
     * up and written, so the bounded-scan and lookup options a sink cannot act on stay accepted
     * rather than being swept up with the change-stream ones.
     */
    @Test
    void aSinkStillAcceptsTheScanAndLookupOptionsOfATableThatIsAlsoRead() {
        Map<String, String> options = options();
        options.put("scan.index", "by_name");
        options.put("scan.partition.max-partitions", "12");
        options.put("scan.data-boost-enabled", "true");
        options.put("scan.timestamp-bound.exact-staleness", "15 s");
        options.put("lookup.async", "true");
        options.put("lookup.cache", "PARTIAL");
        options.put("lookup.partial-cache.max-rows", "100");

        SpannerMutationsSink<?> sink = built(SCHEMA, options);

        // Accepted, and left on the read side: none of the above reaches the write path.
        assertThat(sink.getConfig().getDatabase())
                .isEqualTo(DatabaseDestination.of("my-project", "my-instance", "my-database"));
        assertThat(sink.getConfig().getWriterOptions().getMaxBatchCells()).isEqualTo(5_000);
    }

    @Test
    void carriesSinkParallelismAndCopyState() {
        Map<String, String> options = options();
        options.put("sink.parallelism", "3");
        DynamicTableSink original = sink(withPrimaryKey(), options);
        SinkV2Provider provider =
                (SinkV2Provider)
                        original.getSinkRuntimeProvider(new SinkRuntimeProviderContext(false));

        assertThat(provider.getParallelism()).hasValue(3);
        assertThat(original.copy()).isEqualTo(original).hasSameHashCodeAs(original);
    }

    @Test
    void factoryWrappingKeepsTheActionableMarkerErrorInTheCause() {
        Map<String, String> options = options();
        options.put("json-field-paths", "missing");

        assertThatThrownBy(() -> sink(SCHEMA, options))
                .hasStackTraceContaining("unknown field paths")
                .hasStackTraceContaining("missing");
    }

    @Test
    void rejectsAUuidMarkerOnANonStringCarrierDuringFactoryValidation() {
        Map<String, String> options = options();
        options.put("uuid-field-paths", "id");

        assertThatThrownBy(() -> sink(SCHEMA, options))
                .hasStackTraceContaining("UUID must be declared as STRING");
    }

    @ParameterizedTest
    @CsvSource({
        "false, NONE, -1",
        "true, NONE, -1",
        "false, PARTIAL, -1",
        "true, PARTIAL, -1",
        "false, PARTIAL, -9223372036854775808"
    })
    void rejectsNegativePartialCacheRowsWhenTheSourceIsPlanned(
            boolean async, String cacheType, long maxRows) {
        Map<String, String> options = options();
        options.put("lookup.async", Boolean.toString(async));
        options.put("lookup.cache", cacheType);
        options.put("lookup.partial-cache.max-rows", Long.toString(maxRows));

        assertThatThrownBy(() -> source(SCHEMA, options))
                .hasStackTraceContaining(
                        "Option 'lookup.partial-cache.max-rows' must be zero or greater.");
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, Long.MAX_VALUE})
    void acceptsNonnegativePartialCacheRows(long maxRows) {
        Map<String, String> options = options();
        options.put("lookup.cache", "PARTIAL");
        options.put("lookup.partial-cache.max-rows", Long.toString(maxRows));

        assertThat(source(SCHEMA, options)).isInstanceOf(SpannerDynamicSource.class);
    }

    @Test
    void acceptsPartialCachingWithOnlyAnExpiry() {
        Map<String, String> options = options();
        options.put("lookup.cache", "PARTIAL");
        options.put("lookup.partial-cache.expire-after-write", "1 min");

        assertThat(source(SCHEMA, options)).isInstanceOf(SpannerDynamicSource.class);
    }

    @Test
    void partialCachingStillRequiresAnEvictionOption() {
        Map<String, String> options = options();
        options.put("lookup.cache", "PARTIAL");

        assertThatThrownBy(() -> source(SCHEMA, options))
                .hasStackTraceContaining("The cache will not have evictions");
    }

    private static DynamicTableSource source(ResolvedSchema schema, Map<String, String> options) {
        return FactoryMocks.createTableSource(schema, options);
    }

    private static Source<?, ?, ?> runtimeSource(Source<?, ?, ?> source) {
        return ((TableLineageSource<?, ?, ?>) source).delegate();
    }

    private static SpannerSourceConfig<?> builtSource(
            ResolvedSchema schema, Map<String, String> options) {
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) source(schema, options))
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        return ((SpannerBatchReadSource<?>) runtimeSource(provider.createSource())).getConfig();
    }

    @Test
    void buildsTheConnectorsOwnBoundedSource() {
        DynamicTableSource dynamic = source(SCHEMA, options());
        SpannerSourceConfig<?> config = builtSource(SCHEMA, options());

        assertThat(dynamic).isInstanceOf(SpannerDynamicSource.class);
        assertThat(config.getDatabase())
                .isEqualTo(DatabaseDestination.of("my-project", "my-instance", "my-database"));
        assertThat(config.getReadOperation().getColumns()).containsExactly("id", "name");
        assertThat(config.getTimestampBound().getMode().name()).isEqualTo("STRONG");
    }

    @Test
    void buildsAnUnboundedChangeStreamSourceAndKeepsItsCopyState() {
        Map<String, String> options = options();
        options.put("scan.mode", "change-stream");
        options.put("scan.change-stream.name", "people_changes");
        options.put("scan.change-stream.changelog-mode", "full");
        options.put("scan.startup.mode", "earliest");
        options.put("scan.resume-fallback.mode", "timestamp");
        options.put("scan.resume-fallback.timestamp-millis", "1000");
        options.put("scan.change-stream.absent-retention-fallback", "3 d");
        options.put("scan.change-stream.heartbeat-interval", "1500 ms");
        options.put("scan.max-concurrent-queries-per-subtask", "4");
        options.put("scan.change-stream.partition-handoff", "immediate");
        options.put("scan.first-checkpoint-timeout", "3 min");
        options.put("scan.rpc-priority", "low");
        options.put("scan.parallelism", "3");
        ScanTableSource dynamic = (ScanTableSource) source(SCHEMA, options);
        SourceProvider provider =
                (SourceProvider)
                        dynamic.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        Source<?, ?, ?> runtime = provider.createSource();
        SpannerChangeStreamSourceConfig<?> config =
                TestSources.changeStreamConfig(runtimeSource(runtime));

        assertThat(dynamic).isInstanceOf(SpannerChangeStreamDynamicSource.class);
        assertThat(runtimeSource(runtime)).isInstanceOf(SpannerChangeStreamSource.class);
        assertThat(runtime.getBoundedness()).isEqualTo(Boundedness.CONTINUOUS_UNBOUNDED);
        assertThat(provider.getParallelism()).contains(3);
        assertThat(config.getStartPosition()).isEqualTo(StartPosition.earliest());
        assertThat(config.getResumeFallback())
                .isEqualTo(StartPosition.at(Instant.ofEpochMilli(1000)));
        assertThat(config.getAbsentRetentionFallback()).isEqualTo(Duration.ofDays(3));
        assertThat(config.getHeartbeatMillis()).isEqualTo(1500L);
        assertThat(config.getRpcPriority()).isEqualTo(SpannerRpcPriority.LOW);
        assertThat(config.getMaxConcurrentQueriesPerSubtask()).isEqualTo(4);
        assertThat(config.getPartitionHandoff()).isEqualTo(PartitionHandoff.IMMEDIATE);
        assertThat(config.getFirstCheckpointTimeout()).isEqualTo(Duration.ofMinutes(3));
        assertThat(dynamic.copy()).isEqualTo(dynamic).hasSameHashCodeAs(dynamic);
        assertThat(dynamic.getChangelogMode().getContainedKinds())
                .containsExactlyInAnyOrder(
                        org.apache.flink.types.RowKind.INSERT,
                        org.apache.flink.types.RowKind.UPDATE_BEFORE,
                        org.apache.flink.types.RowKind.UPDATE_AFTER,
                        org.apache.flink.types.RowKind.DELETE);
    }

    @Test
    void boundsTheChangeStreamSourceAtTheConfiguredTimestamp() {
        Map<String, String> options = changeStreamOptions("full");
        options.put("scan.bounded.timestamp-millis", "1767225600000");
        ScanTableSource dynamic = (ScanTableSource) source(SCHEMA, options);
        Source<?, ?, ?> runtime =
                ((SourceProvider)
                                dynamic.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE))
                        .createSource();

        assertThat(runtime.getBoundedness()).isEqualTo(Boundedness.BOUNDED);
        assertThat(TestSources.changeStreamConfig(runtimeSource(runtime)).getEndTimestamp())
                .isEqualTo(Instant.parse("2026-01-01T00:00:00Z"));
        assertThat(dynamic.copy()).isEqualTo(dynamic).hasSameHashCodeAs(dynamic);
        assertThat(dynamic).isNotEqualTo(source(SCHEMA, changeStreamOptions("full")));
    }

    /**
     * The key's {@code bounded} segment names the change-stream stop, not {@code
     * scan.mode=bounded}, so the refusal says which one a DDL that combines them has confused.
     */
    @Test
    void explainsTheBoundedSegmentWhenTheBoundIsSetOnABatchRead() {
        Map<String, String> options = options();
        options.put("scan.bounded.timestamp-millis", "1767225600000");

        assertThatThrownBy(() -> source(SCHEMA, options))
                .hasStackTraceContaining(
                        "scan.bounded.timestamp-millis is incompatible with scan.mode=bounded")
                .hasStackTraceContaining("it stops a change-stream source")
                .hasStackTraceContaining("set scan.mode=change-stream");
    }

    @Test
    void exposesChangeStreamMetadataAndKeepsAppliedAbilityState() {
        SpannerChangeStreamDynamicSource dynamic =
                (SpannerChangeStreamDynamicSource) source(SCHEMA, changeStreamOptions("full"));
        SupportsReadingMetadata metadata = dynamic;

        assertThat(metadata.listReadableMetadata())
                .containsExactly(
                        entry("commit-timestamp", DataTypes.TIMESTAMP_LTZ(9).notNull()),
                        entry("sequence", DataTypes.STRING().notNull()),
                        entry("server-transaction-id", DataTypes.STRING().notNull()),
                        entry(
                                "is-last-record-in-transaction-in-partition",
                                DataTypes.BOOLEAN().notNull()),
                        entry("table", DataTypes.STRING().notNull()),
                        entry("mod-type", DataTypes.STRING().notNull()),
                        entry("value-capture-type", DataTypes.STRING().notNull()),
                        entry("number-of-records-in-transaction", DataTypes.BIGINT().notNull()),
                        entry("number-of-partitions-in-transaction", DataTypes.BIGINT().notNull()),
                        entry("transaction-tag", DataTypes.STRING().notNull()),
                        entry("system-transaction", DataTypes.BOOLEAN().notNull()),
                        entry("mod-number", DataTypes.INT().notNull()));

        DynamicTableSource beforeAbilities = dynamic.copy();
        metadata.applyReadableMetadata(
                Arrays.asList("mod-number", "commit-timestamp"),
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.BIGINT().notNull()),
                        DataTypes.FIELD("name", DataTypes.STRING()),
                        DataTypes.FIELD("mod_number", DataTypes.INT().notNull()),
                        DataTypes.FIELD("commit_timestamp", DataTypes.TIMESTAMP_LTZ(9).notNull())));
        ((SupportsSourceWatermark) dynamic).applySourceWatermark();

        assertThat(dynamic).isNotEqualTo(beforeAbilities);
        assertThat(dynamic.copy()).isEqualTo(dynamic).hasSameHashCodeAs(dynamic);
        assertThat(
                        runtimeSource(
                                ((SourceProvider)
                                                dynamic.getScanRuntimeProvider(
                                                        ScanRuntimeProviderContext.INSTANCE))
                                        .createSource()))
                .isInstanceOf(SpannerChangeStreamSource.class);
    }

    private static final DataType IMAGE =
            DataTypes.ROW(
                    DataTypes.FIELD("id", DataTypes.BIGINT()),
                    DataTypes.FIELD("name", DataTypes.STRING()));

    private static ResolvedSchema envelope(Column... extra) {
        List<Column> columns =
                new ArrayList<>(
                        List.of(
                                Column.physical("after", IMAGE),
                                Column.physical("op", DataTypes.STRING().notNull()),
                                Column.physical("before", IMAGE)));
        columns.addAll(List.of(extra));
        return ResolvedSchema.of(columns);
    }

    @Test
    void plansAnInsertOnlyEnvelopeWithImageMarkersAndReadableMetadata() {
        Map<String, String> options = changeStreamOptions("debezium");
        options.put("json-field-paths", "name");
        options.put("generated-columns", "id");
        var dynamic =
                (SpannerChangeStreamDynamicSource)
                        source(
                                envelope(
                                        Column.physical("ts_ns", DataTypes.BIGINT().notNull()),
                                        Column.physical("key_id", DataTypes.BIGINT()),
                                        Column.physical(
                                                "source",
                                                DataTypes.ROW(
                                                                DataTypes.FIELD(
                                                                        "mod_number",
                                                                        DataTypes.INT()),
                                                                DataTypes.FIELD(
                                                                        "table",
                                                                        DataTypes.STRING()
                                                                                .notNull()))
                                                        .notNull())),
                                options);
        assertThat(dynamic.getChangelogMode().getContainedKinds())
                .containsExactly(org.apache.flink.types.RowKind.INSERT);
        assertThat(dynamic.listReadableMetadata())
                .isEqualTo(
                        ((SupportsReadingMetadata) source(SCHEMA, changeStreamOptions("full")))
                                .listReadableMetadata());
        assertThat(dynamic.copy()).isEqualTo(dynamic).hasSameHashCodeAs(dynamic);
        assertThat(dynamic.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE))
                .isInstanceOf(SourceProvider.class);
    }

    @Test
    void refusesInvalidDebeziumLayoutsAndIncompatibleOptions() {
        Map<String, String> options = changeStreamOptions("debezium");
        Column before = Column.physical("before", IMAGE);
        Column after = Column.physical("after", IMAGE);
        Column op = Column.physical("op", DataTypes.STRING());
        assertThatThrownBy(() -> source(ResolvedSchema.of(before, after), options))
                .hasStackTraceContaining("missing required op STRING");
        assertThatThrownBy(() -> source(ResolvedSchema.of(before, op), options))
                .hasStackTraceContaining("after must be a ROW");
        assertThatThrownBy(
                        () ->
                                source(
                                        ResolvedSchema.of(
                                                Column.physical("before", IMAGE.notNull()),
                                                after,
                                                op),
                                        options))
                .hasStackTraceContaining("identical nullable ROW");
        assertThatThrownBy(
                        () ->
                                source(
                                        ResolvedSchema.of(
                                                before,
                                                Column.physical(
                                                        "after",
                                                        DataTypes.ROW(
                                                                DataTypes.FIELD(
                                                                        "other",
                                                                        DataTypes.STRING()))),
                                                op),
                                        options))
                .hasStackTraceContaining("identical nullable ROW");
        for (var entry :
                Map.of(
                                Column.physical(
                                                "source",
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "version", DataTypes.STRING()))),
                                        "unknown source field 'version'. Allowed source fields are [connector, ts_ms",
                                Column.physical(
                                                "source",
                                                DataTypes.ROW(
                                                        DataTypes.FIELD("ts_ns", DataTypes.INT()))),
                                        "source.ts_ns must be BIGINT",
                                Column.physical("ts_ms", DataTypes.INT()), "ts_ms must be BIGINT",
                                Column.physical("other", DataTypes.STRING()),
                                        "unexpected column 'other'",
                                Column.physical("key_other", DataTypes.STRING()),
                                        "key_other must copy",
                                Column.physical("key_id", DataTypes.BIGINT().notNull()),
                                        "key_id must copy an image field of the same type and nullability",
                                Column.physical("key_name", DataTypes.BIGINT()),
                                        "key_name must copy")
                        .entrySet()) {
            assertThatThrownBy(() -> source(envelope(entry.getKey()), options))
                    .hasStackTraceContaining(entry.getValue());
        }
        assertThatThrownBy(() -> source(withPrimaryKey(), options))
                .hasStackTraceContaining("debezium does not allow a PRIMARY KEY")
                .hasStackTraceContaining("Write a CREATE TABLE statement")
                .hasStackTraceContaining("OPTIONS hint on a catalog table");
        for (String coordinate : List.of("sequence", "commit-timestamp", "mod-number")) {
            String key = "scan.change-stream." + coordinate + "-column";
            Map<String, String> invalid = changeStreamOptions("debezium");
            invalid.put(key, "id");
            assertThatThrownBy(() -> source(envelope(), invalid))
                    .hasStackTraceContaining(
                            key
                                    + " is incompatible with scan.change-stream.changelog-mode=debezium");
        }
        Map<String, String> json = changeStreamOptions("debezium");
        json.put("json-field-paths", "name");
        assertThatThrownBy(
                        () ->
                                source(
                                        envelope(Column.physical("key_name", DataTypes.STRING())),
                                        json))
                .hasStackTraceContaining("Debezium key copy of image field 'name' maps to JSON");
        Map<String, String> generated = changeStreamOptions("debezium");
        generated.put("generated-columns", "id");
        assertThatThrownBy(() -> source(envelope(), generated))
                .hasStackTraceContaining("Declare key_<column> copies")
                .hasStackTraceContaining("omit these fields from the schema and generated-columns");
        options.put("scan.change-stream.name", " changes");
        assertThatThrownBy(() -> source(envelope(), options))
                .hasStackTraceContaining("scan.change-stream.name must not have leading");
    }

    @Test
    void refusesANotNullImageFieldOutsideTheKeyCopies() {
        DataType image =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.BIGINT().notNull()),
                        DataTypes.FIELD("name", DataTypes.STRING().notNull()));
        Map<String, String> options = changeStreamOptions("debezium");
        List<Column> columns =
                List.of(
                        Column.physical("before", image),
                        Column.physical("after", image),
                        Column.physical("op", DataTypes.STRING()),
                        Column.physical("key_id", DataTypes.BIGINT().notNull()));
        assertThatThrownBy(() -> source(ResolvedSchema.of(columns), options))
                .hasStackTraceContaining(
                        "scan.change-stream.changelog-mode=debezium: image field 'name' is NOT NULL")
                .hasStackTraceContaining("whenever a change does not send its value")
                .hasStackTraceContaining("Declare it nullable");
        // The same field without a key_ copy is not known to be a key, so it is refused too.
        assertThatThrownBy(() -> source(ResolvedSchema.of(columns.subList(0, 3)), options))
                .hasStackTraceContaining("image field 'id' is NOT NULL")
                .hasStackTraceContaining(
                        "if it is a primary-key column, copy every primary-key column as key_<column>")
                .hasStackTraceContaining("checked only against records");
        DataType nullableName =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.BIGINT().notNull()),
                        DataTypes.FIELD("name", DataTypes.STRING()));
        assertThat(
                        source(
                                ResolvedSchema.of(
                                        Column.physical("before", nullableName),
                                        Column.physical("after", nullableName),
                                        Column.physical("op", DataTypes.STRING()),
                                        Column.physical("key_id", DataTypes.BIGINT().notNull())),
                                options))
                .isInstanceOf(SpannerChangeStreamDynamicSource.class);
    }

    private static Map<String, String> keyPrefix(String prefix) {
        Map<String, String> options = changeStreamOptions("debezium");
        options.put("scan.change-stream.debezium.key-prefix", prefix);
        return options;
    }

    @Test
    void aConfiguredKeyPrefixChangesOnlyTheNamesOfTheKeyCopies() throws Exception {
        ResolvedSchema renamed =
                envelope(
                        Column.physical("pk_name", DataTypes.STRING()),
                        Column.physical("pk_id", DataTypes.BIGINT()));
        ResolvedSchema released =
                envelope(
                        Column.physical("key_name", DataTypes.STRING()),
                        Column.physical("key_id", DataTypes.BIGINT()));
        for (ModType type : List.of(ModType.INSERT, ModType.UPDATE, ModType.DELETE)) {
            List<RowData> rows = deserialize(renamed, keyPrefix("pk_"), people(type, true));
            // after, op, before and the two copies, which a delete takes from its before image.
            assertThat(rows).hasSize(1);
            assertThat(rows.get(0).getString(3).toString()).isEqualTo("Ada");
            assertThat(rows.get(0).getLong(4)).isEqualTo(1L);
            assertThat(rows)
                    .isEqualTo(
                            deserialize(
                                    released, changeStreamOptions("debezium"), people(type, true)));
        }
        var dynamic = (SpannerChangeStreamDynamicSource) source(renamed, keyPrefix("pk_"));
        assertThat(dynamic.copy()).isEqualTo(dynamic).hasSameHashCodeAs(dynamic);
        // Copies stay optional whatever the prefix.
        assertThat(source(envelope(), keyPrefix("pk_")))
                .isInstanceOf(SpannerChangeStreamDynamicSource.class);
        assertThatThrownBy(
                        () ->
                                deserialize(
                                        envelope(Column.physical("pk_name", DataTypes.STRING())),
                                        keyPrefix("pk_"),
                                        people(ModType.INSERT, true)))
                .hasMessageContaining("record primary key differs")
                .hasMessageContaining("the key copies in SQL");
    }

    @Test
    void refusesLayoutsThatDoNotFollowTheConfiguredKeyPrefix() {
        assertThatThrownBy(
                        () ->
                                source(
                                        envelope(Column.physical("key_id", DataTypes.BIGINT())),
                                        keyPrefix("pk_")))
                .hasStackTraceContaining("unexpected column 'key_id'")
                .hasStackTraceContaining(
                        "and pk_<column>, whose prefix scan.change-stream.debezium.key-prefix"
                                + " sets");
        assertThatThrownBy(
                        () ->
                                source(
                                        envelope(Column.physical("pk_id", DataTypes.BIGINT())),
                                        changeStreamOptions("debezium")))
                .hasStackTraceContaining("unexpected column 'pk_id'")
                .hasStackTraceContaining("and key_<column>, whose prefix");
        for (Column mistyped :
                List.of(
                        Column.physical("pk_id", DataTypes.STRING()),
                        Column.physical("pk_id", DataTypes.BIGINT().notNull()))) {
            assertThatThrownBy(() -> source(envelope(mistyped), keyPrefix("pk_")))
                    .hasStackTraceContaining(
                            "pk_id must copy an image field of the same type and nullability");
        }
        for (String blank : List.of("", " ")) {
            assertThatThrownBy(() -> source(envelope(), keyPrefix(blank)))
                    .hasStackTraceContaining(
                            "scan.change-stream.debezium.key-prefix must not be blank");
        }
        assertThatThrownBy(() -> source(withPrimaryKey(), keyPrefix("pk_")))
                .hasStackTraceContaining("optional pk_<column> copies");
        Map<String, String> generated = keyPrefix("pk_");
        generated.put("generated-columns", "id");
        assertThatThrownBy(() -> source(envelope(), generated))
                .hasStackTraceContaining("Declare pk_<column> copies");
        DataType notNullId = DataTypes.ROW(DataTypes.FIELD("id", DataTypes.BIGINT().notNull()));
        assertThatThrownBy(
                        () ->
                                source(
                                        ResolvedSchema.of(
                                                Column.physical("before", notNullId),
                                                Column.physical("after", notNullId),
                                                Column.physical("op", DataTypes.STRING())),
                                        keyPrefix("pk_")))
                .hasStackTraceContaining("without a pk_<column> copy")
                .hasStackTraceContaining("copy every primary-key column as pk_<column>");
    }

    @Test
    void refusesAKeyPrefixThatGivesAnEnvelopeColumnASecondMeaning() {
        // ts_ms would otherwise be filled with the processing time, and never with the key.
        DataType image =
                DataTypes.ROW(
                        DataTypes.FIELD("ms", DataTypes.BIGINT()),
                        DataTypes.FIELD("name", DataTypes.STRING()));
        for (DataType declared : List.of(DataTypes.BIGINT(), DataTypes.STRING())) {
            List<Column> columns =
                    List.of(
                            Column.physical("before", image),
                            Column.physical("after", image),
                            Column.physical("op", DataTypes.STRING()),
                            Column.physical("ts_ms", declared));
            assertThatThrownBy(() -> source(ResolvedSchema.of(columns), keyPrefix("ts_")))
                    .hasStackTraceContaining(
                            "scan.change-stream.debezium.key-prefix=ts_ makes column 'ts_ms' both"
                                    + " the envelope column and the copy of image field 'ms'");
        }
        // The required op column is no exception.
        DataType shortName = DataTypes.ROW(DataTypes.FIELD("p", DataTypes.STRING()));
        assertThatThrownBy(
                        () ->
                                source(
                                        ResolvedSchema.of(
                                                Column.physical("before", shortName),
                                                Column.physical("after", shortName),
                                                Column.physical("op", DataTypes.STRING())),
                                        keyPrefix("o")))
                .hasStackTraceContaining("makes column 'op' both the envelope column");
        // The same prefix is unambiguous while no declared envelope column names an image field.
        assertThat(
                        source(
                                envelope(
                                        Column.physical("ts_ms", DataTypes.BIGINT()),
                                        Column.physical("ts_id", DataTypes.BIGINT())),
                                keyPrefix("ts_")))
                .isInstanceOf(SpannerChangeStreamDynamicSource.class);
    }

    @Test
    void refusesAKeyPrefixInTheModesWithoutKeyCopies() {
        for (String mode : List.of("full", "upsert")) {
            // The released name is refused too: the option is refused for being set.
            for (String prefix : List.of("pk_", "key_")) {
                Map<String, String> options = keyPrefix(prefix);
                options.put("scan.change-stream.changelog-mode", mode);
                assertThatThrownBy(() -> source(withPrimaryKey(), options))
                        .hasStackTraceContaining(
                                "scan.change-stream.debezium.key-prefix is incompatible with"
                                        + " scan.change-stream.changelog-mode="
                                        + mode);
            }
        }
    }

    @Test
    void namesTheDebeziumOptionAndExplainsHowToReferToImageFields() {
        for (String option :
                List.of(
                        "json-field-paths",
                        "uuid-field-paths",
                        "proto-type-names",
                        "enum-type-names",
                        "generated-columns")) {
            Map<String, String> options = changeStreamOptions("debezium");
            options.put(
                    option,
                    option.endsWith("-type-names") ? "before.name:example.Name" : "before.name");
            assertThatThrownBy(() -> source(envelope(), options))
                    .hasStackTraceContaining(option + " names unknown image fields [before.name]")
                    .hasStackTraceContaining("without the 'before.' or 'after.' prefix");
        }
    }

    private static List<RowData> deserialize(
            ResolvedSchema schema, Map<String, String> options, DataChangeRecord change)
            throws Exception {
        var provider =
                (SourceProvider)
                        ((ScanTableSource) source(schema, options))
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        @SuppressWarnings("unchecked")
        var reader =
                (SpannerChangeStreamDeserializationSchema<RowData>)
                        TestSources.changeStreamConfig(runtimeSource(provider.createSource()))
                                .getDeserializer();
        List<RowData> rows = new ArrayList<>();
        reader.deserialize(change, new ListCollector<>(rows));
        return rows;
    }

    /** A change of the row (1, Ada), whose key is {@code id} and, if asked, {@code name}. */
    private static DataChangeRecord people(ModType type, boolean nameIsKey) {
        String keys = nameIsKey ? "{\"id\":\"1\",\"name\":\"Ada\"}" : "{\"id\":\"1\"}";
        String values = nameIsKey ? "{}" : "{\"name\":\"Ada\"}";
        return DataChangeRecord.builder()
                .tableName("people")
                .columnTypes(
                        List.of(
                                new DataChangeRecord.ColumnType(
                                        "id", "{\"code\":\"INT64\"}", true, 1),
                                new DataChangeRecord.ColumnType(
                                        "name", "{\"code\":\"STRING\"}", nameIsKey, 2)))
                .valueCaptureType(ValueCaptureType.NEW_ROW_AND_OLD_VALUES)
                .modType(type)
                .mods(
                        List.of(
                                new Mod(
                                        keys,
                                        type == ModType.DELETE ? null : values,
                                        type == ModType.INSERT ? null : values)))
                .recordSequence("01")
                .serverTransactionId("tx")
                .commitTimestamp(Instant.EPOCH)
                .numberOfRecordsInTransaction(1)
                .numberOfPartitionsInTransaction(1)
                .transactionTag("")
                .systemTransaction(false)
                .lastRecordInTransactionInPartition(true)
                .build();
    }

    @Test
    void verifiesTheCompleteKeyCopySetAgainstRecordMetadata() {
        for (boolean nameIsKey : List.of(true, false)) {
            assertThatThrownBy(
                            () ->
                                    deserialize(
                                            envelope(
                                                    Column.physical(
                                                            "key_name", DataTypes.STRING())),
                                            changeStreamOptions("debezium"),
                                            people(ModType.INSERT, nameIsKey)))
                    .hasNoCause()
                    .hasMessageContaining("record primary key differs")
                    .hasMessageContaining("the key copies in SQL");
        }
    }

    @Test
    void validatesChangeStreamModeOptionsAndUpsertKeys() throws Exception {
        Map<String, String> missingName = options();
        missingName.put("scan.mode", "change-stream");
        missingName.put("scan.change-stream.changelog-mode", "full");
        assertThatThrownBy(() -> source(SCHEMA, missingName))
                .hasStackTraceContaining("scan.change-stream.name is required");

        Map<String, String> missingMode = options();
        missingMode.put("scan.mode", "change-stream");
        missingMode.put("scan.change-stream.name", "people_changes");
        assertThatThrownBy(() -> source(SCHEMA, missingMode))
                .hasStackTraceContaining("scan.change-stream.changelog-mode is required");

        Map<String, String> upsert = changeStreamOptions("upsert");
        assertThatThrownBy(() -> source(SCHEMA, upsert))
                .hasStackTraceContaining("upsert requires a PRIMARY KEY");
        org.apache.flink.table.connector.ChangelogMode upsertMode =
                ((ScanTableSource) source(withPrimaryKey(), upsert)).getChangelogMode();
        assertThat(upsertMode.getContainedKinds())
                .contains(
                        org.apache.flink.types.RowKind.INSERT,
                        org.apache.flink.types.RowKind.UPDATE_AFTER,
                        org.apache.flink.types.RowKind.DELETE)
                .doesNotContain(org.apache.flink.types.RowKind.UPDATE_BEFORE);
        try {
            assertThat(
                            org.apache.flink.table.connector.ChangelogMode.class
                                    .getMethod("keyOnlyDeletes")
                                    .invoke(upsertMode))
                    .isEqualTo(true);
        } catch (NoSuchMethodException ignored) {
            // Flink 1.20 does not expose the Flink 2 key-only-delete declaration bit.
        }

        Map<String, String> bounded = options();
        bounded.put("scan.change-stream.name", "people_changes");
        assertThatThrownBy(() -> source(SCHEMA, bounded))
                .hasStackTraceContaining(
                        "scan.change-stream.name is incompatible with scan.mode=bounded");

        Map<String, String> incompatible = changeStreamOptions("full");
        incompatible.put("scan.index", "by_name");
        assertThatThrownBy(() -> source(SCHEMA, incompatible))
                .hasStackTraceContaining("scan.index is incompatible with scan.mode=change-stream");
    }

    @Test
    void rejectsEveryOptionOwnedByTheOtherScanMode() {
        for (Map.Entry<String, String> entry : CHANGE_STREAM_OWNED_OPTIONS.entrySet()) {
            Map<String, String> bounded = options();
            bounded.put(entry.getKey(), entry.getValue());
            assertThatThrownBy(() -> source(SCHEMA, bounded))
                    .as(entry.getKey())
                    .hasStackTraceContaining(
                            entry.getKey() + " is incompatible with scan.mode=bounded");
        }

        Map<String, String> boundedOnly =
                Map.ofEntries(
                        Map.entry("scan.index", "by_name"),
                        Map.entry("scan.partition.max-partitions", "12"),
                        Map.entry("scan.partition.size-bytes", "2 mb"),
                        Map.entry("scan.max-rows-per-fetch", "200"),
                        Map.entry("scan.max-bytes-per-fetch", "8 mb"),
                        Map.entry("scan.data-boost-enabled", "true"),
                        Map.entry("scan.timestamp-bound.read-timestamp", "2026-08-13T00:00:00Z"),
                        Map.entry("scan.timestamp-bound.exact-staleness", "15 s"),
                        Map.entry("lookup.async", "false"),
                        Map.entry("lookup.cache", "NONE"),
                        Map.entry("lookup.max-retries", "3"),
                        Map.entry("lookup.partial-cache.expire-after-access", "1 min"),
                        Map.entry("lookup.partial-cache.expire-after-write", "1 min"),
                        Map.entry("lookup.partial-cache.cache-missing-key", "true"),
                        Map.entry("lookup.partial-cache.max-rows", "100"),
                        Map.entry("lookup.full-cache.reload-strategy", "PERIODIC"),
                        Map.entry("lookup.full-cache.periodic-reload.interval", "1 h"),
                        Map.entry("lookup.full-cache.periodic-reload.schedule-mode", "FIXED_DELAY"),
                        Map.entry("lookup.full-cache.timed-reload.iso-time", "10:15"),
                        Map.entry("lookup.full-cache.timed-reload.interval-in-days", "1"));
        for (Map.Entry<String, String> entry : boundedOnly.entrySet()) {
            Map<String, String> changeStream = changeStreamOptions("full");
            changeStream.put(entry.getKey(), entry.getValue());
            assertThatThrownBy(() -> source(SCHEMA, changeStream))
                    .as(entry.getKey())
                    .hasStackTraceContaining(
                            entry.getKey() + " is incompatible with scan.mode=change-stream");
        }
    }

    /**
     * Spanner change streams watch a generated column only when it is part of the primary key
     * (measured on the emulator; the service documents the same), so a non-key one is refused when
     * the table is planned rather than on the first record.
     */
    @Test
    void aChangeStreamTableRefusesANonKeyGeneratedColumnButReadsAGeneratedKey() {
        Map<String, String> nonKey = changeStreamOptions("full");
        nonKey.put("generated-columns", "name");
        assertThatThrownBy(() -> source(withPrimaryKey(), nonKey))
                .hasStackTraceContaining(
                        "scan.mode=change-stream cannot read the generated columns [name],"
                                + " which are outside the declared PRIMARY KEY");

        Map<String, String> key = changeStreamOptions("full");
        key.put("generated-columns", "id");
        assertThat(source(withPrimaryKey(), key)).isInstanceOf(ScanTableSource.class);
        // The check sees only the key the DDL declares, so the same column is refused without it.
        assertThatThrownBy(() -> source(SCHEMA, key))
                .hasStackTraceContaining("cannot read the generated columns [id]")
                .hasStackTraceContaining("Declare the table's Spanner primary key");

        Map<String, String> bounded = options();
        bounded.put("generated-columns", "name");
        assertThat(source(withPrimaryKey(), bounded)).isInstanceOf(ScanTableSource.class);
    }

    @Test
    void validatesChangeStreamTimestampOptionPairs() {
        Map<String, String> missing = changeStreamOptions("full");
        missing.put("scan.startup.mode", "timestamp");
        assertThatThrownBy(() -> source(SCHEMA, missing))
                .hasStackTraceContaining("scan.startup.timestamp-millis is required");

        Map<String, String> stray = changeStreamOptions("full");
        stray.put("scan.startup.timestamp-millis", "1000");
        assertThatThrownBy(() -> source(SCHEMA, stray))
                .hasStackTraceContaining(
                        "scan.startup.timestamp-millis may be set only when the corresponding mode is timestamp");

        Map<String, String> fallback = changeStreamOptions("full");
        fallback.put("scan.resume-fallback.timestamp-millis", "1000");
        assertThatThrownBy(() -> source(SCHEMA, fallback))
                .hasStackTraceContaining("requires scan.resume-fallback.mode=timestamp");
    }

    private static ResolvedSchema coordinateSchema(
            DataType commitType, DataType sequenceType, DataType modNumberType) {
        return new ResolvedSchema(
                Arrays.asList(
                        Column.physical("commit_ts", commitType),
                        Column.physical("id", DataTypes.BIGINT().notNull()),
                        Column.physical("record_sequence", sequenceType),
                        Column.physical("name", DataTypes.STRING()),
                        Column.physical("mod_number", modNumberType)),
                Collections.emptyList(),
                UniqueConstraint.primaryKey("pk", Arrays.asList("id")));
    }

    private static ResolvedSchema coordinateSchema() {
        return coordinateSchema(
                DataTypes.TIMESTAMP_LTZ(9).notNull(),
                DataTypes.STRING().notNull(),
                DataTypes.INT().notNull());
    }

    private static Map<String, String> coordinateOptions() {
        Map<String, String> options = changeStreamOptions("upsert");
        options.put("scan.change-stream.commit-timestamp-column", "commit_ts");
        options.put("scan.change-stream.sequence-column", "record_sequence");
        options.put("scan.change-stream.mod-number-column", "mod_number");
        return options;
    }

    @Test
    void leavesTheCoordinateColumnsOutOfTheWatchedSchema() throws Exception {
        ScanTableSource dynamic = (ScanTableSource) source(coordinateSchema(), coordinateOptions());

        assertThat(dynamic.copy()).isEqualTo(dynamic).hasSameHashCodeAs(dynamic);
        assertThat(dynamic)
                .extracting("schema")
                .extracting("columns")
                .asList()
                .extracting("name")
                .containsExactly("id", "name");
        // What the job runs with, not only what the planner holds: the deserializer the runtime
        // provider builds carries the same coordinate columns, and its converter refuses them.
        SpannerChangeStreamSourceConfig<?> config =
                TestSources.changeStreamConfig(
                        runtimeSource(
                                ((SourceProvider)
                                                dynamic.getScanRuntimeProvider(
                                                        ScanRuntimeProviderContext.INSTANCE))
                                        .createSource()));
        assertThat(config.getDeserializer())
                .extracting("coordinateColumns")
                .isNotNull()
                .isEqualTo(
                        org.assertj.core.util.introspection.PropertyOrFieldSupport.EXTRACTION
                                .getValueOf("layout.coordinateColumns", dynamic));
        assertThat(config.getDeserializer())
                .extracting("converter.coordinateColumns")
                .asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.COLLECTION)
                .containsExactlyInAnyOrder("commit_ts", "record_sequence", "mod_number");
        assertThat(dynamic)
                .extracting("layout.coordinateColumns")
                .hasFieldOrPropertyWithValue("commitTimestampIndex", 0)
                .hasFieldOrPropertyWithValue("sequenceIndex", 2)
                .hasFieldOrPropertyWithValue("modNumberIndex", 4)
                .hasFieldOrPropertyWithValue("dataPhysicalIndexes", new int[] {1, 3});

        // One coordinate alone is accepted, and a nullable declaration as well: the source fills
        // the column on every row. The columns no option names stay watched.
        Map<String, String> commitOnly = changeStreamOptions("upsert");
        commitOnly.put("scan.change-stream.commit-timestamp-column", "commit_ts");
        assertThat(
                        source(
                                coordinateSchema(
                                        DataTypes.TIMESTAMP_LTZ(9),
                                        DataTypes.STRING(),
                                        DataTypes.BIGINT()),
                                commitOnly))
                .extracting("schema")
                .extracting("columns")
                .asList()
                .extracting("name")
                .containsExactly("id", "record_sequence", "name", "mod_number");
    }

    @Test
    void rejectsACoordinateColumnTheTableCannotHold() {
        Map<String, String> undeclared = coordinateOptions();
        undeclared.put("scan.change-stream.sequence-column", "seq");
        assertThatThrownBy(() -> source(coordinateSchema(), undeclared))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.sequence-column' names column 'seq', which the"
                                + " table does not declare");

        Map<String, String> key = coordinateOptions();
        key.put("scan.change-stream.mod-number-column", "id");
        assertThatThrownBy(() -> source(coordinateSchema(), key))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.mod-number-column' names the primary-key"
                                + " column 'id'");

        Map<String, String> blank = coordinateOptions();
        blank.put("scan.change-stream.commit-timestamp-column", " ");
        assertThatThrownBy(() -> source(coordinateSchema(), blank))
                .hasStackTraceContaining(
                        "scan.change-stream.commit-timestamp-column must not be blank");

        assertThatThrownBy(
                        () ->
                                source(
                                        coordinateSchema(
                                                DataTypes.TIMESTAMP_LTZ(3),
                                                DataTypes.STRING(),
                                                DataTypes.INT()),
                                        coordinateOptions()))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.commit-timestamp-column' names column"
                                + " 'commit_ts' of type TIMESTAMP_LTZ(3); declare it"
                                + " TIMESTAMP_LTZ(9).");
        assertThatThrownBy(
                        () ->
                                source(
                                        coordinateSchema(
                                                DataTypes.TIMESTAMP_LTZ(9),
                                                DataTypes.VARCHAR(20),
                                                DataTypes.INT()),
                                        coordinateOptions()))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.sequence-column' names column"
                                + " 'record_sequence' of type VARCHAR(20); declare it STRING.");
        assertThatThrownBy(
                        () ->
                                source(
                                        coordinateSchema(
                                                DataTypes.TIMESTAMP_LTZ(9),
                                                DataTypes.STRING(),
                                                DataTypes.BIGINT()),
                                        coordinateOptions()))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.mod-number-column' names column"
                                + " 'mod_number' of type BIGINT; declare it INT.");
    }

    @Test
    void rejectsTheCoordinateColumnsInFullMode() {
        // A full-mode retraction must repeat the row it withdraws; a coordinate column would carry
        // the retracting change's coordinates instead.
        Map<String, String> options = coordinateOptions();
        options.put("scan.change-stream.changelog-mode", "full");

        assertThatThrownBy(() -> source(coordinateSchema(), options))
                .hasStackTraceContaining(
                        "are valid only when scan.change-stream.changelog-mode=upsert")
                .hasStackTraceContaining(
                        "Read the commit-timestamp, sequence and mod-number metadata columns instead");
    }

    @Test
    void rejectsATypeMarkerOnACoordinateColumnUnderBothOptionKeys() {
        // Without the check the marker's own validation runs over the watched columns only, and
        // reports a column the DDL declares as unknown.
        for (Map.Entry<String, String> marker :
                Arrays.asList(
                        Map.entry("uuid-field-paths", "record_sequence"),
                        Map.entry("json-field-paths", "record_sequence"),
                        Map.entry("generated-columns", "commit_ts"))) {
            Map<String, String> options = coordinateOptions();
            options.put(marker.getKey(), marker.getValue());
            assertThatThrownBy(() -> source(coordinateSchema(), options))
                    .as(marker.getKey())
                    .hasStackTraceContaining(
                            marker.getKey() + " names '" + marker.getValue() + "', a column")
                    .hasStackTraceContaining("scan.change-stream.");
        }
    }

    private static Map<String, String> changeStreamOptions(String changelogMode) {
        Map<String, String> options = options();
        options.put("scan.mode", "change-stream");
        options.put("scan.change-stream.name", "people_changes");
        options.put("scan.change-stream.changelog-mode", changelogMode);
        return options;
    }

    @Test
    void mapsEveryScanOptionAndSourceParallelism() {
        Map<String, String> options = options();
        options.put("scan.partition.max-partitions", "12");
        options.put("scan.partition.size-bytes", "2 mb");
        options.put("scan.max-rows-per-fetch", "200");
        options.put("scan.max-bytes-per-fetch", "8 mb");
        options.put("scan.data-boost-enabled", "true");
        options.put("scan.rpc-priority", "low");
        options.put("scan.timestamp-bound.exact-staleness", "15 s");
        options.put("scan.parallelism", "3");
        ScanTableSource source = (ScanTableSource) source(SCHEMA, options);
        SourceProvider provider =
                (SourceProvider) source.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        SpannerSourceConfig<?> config =
                ((SpannerBatchReadSource<?>) runtimeSource(provider.createSource())).getConfig();

        assertThat(config.getPartitionOptions().getMaxPartitions()).isEqualTo(12);
        assertThat(config.getPartitionOptions().getPartitionSizeBytes())
                .isEqualTo(2L * 1024 * 1024);
        assertThat(config.getMaxRowsPerFetch()).isEqualTo(200);
        assertThat(config.getMaxBytesPerFetch()).isEqualTo(8L * 1024 * 1024);
        assertThat(config.isDataBoostEnabled()).isTrue();
        assertThat(config.getRpcPriority()).isEqualTo(SpannerRpcPriority.LOW);
        assertThat(config.getTimestampBound().getExactStaleness(TimeUnit.SECONDS)).isEqualTo(15);
        assertThat(provider.getParallelism()).contains(3);
        assertThat(source.copy()).isEqualTo(source).hasSameHashCodeAs(source);
    }

    @Test
    void routesTheBoundedScansReadsByTheDirectedReadOption() {
        Map<String, String> options = options();
        options.put("directed-read", TestDirectedReads.US_EAST1_READ_ONLY_JSON);

        SpannerSourceConfig<?> config = builtSource(SCHEMA, options);

        assertThat(config.getOpener())
                .extracting("directedReadOptions")
                .isEqualTo(TestDirectedReads.US_EAST1_READ_ONLY);
        assertThat(config.getPlannerFactory())
                .extracting("directedReadOptions")
                .isEqualTo(TestDirectedReads.US_EAST1_READ_ONLY);
    }

    @Test
    void routesTheChangeStreamsQueriesByTheDirectedReadOption() {
        Map<String, String> options = changeStreamOptions("full");
        options.put("directed-read", TestDirectedReads.US_EAST1_READ_ONLY_JSON);
        ScanTableSource dynamic = (ScanTableSource) source(SCHEMA, options);
        SpannerChangeStreamSourceConfig<?> config =
                TestSources.changeStreamConfig(
                        runtimeSource(
                                ((SourceProvider)
                                                dynamic.getScanRuntimeProvider(
                                                        ScanRuntimeProviderContext.INSTANCE))
                                        .createSource()));

        assertThat(config.getQueryClientFactory())
                .extracting("directedReadOptions")
                .isEqualTo(TestDirectedReads.US_EAST1_READ_ONLY);
        assertThat(config.getCoordinatorClientFactory())
                .extracting("directedReadOptions")
                .isEqualTo(TestDirectedReads.US_EAST1_READ_ONLY);
        assertThat(dynamic.copy()).isEqualTo(dynamic).hasSameHashCodeAs(dynamic);
        assertThat(dynamic).isNotEqualTo(source(SCHEMA, changeStreamOptions("full")));
    }

    @Test
    void refusesADirectedReadValueThatSelectsNoReplicaInEitherScanMode() {
        Map<String, String> bounded = options();
        bounded.put("directed-read", "{}");
        Map<String, String> changeStream = changeStreamOptions("full");
        changeStream.put("directed-read", "{\"excludeReplicas\":{}}");

        assertThatThrownBy(() -> source(SCHEMA, bounded))
                .hasStackTraceContaining(
                        "Option 'directed-read' is invalid: the value must set includeReplicas or excludeReplicas");
        assertThatThrownBy(() -> source(SCHEMA, changeStream))
                .hasStackTraceContaining(
                        "Option 'directed-read' is invalid: the value must name at least one replica"
                                + " selection in excludeReplicas");
    }

    @Test
    void aSinkAcceptsTheDirectedReadOptionItHasNoReadsFor() {
        Map<String, String> options = options();
        options.put("directed-read", TestDirectedReads.US_EAST1_READ_ONLY_JSON);

        assertThat(sink(SCHEMA, options)).isNotNull();
    }

    @Test
    void scanIndexDefersThePhysicalReadUntilLiveMetadataIsAvailable() {
        Map<String, String> options = options();
        options.put("scan.index", "records_by_name");

        SpannerSourceConfig<?> config = builtSource(SCHEMA, options);

        assertThat(config.getReadOperation().toString())
                .contains("deferred read")
                .contains("records_by_name");
    }

    @Test
    void rejectsABlankScanIndex() {
        Map<String, String> options = options();
        options.put("scan.index", "  ");

        assertThatThrownBy(() -> source(SCHEMA, options))
                .hasStackTraceContaining("scan.index must not be blank");
    }

    @Test
    void projectionChangesThePhysicalReadAndZeroProjectionUsesACarrier() {
        SpannerDynamicSource projected = (SpannerDynamicSource) source(SCHEMA, options());
        projected.applyProjection(
                new int[][] {{1}}, DataTypes.ROW(DataTypes.FIELD("name", DataTypes.STRING())));
        assertThat(built(projected).getReadOperation().getColumns()).containsExactly("name");

        SpannerDynamicSource zero = (SpannerDynamicSource) source(SCHEMA, options());
        zero.applyProjection(new int[0][], DataTypes.ROW());
        assertThat(built(zero).getReadOperation().getColumns()).containsExactly("id");
    }

    private static SpannerSourceConfig<?> built(SpannerDynamicSource source) {
        SourceProvider provider =
                (SourceProvider) source.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        return ((SpannerBatchReadSource<?>) runtimeSource(provider.createSource())).getConfig();
    }

    @Test
    void rejectsConflictingTimestampBounds() {
        Map<String, String> options = options();
        options.put("scan.timestamp-bound.read-timestamp", "2026-08-11T00:00:00Z");
        options.put("scan.timestamp-bound.exact-staleness", "1 s");

        assertThatThrownBy(() -> source(SCHEMA, options))
                .hasStackTraceContaining("mutually exclusive");
    }

    @Test
    void mapsAReadTimestampAndRejectsInvalidSnapshotBounds() {
        Map<String, String> timestamp = options();
        timestamp.put("scan.timestamp-bound.read-timestamp", "2026-08-11T00:00:00.123456789Z");
        assertThat(builtSource(SCHEMA, timestamp).getTimestampBound().getReadTimestamp().toString())
                .isEqualTo("2026-08-11T00:00:00.123456789Z");

        Map<String, String> invalidTimestamp = options();
        invalidTimestamp.put("scan.timestamp-bound.read-timestamp", "not-a-timestamp");
        assertThatThrownBy(() -> source(SCHEMA, invalidTimestamp))
                .hasStackTraceContaining("Invalid scan timestamp");

        Map<String, String> zeroStaleness = options();
        zeroStaleness.put("scan.timestamp-bound.exact-staleness", "0 s");
        assertThatThrownBy(() -> source(SCHEMA, zeroStaleness))
                .hasStackTraceContaining("exact-staleness must be positive");
    }

    @Test
    void namesTheOptionKeyWhenASinkValueIsRejected() {
        // 'sink.buffer-flush.max-cells' maps onto maxBatchCells — a rename, so the builder's own
        // message is unreadable from a WITH clause without the option key in front of it.
        Map<String, String> options = options();
        options.put("sink.buffer-flush.max-cells", "0");

        assertThatThrownBy(() -> sink(SCHEMA, options))
                .hasStackTraceContaining("Option 'sink.buffer-flush.max-cells' is invalid")
                .hasStackTraceContaining("maxBatchCells must be positive");

        Map<String, String> ordering = options();
        ordering.put("sink.ordering-mode", "per-row");
        assertThatThrownBy(() -> sink(SCHEMA, ordering))
                .hasStackTraceContaining(
                        "Could not parse value 'per-row' for key 'sink.ordering-mode'");

        Map<String, String> recovery = options();
        recovery.put("sink.recovery.max-attempts", "0");
        assertThatThrownBy(() -> sink(SCHEMA, recovery))
                .hasStackTraceContaining("Option 'sink.recovery.max-attempts' is invalid")
                .hasStackTraceContaining("recoveryMaxAttempts must be positive");

        Map<String, String> timeout = options();
        timeout.put("sink.batch-write.timeout", "500 micros");
        assertThatThrownBy(() -> sink(SCHEMA, timeout))
                .hasStackTraceContaining("Option 'sink.batch-write.timeout' is invalid")
                .hasStackTraceContaining("batchWriteTimeout must be at least 1 millisecond");

        Map<String, String> tag = options();
        tag.put("sink.transaction-tag", "_backfill");
        assertThatThrownBy(() -> sink(SCHEMA, tag))
                .hasStackTraceContaining("Option 'sink.transaction-tag' is invalid")
                .hasStackTraceContaining("transactionTag must not start with an underscore");
    }

    @Test
    void namesTheOptionKeyWhenAScanValueIsRejected() {
        Map<String, String> options = options();
        options.put("scan.partition.max-partitions", "0");

        assertThatThrownBy(() -> builtSource(SCHEMA, options))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'scan.partition.max-partitions' is invalid")
                .hasMessageContaining("maxPartitions must be positive");

        Map<String, String> partitionSize = options();
        partitionSize.put("scan.partition.size-bytes", "0 b");
        assertThatThrownBy(() -> builtSource(SCHEMA, partitionSize))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'scan.partition.size-bytes' is invalid")
                .hasMessageContaining("partitionSizeBytes must be positive");

        Map<String, String> maxRows = options();
        maxRows.put("scan.max-rows-per-fetch", "0");
        assertThatThrownBy(() -> builtSource(SCHEMA, maxRows))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'scan.max-rows-per-fetch' is invalid")
                .hasMessageContaining("maxRowsPerFetch must be positive");

        Map<String, String> maxBytes = options();
        maxBytes.put("scan.max-bytes-per-fetch", "0 b");
        assertThatThrownBy(() -> builtSource(SCHEMA, maxBytes))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'scan.max-bytes-per-fetch' is invalid")
                .hasMessageContaining("maxBytesPerFetch must be positive");
    }

    @Test
    void namesTheOptionKeyWhenTheBoundLiesOutsideSpannersTimestampRange() {
        Map<String, String> options = changeStreamOptions("full");
        options.put("scan.bounded.timestamp-millis", String.valueOf(Long.MAX_VALUE));

        assertThatThrownBy(
                        () ->
                                ((ScanTableSource) source(SCHEMA, options))
                                        .getScanRuntimeProvider(
                                                ScanRuntimeProviderContext.INSTANCE))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'scan.bounded.timestamp-millis' is invalid")
                .hasMessageContaining("boundedTimestamp must lie within Spanner's TIMESTAMP range");
    }

    @Test
    void namesTheOptionKeyWhenAChangeStreamValueIsRejected() {
        Map<String, String> options = changeStreamOptions("full");
        options.put("scan.max-concurrent-queries-per-subtask", "0");

        assertThatThrownBy(
                        () ->
                                ((ScanTableSource) source(SCHEMA, options))
                                        .getScanRuntimeProvider(
                                                ScanRuntimeProviderContext.INSTANCE))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'scan.max-concurrent-queries-per-subtask' is invalid")
                .hasMessageContaining("maxConcurrentQueriesPerSubtask must be positive");

        Map<String, String> timeout = changeStreamOptions("full");
        timeout.put("scan.first-checkpoint-timeout", "300000 d");
        assertThatThrownBy(
                        () ->
                                ((ScanTableSource) source(SCHEMA, timeout))
                                        .getScanRuntimeProvider(
                                                ScanRuntimeProviderContext.INSTANCE))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'scan.first-checkpoint-timeout' is invalid")
                .hasMessageContaining("firstCheckpointTimeout must be at most");
    }

    @Test
    void anUnsetPartitionHandOffWaitsForACheckpointWithTheBuildersTimeout() {
        ScanTableSource dynamic = (ScanTableSource) source(SCHEMA, changeStreamOptions("full"));
        SpannerChangeStreamSourceConfig<?> config =
                TestSources.changeStreamConfig(
                        runtimeSource(
                                ((SourceProvider)
                                                dynamic.getScanRuntimeProvider(
                                                        ScanRuntimeProviderContext.INSTANCE))
                                        .createSource()));

        assertThat(config.getPartitionHandoff()).isEqualTo(PartitionHandoff.AFTER_CHECKPOINT);
        assertThat(config.getFirstCheckpointTimeout()).isEqualTo(Duration.ofMinutes(10));
    }

    @Test
    void parsesTheDocumentedHandOffSpellingsAndTellsSourcesApartByThem() {
        Map<String, String> afterCheckpoint = changeStreamOptions("full");
        afterCheckpoint.put("scan.change-stream.partition-handoff", "after-checkpoint");
        ScanTableSource waiting = (ScanTableSource) source(SCHEMA, afterCheckpoint);
        assertThat(
                        TestSources.changeStreamConfig(
                                        runtimeSource(
                                                ((SourceProvider)
                                                                waiting.getScanRuntimeProvider(
                                                                        ScanRuntimeProviderContext
                                                                                .INSTANCE))
                                                        .createSource()))
                                .getPartitionHandoff())
                .isEqualTo(PartitionHandoff.AFTER_CHECKPOINT);

        Map<String, String> immediate = changeStreamOptions("full");
        immediate.put("scan.change-stream.partition-handoff", "immediate");
        Map<String, String> timeout = changeStreamOptions("full");
        timeout.put("scan.first-checkpoint-timeout", "3 min");
        DynamicTableSource unset = source(SCHEMA, changeStreamOptions("full"));
        assertThat(source(SCHEMA, immediate)).isNotEqualTo(unset);
        assertThat(source(SCHEMA, immediate).hashCode()).isNotEqualTo(unset.hashCode());
        assertThat(source(SCHEMA, timeout)).isNotEqualTo(unset);
        assertThat(source(SCHEMA, timeout).hashCode()).isNotEqualTo(unset.hashCode());
    }
}
