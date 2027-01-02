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
import org.apache.flink.table.connector.sink.abilities.SupportsWritingMetadata;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.abilities.SupportsReadingMetadata;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.factories.utils.FactoryMocks;
import org.apache.flink.table.runtime.connector.sink.SinkRuntimeProviderContext;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;
import org.apache.flink.table.types.DataType;

import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.bigtable.BigtableDataClients;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;
import io.github.flink.gcp.connector.bigtable.RowRanges;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.sink.BigtableMutateRowsSink;
import io.github.flink.gcp.connector.bigtable.sink.BigtableSinkConfig;
import io.github.flink.gcp.connector.bigtable.sink.BigtableWriterOptions;
import io.github.flink.gcp.connector.bigtable.sink.CreateDisposition;
import io.github.flink.gcp.connector.bigtable.sink.FixedDestinationResolver;
import io.github.flink.gcp.connector.bigtable.sink.GcRule;
import io.github.flink.gcp.connector.bigtable.sink.TableCreateOptions;
import io.github.flink.gcp.connector.bigtable.sink.TimestampGranularity;
import io.github.flink.gcp.connector.bigtable.sink.conditional.BigtableConditionalSink;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.BigtableReadModifyWriteSink;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.BigtableStagedSink;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.writer.SingleRowRequestConfig;
import io.github.flink.gcp.connector.bigtable.source.BigtableChangeStreamSource;
import io.github.flink.gcp.connector.bigtable.source.BigtableSourceConfig;
import io.github.flink.gcp.connector.bigtable.source.PartitionHandoff;
import io.github.flink.gcp.connector.bigtable.source.readrows.BigtableScanSource;
import io.github.flink.gcp.connector.bigtable.table.sink.BigtableDynamicSink;
import io.github.flink.gcp.connector.bigtable.table.source.BigtableChangeStreamDynamicSource;
import io.github.flink.gcp.connector.bigtable.table.source.BigtableChangeStreamEnvelopeSchema;
import io.github.flink.gcp.connector.bigtable.table.source.BigtableDynamicSource;
import org.assertj.core.api.AbstractThrowableAssert;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link BigtableDynamicTableFactory}.
 *
 * <p>Every rejection is asserted with {@code hasStackTraceContaining} and on a phrase only this
 * connector's own message carries. {@code FactoryUtil} wraps anything the factory throws in a
 * {@code ValidationException} whose own message is generic and carries a dump of the whole {@code
 * WITH} clause — so the actionable sentence arrives in the cause, and an assertion naming an option
 * key would be satisfied by that dump with the check deleted.
 */
class BigtableDynamicTableFactoryTest {

    private static final ResolvedSchema SCHEMA =
            ResolvedSchema.of(
                    Column.physical("rowkey", DataTypes.STRING()),
                    Column.physical(
                            "cf1",
                            DataTypes.ROW(
                                    DataTypes.FIELD("q1", DataTypes.STRING()),
                                    DataTypes.FIELD("q2", DataTypes.BIGINT()))));

    private static final TableDestination DESTINATION =
            TableDestination.of("my-project", "my-instance", "my-table");

    /**
     * Every option the Change Streams mode owns, one legal value each. Bounded mode rejects all of
     * them, and both directions are held to that: a sink can act on a Change Streams option no more
     * than a bounded source can. Adding one to {@code changeStreamSourceOptions()} without adding
     * it here leaves it untested rather than failing.
     */
    private static final List<Map.Entry<String, String>> CHANGE_STREAM_OWNED_OPTIONS =
            Arrays.asList(
                    Map.entry("scan.change-stream.changelog-mode", "envelope"),
                    Map.entry("scan.change-stream.debezium.input-mode", "envelope"),
                    Map.entry("scan.change-stream.debezium.key-prefix", "pk_"),
                    Map.entry("scan.startup.mode", "latest"),
                    Map.entry("scan.startup.timestamp-millis", "1000"),
                    Map.entry("scan.resume-fallback.mode", "earliest"),
                    Map.entry("scan.resume-fallback.timestamp-millis", "1000"),
                    Map.entry("scan.bounded.timestamp-millis", "2000"),
                    Map.entry("scan.max-concurrent-streams-per-subtask", "1"),
                    Map.entry("scan.first-checkpoint-timeout", "5 min"),
                    Map.entry("scan.change-stream.partition-handoff", "immediate"),
                    Map.entry("scan.change-stream.selected-cell.family", "state"),
                    Map.entry("scan.change-stream.selected-cell.qualifier-base64", "cQ=="),
                    Map.entry("scan.change-stream.selected-cell.source-cluster-id", "cluster-1"),
                    Map.entry("scan.change-stream.selected-cell.garbage-collection", "delete"),
                    Map.entry("scan.change-stream.commit-timestamp-column", "commit_ts"),
                    Map.entry("scan.change-stream.tie-breaker-column", "tie_breaker"),
                    Map.entry("value.format", "json"));

    private static final DataType CHANGE_STREAM_GENERIC_VALUE =
            DataTypes.ROW(
                    DataTypes.FIELD("value_type", DataTypes.STRING()),
                    DataTypes.FIELD("bytes_value", DataTypes.BYTES()),
                    DataTypes.FIELD("long_value", DataTypes.BIGINT()));

    private static final ResolvedSchema CHANGE_STREAM_SCHEMA =
            changeStreamSchema(CHANGE_STREAM_GENERIC_VALUE);

    private static ResolvedSchema changeStreamSchema(DataType qualifierType) {
        return ResolvedSchema.of(
                Column.physical("row_key", DataTypes.BYTES()),
                Column.physical(
                        "entries",
                        DataTypes.ARRAY(
                                DataTypes.ROW(
                                        DataTypes.FIELD("entry_index", DataTypes.INT()),
                                        DataTypes.FIELD("kind", DataTypes.STRING()),
                                        DataTypes.FIELD("family", DataTypes.STRING()),
                                        DataTypes.FIELD("qualifier", qualifierType),
                                        DataTypes.FIELD("timestamp", CHANGE_STREAM_GENERIC_VALUE),
                                        DataTypes.FIELD("value", CHANGE_STREAM_GENERIC_VALUE),
                                        DataTypes.FIELD(
                                                "delete_range",
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "start_bound", DataTypes.STRING()),
                                                        DataTypes.FIELD(
                                                                "start_micros", DataTypes.BIGINT()),
                                                        DataTypes.FIELD(
                                                                "end_bound", DataTypes.STRING()),
                                                        DataTypes.FIELD(
                                                                "end_micros",
                                                                DataTypes.BIGINT())))))));
    }

    private static ResolvedSchema withPrimaryKey(String... columns) {
        return new ResolvedSchema(
                SCHEMA.getColumns(),
                Collections.emptyList(),
                UniqueConstraint.primaryKey("pk", Arrays.asList(columns)));
    }

    private static Map<String, String> minimalOptions() {
        Map<String, String> options = new HashMap<>();
        options.put("connector", BigtableDynamicTableFactory.IDENTIFIER);
        options.put("project", "my-project");
        options.put("instance", "my-instance");
        options.put("table", "my-table");
        return options;
    }

    private static DynamicTableSink sink(Map<String, String> options) {
        return sink(SCHEMA, options);
    }

    private static DynamicTableSink sink(ResolvedSchema schema, Map<String, String> options) {
        return FactoryMocks.createTableSink(schema, options);
    }

    /**
     * The connector's own sink, as the planner would obtain it.
     *
     * <p>Option assertions read off this rather than off the {@link DynamicTableSink}: a value
     * dropped on the way to {@code BigtableSink.builder()} is invisible everywhere else.
     */
    private static BigtableMutateRowsSink<?> built(
            ResolvedSchema schema, Map<String, String> options) {
        return built(FactoryMocks.createTableSink(schema, options));
    }

    @SuppressWarnings("unchecked")
    private static BigtableMutateRowsSink<RowData> built(DynamicTableSink tableSink) {
        Sink<?> sink =
                ((SinkV2Provider)
                                tableSink.getSinkRuntimeProvider(
                                        new SinkRuntimeProviderContext(false)))
                        .createSink();
        return (BigtableMutateRowsSink<RowData>) sink;
    }

    @Test
    void stagedOptionsReachRuntimeAndSqlDeletesPreserveMarkers() throws Exception {
        Map<String, String> options = stagedOptions();
        options.put("sink.staged.max-entries", "9");
        options.put("sink.staged.max-bytes", "2 mb");
        options.put("sink.in-flight.max-requests", "3");
        for (String mode : List.of("upsert", "keep-latest")) {
            options.put("sink.write-mode", mode);
            DynamicTableSink dynamic = sink(options);
            assertThat(dynamic.copy()).isEqualTo(dynamic).hasSameHashCodeAs(dynamic);
            var runtime =
                    (io.github.flink.gcp.connector.bigtable.sink.singlerow.BigtableStagedSink<
                                    RowData>)
                            ((SinkV2Provider)
                                            dynamic.copy()
                                                    .getSinkRuntimeProvider(
                                                            new SinkRuntimeProviderContext(false)))
                                    .createSink();
            assertThat(runtime.getStagedOptions().getMaxStagedEntries()).isEqualTo(9);
            assertThat(runtime.getStagedOptions().getMaxStagedBytes()).isEqualTo(2L << 20);
            assertThat(runtime.getStagedOptions().getRequestOptions().getMaxInFlightRequests())
                    .isEqualTo(3);
            GenericRowData delete = GenericRowData.of(StringData.fromString("row"), null);
            delete.setRowKind(org.apache.flink.types.RowKind.DELETE);
            var mutations =
                    runtime.getConfig()
                            .getSerializer()
                            .serialize(delete, null)
                            .toProto()
                            .getMutationsList();
            assertThat(mutations)
                    .singleElement()
                    .satisfies(
                            mutation -> {
                                assertThat(mutation.hasDeleteFromFamily()).isTrue();
                                assertThat(mutation.getDeleteFromFamily().getFamilyName())
                                        .isEqualTo("cf1");
                            });
            assertThatThrownBy(
                            () ->
                                    dynamic.getSinkRuntimeProvider(
                                            new SinkRuntimeProviderContext(true)))
                    .hasMessageContaining("sink.delivery-guarantee");
        }
    }

    @Test
    void stagedValidationNamesTheSqlKeyInTheCauseRatherThanOnlyTheOptionsDump() {
        Map<String, String> bad =
                Map.of(
                        "sink.staged.marker-family",
                        " ",
                        "sink.staged.max-entries",
                        "0",
                        "sink.staged.max-bytes",
                        "0 b",
                        "sink.app-profile-id",
                        "bad/profile",
                        "sink.in-flight.max-requests",
                        "0");
        bad.forEach(
                (key, value) -> {
                    Map<String, String> options = stagedOptions();
                    options.put(key, value);
                    assertThatThrownBy(() -> sink(options))
                            .hasStackTraceContaining("Option '" + key + "' is invalid:");
                });
        for (String mode : List.of("insert-if-absent", "append", "increment")) {
            Map<String, String> options = stagedOptions();
            options.put("sink.write-mode", mode);
            assertThatThrownBy(() -> sink(options))
                    .hasStackTraceContaining("does not support 'sink.write-mode'");
        }
        Map<String, String> noProfile = stagedOptions();
        noProfile.remove("sink.app-profile-id");
        assertThatThrownBy(() -> sink(noProfile))
                .hasStackTraceContaining("Option 'sink.app-profile-id' is required");
        Map<String, String> overlap = stagedOptions();
        overlap.put("sink.staged.marker-family", "cf1");
        assertThatThrownBy(() -> sink(overlap))
                .hasStackTraceContaining("must name a reserved family outside");
        Map<String, String> eager = stagedOptions();
        eager.remove("sink.delivery-guarantee");
        assertThatThrownBy(() -> sink(eager))
                .hasStackTraceContaining(
                        "Option 'sink.staged.marker-family' requires 'sink.delivery-guarantee' = 'exactly-once'");
    }

    @Test
    void exactlyOnceRefusesACreationKeyByTheDeliveryGuaranteeRatherThanSuggestingCreation() {
        // The staged sink creates no table. Left to the creation mapper, a creation key drew its
        // advice to set 'create-if-needed', which the staged sink then refused in turn.
        for (String[] keyAndValue :
                new String[][] {
                    {"sink.table-create.gc-rule.max-versions", "1"},
                    {"sink.table-create.gc-rule.max-age", "1h"},
                    {"sink.table-create.timestamp-granularity", "micros"}
                }) {
            Map<String, String> options = stagedOptions();
            options.put(keyAndValue[0], keyAndValue[1]);
            assertThatThrownBy(() -> sink(options))
                    .as(keyAndValue[0])
                    .hasStackTraceContaining(
                            "Option '"
                                    + keyAndValue[0]
                                    + "' cannot be used with 'sink.write-mode' = 'upsert' and"
                                    + " 'sink.delivery-guarantee' = 'exactly-once'.")
                    .satisfies(
                            failure ->
                                    assertThat(failure)
                                            .hasStackTraceContaining("exactly-once")
                                            .rootCause()
                                            .hasMessageNotContaining("create-if-needed"));
        }
    }

    private static Map<String, String> stagedOptions() {
        Map<String, String> options = minimalOptions();
        options.put("sink.delivery-guarantee", "exactly-once");
        options.put("sink.staged.marker-family", "markers");
        options.put("sink.app-profile-id", "transactional");
        options.put("emulator-endpoint", "localhost:1");
        return options;
    }

    @Test
    void buildsASinkFromTheMinimalOptions() {
        assertThat(sink(minimalOptions()))
                .isInstanceOf(BigtableDynamicSink.class)
                .extracting(DynamicTableSink::asSummaryString)
                .isEqualTo("Bigtable table sink");
    }

    @Test
    void theSinkItBuildsIsTheConnectorsOwnAndNamesTheDeclaredTable() {
        BigtableMutateRowsSink<?> sink = built(SCHEMA, minimalOptions());

        assertThat(sink.getConfig().getDestinationResolver())
                .isInstanceOfSatisfying(
                        FixedDestinationResolver.class,
                        resolver -> assertThat(resolver.getDestination()).isEqualTo(DESTINATION));
        assertThat(sink.getConfig().getWriterOptions()).isEqualTo(BigtableWriterOptions.defaults());
        assertThat(sink.getConfig().getAppProfileId()).isNull();
        assertThat(sink.getConfig().getServiceAccountKeyFile()).isNull();
        assertThat(sink.getConfig().getDataEndpoint()).isEqualTo(ClientEndpoint.serviceDefault());
        assertThat(sink.getConfig().getAdminEndpoint()).isEqualTo(ClientEndpoint.serviceDefault());
        assertThat(sink.getConfig().getTableCreateOptions()).isNull();
    }

    @Test
    void carriesTheSinkParallelismWhenItIsSet() {
        Map<String, String> options = minimalOptions();
        options.put("sink.parallelism", "3");
        SinkV2Provider provider =
                (SinkV2Provider)
                        sink(options).getSinkRuntimeProvider(new SinkRuntimeProviderContext(false));

        assertThat(provider.getParallelism()).hasValue(3);
    }

    @Test
    void carriesTheAppProfileAndTheEmulatorEndpoint() {
        Map<String, String> options = minimalOptions();
        options.put("sink.app-profile-id", "writer-profile");
        options.put("emulator-endpoint", "localhost:8086");

        BigtableMutateRowsSink<?> sink = built(SCHEMA, options);

        assertThat(sink.getConfig().getAppProfileId()).isEqualTo("writer-profile");
        // The value, not merely its presence: an endpoint dropped on the way to the builder is
        // caught here in half a second, where the emulator ITCase would only notice it after three
        // minutes of retrying against the wrong host and would blame a hung job.
        ClientEndpoint emulator =
                ClientEndpoint.emulator(
                        EmulatorEndpoint.parse("localhost:8086", "emulatorEndpoint"));
        assertThat(sink.getConfig().getDataEndpoint()).isEqualTo(emulator);
        assertThat(sink.getConfig().getAdminEndpoint()).isEqualTo(emulator);
    }

    @Test
    void carriesTheServiceAccountKeyFileToTheSinkRuntime() {
        Map<String, String> options = minimalOptions();
        options.put("service-account-key-file", "/var/run/secrets/bigtable.json");

        assertThat(built(SCHEMA, options).getConfig().getServiceAccountKeyFile())
                .isEqualTo("/var/run/secrets/bigtable.json");
    }

    @Test
    void carriesTheClientMetricsChoicesToTheSinkRuntime() {
        Map<String, String> options = minimalOptions();
        options.put("client-metrics.export-to-flink", "true");
        options.put("client-metrics.export-to-cloud-monitoring", "false");

        BigtableSinkConfig<?> config = built(SCHEMA, options).getConfig();
        assertThat(config.isExportClientMetricsToFlink()).isTrue();
        assertThat(config.isExportClientMetricsToCloudMonitoring()).isFalse();
    }

    @Test
    void carriesTheTracingChoiceToEverySinkPathAndOffByDefault() {
        // An increment needs 64-bit cells, which SCHEMA's q1 is not.
        ResolvedSchema counters =
                ResolvedSchema.of(
                        Column.physical("rowkey", DataTypes.STRING()),
                        Column.physical(
                                "cf1", DataTypes.ROW(DataTypes.FIELD("n", DataTypes.BIGINT()))));
        for (String choice : List.of("unset", "false", "true")) {
            boolean on = choice.equals("true");
            Map<String, String> mutateRows = traced(minimalOptions(), choice);
            assertThat(built(SCHEMA, mutateRows).getConfig().getOpenTelemetrySupplier() != null)
                    .as("MutateRows, %s", choice)
                    .isEqualTo(on);
            BigtableStagedSink<?> staged =
                    (BigtableStagedSink<?>) runtimeSink(sink(traced(stagedOptions(), choice)));
            assertThat(staged.getConfig().getOpenTelemetrySupplier() != null)
                    .as("staged, %s", choice)
                    .isEqualTo(on);
            for (String mode : List.of("increment", "insert-if-absent")) {
                Map<String, String> requests = traced(minimalOptions(), choice);
                requests.put("sink.write-mode", mode);
                Sink<?> runtime =
                        runtimeSink(sink(mode.equals("increment") ? counters : SCHEMA, requests));
                SingleRowRequestConfig<?> config =
                        runtime instanceof BigtableReadModifyWriteSink
                                ? ((BigtableReadModifyWriteSink<?>) runtime).getConfig()
                                : ((BigtableConditionalSink<?>) runtime).getConfig();
                assertThat(config.getOpenTelemetrySupplier() != null)
                        .as("%s, %s", mode, choice)
                        .isEqualTo(on);
            }
        }
        DynamicTableSink on = sink(traced(minimalOptions(), "true"));
        assertThat(on.copy()).isEqualTo(on).hasSameHashCodeAs(on);
        assertThat(on).isNotEqualTo(sink(minimalOptions()));
    }

    private static Map<String, String> traced(Map<String, String> options, String choice) {
        if (!choice.equals("unset")) {
            options.put("opentelemetry-tracing.enabled", choice);
        }
        return options;
    }

    private static Sink<?> runtimeSink(DynamicTableSink sink) {
        return ((SinkV2Provider) sink.getSinkRuntimeProvider(new SinkRuntimeProviderContext(false)))
                .createSink();
    }

    @Test
    void leavesTheClientMetricsAtTheBuildersDefaults() {
        // ADR-0139: an unset option calls no setter, so the builder's default applies, whatever
        // it is; the table layer keeps no copy of it.
        BigtableSinkConfig<?> config = built(SCHEMA, minimalOptions()).getConfig();

        assertThat(config.isExportClientMetricsToFlink())
                .isEqualTo(BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK);
        assertThat(config.isExportClientMetricsToCloudMonitoring())
                .isEqualTo(BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_CLOUD_MONITORING);
        // Unset is its own value, not a copy of the default: a DDL that sets the default
        // explicitly builds a sink that is not equal to one that leaves it unset.
        assertThat(sink(minimalOptions())).isEqualTo(sink(minimalOptions()));
        for (String key :
                List.of(
                        "client-metrics.export-to-flink",
                        "client-metrics.export-to-cloud-monitoring")) {
            for (String value : List.of("false", "true")) {
                Map<String, String> explicit = minimalOptions();
                explicit.put(key, value);
                assertThat(sink(minimalOptions()))
                        .as(key + "=" + value)
                        .isNotEqualTo(sink(explicit));
            }
        }
        // The single-row write modes too: unset reaches their builders as their own default.
        ResolvedSchema counters =
                ResolvedSchema.of(
                        Column.physical("rowkey", DataTypes.STRING()),
                        Column.physical(
                                "cf1", DataTypes.ROW(DataTypes.FIELD("n", DataTypes.BIGINT()))));
        for (String mode : List.of("increment", "insert-if-absent")) {
            Map<String, String> requests = minimalOptions();
            requests.put("sink.write-mode", mode);
            Sink<?> runtime =
                    ((SinkV2Provider)
                                    sink(mode.equals("increment") ? counters : SCHEMA, requests)
                                            .getSinkRuntimeProvider(
                                                    new SinkRuntimeProviderContext(false)))
                            .createSink();
            SingleRowRequestConfig<?> requestConfig =
                    runtime instanceof BigtableReadModifyWriteSink
                            ? ((BigtableReadModifyWriteSink<?>) runtime).getConfig()
                            : ((BigtableConditionalSink<?>) runtime).getConfig();
            assertThat(requestConfig.isExportClientMetricsToFlink())
                    .as(mode)
                    .isEqualTo(BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK);
            assertThat(requestConfig.isExportClientMetricsToCloudMonitoring())
                    .as(mode)
                    .isEqualTo(
                            BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_CLOUD_MONITORING);
        }
    }

    @Test
    void carriesTheClientMetricsChoicesToEverySinkPath() {
        // Part 1 of #713 refused both here; each sink path now applies them.
        Map<String, String> staged = stagedOptions();
        staged.put("client-metrics.export-to-flink", "true");
        staged.put("client-metrics.export-to-cloud-monitoring", "false");
        BigtableSinkConfig<?> stagedConfig =
                ((BigtableStagedSink<?>)
                                ((SinkV2Provider)
                                                sink(staged)
                                                        .getSinkRuntimeProvider(
                                                                new SinkRuntimeProviderContext(
                                                                        false)))
                                        .createSink())
                        .getConfig();
        assertThat(stagedConfig.isExportClientMetricsToFlink()).isTrue();
        assertThat(stagedConfig.isExportClientMetricsToCloudMonitoring()).isFalse();

        // An increment needs 64-bit cells, which SCHEMA's q1 is not.
        ResolvedSchema counters =
                ResolvedSchema.of(
                        Column.physical("rowkey", DataTypes.STRING()),
                        Column.physical(
                                "cf1", DataTypes.ROW(DataTypes.FIELD("n", DataTypes.BIGINT()))));
        for (String mode : List.of("increment", "insert-if-absent")) {
            Map<String, String> requests = minimalOptions();
            requests.put("sink.write-mode", mode);
            requests.put("client-metrics.export-to-flink", "true");
            requests.put("client-metrics.export-to-cloud-monitoring", "false");
            Sink<?> runtime =
                    ((SinkV2Provider)
                                    sink(mode.equals("increment") ? counters : SCHEMA, requests)
                                            .getSinkRuntimeProvider(
                                                    new SinkRuntimeProviderContext(false)))
                            .createSink();
            SingleRowRequestConfig<?> config =
                    runtime instanceof BigtableReadModifyWriteSink
                            ? ((BigtableReadModifyWriteSink<?>) runtime).getConfig()
                            : ((BigtableConditionalSink<?>) runtime).getConfig();
            assertThat(config.isExportClientMetricsToFlink()).as(mode).isTrue();
            assertThat(config.isExportClientMetricsToCloudMonitoring()).as(mode).isFalse();
        }
    }

    @Test
    void copyCarriesEveryValue() {
        // A copy() that dropped emulator-endpoint would send a job at the real service where the
        // DDL said emulator, and the planner copies a sink on every applied ability and on
        // serialization. Measured: nulling three fields in copy() left all 102 table-layer tests
        // green before this existed.
        Map<String, String> options = minimalOptions();
        options.put("sink.app-profile-id", "writer-profile");
        options.put("emulator-endpoint", "localhost:8086");
        options.put("sink.parallelism", "3");
        options.put("null-string-literal", "<none>");
        options.put("sink.batching.element-count-threshold", "250");
        options.put("sink.create-disposition", "create-if-needed");
        options.put("sink.table-create.gc-rule.max-versions", "2");
        options.put("sink.cell-timestamp.truncate-to-millis", "true");
        options.put("client-metrics.export-to-flink", "true");
        options.put("client-metrics.export-to-cloud-monitoring", "false");
        DynamicTableSink original = sink(options);

        assertThat(original.copy()).isEqualTo(original).hasSameHashCodeAs(original);
    }

    @Test
    void keepLatestSurvivesCopyAndMapsTheOrdinaryWriterConfiguration() throws Exception {
        Map<String, String> options = minimalOptions();
        options.put("sink.write-mode", "keep-latest");
        options.put("sink.batching.element-count-threshold", "250");
        options.put("sink.create-disposition", "create-if-needed");
        options.put("sink.table-create.gc-rule.max-versions", "2");
        options.put("sink.app-profile-id", "writer-profile");
        options.put("emulator-endpoint", "localhost:8086");
        DynamicTableSink original = sink(options);
        assertThat(original.copy()).isEqualTo(original).hasSameHashCodeAs(original);
        assertThat(original).isNotEqualTo(sink(minimalOptions()));
        BigtableMutateRowsSink<RowData> runtime = built(original.copy());
        assertThat(runtime.getConfig().getWriterOptions().getBatchElementCountThreshold())
                .isEqualTo(250L);
        assertThat(runtime.getConfig().getCreateDisposition())
                .isEqualTo(CreateDisposition.CREATE_IF_NEEDED);
        assertThat(runtime.getConfig().getTableCreateOptions().getColumnFamilies())
                .containsExactly(java.util.Map.entry("cf1", GcRule.maxVersions(2)));
        assertThat(runtime.getConfig().getAppProfileId()).isEqualTo("writer-profile");
        GenericRowData row =
                GenericRowData.of(
                        StringData.fromString("r"),
                        GenericRowData.of(StringData.fromString("v"), 7L));
        assertThat(
                        runtime.getConfig()
                                .getSerializer()
                                .serialize(row, null)
                                .toProto()
                                .getMutationsList())
                .extracting(mutation -> mutation.getMutationCase().name())
                .containsExactly(
                        "DELETE_FROM_COLUMN", "SET_CELL", "DELETE_FROM_COLUMN", "SET_CELL");
    }

    @Test
    void cellTimestampTruncationOptionReachesTheSink() {
        Map<String, String> truncatingOptions = minimalOptions();
        truncatingOptions.put("sink.cell-timestamp.truncate-to-millis", "true");

        assertThat(sink(truncatingOptions)).isNotEqualTo(sink(minimalOptions()));
    }

    @Test
    void theDefaultTimestampOptionPreservesMicrosecondsInTheRuntimeSerializer() throws Exception {
        SupportsWritingMetadata metadataSink = (SupportsWritingMetadata) sink(minimalOptions());
        metadataSink.applyWritableMetadata(
                Collections.singletonList("timestamp"),
                DataTypes.ROW(
                        DataTypes.FIELD("rowkey", DataTypes.STRING()),
                        DataTypes.FIELD(
                                "cf1",
                                DataTypes.ROW(
                                        DataTypes.FIELD("q1", DataTypes.STRING()),
                                        DataTypes.FIELD("q2", DataTypes.BIGINT()))),
                        DataTypes.FIELD("timestamp", DataTypes.TIMESTAMP_LTZ(6))));
        GenericRowData row =
                GenericRowData.of(
                        StringData.fromString("r1"),
                        GenericRowData.of(StringData.fromString("v"), 7L),
                        TimestampData.fromEpochMillis(1_700L, 123_456));

        BigtableMutateRowsSink<RowData> runtimeSink = built((DynamicTableSink) metadataSink);

        assertThat(
                        runtimeSink
                                .getConfig()
                                .getSerializer()
                                .serialize(row, null)
                                .toProto()
                                .getMutationsList())
                .extracting(mutation -> mutation.getSetCell().getTimestampMicros())
                .containsOnly(1_700_123L);
    }

    @Test
    void twoSinksDifferingInOneOptionAreNotEqual() {
        // The control arm for the test above: an equals() that compared nothing would satisfy it.
        Map<String, String> options = minimalOptions();
        options.put("sink.app-profile-id", "writer-profile");

        assertThat(sink(options)).isNotEqualTo(sink(minimalOptions()));
    }

    @Test
    void carriesTheWriterTuning() {
        Map<String, String> options = minimalOptions();
        options.put("sink.batching.element-count-threshold", "250");

        assertThat(
                        built(SCHEMA, options)
                                .getConfig()
                                .getWriterOptions()
                                .getBatchElementCountThreshold())
                .isEqualTo(250L);
    }

    @Test
    void carriesTheCreationSettingsBuiltFromTheDdlFamilies() {
        Map<String, String> options = minimalOptions();
        options.put("sink.create-disposition", "create-if-needed");
        options.put("sink.table-create.gc-rule.max-versions", "2");

        BigtableMutateRowsSink<?> sink = built(SCHEMA, options);

        assertThat(sink.getConfig().getCreateDisposition())
                .isEqualTo(CreateDisposition.CREATE_IF_NEEDED);
        assertThat(sink.getConfig().getTableCreateOptions()).isNotNull();
        assertThat(sink.getConfig().getTableCreateOptions().getColumnFamilies())
                .containsExactly(java.util.Map.entry("cf1", GcRule.maxVersions(2)));
    }

    @Test
    void carriesTheTimestampGranularityTheDdlAsksFor() {
        Map<String, String> options = minimalOptions();
        options.put("sink.create-disposition", "create-if-needed");
        options.put("sink.table-create.gc-rule.max-versions", "2");
        options.put("sink.table-create.timestamp-granularity", "MICROS");

        // Case-insensitively, as Flink resolves every enum option against its toString().
        assertThat(built(SCHEMA, options).getConfig().getTableCreateOptions())
                .extracting(TableCreateOptions::getTimestampGranularity)
                .isEqualTo(TimestampGranularity.MICROS);

        options.put("sink.table-create.timestamp-granularity", "nanos");
        assertThatThrownBy(() -> sink(options))
                .hasStackTraceContaining(
                        "Could not parse value 'nanos' for key"
                                + " 'sink.table-create.timestamp-granularity'");
    }

    @Test
    void rejectsATableWithoutItsThreeDestinationParts() {
        for (String missing : new String[] {"project", "instance", "table"}) {
            Map<String, String> options = minimalOptions();
            options.remove(missing);

            // On FactoryUtil's own list, not on the key: the key alone is satisfied by the
            // WITH-clause dump FactoryUtil attaches to anything the factory throws — measured, by
            // emptying requiredOptions(), which left every assertion in this class green while
            // 'table' appeared 21 times in an unrelated rejection's stack trace.
            assertThatThrownBy(() -> sink(options))
                    .as("without '%s'", missing)
                    .hasStackTraceContaining("Missing required options are:\n\n" + missing);
        }
    }

    @Test
    void rejectsAnUnknownOption() {
        Map<String, String> options = minimalOptions();
        options.put("sink.buffer-flush.max-rows", "100");

        assertThatThrownBy(() -> sink(options))
                .hasStackTraceContaining("Unsupported options:\n\nsink.buffer-flush.max-rows");
    }

    /**
     * The full sentence is asserted, not the option key: {@code FactoryUtil} wraps a factory's
     * failure with a dump of the whole {@code WITH} clause, so the key alone appears in the message
     * whether or not the check fired.
     *
     * <p>The empty string is carried beside the whitespace one because it is the arm whose reach
     * depends on a Flink semantic rather than on this code: an option written {@code ''} in a
     * {@code WITH} clause arrives as a present, empty value rather than as an absent one, so {@code
     * optionalNonBlank} sees it. If that ever changed, this is what would notice.
     */
    @Test
    void rejectsABlankAppProfileIdOnEveryPathThatReadsIt() {
        for (String blank : new String[] {"", "  "}) {
            Map<String, String> blankScan = minimalOptions();
            blankScan.put("scan.app-profile-id", blank);
            assertThatThrownBy(() -> source(blankScan))
                    .as("bounded scan, %d characters", blank.length())
                    .hasStackTraceContaining("Option 'scan.app-profile-id' must not be blank.");

            Map<String, String> blankSink = minimalOptions();
            blankSink.put("sink.app-profile-id", blank);
            assertThatThrownBy(() -> sink(blankSink))
                    .as("sink, %d characters", blank.length())
                    .hasStackTraceContaining("Option 'sink.app-profile-id' must not be blank.");

            Map<String, String> blankChangeStream = minimalChangeStreamOptions();
            blankChangeStream.put("scan.app-profile-id", blank);
            assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, blankChangeStream))
                    .as("change stream, %d characters", blank.length())
                    .hasStackTraceContaining("Option 'scan.app-profile-id' must not be blank.");
        }
    }

    @Test
    void rejectsBlankOrEmulatorCombinedCredentialOptionsForBothDirections() {
        for (java.util.function.Function<Map<String, String>, ?> direction :
                Arrays.<java.util.function.Function<Map<String, String>, ?>>asList(
                        BigtableDynamicTableFactoryTest::sink,
                        BigtableDynamicTableFactoryTest::source)) {
            Map<String, String> blank = minimalOptions();
            blank.put("service-account-key-file", "  ");
            assertThatThrownBy(() -> direction.apply(blank))
                    .hasStackTraceContaining("Option 'service-account-key-file' must not be blank");

            Map<String, String> emulator = minimalOptions();
            emulator.put("service-account-key-file", "key.json");
            emulator.put("emulator-endpoint", "localhost:8086");
            assertThatThrownBy(() -> direction.apply(emulator))
                    .hasStackTraceContaining(
                            "Options 'service-account-key-file' and 'emulator-endpoint' cannot be combined");
        }
    }

    /**
     * The source arm is the lookup arm: {@code createDynamicTableSource} is the only entry point
     * for a lookup table, because {@code BigtableDynamicSource} serves both {@code ScanTableSource}
     * and {@code LookupTableSource}. So this covers the case issue #1009 is about — a table joined
     * as a lookup dimension, which used to carry the value to a TaskManager and parse it there —
     * and a separate assertion through {@code getLookupRuntimeProvider} would repeat this one
     * rather than reach further.
     *
     * <p>The full sentence is asserted rather than the option key, for the reason recorded on
     * {@link #rejectsABlankAppProfileIdOnEveryPathThatReadsIt()}: {@code FactoryUtil} dumps the
     * whole {@code WITH} clause into the message, so {@code emulator-endpoint} appears in it
     * whether or not the check fired.
     *
     * <p>Two values, not a catalogue. {@code "localhost"} exercises the shape, and {@code ""} the
     * one thing that is this layer's rather than the parser's: whether an option written {@code ''}
     * arrives as present-and-empty rather than absent, so the check sees it at all. The rejection
     * set itself belongs to {@code EmulatorEndpointTest}, and re-testing it here would redden this
     * class for a deliberate change to the parser.
     */
    @Test
    void rejectsAMalformedEmulatorEndpointForBothDirections() {
        Map<String, java.util.function.Function<Map<String, String>, ?>> directions =
                new java.util.LinkedHashMap<>();
        directions.put("sink", BigtableDynamicTableFactoryTest::sink);
        directions.put("bounded scan and lookup", BigtableDynamicTableFactoryTest::source);
        for (String malformed : new String[] {"localhost", ""}) {
            directions.forEach(
                    (name, direction) -> {
                        Map<String, String> options = minimalOptions();
                        options.put("emulator-endpoint", malformed);
                        assertThatThrownBy(() -> direction.apply(options))
                                .as("%s, '%s'", name, malformed)
                                .hasStackTraceContaining(
                                        "emulator-endpoint must be host:port, was '"
                                                + malformed
                                                + "'");
                    });
        }
    }

    /**
     * Pins the endpoint parse behind every check that refuses an option outright, in both
     * directions. A DDL told to remove an option is not helped by an answer about its shape, and
     * moving {@code validateEndpoints} above either check is what this fails on.
     *
     * <p>Both arms assert on the root cause rather than the stack trace, and on a phrase rather
     * than the whole sentence: those messages join every offending key they found, so pinning them
     * verbatim would redden this test when an unrelated option joins {@code boundedSourceOptions()}
     * or {@code changeStreamSourceOptions()}. The negative is the half that discriminates — with
     * the parse moved first the root cause becomes the {@code IllegalArgumentException}, whose
     * message these phrases do not appear in.
     *
     * <p>Green on {@code origin/main} by construction, since there the parse does not run at
     * planning at all. It guards the ordering, not the fix; {@link
     * #rejectsAMalformedEmulatorEndpointForBothDirections()} guards the fix.
     */
    @Test
    void refusesAnOptionOutrightBeforeReportingTheEndpointShape() {
        Map<String, String> changeStreamSource = minimalChangeStreamOptions();
        changeStreamSource.put("emulator-endpoint", "localhost");
        assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, changeStreamSource))
                .as("a bounded-only option on a change-stream source")
                .rootCause()
                .hasMessageContaining(
                        "Options 'emulator-endpoint' are not valid when 'scan.mode' = 'change-stream'")
                .hasMessageNotContaining("must be host:port");

        // scan.mode is left at its bounded default, so checkNotAChangeStreamTable does not fire and
        // checkSinkHasNoChangeStreamOptions is the check that has to be reached.
        Map<String, String> sinkWithChangeStreamOption = minimalOptions();
        sinkWithChangeStreamOption.put("scan.change-stream.changelog-mode", "envelope");
        sinkWithChangeStreamOption.put("emulator-endpoint", "localhost");
        assertThatThrownBy(() -> sink(sinkWithChangeStreamOption))
                .as("a change-stream option on a sink")
                .rootCause()
                .hasMessageContaining(
                        "Options 'scan.change-stream.changelog-mode' are not valid on a 'bigtable' table that is written to")
                .hasMessageNotContaining("must be host:port");
    }

    @Test
    void rejectsAPrimaryKeyThatIsNotTheRowKey() {
        ResolvedSchema schema = withPrimaryKey("cf1");

        assertThatThrownBy(() -> FactoryMocks.createTableSink(schema, minimalOptions()))
                .hasStackTraceContaining("must be its row-key column")
                .hasStackTraceContaining("'rowkey'");
    }

    @Test
    void acceptsAPrimaryKeyOnTheRowKey() {
        // The control arm: without it, a check that rejected every declared primary key would read
        // exactly like the rejection above.
        assertThat(FactoryMocks.createTableSink(withPrimaryKey("rowkey"), minimalOptions()))
                .isInstanceOf(BigtableDynamicSink.class);
    }

    @Test
    void rejectsATableWithNoColumnFamily() {
        ResolvedSchema schema = ResolvedSchema.of(Column.physical("rowkey", DataTypes.STRING()));

        assertThatThrownBy(() -> FactoryMocks.createTableSink(schema, minimalOptions()))
                .hasStackTraceContaining("needs at least one column family with a qualifier");
    }

    @Test
    void rejectsATableWhoseOnlyColumnFamilyIsEmpty() {
        // ROW<> parses, so "declares a family" and "can hold a cell" are different questions. A
        // table like this planned, and then failed every record at runtime with a message blaming
        // a null family.
        ResolvedSchema schema =
                ResolvedSchema.of(
                        Column.physical("rowkey", DataTypes.STRING()),
                        Column.physical("cf1", DataTypes.ROW()));

        assertThatThrownBy(() -> FactoryMocks.createTableSink(schema, minimalOptions()))
                .hasStackTraceContaining("needs at least one column family with a qualifier");
    }

    @Test
    void rejectsASecondAtomicColumn() {
        ResolvedSchema schema =
                ResolvedSchema.of(
                        Column.physical("rowkey", DataTypes.STRING()),
                        Column.physical("stray", DataTypes.INT()));

        assertThatThrownBy(() -> FactoryMocks.createTableSink(schema, minimalOptions()))
                .hasStackTraceContaining("exactly one atomic column");
    }

    @Test
    void rejectsCreationKeysUnderADispositionThatCreatesNothing() {
        Map<String, String> options = minimalOptions();
        options.put("sink.table-create.gc-rule.max-versions", "2");

        assertThatThrownBy(() -> sink(options))
                .hasStackTraceContaining(
                        "Options 'sink.table-create.gc-rule.max-versions' describe the table the sink would create, but this table is not created by the sink");

        options.put("sink.create-disposition", "create-never");
        assertThatThrownBy(() -> sink(options))
                .as("an explicit create-never is rejected the same way as an absent disposition")
                .hasStackTraceContaining(
                        "Options 'sink.table-create.gc-rule.max-versions' describe the table the sink would create, but this table is not created by the sink");
    }

    @Test
    void rejectsCreationWithNoGarbageCollectionRule() {
        Map<String, String> options = minimalOptions();
        options.put("sink.create-disposition", "create-if-needed");

        assertThatThrownBy(() -> sink(options))
                .hasStackTraceContaining("needs a garbage-collection rule");
    }

    @Test
    void rejectsAColumnTypeWithNoCellEncoding() {
        ResolvedSchema schema =
                ResolvedSchema.of(
                        Column.physical("rowkey", DataTypes.STRING()),
                        Column.physical(
                                "cf1",
                                DataTypes.ROW(
                                        DataTypes.FIELD(
                                                "tags", DataTypes.ARRAY(DataTypes.STRING())))));

        assertThatThrownBy(() -> FactoryMocks.createTableSink(schema, minimalOptions()))
                .hasStackTraceContaining("no Bigtable cell encoding");
    }

    /**
     * Every case carries the ordinary sink schema, not a Change Streams one. That is the point: the
     * published Change Streams shapes are refused by {@code BigtableTableSchema.of} anyway, so only
     * a DDL a sink could otherwise serve shows that the scan mode itself is what refuses it.
     *
     * <p>The bare case matters most. Both option helpers add a second Change Streams key, so
     * without it a check keying off {@code scan.change-stream.changelog-mode} instead of the mode
     * would pass every other case here.
     */
    @Test
    void rejectsAChangeStreamTableAsASink() {
        Map<String, String> bare = minimalOptions();
        bare.put("scan.mode", "change-stream");
        assertThatThrownBy(() -> sink(bare))
                .as("scan.mode alone")
                .hasStackTraceContaining("is source-only and cannot be written to");

        assertThatThrownBy(() -> sink(minimalChangeStreamOptions()))
                .as("envelope mode")
                .hasStackTraceContaining("is source-only and cannot be written to");

        assertThatThrownBy(() -> sink(minimalSelectedCellOptions()))
                .as("selected-cell mode")
                .hasStackTraceContaining("is source-only and cannot be written to");
    }

    /**
     * The scan mode is read before {@code helper.validate()}, so the reason the table cannot be
     * written to arrives ahead of the format sub-keys no sink discovers a format for. With the two
     * reversed this fails on {@code Unsupported options} instead.
     */
    @Test
    void theSourceOnlyRejectionOutrunsTheUnconsumedFormatKeys() {
        Map<String, String> options = minimalSelectedCellOptions();
        options.put("value.json.ignore-parse-errors", "true");

        assertThatThrownBy(() -> sink(options))
                .hasStackTraceContaining("is source-only and cannot be written to");
    }

    /**
     * The needle names the offending key <em>inside</em> this connector's own sentence. The key on
     * its own would be satisfied by {@code FactoryUtil}'s dump of the whole {@code WITH} clause,
     * and the sentence on its own would not catch a message that named the wrong key.
     */
    @Test
    void rejectsChangeStreamOptionsOnASinkInsteadOfIgnoringThem() {
        for (Map.Entry<String, String> incompatible : CHANGE_STREAM_OWNED_OPTIONS) {
            Map<String, String> options = minimalOptions();
            options.put(incompatible.getKey(), incompatible.getValue());
            assertThatThrownBy(() -> sink(options))
                    .as("with incompatible option '%s'", incompatible.getKey())
                    .hasStackTraceContaining(
                            "Options '"
                                    + incompatible.getKey()
                                    + "' are not valid on a 'bigtable' table that is written to");
        }
    }

    /**
     * The boundary the source-only rule deliberately does not cross. One table legitimately scans
     * and writes — under different application profiles, because a Data Boost profile reads and
     * cannot write — so the scan and lookup options a sink cannot act on stay accepted rather than
     * being swept up with the Change Streams ones.
     */
    @Test
    void aSinkStillAcceptsTheScanAndLookupOptionsOfATableThatIsAlsoRead() {
        Map<String, String> options = minimalOptions();
        options.put("scan.app-profile-id", "reader-profile");
        options.put("sink.app-profile-id", "writer-profile");
        options.put("scan.row-key-encoding", "UTF8");
        options.put("scan.row-prefix", "user;web");
        options.put("scan.row-range.start-closed", "a");
        options.put("scan.row-range.end-open", "m");
        options.put("scan.row-ranges", "[q,s)");
        options.put("lookup.async", "true");
        options.put("lookup.cache", "PARTIAL");
        options.put("lookup.partial-cache.max-rows", "100");

        assertThat(built(SCHEMA, options).getConfig().getAppProfileId())
                .isEqualTo("writer-profile");
    }

    @Test
    void theSinkWritesThroughTheConfiguredAuthorizedView() {
        Map<String, String> options = minimalOptions();
        options.put("authorized-view-id", "orders-view");

        assertThat(built(SCHEMA, options).getConfig().getAuthorizedViewId())
                .isEqualTo("orders-view");
        assertThat(built(SCHEMA, minimalOptions()).getConfig().getAuthorizedViewId()).isNull();
        assertThat(sink(options)).isNotEqualTo(sink(minimalOptions()));
        assertThat(sink(options).copy()).isEqualTo(sink(options));
    }

    @Test
    void theSingleRowWriteModesWriteThroughTheConfiguredAuthorizedView() {
        ResolvedSchema counters =
                ResolvedSchema.of(
                        Column.physical("rowkey", DataTypes.STRING()),
                        Column.physical(
                                "cf1", DataTypes.ROW(DataTypes.FIELD("n", DataTypes.BIGINT()))));
        // Append shares increment's read-modify-write branch, so the two branches cover all three.
        for (String mode : List.of("increment", "insert-if-absent")) {
            Map<String, String> requests = minimalOptions();
            requests.put("sink.write-mode", mode);
            requests.put("authorized-view-id", "orders-view");
            ResolvedSchema schema = mode.equals("increment") ? counters : SCHEMA;
            Sink<?> runtime =
                    ((SinkV2Provider)
                                    sink(schema, requests)
                                            .getSinkRuntimeProvider(
                                                    new SinkRuntimeProviderContext(false)))
                            .createSink();
            SingleRowRequestConfig<?> requestConfig =
                    runtime instanceof BigtableReadModifyWriteSink
                            ? ((BigtableReadModifyWriteSink<?>) runtime).getConfig()
                            : ((BigtableConditionalSink<?>) runtime).getConfig();
            assertThat(requestConfig.getAuthorizedViewId()).as(mode).isEqualTo("orders-view");
        }
    }

    @Test
    void refusesAnAuthorizedViewWithTableCreation() {
        Map<String, String> options = minimalOptions();
        options.put("authorized-view-id", "orders-view");
        options.put("sink.create-disposition", "create-if-needed");

        assertThatThrownBy(() -> sink(options))
                .hasStackTraceContaining(
                        "Option 'authorized-view-id' cannot be used with"
                                + " 'sink.create-disposition' = 'create-if-needed'");
    }

    @Test
    void refusesAnAuthorizedViewWithExactlyOnceBeforeAskingForStagedSettings() {
        // No app profile and no marker family: the view refusal comes first, not a request for
        // settings of a mode the view cannot serve.
        Map<String, String> options = minimalOptions();
        options.put("sink.delivery-guarantee", "exactly-once");
        options.put("authorized-view-id", "orders-view");

        assertThatThrownBy(() -> sink(options))
                .hasStackTraceContaining(
                        "Option 'authorized-view-id' cannot be used with"
                                + " 'sink.delivery-guarantee' = 'exactly-once'");
    }

    @Test
    void refusesAnAuthorizedViewWithAggregateWrites() {
        Map<String, String> options = minimalOptions();
        options.put("authorized-view-id", "orders-view");
        options.put("sink.write-mode", "aggregate");

        assertThatThrownBy(() -> sink(options))
                .hasStackTraceContaining(
                        "Option 'authorized-view-id' cannot be used with 'sink.write-mode' ="
                                + " 'aggregate'");
    }

    @Test
    void namesTheAuthorizedViewOptionWhenItsValueIsNotAPathComponent() {
        Map<String, String> options = minimalOptions();
        options.put("authorized-view-id", "a/b");

        assertThatThrownBy(() -> sink(options))
                .hasStackTraceContaining("Option 'authorized-view-id' is invalid:")
                .hasStackTraceContaining("authorizedViewId must not contain '/': 'a/b'");
        assertThatThrownBy(() -> source(options))
                .hasStackTraceContaining("Option 'authorized-view-id' is invalid:")
                .hasStackTraceContaining("authorizedViewId must not contain '/': 'a/b'");
    }

    @Test
    void theScanReadsThroughTheConfiguredAuthorizedView() {
        Map<String, String> withView = minimalOptions();
        withView.put("authorized-view-id", "orders-view");

        // Compared on two maps that differ only in the view, before builtSource adds its own
        // emulator endpoint to the map it is given.
        assertThat(source(withView)).isNotEqualTo(source(minimalOptions()));
        assertThat(source(withView).copy()).isEqualTo(source(withView));
        assertThat(builtSource(SCHEMA, withView).getTarget().getAuthorizedViewId())
                .isEqualTo("orders-view");
        assertThat(builtSource(SCHEMA, minimalOptions()).getTarget().getAuthorizedViewId())
                .isNull();
    }

    @Test
    void refusesAnAuthorizedViewOnAChangeStreamTable() {
        Map<String, String> options = minimalChangeStreamOptions();
        options.put("authorized-view-id", "orders-view");

        assertThatThrownBy(() -> source(options))
                .hasStackTraceContaining(
                        "Options 'authorized-view-id' are not valid when 'scan.mode' ="
                                + " 'change-stream'");
    }

    // ------------------------------------------------------------------------
    //  The source half
    // ------------------------------------------------------------------------

    private static DynamicTableSource source(Map<String, String> options) {
        return FactoryMocks.createTableSource(SCHEMA, options);
    }

    private static DynamicTableSource source(ResolvedSchema schema, Map<String, String> options) {
        return FactoryMocks.createTableSource(schema, options);
    }

    private static Map<String, String> minimalChangeStreamOptions() {
        Map<String, String> options = minimalOptions();
        options.put("scan.mode", "change-stream");
        options.put("scan.change-stream.changelog-mode", "envelope");
        options.put("scan.app-profile-id", "single-cluster-profile");
        return options;
    }

    /**
     * A builder carrying what every envelope expectation here shares, so each test names only what
     * its options are supposed to change.
     */
    private static BigtableChangeStreamDynamicSource.Builder expectedEnvelopeSource() {
        return BigtableChangeStreamDynamicSource.builder()
                .lineageTableName(FactoryMocks.IDENTIFIER.asSummaryString())
                .destination(DESTINATION)
                .appProfileId("single-cluster-profile")
                .physicalDataType(BigtableChangeStreamEnvelopeSchema.DATA_TYPE.notNull());
    }

    private static Map<String, String> minimalSelectedCellOptions() {
        Map<String, String> options = minimalChangeStreamOptions();
        options.put("scan.change-stream.changelog-mode", "selected-cell");
        options.put("scan.change-stream.selected-cell.family", "state");
        options.put("scan.change-stream.selected-cell.qualifier-base64", "");
        options.put("scan.change-stream.selected-cell.source-cluster-id", "cluster-1");
        options.put("value.format", "json");
        return options;
    }

    private static ResolvedSchema selectedCellSchema(String... primaryKeyColumns) {
        java.util.List<Column> columns =
                Arrays.asList(
                        Column.physical("name", DataTypes.STRING()),
                        Column.physical("row_id", DataTypes.STRING().notNull()),
                        Column.physical("score", DataTypes.INT()));
        return new ResolvedSchema(
                columns,
                Collections.emptyList(),
                UniqueConstraint.primaryKey("pk", Arrays.asList(primaryKeyColumns)));
    }

    /**
     * The connector's own source configuration, as the planner would build it — the source-side
     * mirror of {@link #built(ResolvedSchema, Map)}.
     */
    private static BigtableSourceConfig<?> builtSource(
            ResolvedSchema schema, Map<String, String> options) {
        // The endpoint is never connected to. A credential path is mutually exclusive with it.
        if (!options.containsKey("service-account-key-file")) {
            options.put("emulator-endpoint", "localhost:1");
        }
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) FactoryMocks.createTableSource(schema, options))
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        return ((BigtableScanSource<?>) provider.createSource()).getConfig();
    }

    @Test
    void buildsASourceFromTheMinimalOptions() {
        assertThat(source(minimalOptions()))
                .isInstanceOf(BigtableDynamicSource.class)
                .extracting(DynamicTableSource::asSummaryString)
                .isEqualTo("Bigtable table source");
    }

    @Test
    void carriesTheTracingChoiceToEverySourcePath() {
        // BigtableDynamicSourceTest and BigtableChangeStreamDynamicSourceTest follow the choice
        // from here to the runtime sources and the lookups.
        assertThat(source(traced(minimalOptions(), "false"))).isEqualTo(source(minimalOptions()));
        assertThat(source(traced(minimalOptions(), "true"))).isNotEqualTo(source(minimalOptions()));
        assertThat(source(CHANGE_STREAM_SCHEMA, traced(minimalChangeStreamOptions(), "true")))
                .isEqualTo(expectedEnvelopeSource().openTelemetryTracing(true).build())
                .isNotEqualTo(source(CHANGE_STREAM_SCHEMA, minimalChangeStreamOptions()));
    }

    @Test
    void carriesTheClientMetricsChoicesToEverySourcePath() {
        Map<String, String> scan = minimalOptions();
        scan.put("client-metrics.export-to-flink", "true");
        scan.put("client-metrics.export-to-cloud-monitoring", "false");
        BigtableDynamicSource chosen = (BigtableDynamicSource) source(scan);
        assertThat(
                        ((BigtableScanSource<?>)
                                        ((SourceProvider)
                                                        chosen.getScanRuntimeProvider(
                                                                ScanRuntimeProviderContext
                                                                        .INSTANCE))
                                                .createSource())
                                .getConfig()
                                .isExportClientMetricsToFlink())
                .isTrue();
        // The lookups take the same two fields; BigtableDynamicSourceTest follows them there.
        scan.remove("client-metrics.export-to-cloud-monitoring");
        assertThat(chosen).isNotEqualTo(source(scan));

        Map<String, String> changeStream = minimalChangeStreamOptions();
        changeStream.put("client-metrics.export-to-flink", "true");
        changeStream.put("client-metrics.export-to-cloud-monitoring", "false");
        assertThat(source(CHANGE_STREAM_SCHEMA, changeStream))
                .isEqualTo(
                        expectedEnvelopeSource()
                                .exportClientMetricsToFlink(true)
                                .exportClientMetricsToCloudMonitoring(false)
                                .build());

        // Unset stays unset, so the builder's default applies. The selected-cell path is not
        // compared: its sources hold distinct decoding formats and never compare equal.
        for (String key :
                List.of(
                        "client-metrics.export-to-flink",
                        "client-metrics.export-to-cloud-monitoring")) {
            for (String value : List.of("false", "true")) {
                Map<String, String> explicitEnvelope = minimalChangeStreamOptions();
                explicitEnvelope.put(key, value);
                assertThat(source(CHANGE_STREAM_SCHEMA, minimalChangeStreamOptions()))
                        .as(key + "=" + value)
                        .isNotEqualTo(source(CHANGE_STREAM_SCHEMA, explicitEnvelope));
                Map<String, String> explicitScan = minimalOptions();
                explicitScan.put(key, value);
                assertThat(source(minimalOptions()))
                        .as(key + "=" + value)
                        .isNotEqualTo(source(explicitScan));
            }
        }
    }

    @Test
    void buildsTheGenericChangeStreamEnvelopeSource() {
        DynamicTableSource source = source(CHANGE_STREAM_SCHEMA, minimalChangeStreamOptions());

        assertThat(source)
                .isInstanceOf(BigtableChangeStreamDynamicSource.class)
                .extracting(DynamicTableSource::asSummaryString)
                .isEqualTo("Bigtable Change Streams");
        assertThat(((ScanTableSource) source).getChangelogMode().getContainedKinds())
                .containsExactly(org.apache.flink.types.RowKind.INSERT);
        assertThat(source.copy()).isEqualTo(source).hasSameHashCodeAs(source);
    }

    @Test
    void buildsASelectedCellUpsertSourceWithANonLeadingPrimaryKey() {
        DynamicTableSource source =
                source(selectedCellSchema("row_id"), minimalSelectedCellOptions());

        assertThat(source).isInstanceOf(BigtableChangeStreamDynamicSource.class);
        assertThat(((ScanTableSource) source).getChangelogMode().getContainedKinds())
                .containsExactlyInAnyOrder(
                        org.apache.flink.types.RowKind.INSERT,
                        org.apache.flink.types.RowKind.UPDATE_AFTER,
                        org.apache.flink.types.RowKind.DELETE);
        assertThat(source.copy()).isEqualTo(source).hasSameHashCodeAs(source);

        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) source)
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        assertThat(provider.createSource())
                .extracting("config.deserializer")
                .hasFieldOrPropertyWithValue("primaryKeyIndex", 1);
    }

    @Test
    void validatesTheSelectedCellSchemaAndRequiredProtocolOptions() {
        Map<String, String> options = minimalSelectedCellOptions();
        options.remove("scan.change-stream.selected-cell.family");
        assertThatThrownBy(() -> source(selectedCellSchema("row_id"), options))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.selected-cell.family' is required");

        ResolvedSchema noPrimaryKey =
                ResolvedSchema.of(
                        Column.physical("name", DataTypes.STRING()),
                        Column.physical("row_id", DataTypes.STRING()),
                        Column.physical("score", DataTypes.INT()));
        assertThatThrownBy(() -> source(noPrimaryKey, minimalSelectedCellOptions()))
                .hasStackTraceContaining("requires exactly one physical PRIMARY KEY column");
        assertThatThrownBy(
                        () ->
                                source(
                                        selectedCellSchema("row_id", "name"),
                                        minimalSelectedCellOptions()))
                .hasStackTraceContaining("requires exactly one physical PRIMARY KEY column");

        ResolvedSchema keyOnly =
                new ResolvedSchema(
                        Collections.singletonList(
                                Column.physical("row_id", DataTypes.STRING().notNull())),
                        Collections.emptyList(),
                        UniqueConstraint.primaryKey("pk", Collections.singletonList("row_id")));
        assertThatThrownBy(() -> source(keyOnly, minimalSelectedCellOptions()))
                .hasStackTraceContaining("needs at least one non-key physical column");
    }

    @Test
    void validatesSelectedCellQualifierAndRejectsItsOptionsInEnvelopeMode() {
        Map<String, String> malformed = minimalSelectedCellOptions();
        malformed.put("scan.change-stream.selected-cell.qualifier-base64", "YQ");
        assertThatThrownBy(() -> source(selectedCellSchema("row_id"), malformed))
                .hasStackTraceContaining(
                        "'scan.change-stream.selected-cell.qualifier-base64' must contain canonical padded RFC 4648 standard Base64");

        for (Map.Entry<String, String> incompatible :
                Arrays.asList(
                        Map.entry("scan.change-stream.selected-cell.family", "state"),
                        Map.entry("scan.change-stream.selected-cell.qualifier-base64", "cQ=="),
                        Map.entry(
                                "scan.change-stream.selected-cell.source-cluster-id", "cluster-1"),
                        Map.entry("scan.change-stream.selected-cell.garbage-collection", "delete"),
                        Map.entry("value.format", "json"))) {
            Map<String, String> envelope = minimalChangeStreamOptions();
            envelope.put(incompatible.getKey(), incompatible.getValue());
            assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, envelope))
                    .as("with selected-cell option '%s'", incompatible.getKey())
                    .hasStackTraceContaining(
                            "Options '"
                                    + incompatible.getKey()
                                    + "' are valid only when 'scan.change-stream.changelog-mode' ="
                                    + " 'selected-cell', or when 'scan.change-stream.changelog-mode'"
                                    + " = 'debezium' and 'scan.change-stream.debezium.input-mode' ="
                                    + " 'selected-cell'");
        }
        for (Map.Entry<String, String> coordinate :
                Arrays.asList(
                        Map.entry("scan.change-stream.commit-timestamp-column", "commit_ts"),
                        Map.entry("scan.change-stream.tie-breaker-column", "tie_breaker"))) {
            Map<String, String> envelope = minimalChangeStreamOptions();
            envelope.put(coordinate.getKey(), coordinate.getValue());
            assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, envelope))
                    .as("with coordinate option '%s'", coordinate.getKey())
                    .hasStackTraceContaining(
                            "Options '"
                                    + coordinate.getKey()
                                    + "' are valid only when 'scan.change-stream.changelog-mode' ="
                                    + " 'selected-cell'.");
        }
    }

    private static ResolvedSchema commitColumnSchema(DataType commitType, DataType tieType) {
        return new ResolvedSchema(
                Arrays.asList(
                        Column.physical("name", DataTypes.STRING()),
                        Column.physical("commit_ts", commitType),
                        Column.physical("row_id", DataTypes.STRING().notNull()),
                        Column.physical("tie_breaker", tieType),
                        Column.physical("score", DataTypes.INT())),
                Collections.emptyList(),
                UniqueConstraint.primaryKey("pk", Collections.singletonList("row_id")));
    }

    private static Map<String, String> commitColumnOptions() {
        Map<String, String> options = minimalSelectedCellOptions();
        options.put("scan.change-stream.commit-timestamp-column", "commit_ts");
        options.put("scan.change-stream.tie-breaker-column", "tie_breaker");
        return options;
    }

    @Test
    void takesTheCommitColumnsOutOfTheFormatPayload() {
        DynamicTableSource source =
                source(
                        commitColumnSchema(
                                DataTypes.TIMESTAMP_LTZ(9).notNull(), DataTypes.INT().notNull()),
                        commitColumnOptions());

        assertThat(source.copy()).isEqualTo(source).hasSameHashCodeAs(source);
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) source)
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        assertThat(provider.createSource())
                .extracting("config.deserializer")
                .hasFieldOrPropertyWithValue("primaryKeyIndex", 2)
                .hasFieldOrPropertyWithValue("commitTimestampIndex", 1)
                .hasFieldOrPropertyWithValue("tieBreakerIndex", 3)
                .hasFieldOrPropertyWithValue("payloadPhysicalIndexes", new int[] {0, 4});

        // Either column alone is accepted, and a nullable declaration is too: the source fills
        // the column on every row, so its nullability decides nothing here.
        Map<String, String> commitOnly = minimalSelectedCellOptions();
        commitOnly.put("scan.change-stream.commit-timestamp-column", "commit_ts");
        assertThat(
                        source(
                                commitColumnSchema(DataTypes.TIMESTAMP_LTZ(9), DataTypes.INT()),
                                commitOnly))
                .isInstanceOf(BigtableChangeStreamDynamicSource.class);
    }

    @Test
    void rejectsACommitColumnTheTableCannotHold() {
        ResolvedSchema schema =
                commitColumnSchema(DataTypes.TIMESTAMP_LTZ(9).notNull(), DataTypes.INT().notNull());

        Map<String, String> undeclared = commitColumnOptions();
        undeclared.put("scan.change-stream.commit-timestamp-column", "committed_at");
        assertThatThrownBy(() -> source(schema, undeclared))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.commit-timestamp-column' names column"
                                + " 'committed_at', which the table does not declare");

        Map<String, String> key = commitColumnOptions();
        key.put("scan.change-stream.tie-breaker-column", "row_id");
        assertThatThrownBy(() -> source(schema, key))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.tie-breaker-column' names the primary-key"
                                + " column 'row_id'");

        Map<String, String> same = commitColumnOptions();
        same.put("scan.change-stream.tie-breaker-column", "commit_ts");
        assertThatThrownBy(() -> source(schema, same))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.tie-breaker-column' names column 'commit_ts' of"
                                + " type TIMESTAMP_LTZ(9) NOT NULL; declare it INT.");

        Map<String, String> blank = commitColumnOptions();
        blank.put("scan.change-stream.tie-breaker-column", " ");
        assertThatThrownBy(() -> source(schema, blank))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.tie-breaker-column' must not be blank");

        // Millisecond precision would let two changes of one key inside a millisecond compare
        // equal, so only the nanosecond type the service reports is accepted.
        assertThatThrownBy(
                        () ->
                                source(
                                        commitColumnSchema(
                                                DataTypes.TIMESTAMP_LTZ(3),
                                                DataTypes.INT().notNull()),
                                        commitColumnOptions()))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.commit-timestamp-column' names column"
                                + " 'commit_ts' of type TIMESTAMP_LTZ(3); declare it"
                                + " TIMESTAMP_LTZ(9).");
        assertThatThrownBy(
                        () ->
                                source(
                                        commitColumnSchema(
                                                DataTypes.TIMESTAMP_LTZ(9), DataTypes.BIGINT()),
                                        commitColumnOptions()))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.tie-breaker-column' names column"
                                + " 'tie_breaker' of type BIGINT; declare it INT.");

        ResolvedSchema onlyCommitColumns =
                new ResolvedSchema(
                        Arrays.asList(
                                Column.physical("row_id", DataTypes.STRING().notNull()),
                                Column.physical("commit_ts", DataTypes.TIMESTAMP_LTZ(9)),
                                Column.physical("tie_breaker", DataTypes.INT())),
                        Collections.emptyList(),
                        UniqueConstraint.primaryKey("pk", Collections.singletonList("row_id")));
        assertThatThrownBy(() -> source(onlyCommitColumns, commitColumnOptions()))
                .hasStackTraceContaining("needs at least one non-key physical column");
    }

    @Test
    void rejectsAChangelogValueFormatInSelectedCellMode() {
        Map<String, String> options = minimalSelectedCellOptions();
        options.put("value.format", "debezium-json");

        assertThatThrownBy(() -> source(selectedCellSchema("row_id"), options))
                .hasStackTraceContaining("must be insert-only in Bigtable selected-cell mode");
    }

    @Test
    void appliesReadableMetadataIdempotentlyAndCarriesItThroughCopies() {
        BigtableChangeStreamDynamicSource source =
                (BigtableChangeStreamDynamicSource)
                        source(CHANGE_STREAM_SCHEMA, minimalChangeStreamOptions());
        DataType firstProducedType =
                DataTypes.ROW(
                        DataTypes.FIELD("row_key", DataTypes.BYTES()),
                        DataTypes.FIELD(
                                "entries", CHANGE_STREAM_SCHEMA.getColumnDataTypes().get(1)),
                        DataTypes.FIELD("kind", DataTypes.STRING().notNull()),
                        DataTypes.FIELD("committed_at", DataTypes.TIMESTAMP_LTZ(9).notNull()));

        SupportsReadingMetadata metadataSource = source;
        assertThat(metadataSource.listReadableMetadata())
                .containsOnlyKeys(
                        "mutation-type",
                        "source-cluster-id",
                        "commit-timestamp",
                        "tie-breaker",
                        "estimated-low-watermark");
        metadataSource.applyReadableMetadata(
                Arrays.asList("mutation-type", "commit-timestamp"), firstProducedType);

        assertThat(source.copy()).isEqualTo(source).hasSameHashCodeAs(source);
        assertThat(source).isNotEqualTo(source(CHANGE_STREAM_SCHEMA, minimalChangeStreamOptions()));

        DataType secondProducedType =
                DataTypes.ROW(
                        DataTypes.FIELD("row_key", DataTypes.BYTES()),
                        DataTypes.FIELD(
                                "entries", CHANGE_STREAM_SCHEMA.getColumnDataTypes().get(1)),
                        DataTypes.FIELD("tie", DataTypes.INT().notNull()));
        metadataSource.applyReadableMetadata(
                Collections.singletonList("tie-breaker"), secondProducedType);

        BigtableChangeStreamDynamicSource same =
                (BigtableChangeStreamDynamicSource)
                        source(CHANGE_STREAM_SCHEMA, minimalChangeStreamOptions());
        same.applyReadableMetadata(Collections.singletonList("tie-breaker"), secondProducedType);
        assertThat(source.copy()).isEqualTo(source).isEqualTo(same);
    }

    @Test
    void selectedMetadataKeysArePartOfTheSourceIdentity() {
        DataType producedType =
                DataTypes.ROW(
                        DataTypes.FIELD("row_key", DataTypes.BYTES()),
                        DataTypes.FIELD(
                                "entries", CHANGE_STREAM_SCHEMA.getColumnDataTypes().get(1)),
                        DataTypes.FIELD("metadata", DataTypes.STRING()));
        BigtableChangeStreamDynamicSource mutationType =
                (BigtableChangeStreamDynamicSource)
                        source(CHANGE_STREAM_SCHEMA, minimalChangeStreamOptions());
        mutationType.applyReadableMetadata(
                Collections.singletonList("mutation-type"), producedType);
        BigtableChangeStreamDynamicSource sourceCluster =
                (BigtableChangeStreamDynamicSource)
                        source(CHANGE_STREAM_SCHEMA, minimalChangeStreamOptions());
        sourceCluster.applyReadableMetadata(
                Collections.singletonList("source-cluster-id"), producedType);

        assertThat(mutationType).isNotEqualTo(sourceCluster);
    }

    @Test
    void selectedMetadataReachesTheRuntimeDeserializerInPlannerOrder() {
        BigtableChangeStreamDynamicSource source =
                (BigtableChangeStreamDynamicSource)
                        source(CHANGE_STREAM_SCHEMA, minimalChangeStreamOptions());
        DataType producedType =
                DataTypes.ROW(
                        DataTypes.FIELD("row_key", DataTypes.BYTES()),
                        DataTypes.FIELD(
                                "entries", CHANGE_STREAM_SCHEMA.getColumnDataTypes().get(1)),
                        DataTypes.FIELD("low_watermark", DataTypes.TIMESTAMP_LTZ(9).notNull()),
                        DataTypes.FIELD("mutation_type", DataTypes.STRING().notNull()));
        source.applyReadableMetadata(
                Arrays.asList("estimated-low-watermark", "mutation-type"), producedType);

        SourceProvider provider =
                (SourceProvider) source.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);

        assertThat(provider.createSource())
                .extracting("config.deserializer.metadata")
                .satisfies(
                        selected ->
                                assertThat((Object[]) selected)
                                        .extracting(Object::toString)
                                        .containsExactly(
                                                "ESTIMATED_LOW_WATERMARK", "MUTATION_TYPE"));
    }

    @Test
    void mapsEveryChangeStreamBuilderOptionAndLeavesLatestAsTheBuilderDefault() {
        Map<String, String> configured = minimalChangeStreamOptions();
        configured.put("service-account-key-file", "/var/run/secrets/bigtable.json");
        configured.put("scan.startup.mode", "timestamp");
        configured.put("scan.startup.timestamp-millis", "1000");
        configured.put("scan.resume-fallback.mode", "earliest");
        configured.put("scan.bounded.timestamp-millis", "2000");
        configured.put("scan.max-concurrent-streams-per-subtask", "5");
        configured.put("scan.first-checkpoint-timeout", "5 min");
        configured.put("scan.change-stream.partition-handoff", "immediate");
        configured.put("scan.parallelism", "3");

        DynamicTableSource actual = source(CHANGE_STREAM_SCHEMA, configured);
        BigtableChangeStreamDynamicSource expected =
                expectedEnvelopeSource()
                        .serviceAccountKeyFile("/var/run/secrets/bigtable.json")
                        .startPosition(StartPosition.at(Instant.ofEpochMilli(1000L)))
                        .resumeFallback(StartPosition.earliest())
                        .boundedTimestamp(Instant.ofEpochMilli(2000L))
                        .maxConcurrentStreamsPerSubtask(5)
                        .firstCheckpointTimeout(Duration.ofMinutes(5))
                        .partitionHandoff(PartitionHandoff.IMMEDIATE)
                        .parallelism(3)
                        .build();

        assertThat(actual).isEqualTo(expected);
        assertThat(actual.copy()).isEqualTo(actual).hasSameHashCodeAs(actual);

        Map<String, String> defaults = minimalChangeStreamOptions();
        assertThat(source(CHANGE_STREAM_SCHEMA, defaults))
                .isEqualTo(expectedEnvelopeSource().build());
        assertThat(actual).isNotEqualTo(source(CHANGE_STREAM_SCHEMA, defaults));
    }

    @Test
    void mapsEveryLegalChangeStreamStartAndFallbackMode() {
        Map<String, String> latest = minimalChangeStreamOptions();
        latest.put("scan.startup.mode", "latest");
        assertThat(source(CHANGE_STREAM_SCHEMA, latest))
                .isEqualTo(expectedEnvelopeSource().startPosition(StartPosition.latest()).build());

        Map<String, String> timestampFallback = minimalChangeStreamOptions();
        timestampFallback.put("scan.resume-fallback.mode", "timestamp");
        timestampFallback.put("scan.resume-fallback.timestamp-millis", "3000");
        assertThat(source(CHANGE_STREAM_SCHEMA, timestampFallback))
                .isEqualTo(
                        expectedEnvelopeSource()
                                .resumeFallback(StartPosition.at(Instant.ofEpochMilli(3000L)))
                                .build());
    }

    @Test
    void rejectsKafkaOffsetNamesForChangeStreamPositions() {
        for (String mode : Arrays.asList("earliest-offset", "latest-offset")) {
            Map<String, String> options = minimalChangeStreamOptions();
            options.put("scan.startup.mode", mode);

            assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, options))
                    .as("with Kafka offset mode '%s'", mode)
                    .hasStackTraceContaining(
                            "Could not parse value '" + mode + "' for key 'scan.startup.mode'");
        }
    }

    @Test
    void buildsTheExistingDataStreamSourceWithBoundednessAndParallelism() {
        Map<String, String> options = minimalChangeStreamOptions();
        options.put("scan.bounded.timestamp-millis", "2000");
        options.put("scan.parallelism", "4");
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) source(CHANGE_STREAM_SCHEMA, options))
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);

        Source<?, ?, ?> runtime = provider.createSource();
        assertThat(runtime).isInstanceOf(BigtableChangeStreamSource.class);
        assertThat(runtime.getBoundedness()).isEqualTo(Boundedness.BOUNDED);
        assertThat(provider.getParallelism()).contains(4);
    }

    @Test
    void mapsEveryConfiguredValueAcrossTheDataStreamBuilderBoundary() {
        Map<String, String> options = minimalChangeStreamOptions();
        options.put("service-account-key-file", "/var/run/secrets/bigtable.json");
        options.put("scan.startup.mode", "timestamp");
        options.put("scan.startup.timestamp-millis", "1000");
        options.put("scan.resume-fallback.mode", "earliest");
        options.put("scan.bounded.timestamp-millis", "2000");
        options.put("scan.max-concurrent-streams-per-subtask", "5");
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) source(CHANGE_STREAM_SCHEMA, options))
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);

        assertThat(provider.createSource())
                .extracting(
                        "config.table",
                        "config.appProfileId",
                        "config.serviceAccountKeyFile",
                        "config.startPosition",
                        "config.resumeFallback",
                        "config.boundedTimestamp",
                        "config.maxConcurrentStreamsPerSubtask")
                .containsExactly(
                        DESTINATION,
                        "single-cluster-profile",
                        "/var/run/secrets/bigtable.json",
                        StartPosition.at(Instant.ofEpochMilli(1000L)),
                        StartPosition.earliest(),
                        Instant.ofEpochMilli(2000L),
                        5);
    }

    @Test
    void requiresAChangelogModeAndSingleClusterAppProfile() {
        Map<String, String> noChangelogMode = minimalChangeStreamOptions();
        noChangelogMode.remove(BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE.key());
        // Asserted as the one contiguous phrase, not as "both names appear somewhere". The stack
        // trace also carries FactoryUtil's dump of the whole WITH clause, and a looser assertion
        // survives dropping the lead-in or the separator while still finding both names.
        AbstractThrowableAssert<?, ?> missingMode =
                assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, noChangelogMode))
                        .hasStackTraceContaining("is required when 'scan.mode' = 'change-stream'")
                        .hasStackTraceContaining(
                                "Set it to one of: "
                                        + Arrays.stream(ChangeStreamChangelogMode.values())
                                                .map(mode -> "'" + mode + "'")
                                                .collect(Collectors.joining(", ")));
        // Built from values() rather than a literal, so a mode added later has to reach the message
        // or this fails. The assertion it replaced required the message to name the envelope alone,
        // which is how the message came to offer one of two valid modes.
        for (ChangeStreamChangelogMode mode : ChangeStreamChangelogMode.values()) {
            missingMode
                    .as("changelog mode '%s' is offered", mode)
                    .hasStackTraceContaining("'" + mode + "'");
        }

        Map<String, String> noProfile = minimalChangeStreamOptions();
        noProfile.remove("scan.app-profile-id");
        assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, noProfile))
                .hasStackTraceContaining("single-cluster application profile");
    }

    @Test
    void requiresTheExactEnvelopeSchemaAndNoPrimaryKey() {
        assertThatThrownBy(() -> source(SCHEMA, minimalChangeStreamOptions()))
                .hasStackTraceContaining("requires exactly this physical schema");

        DataType renamedDiscriminator =
                DataTypes.ROW(
                        DataTypes.FIELD("type", DataTypes.STRING()),
                        DataTypes.FIELD("bytes_value", DataTypes.BYTES()),
                        DataTypes.FIELD("long_value", DataTypes.BIGINT()));
        assertThatThrownBy(
                        () ->
                                source(
                                        changeStreamSchema(renamedDiscriminator),
                                        minimalChangeStreamOptions()))
                .hasStackTraceContaining("requires exactly this physical schema");

        DataType nonNullDiscriminator =
                DataTypes.ROW(
                        DataTypes.FIELD("value_type", DataTypes.STRING().notNull()),
                        DataTypes.FIELD("bytes_value", DataTypes.BYTES()),
                        DataTypes.FIELD("long_value", DataTypes.BIGINT()));
        assertThatThrownBy(
                        () ->
                                source(
                                        changeStreamSchema(nonNullDiscriminator),
                                        minimalChangeStreamOptions()))
                .hasStackTraceContaining("requires exactly this physical schema");

        ResolvedSchema keyed =
                new ResolvedSchema(
                        CHANGE_STREAM_SCHEMA.getColumns(),
                        Collections.emptyList(),
                        UniqueConstraint.primaryKey("pk", Collections.singletonList("row_key")));
        assertThatThrownBy(() -> source(keyed, minimalChangeStreamOptions()))
                .hasStackTraceContaining("must not declare a primary key");
    }

    @Test
    void rejectsOptionsOwnedByTheOtherSourceMode() {
        for (Map.Entry<String, String> incompatible : CHANGE_STREAM_OWNED_OPTIONS) {
            Map<String, String> bounded = minimalOptions();
            bounded.put(incompatible.getKey(), incompatible.getValue());
            // 'scan.bounded.timestamp-millis' gets a longer sentence of its own, which says what a
            // bounded scan reads instead; every other option shares the short one.
            String clause =
                    incompatible.getKey().equals("scan.bounded.timestamp-millis")
                            ? "configure Change Streams and are not valid"
                            : "are not valid";
            assertThatThrownBy(() -> source(bounded))
                    .as("with incompatible option '%s'", incompatible.getKey())
                    .hasStackTraceContaining(
                            "Options '"
                                    + incompatible.getKey()
                                    + "' "
                                    + clause
                                    + " when 'scan.mode' = 'bounded'");
        }

        for (Map.Entry<String, String> incompatible :
                Arrays.asList(
                        Map.entry("emulator-endpoint", "localhost:8086"),
                        Map.entry("null-string-literal", "<null>"),
                        Map.entry("scan.row-key-encoding", "UTF8"),
                        Map.entry("scan.row-prefix", "a"),
                        Map.entry("scan.row-range.start-closed", "a"),
                        Map.entry("scan.row-range.end-open", "z"),
                        Map.entry("scan.row-ranges", "[a,z)"),
                        Map.entry("scan.max-rows-per-fetch", "100"),
                        Map.entry("scan.max-bytes-per-fetch", "8 mb"),
                        Map.entry("lookup.async", "true"),
                        Map.entry("lookup.cache", "none"),
                        Map.entry("lookup.max-retries", "4"),
                        Map.entry("lookup.partial-cache.expire-after-access", "1 min"),
                        Map.entry("lookup.partial-cache.expire-after-write", "2 min"),
                        Map.entry("lookup.partial-cache.cache-missing-key", "false"),
                        Map.entry("lookup.partial-cache.max-rows", "100"),
                        Map.entry("lookup.full-cache.reload-strategy", "TIMED"),
                        Map.entry("lookup.full-cache.periodic-reload.interval", "5 min"),
                        Map.entry("lookup.full-cache.periodic-reload.schedule-mode", "FIXED_RATE"),
                        Map.entry("lookup.full-cache.timed-reload.iso-time", "10:15Z"),
                        Map.entry("lookup.full-cache.timed-reload.interval-in-days", "2"))) {
            Map<String, String> changeStream = minimalChangeStreamOptions();
            changeStream.put(incompatible.getKey(), incompatible.getValue());
            assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, changeStream))
                    .as("with incompatible option '%s'", incompatible.getKey())
                    .hasStackTraceContaining(
                            "Options '"
                                    + incompatible.getKey()
                                    + "' are not valid when 'scan.mode' = 'change-stream'");
        }
    }

    @Test
    void explainsThatBoundedTimestampBelongsToChangeStreams() {
        Map<String, String> options = minimalOptions();
        options.put("scan.bounded.timestamp-millis", "1760000000000");

        assertThatThrownBy(() -> source(options))
                .hasStackTraceContaining(
                        "'scan.mode' = 'bounded', which selects a finite scan of the current"
                                + " table")
                .hasStackTraceContaining(
                        "The 'bounded' segment in 'scan.bounded.timestamp-millis' names its Change"
                                + " Streams stop position, not the scan mode")
                .hasStackTraceContaining("set 'scan.mode' = 'change-stream'");
    }

    @Test
    void validatesChangeStreamPositionPairsAndConcurrencyAtPlanningTime() {
        Map<String, String> missingTimestamp = minimalChangeStreamOptions();
        missingTimestamp.put("scan.startup.mode", "timestamp");
        assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, missingTimestamp))
                .hasStackTraceContaining("requires option 'scan.startup.timestamp-millis'");

        Map<String, String> unusedTimestamp = minimalChangeStreamOptions();
        unusedTimestamp.put("scan.resume-fallback.timestamp-millis", "1000");
        assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, unusedTimestamp))
                .hasStackTraceContaining("was set without 'scan.resume-fallback.mode'");

        Map<String, String> timestampForLatest = minimalChangeStreamOptions();
        timestampForLatest.put("scan.startup.mode", "latest");
        timestampForLatest.put("scan.startup.timestamp-millis", "1000");
        assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, timestampForLatest))
                .hasStackTraceContaining(
                        "'scan.startup.timestamp-millis' is only valid when"
                                + " 'scan.startup.mode' = 'timestamp'");

        Map<String, String> zeroConcurrency = minimalChangeStreamOptions();
        zeroConcurrency.put("scan.max-concurrent-streams-per-subtask", "0");
        assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, zeroConcurrency))
                .hasStackTraceContaining("must be positive, but was 0");
    }

    @Test
    void thePartitionHandOffReachesTheSourceInBothChangelogModes() {
        Map<String, String> envelope = minimalChangeStreamOptions();
        envelope.put("scan.change-stream.partition-handoff", "immediate");
        Map<String, String> selectedCell = minimalSelectedCellOptions();
        selectedCell.put("scan.change-stream.partition-handoff", "IMMEDIATE");

        // Flink matches an enum's spelling case-insensitively.
        assertThat(
                        changeStreamSource(CHANGE_STREAM_SCHEMA, envelope)
                                .getConfig()
                                .getPartitionHandoff())
                .isEqualTo(PartitionHandoff.IMMEDIATE);
        assertThat(
                        changeStreamSource(selectedCellSchema("row_id"), selectedCell)
                                .getConfig()
                                .getPartitionHandoff())
                .isEqualTo(PartitionHandoff.IMMEDIATE);
        assertThat(
                        changeStreamSource(CHANGE_STREAM_SCHEMA, minimalChangeStreamOptions())
                                .getConfig()
                                .getPartitionHandoff())
                .isEqualTo(PartitionHandoff.AFTER_CHECKPOINT);
    }

    @Test
    void namesThePartitionHandOffOptionWhenItsValueIsRejected() {
        Map<String, String> options = minimalChangeStreamOptions();
        options.put("scan.change-stream.partition-handoff", "sometimes");

        assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, options))
                .hasStackTraceContaining(
                        "Could not parse value 'sometimes' for key"
                                + " 'scan.change-stream.partition-handoff'");
    }

    private static BigtableChangeStreamSource<?> changeStreamSource(
            ResolvedSchema schema, Map<String, String> options) {
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) source(schema, options))
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        return (BigtableChangeStreamSource<?>) provider.createSource();
    }

    @Test
    void namesTheFirstCheckpointTimeoutOptionWhenItsValueIsRejected() {
        Map<String, String> options = minimalChangeStreamOptions();
        options.put("scan.first-checkpoint-timeout", "500 micros");
        ScanTableSource source =
                (ScanTableSource) FactoryMocks.createTableSource(CHANGE_STREAM_SCHEMA, options);

        assertThatThrownBy(() -> source.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Option 'scan.first-checkpoint-timeout' is invalid")
                .hasMessageContaining("firstCheckpointTimeout must be at least 1 millisecond");
    }

    @Test
    void acceptsARowKeyOnlyTableForReading() {
        // The deliberate asymmetry against rejectsATableWithNoColumnFamily: a row-key-only table
        // is not a thing to write, but it is a legitimate thing to read, served by a keys-only
        // filter chain.
        ResolvedSchema schema = ResolvedSchema.of(Column.physical("rowkey", DataTypes.STRING()));

        assertThat(FactoryMocks.createTableSource(schema, minimalOptions()))
                .isInstanceOf(BigtableDynamicSource.class);
    }

    @Test
    void rejectsAPrimaryKeyThatIsNotTheRowKeyOnTheSourceSideToo() {
        assertThatThrownBy(
                        () ->
                                FactoryMocks.createTableSource(
                                        withPrimaryKey("cf1"), minimalOptions()))
                .hasStackTraceContaining("must be its row-key column");
    }

    @Test
    void everyScanOptionReachesTheSource() {
        Map<String, String> options = minimalOptions();
        options.put("scan.app-profile-id", "reader-profile");
        options.put("service-account-key-file", "/var/run/secrets/bigtable.json");
        options.put("scan.row-prefix", "user;web");
        options.put("scan.row-range.start-closed", "a");
        options.put("scan.row-range.end-open", "m");
        options.put("scan.row-ranges", "[q,s);[x,z)");
        options.put("scan.max-rows-per-fetch", "17");
        options.put("scan.max-bytes-per-fetch", "4 kb");

        BigtableSourceConfig<?> config = builtSource(SCHEMA, options);

        assertThat(config.getAppProfileId()).isEqualTo("reader-profile");
        assertThat(config.getServiceAccountKeyFile()).isEqualTo("/var/run/secrets/bigtable.json");
        assertThat(config.getMaxRowsPerFetch()).isEqualTo(17);
        assertThat(config.getMaxBytesPerFetch()).isEqualTo(4L * 1024);
        assertThat(config.getRanges().stream().map(RowRanges::format).collect(Collectors.toList()))
                .containsExactly("[a, m)", "[q, s)", "[user, uses)", "[web, wec)", "[x, z)");
    }

    @Test
    void namesTheTableKeyAndBuilderContractForInvalidFetchLimits() {
        Map<String, String> zeroRows = minimalOptions();
        zeroRows.put("scan.max-rows-per-fetch", "0");
        assertThatThrownBy(() -> builtSource(SCHEMA, zeroRows))
                .isInstanceOf(ValidationException.class)
                .hasStackTraceContaining("scan.max-rows-per-fetch")
                .hasStackTraceContaining("maxRowsPerFetch must be positive: 0");

        Map<String, String> zeroBytes = minimalOptions();
        zeroBytes.put("scan.max-bytes-per-fetch", "0 b");
        assertThatThrownBy(() -> builtSource(SCHEMA, zeroBytes))
                .isInstanceOf(ValidationException.class)
                .hasStackTraceContaining("scan.max-bytes-per-fetch")
                .hasStackTraceContaining("maxBytesPerFetch must be positive: 0");
    }

    @Test
    void base64ScanBoundsReachTheSourceAsExactBytes() {
        Map<String, String> options = minimalOptions();
        options.put("scan.row-key-encoding", "BASE64");
        options.put("scan.row-prefix", "AA==;/g==");
        options.put("scan.row-range.start-closed", "gAA=");
        options.put("scan.row-range.end-open", "gP8=");
        options.put("scan.row-ranges", "[/wA=,/wE=)");

        BigtableSourceConfig<?> config = builtSource(SCHEMA, options);

        assertThat(config.getRanges())
                .containsExactly(
                        ByteStringRange.prefix(ByteString.copyFrom(new byte[] {0x00})),
                        ByteStringRange.unbounded()
                                .startClosed(ByteString.copyFrom(new byte[] {(byte) 0x80, 0x00}))
                                .endOpen(
                                        ByteString.copyFrom(new byte[] {(byte) 0x80, (byte) 0xff})),
                        ByteStringRange.prefix(ByteString.copyFrom(new byte[] {(byte) 0xfe})),
                        ByteStringRange.unbounded()
                                .startClosed(ByteString.copyFrom(new byte[] {(byte) 0xff, 0x00}))
                                .endOpen(ByteString.copyFrom(new byte[] {(byte) 0xff, 0x01})));
    }

    @Test
    void theDefaultRowKeyEncodingRemainsUtf8() {
        Map<String, String> options = minimalOptions();
        options.put("scan.row-range.start-closed", "\u00e9");

        assertThat(builtSource(SCHEMA, options).getRanges())
                .containsExactly(
                        ByteStringRange.unbounded().startClosed(ByteString.copyFromUtf8("\u00e9")));
    }

    @Test
    void theTrailingBytesPolicyReachesTheBoundedSourceAndDefaultsToIgnore() {
        // Read off source equality: an explicit 'ignore' builds the same source as the default,
        // and 'reject' builds a different one, so the option is parsed and lands in the source's
        // state rather than being dropped on the way.
        Map<String, String> explicitIgnore = minimalOptions();
        explicitIgnore.put("decode.trailing-bytes", "ignore");
        Map<String, String> reject = minimalOptions();
        reject.put("decode.trailing-bytes", "reject");

        assertThat(source(explicitIgnore)).isEqualTo(source(minimalOptions()));
        DynamicTableSource rejecting = source(reject);
        assertThat(rejecting).isNotEqualTo(source(minimalOptions()));
        // The non-default policy also survives the planner's copy().
        assertThat(rejecting.copy()).isEqualTo(rejecting);
    }

    @Test
    void theTrailingBytesPolicyIsAcceptedInSelectedCellMode() {
        // The selected-cell primary key decodes through the same codec, which is where the
        // wrong-keyed-DELETE hazard the docs warn about lives.
        Map<String, String> options = minimalSelectedCellOptions();
        options.put("decode.trailing-bytes", "reject");

        DynamicTableSource source = source(selectedCellSchema("row_id"), options);
        assertThat(source).isInstanceOf(BigtableChangeStreamDynamicSource.class);
        // copy() shares the discovered format instance, so equality here discriminates exactly
        // the hand-carried fields — dropping the policy in copy() breaks it.
        assertThat(source.copy()).isEqualTo(source);
    }

    @Test
    void theGarbageCollectionPolicyDefaultsToIgnoreAndReachesTheSelectedCellDeserializer() {
        assertGarbageCollection(minimalSelectedCellOptions(), SelectedCellGarbageCollection.IGNORE);

        Map<String, String> options = minimalSelectedCellOptions();
        options.put("scan.change-stream.selected-cell.garbage-collection", "delete");
        assertGarbageCollection(options, SelectedCellGarbageCollection.DELETE);
        // Two factory-made sources never compare equal, because each holds its own format
        // instance; BigtableChangeStreamDynamicSourceTest holds the policy's part in equals.
        DynamicTableSource deleting = source(selectedCellSchema("row_id"), options);
        assertThat(deleting.copy()).isEqualTo(deleting);
    }

    private static void assertGarbageCollection(
            Map<String, String> options, SelectedCellGarbageCollection expected) {
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) source(selectedCellSchema("row_id"), options))
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        assertThat(provider.createSource())
                .extracting("config.deserializer.classifier.garbageCollection")
                .isEqualTo(expected);
    }

    @Test
    void theEnvelopeModeRejectsTheTrailingBytesPolicy() {
        // The envelope emits the row key as raw bytes and decodes no cell, so the option would
        // configure nothing — rejected like every other option of a mode the DDL did not select.
        Map<String, String> options = minimalChangeStreamOptions();
        options.put("decode.trailing-bytes", "reject");

        assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, options))
                .hasStackTraceContaining(
                        "Option 'decode.trailing-bytes' is not valid when"
                                + " 'scan.change-stream.changelog-mode' = 'envelope'");
    }

    @Test
    void malformedBase64IsRejectedWhenTheFactoryBuildsTheSource() {
        Map<String, String> options = minimalOptions();
        options.put("scan.row-key-encoding", "BASE64");
        options.put("scan.row-range.start-closed", "YQ");

        assertThatThrownBy(() -> source(options))
                .hasStackTraceContaining(
                        "'scan.row-range.start-closed' must contain canonical padded RFC 4648 standard Base64");
    }

    @Test
    void malformedMultipleRangeIsRejectedWhenTheFactoryBuildsTheSource() {
        Map<String, String> options = minimalOptions();
        options.put("scan.row-ranges", "[a,b);[z,a)");

        assertThatThrownBy(() -> source(options))
                .hasStackTraceContaining("'scan.row-ranges' entry 2")
                .hasStackTraceContaining("decoded start greater than its end");
    }

    @ParameterizedTest
    @CsvSource({
        "false, NONE, -1",
        "true, NONE, -1",
        "false, PARTIAL, -1",
        "true, PARTIAL, -1",
        "false, PARTIAL, -9223372036854775808",
        "false, FULL, -1"
    })
    void rejectsNegativePartialCacheRowsWhenTheSourceIsPlanned(
            boolean async, String cacheType, long maxRows) {
        Map<String, String> options = minimalOptions();
        options.put("lookup.async", Boolean.toString(async));
        options.put("lookup.cache", cacheType);
        options.put("lookup.partial-cache.max-rows", Long.toString(maxRows));
        if (cacheType.equals("FULL")) {
            options.put("lookup.full-cache.periodic-reload.interval", "1 min");
        }

        assertThatThrownBy(() -> source(options))
                .hasStackTraceContaining(
                        "Option 'lookup.partial-cache.max-rows' must be zero or greater.");
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, Long.MAX_VALUE})
    void acceptsNonnegativePartialCacheRows(long maxRows) {
        Map<String, String> options = minimalOptions();
        options.put("lookup.cache", "PARTIAL");
        options.put("lookup.partial-cache.max-rows", Long.toString(maxRows));

        assertThat(source(options)).isInstanceOf(BigtableDynamicSource.class);
    }

    @Test
    void acceptsPartialCachingWithOnlyAnExpiry() {
        Map<String, String> options = minimalOptions();
        options.put("lookup.cache", "PARTIAL");
        options.put("lookup.partial-cache.expire-after-write", "1 min");

        assertThat(source(options)).isInstanceOf(BigtableDynamicSource.class);
    }

    @Test
    void partialCachingStillRequiresAnEvictionOption() {
        Map<String, String> options = minimalOptions();
        options.put("lookup.cache", "PARTIAL");

        assertThatThrownBy(() -> source(options))
                .hasStackTraceContaining("The cache will not have evictions");
    }

    @Test
    void acceptsEveryStandardLookupCacheOption() {
        Map<String, String> options = minimalOptions();
        options.put("lookup.cache", "partial");
        options.put("lookup.max-retries", "4");
        options.put("lookup.partial-cache.expire-after-access", "1 min");
        options.put("lookup.partial-cache.expire-after-write", "2 min");
        options.put("lookup.partial-cache.cache-missing-key", "false");
        options.put("lookup.partial-cache.max-rows", "100");
        options.put("lookup.full-cache.reload-strategy", "timed");
        options.put("lookup.full-cache.periodic-reload.interval", "5 min");
        options.put("lookup.full-cache.periodic-reload.schedule-mode", "FIXED_RATE");
        options.put("lookup.full-cache.timed-reload.iso-time", "10:15Z");
        options.put("lookup.full-cache.timed-reload.interval-in-days", "2");

        assertThat(source(options)).isInstanceOf(BigtableDynamicSource.class);
    }

    @Test
    void rejectsFullCachingWithAsyncLookupWhenTheSourceIsPlanned() {
        Map<String, String> options = minimalOptions();
        options.put("lookup.async", "true");
        options.put("lookup.cache", "full");
        options.put("lookup.full-cache.periodic-reload.interval", "1 min");

        assertThatThrownBy(() -> source(options))
                .hasStackTraceContaining("'lookup.async' cannot be true")
                .hasStackTraceContaining("'lookup.cache' is FULL");
    }

    @Test
    void aOneSidedRangeIsAccepted() {
        Map<String, String> startOnly = minimalOptions();
        startOnly.put("scan.row-range.start-closed", "b");
        assertThat(
                        builtSource(SCHEMA, startOnly).getRanges().stream()
                                .map(RowRanges::format)
                                .collect(Collectors.toList()))
                .containsExactly("[b, *)");

        Map<String, String> endOnly = minimalOptions();
        endOnly.put("scan.row-range.end-open", "b");
        assertThat(
                        builtSource(SCHEMA, endOnly).getRanges().stream()
                                .map(RowRanges::format)
                                .collect(Collectors.toList()))
                .containsExactly("(*, b)");
    }

    @Test
    void carriesTheSourceParallelismWhenItIsSet() {
        Map<String, String> options = minimalOptions();
        options.put("scan.parallelism", "5");
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) source(options))
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);

        assertThat(provider.getParallelism()).contains(5);
    }

    @Test
    void rejectsAnEmptyStringRangeBound() {
        for (String key : new String[] {"scan.row-range.start-closed", "scan.row-range.end-open"}) {
            Map<String, String> options = minimalOptions();
            options.put(key, "");

            assertThatThrownBy(() -> source(options))
                    .as("with '%s' empty", key)
                    .hasStackTraceContaining(
                            "'" + key + "' contains a value that decodes to an empty row key");
        }
    }

    @Test
    void rejectsEveryEmptyPrefixElement() {
        for (String value : new String[] {"", ";", ";a", "a;", "a;" + ";b"}) {
            Map<String, String> options = minimalOptions();
            options.put("scan.row-prefix", value);

            assertThatThrownBy(() -> source(options))
                    .as("with scan.row-prefix='%s'", value)
                    .hasStackTraceContaining(
                            "'scan.row-prefix' contains a value that decodes to an empty row key")
                    .hasStackTraceContaining("Remove the empty value");
        }
    }

    // ------------------------------------------------------------------------
    //  Production endpoints (ADR-0213)
    // ------------------------------------------------------------------------

    private static final String DATA_ENDPOINT = "bigtable.us-central1.rep.googleapis.com";
    private static final String ADMIN_ENDPOINT = "bigtableadmin.googleapis.com";

    private static ClientEndpoint serviceEndpoint(String value) {
        return ClientEndpoint.service(
                io.github.flink.gcp.connector.base.rpc.ServiceEndpoint.parse(value, "endpoint"));
    }

    @Test
    void aBatchSinkCarriesBothEndpointsToItsBuilder() {
        Map<String, String> options = minimalOptions();
        options.put("endpoint", DATA_ENDPOINT);
        options.put("admin-endpoint", ADMIN_ENDPOINT);

        BigtableSinkConfig<?> config = built(SCHEMA, options).getConfig();

        assertThat(config.getDataEndpoint()).isEqualTo(serviceEndpoint(DATA_ENDPOINT));
        assertThat(config.getAdminEndpoint()).isEqualTo(serviceEndpoint(ADMIN_ENDPOINT));
    }

    @ParameterizedTest
    @ValueSource(strings = {"endpoint", "admin-endpoint"})
    void aBatchSinkRefusesHalfThePair(String only) {
        Map<String, String> options = minimalOptions();
        options.put(only, only.equals("endpoint") ? DATA_ENDPOINT : ADMIN_ENDPOINT);

        assertThatThrownBy(() -> sink(options))
                .rootCause()
                .isInstanceOf(ValidationException.class)
                .hasMessageStartingWith(
                        "Options 'endpoint' and 'admin-endpoint' go together for a sink with"
                                + " 'sink.write-mode' 'upsert', 'keep-latest' or 'aggregate'")
                .hasMessageContaining(
                        "Set '" + (only.equals("endpoint") ? "admin-endpoint" : "endpoint") + "'")
                .hasMessageEndingWith("set 'admin-endpoint' = 'bigtableadmin.googleapis.com'.");
    }

    @Test
    void aSingleRowSinkTakesTheDataEndpointAloneAndIgnoresTheAdminOne() {
        ResolvedSchema counters =
                ResolvedSchema.of(
                        Column.physical("rowkey", DataTypes.STRING()),
                        Column.physical(
                                "cf1", DataTypes.ROW(DataTypes.FIELD("n", DataTypes.BIGINT()))));
        for (String mode : List.of("increment", "insert-if-absent")) {
            for (boolean withAdmin : new boolean[] {false, true}) {
                Map<String, String> options = minimalOptions();
                options.put("sink.write-mode", mode);
                options.put("endpoint", DATA_ENDPOINT);
                if (withAdmin) {
                    options.put("admin-endpoint", ADMIN_ENDPOINT);
                }
                Sink<?> runtime =
                        ((SinkV2Provider)
                                        sink(mode.equals("increment") ? counters : SCHEMA, options)
                                                .getSinkRuntimeProvider(
                                                        new SinkRuntimeProviderContext(false)))
                                .createSink();
                SingleRowRequestConfig<?> config =
                        runtime instanceof BigtableReadModifyWriteSink
                                ? ((BigtableReadModifyWriteSink<?>) runtime).getConfig()
                                : ((BigtableConditionalSink<?>) runtime).getConfig();
                assertThat(config.getEndpoint())
                        .as("%s, admin endpoint %s", mode, withAdmin)
                        .isEqualTo(serviceEndpoint(DATA_ENDPOINT));
            }
        }
    }

    @Test
    void aDataOnlyTableRefusesTheAdminEndpointAlone() {
        Map<String, String> sinkOptions = minimalOptions();
        sinkOptions.put("sink.write-mode", "insert-if-absent");
        sinkOptions.put("admin-endpoint", ADMIN_ENDPOINT);
        Map<String, String> sourceOptions = minimalOptions();
        sourceOptions.put("admin-endpoint", ADMIN_ENDPOINT);

        for (Runnable create :
                List.<Runnable>of(() -> sink(sinkOptions), () -> source(sourceOptions))) {
            assertThatThrownBy(create::run)
                    .rootCause()
                    .isInstanceOf(ValidationException.class)
                    .hasMessageStartingWith("Option 'admin-endpoint' is set but 'endpoint' is not");
        }
    }

    @Test
    void aBoundedScanCarriesTheDataEndpointToItsSamplerAndReaders() throws Exception {
        Map<String, String> options = minimalOptions();
        options.put("endpoint", DATA_ENDPOINT);
        options.put("admin-endpoint", ADMIN_ENDPOINT);
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) FactoryMocks.createTableSource(SCHEMA, options))
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        BigtableSourceConfig<?> config =
                ((BigtableScanSource<?>) provider.createSource()).getConfig();

        assertThat(
                        ((io.github.flink.gcp.connector.bigtable.source.readrows.reader
                                                .DataClientRowStreamOpener)
                                        config.getOpener())
                                .settings(BigtableReadTarget.table(DESTINATION, null))
                                .getStubSettings()
                                .getEndpoint())
                .isEqualTo(DATA_ENDPOINT + ":443");
    }

    @Test
    void aChangeStreamsSourceCarriesBothEndpointsAndRefusesHalfThePair() throws Exception {
        Map<String, String> options = minimalChangeStreamOptions();
        options.put("endpoint", DATA_ENDPOINT);
        options.put("admin-endpoint", ADMIN_ENDPOINT);
        BigtableChangeStreamSource<?> source = changeStreamSource(CHANGE_STREAM_SCHEMA, options);
        try (io.github.flink.gcp.connector.bigtable.source.changestream.enumerator
                        .DefaultChangeStreamCoordinatorClient
                coordinator =
                        (io.github.flink.gcp.connector.bigtable.source.changestream.enumerator
                                        .DefaultChangeStreamCoordinatorClient)
                                source.getConfig().getCoordinatorClientFactory().create()) {
            assertThat(coordinator.dataSettings().getStubSettings().getEndpoint())
                    .isEqualTo(DATA_ENDPOINT + ":443");
            assertThat(coordinator.tableAdminSettings().getEndpoint())
                    .isEqualTo(ADMIN_ENDPOINT + ":443");
        }

        Map<String, String> half = minimalChangeStreamOptions();
        half.put("endpoint", DATA_ENDPOINT);
        assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, half))
                .rootCause()
                .isInstanceOf(ValidationException.class)
                .hasMessageStartingWith(
                        "Options 'endpoint' and 'admin-endpoint' go together for a Change Streams"
                                + " source");
    }

    /**
     * The pair is refused before either value is parsed, so a statement told to remove one of them
     * is not answered about a value's shape first; each value is then parsed under its option key.
     */
    @Test
    void refusesAnEndpointBesideTheEmulatorBeforeParsingAndParsesEachUnderItsKey() {
        Map<String, String> both = minimalOptions();
        both.put("endpoint", "http://malformed");
        both.put("emulator-endpoint", "no-port");
        assertThatThrownBy(() -> source(both))
                .rootCause()
                .isInstanceOf(ValidationException.class)
                .hasMessageStartingWith(
                        "Options 'endpoint' and 'admin-endpoint' cannot be combined with"
                                + " 'emulator-endpoint'");

        Map<String, String> malformedData = minimalOptions();
        malformedData.put("endpoint", "http://" + DATA_ENDPOINT);
        assertThatThrownBy(() -> source(malformedData))
                .hasStackTraceContaining("endpoint must not be an http:// endpoint");

        Map<String, String> malformedAdmin = minimalOptions();
        malformedAdmin.put("endpoint", DATA_ENDPOINT);
        malformedAdmin.put("admin-endpoint", ADMIN_ENDPOINT + "/v2");
        assertThatThrownBy(() -> sink(malformedAdmin))
                .hasStackTraceContaining("admin-endpoint must be host, host:port");
    }

    @Test
    void refusesAnOptionOutrightBeforeReportingAnEndpointShape() {
        Map<String, String> changeStreamSource = minimalChangeStreamOptions();
        changeStreamSource.put("emulator-endpoint", "localhost:1");
        changeStreamSource.put("endpoint", "http://malformed");
        assertThatThrownBy(() -> source(CHANGE_STREAM_SCHEMA, changeStreamSource))
                .rootCause()
                .hasMessageContaining(
                        "Options 'emulator-endpoint' are not valid when 'scan.mode' = 'change-stream'")
                .hasMessageNotContaining("http://");
    }

    @Test
    void aKeyFileCombinesWithTheEndpoints() {
        Map<String, String> options = minimalOptions();
        options.put("service-account-key-file", "/key.json");
        options.put("endpoint", DATA_ENDPOINT);
        options.put("admin-endpoint", ADMIN_ENDPOINT);

        assertThat(built(SCHEMA, options).getConfig().getDataEndpoint())
                .isEqualTo(serviceEndpoint(DATA_ENDPOINT));
    }

    @Test
    void theEndpointsSurviveACopyAndTakePartInEquality() {
        Map<String, String> options = minimalOptions();
        options.put("endpoint", DATA_ENDPOINT);
        options.put("admin-endpoint", ADMIN_ENDPOINT);
        DynamicTableSink sink = sink(options);
        DynamicTableSource source = source(options);

        assertThat(sink.copy()).isEqualTo(sink);
        assertThat(source.copy()).isEqualTo(source);
        assertThat(sink).isNotEqualTo(sink(minimalOptions()));
        assertThat(source).isNotEqualTo(source(minimalOptions()));
    }
}
