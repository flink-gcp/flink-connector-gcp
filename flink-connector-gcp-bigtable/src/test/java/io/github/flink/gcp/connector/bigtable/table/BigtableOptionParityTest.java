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

import org.apache.flink.configuration.ConfigOption;

import io.github.flink.gcp.connector.bigtable.sink.BigtableSinkBuilder;
import io.github.flink.gcp.connector.bigtable.sink.BigtableWriterOptions;
import io.github.flink.gcp.connector.bigtable.sink.TableCreateOptions;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.BigtableRequestOptions;
import io.github.flink.gcp.connector.bigtable.source.BigtableChangeStreamSourceBuilder;
import io.github.flink.gcp.connector.bigtable.source.BigtableSourceBuilder;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Holds the DDL option surface and the DataStream builders' setters equal, in both directions.
 *
 * <p>The table layer is a mapping onto those builders, so a knob added to one of them without an
 * option is a gap in SQL and an option whose knob was deleted is a key that configures nothing.
 * Neither shows up anywhere else: the mapper tests read a {@code Configuration} directly and the
 * factory tests set a handful of keys.
 *
 * <p>The tables below are written out rather than derived, because the keys are grouped ({@code
 * sink.batching.*}, {@code sink.recovery.*}) and no naming rule turns a setter into a key. The
 * reflection is what makes them exhaustive.
 *
 * <p>This widens the Pub/Sub precedent, which reflects over its <em>options</em> builders only and
 * so leaves its own sink and source builders unguarded. Reflecting over a connector builder means
 * carrying an exemption set, and each entry states why the setter has no DDL form; because the
 * assertion is a set equality against the union, an exemption that stops being true fails too.
 *
 * <p>Six surfaces: the writer options, the sink builder, the table-creation options, the bounded
 * {@code BigtableSourceBuilder}, the {@code BigtableChangeStreamSourceBuilder}, and the single-row
 * request options, mapped by insert-if-absent. The two source builders are alternative scan modes,
 * so their shared destination/profile/credential keys are pinned explicitly rather than treated as
 * two setters in one runtime path.
 */
class BigtableOptionParityTest {

    /** {@code BigtableWriterOptions.Builder}: every knob has a key, and there are no exemptions. */
    private static final Map<String, ConfigOption<?>> WRITER_OPTIONS = writerOptions();

    private static Map<String, ConfigOption<?>> writerOptions() {
        Map<String, ConfigOption<?>> map = new LinkedHashMap<>();
        map.put(
                "batchElementCountThreshold",
                BigtableConnectorOptions.SINK_BATCHING_ELEMENT_COUNT_THRESHOLD);
        map.put(
                "batchRequestByteThreshold",
                BigtableConnectorOptions.SINK_BATCHING_REQUEST_BYTE_THRESHOLD);
        map.put("maxInFlightEntries", BigtableConnectorOptions.SINK_IN_FLIGHT_MAX_ENTRIES);
        map.put("maxInFlightBytes", BigtableConnectorOptions.SINK_IN_FLIGHT_MAX_BYTES);
        map.put(
                "maxConsecutiveRejections",
                BigtableConnectorOptions.SINK_MAX_CONSECUTIVE_REJECTIONS);
        map.put("recoveryInitialBackoff", BigtableConnectorOptions.SINK_RECOVERY_INITIAL_BACKOFF);
        map.put("recoveryMaxBackoff", BigtableConnectorOptions.SINK_RECOVERY_MAX_BACKOFF);
        map.put("recoveryMaxAttempts", BigtableConnectorOptions.SINK_RECOVERY_MAX_ATTEMPTS);
        map.put("destinationIdleTimeout", BigtableConnectorOptions.SINK_DESTINATION_IDLE_TIMEOUT);
        map.put("maxActiveInstances", BigtableConnectorOptions.SINK_MAX_ACTIVE_INSTANCES);
        map.put("perDestinationMetrics", BigtableConnectorOptions.SINK_METRICS_PER_DESTINATION);
        map.put("orderingMode", BigtableConnectorOptions.SINK_ORDERING_MODE);
        return Collections.unmodifiableMap(map);
    }

    /** {@code BigtableSinkBuilder}: the setters a {@code WITH} clause can reach. */
    private static final Map<String, ConfigOption<?>> SINK_BUILDER = sinkBuilder();

    private static Map<String, ConfigOption<?>> sinkBuilder() {
        Map<String, ConfigOption<?>> map = new LinkedHashMap<>();
        // 'project' and 'instance' reach this same setter through TableDestination.of; the
        // accounting test below is what keeps them from going unnoticed.
        map.put("table", BigtableConnectorOptions.TABLE);
        map.put("appProfileId", BigtableConnectorOptions.SINK_APP_PROFILE_ID);
        map.put("authorizedViewId", BigtableConnectorOptions.AUTHORIZED_VIEW_ID);
        map.put("serviceAccountKeyFile", BigtableConnectorOptions.SERVICE_ACCOUNT_KEY_FILE);
        map.put("endpoint", BigtableConnectorOptions.ENDPOINT);
        map.put("adminEndpoint", BigtableConnectorOptions.ADMIN_ENDPOINT);
        map.put("emulatorEndpoint", BigtableConnectorOptions.EMULATOR_ENDPOINT);
        map.put("createDisposition", BigtableConnectorOptions.SINK_CREATE_DISPOSITION);
        map.put("deliveryGuarantee", BigtableConnectorOptions.SINK_DELIVERY_GUARANTEE);
        map.put(
                "exportClientMetricsToFlink",
                BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_FLINK);
        map.put(
                "exportClientMetricsToCloudMonitoring",
                BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_CLOUD_MONITORING);
        map.put(
                "enableOpenTelemetryTracing",
                BigtableConnectorOptions.OPENTELEMETRY_TRACING_ENABLED);
        return Collections.unmodifiableMap(map);
    }

    /** {@code BigtableSinkBuilder}: the setters no {@code WITH} clause can reach, and why. */
    private static final Map<String, String> SINK_BUILDER_NO_DDL = sinkBuilderExemptions();

    private static Map<String, String> sinkBuilderExemptions() {
        Map<String, String> map = new LinkedHashMap<>();
        map.put(
                "serializer",
                "the table layer supplies RowDataSerializationSchema, built from the DDL schema");
        map.put(
                "destinationResolver",
                "a DDL names one table; a STATEMENT SET of INSERTs is the SQL fan-out");
        map.put(
                "failedMutationHandler",
                "no table connector in this repository exposes a failure policy in a DDL");
        map.put("stagedOptions", "takes StagedOptionsMapper output, covered by its own table");
        map.put("writerOptions", "takes WriterOptionsMapper's output, covered by its own table");
        map.put(
                "tableCreateOptions",
                "takes TableCreateOptionsMapper's output, whose families come from the DDL");
        return Collections.unmodifiableMap(map);
    }

    /** Every single-row request option is mapped by the conditional SQL runtime. */
    private static final Map<String, ConfigOption<?>> REQUEST_OPTIONS =
            Map.of(
                    "maxInFlightRequests", BigtableConnectorOptions.SINK_IN_FLIGHT_MAX_REQUESTS,
                    "requestTimeout", BigtableConnectorOptions.SINK_REQUEST_TIMEOUT,
                    "destinationIdleTimeout",
                            BigtableConnectorOptions.SINK_DESTINATION_IDLE_TIMEOUT,
                    "maxActiveInstances", BigtableConnectorOptions.SINK_MAX_ACTIVE_INSTANCES,
                    "perDestinationMetrics", BigtableConnectorOptions.SINK_METRICS_PER_DESTINATION,
                    "orderingMode", BigtableConnectorOptions.SINK_ORDERING_MODE);

    /** {@code BigtableSourceBuilder}: the setters a {@code WITH} clause can reach. */
    private static final Map<String, ConfigOption<?>> SOURCE_BUILDER = sourceBuilder();

    private static Map<String, ConfigOption<?>> sourceBuilder() {
        Map<String, ConfigOption<?>> map = new LinkedHashMap<>();
        // 'project' and 'instance' reach this same setter through TableDestination.of, as on the
        // sink side.
        map.put("table", BigtableConnectorOptions.TABLE);
        // 'project' and 'instance' reach it too, beside the view id.
        map.put("materializedView", BigtableConnectorOptions.MATERIALIZED_VIEW_ID);
        map.put("prefix", BigtableConnectorOptions.SCAN_ROW_PREFIX);
        map.put("appProfileId", BigtableConnectorOptions.SCAN_APP_PROFILE_ID);
        map.put("authorizedViewId", BigtableConnectorOptions.AUTHORIZED_VIEW_ID);
        map.put("maxRowsPerFetch", BigtableConnectorOptions.SCAN_MAX_ROWS_PER_FETCH);
        map.put("maxBytesPerFetch", BigtableConnectorOptions.SCAN_MAX_BYTES_PER_FETCH);
        map.put("serviceAccountKeyFile", BigtableConnectorOptions.SERVICE_ACCOUNT_KEY_FILE);
        map.put("endpoint", BigtableConnectorOptions.ENDPOINT);
        map.put("emulatorEndpoint", BigtableConnectorOptions.EMULATOR_ENDPOINT);
        map.put(
                "exportClientMetricsToFlink",
                BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_FLINK);
        map.put(
                "exportClientMetricsToCloudMonitoring",
                BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_CLOUD_MONITORING);
        map.put(
                "enableOpenTelemetryTracing",
                BigtableConnectorOptions.OPENTELEMETRY_TRACING_ENABLED);
        return Collections.unmodifiableMap(map);
    }

    /** {@code BigtableSourceBuilder}: the setters no {@code WITH} clause can reach, and why. */
    private static final Map<String, String> SOURCE_BUILDER_NO_DDL = sourceBuilderExemptions();

    private static Map<String, String> sourceBuilderExemptions() {
        Map<String, String> map = new LinkedHashMap<>();
        map.put(
                "deserializer",
                "the table layer supplies RowDataDeserializationSchema, built from the DDL schema");
        map.put(
                "filter",
                "projection and filter pushdown compose the runtime filter; no WITH option maps"
                        + " directly to this setter");
        map.put(
                "rowRange",
                "fed by the two scan.row-range.* keys, which build the one ByteStringRange it"
                        + " takes");
        return Collections.unmodifiableMap(map);
    }

    /** {@code BigtableChangeStreamSourceBuilder}: setters a Change Streams DDL can reach. */
    private static final Map<String, ConfigOption<?>> CHANGE_STREAM_SOURCE_BUILDER =
            changeStreamSourceBuilder();

    private static Map<String, ConfigOption<?>> changeStreamSourceBuilder() {
        Map<String, ConfigOption<?>> map = new LinkedHashMap<>();
        map.put("table", BigtableConnectorOptions.TABLE);
        map.put("appProfileId", BigtableConnectorOptions.SCAN_APP_PROFILE_ID);
        map.put("serviceAccountKeyFile", BigtableConnectorOptions.SERVICE_ACCOUNT_KEY_FILE);
        map.put("endpoint", BigtableConnectorOptions.ENDPOINT);
        map.put("adminEndpoint", BigtableConnectorOptions.ADMIN_ENDPOINT);
        map.put("startPosition", BigtableConnectorOptions.SCAN_STARTUP_MODE);
        map.put("resumeFallback", BigtableConnectorOptions.SCAN_RESUME_FALLBACK_MODE);
        map.put("boundedTimestamp", BigtableConnectorOptions.SCAN_BOUNDED_TIMESTAMP_MILLIS);
        map.put(
                "maxConcurrentStreamsPerSubtask",
                BigtableConnectorOptions.SCAN_MAX_CONCURRENT_STREAMS_PER_SUBTASK);
        map.put("firstCheckpointTimeout", BigtableConnectorOptions.SCAN_FIRST_CHECKPOINT_TIMEOUT);
        map.put("partitionHandoff", BigtableConnectorOptions.SCAN_CHANGE_STREAM_PARTITION_HANDOFF);
        map.put(
                "exportClientMetricsToFlink",
                BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_FLINK);
        map.put(
                "exportClientMetricsToCloudMonitoring",
                BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_CLOUD_MONITORING);
        map.put(
                "enableOpenTelemetryTracing",
                BigtableConnectorOptions.OPENTELEMETRY_TRACING_ENABLED);
        return Collections.unmodifiableMap(map);
    }

    /** Change Streams builder setters supplied structurally rather than by one option. */
    private static final Map<String, String> CHANGE_STREAM_SOURCE_BUILDER_NO_DDL =
            changeStreamSourceBuilderExemptions();

    private static Map<String, String> changeStreamSourceBuilderExemptions() {
        Map<String, String> map = new LinkedHashMap<>();
        map.put(
                "deserializer",
                "the table layer supplies the generic mutation-envelope RowData converter");
        map.put(
                "familyIncludeList",
                "entry projection belongs to the DataStream mutation API, not the Table changelog");
        map.put(
                "familyExcludeList",
                "entry projection belongs to the DataStream mutation API, not the Table changelog");
        map.put(
                "qualifierIncludeList",
                "entry projection belongs to the DataStream mutation API, not the Table changelog");
        map.put(
                "qualifierExcludeList",
                "entry projection belongs to the DataStream mutation API, not the Table changelog");
        map.put(
                "skipMessagesWithoutChange",
                "empty projected mutations belong to the DataStream mutation API, not the Table changelog");
        return Collections.unmodifiableMap(map);
    }

    /** {@code TableCreateOptions.Builder}: the setter the DDL feeds structurally. */
    private static final Map<String, String> TABLE_CREATE_NO_DDL =
            Collections.singletonMap(
                    "columnFamily",
                    "the families are the DDL's ROW<...> columns, not a key; only their"
                            + " garbage-collection rule is configured, by two keys that build a"
                            + " GcRule rather than call a setter");

    /** {@code TableCreateOptions.Builder}: the setters one key each maps onto. */
    private static final Map<String, ConfigOption<?>> TABLE_CREATE_OPTIONS =
            Collections.singletonMap(
                    "timestampGranularity",
                    BigtableConnectorOptions.SINK_TABLE_CREATE_TIMESTAMP_GRANULARITY);

    /** Options that configure something other than one setter, each with what it does reach. */
    private static final Map<String, String> NOT_A_SETTER = notASetter();

    private static Map<String, String> notASetter() {
        Map<String, String> map = new LinkedHashMap<>();
        map.put(
                BigtableConnectorOptions.SINK_CONDITIONAL_ROW_KEY_COLUMN.key(),
                "compiles the DDL-defined conditional command template");
        map.put(
                BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE.key(),
                "compiles the DDL-defined conditional command template");
        map.put(
                BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE_FAMILY.key(),
                "compiles the DDL-defined conditional command template");
        map.put(
                BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE_QUALIFIER.key(),
                "compiles the DDL-defined conditional command template");
        map.put(
                BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE_QUALIFIER_BASE64.key(),
                "compiles the DDL-defined conditional command template");
        map.put(
                BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE_VALUE_COLUMN.key(),
                "compiles the DDL-defined conditional command template");
        map.put(
                BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE_VALUE_UTF8.key(),
                "compiles the DDL-defined conditional command template");
        map.put(
                BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE_VALUE_BASE64.key(),
                "compiles the DDL-defined conditional command template");
        map.put(
                BigtableConnectorOptions.SINK_CONDITIONAL_PREDICATE_VALUE_INT64.key(),
                "compiles the DDL-defined conditional command template");
        map.put(
                BigtableConnectorOptions.SINK_CONDITIONAL_THEN.key(),
                "compiles the DDL-defined conditional command template");
        map.put(
                BigtableConnectorOptions.SINK_CONDITIONAL_OTHERWISE.key(),
                "compiles the DDL-defined conditional command template");
        map.put(
                BigtableConnectorOptions.SINK_AGGREGATE_COLUMN_FAMILY_TYPES.key(),
                "declares the input contract and the per-family value types used by table creation");
        map.put(
                BigtableConnectorOptions.SINK_WRITE_MODE.key(),
                "selects the destination-side write runtime");
        map.put(
                BigtableConnectorOptions.PROJECT.key(),
                "a component of the TableDestination that table(...) takes");
        map.put(
                BigtableConnectorOptions.INSTANCE.key(),
                "a component of the TableDestination that table(...) takes");
        map.put(
                BigtableConnectorOptions.NULL_STRING_LITERAL.key(),
                "the cell codec's null marker; the DataStream API has no serializer to configure"
                        + " here, since a DataStream user writes their own");
        map.put(
                BigtableConnectorOptions.DECODE_TRAILING_BYTES.key(),
                "the cell codec's fixed-width decode policy, configured for the same reason as the"
                        + " null marker beside it");
        map.put(
                BigtableConnectorOptions.LOOKUP_ASYNC.key(),
                "selects the table runtime provider shape; the DataStream scan source has no"
                        + " lookup concept");
        map.put(
                BigtableConnectorOptions.SCAN_ROW_KEY_ENCODING.key(),
                "selects how the table factory decodes scan bounds before it calls the source"
                        + " builder");
        map.put(
                BigtableConnectorOptions.SCAN_MODE.key(),
                "selects the bounded or Change Streams source builder");
        map.put(
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_CHANGELOG_MODE.key(),
                "selects the envelope, selected-cell or Debezium planner contract");
        map.put(
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_INPUT_MODE.key(),
                "selects what the table layer builds its Debezium-compatible records from");
        map.put(
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_DEBEZIUM_KEY_PREFIX.key(),
                "marks the declared column that copies the row-key field of the Debezium images;"
                        + " the DataStream counterpart names the field through rowKeyField(...)");
        map.put(
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_SELECTED_CELL_FAMILY.key(),
                "identifies the complete-value cell interpreted by the table layer");
        map.put(
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_SELECTED_CELL_QUALIFIER_BASE64.key(),
                "identifies the complete-value cell interpreted by the table layer");
        map.put(
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_SELECTED_CELL_SOURCE_CLUSTER_ID.key(),
                "bounds the selected-cell mutation protocol to one source cluster");
        map.put(
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_SELECTED_CELL_GARBAGE_COLLECTION.key(),
                "selects what the table layer emits for a garbage collection of the selected cell;"
                        + " the DataStream counterpart is the Debezium selected-cell schema's"
                        + " garbageCollection(...)");
        map.put(
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_COMMIT_TIMESTAMP_COLUMN.key(),
                "names the selected-cell physical column the table layer fills with the commit"
                        + " timestamp");
        map.put(
                BigtableConnectorOptions.SCAN_CHANGE_STREAM_TIE_BREAKER_COLUMN.key(),
                "names the selected-cell physical column the table layer fills with the tie"
                        + " breaker");
        map.put(
                BigtableConnectorOptions.VALUE_FORMAT.key(),
                "is discovered by the table factory and decodes selected-cell non-key columns");
        map.put(
                BigtableConnectorOptions.SCAN_STARTUP_TIMESTAMP_MILLIS.key(),
                "is the instant component of the StartPosition passed to startPosition(...)");
        map.put(
                BigtableConnectorOptions.SCAN_RESUME_FALLBACK_TIMESTAMP_MILLIS.key(),
                "is the instant component of the StartPosition passed to resumeFallback(...)");
        map.put(
                BigtableConnectorOptions.SINK_TABLE_CREATE_GC_RULE_MAX_VERSIONS.key(),
                "builds the GcRule every created family takes");
        map.put(
                BigtableConnectorOptions.SINK_TABLE_CREATE_GC_RULE_MAX_AGE.key(),
                "builds the GcRule every created family takes");
        map.put(
                BigtableConnectorOptions.SINK_CELL_TIMESTAMP_TRUNCATE_TO_MILLIS.key(),
                "configures the table layer's timestamp metadata serializer");
        map.put(
                BigtableConnectorOptions.SINK_INSERT_ONLY_INPUT_MODE.key(),
                "configures the changelog mode the table sink advertises to the planner");
        map.put(
                BigtableConnectorOptions.SINK_MAP_FAMILY_UPDATE_MODE.key(),
                "configures whether the table layer's serializer deletes a MAP family first");
        map.put(
                BigtableConnectorOptions.SCAN_ROW_RANGE_START_CLOSED.key(),
                "builds the one ByteStringRange that rowRange(...) takes");
        map.put(
                BigtableConnectorOptions.SCAN_ROW_RANGE_END_OPEN.key(),
                "builds the one ByteStringRange that rowRange(...) takes");
        map.put(
                BigtableConnectorOptions.SCAN_ROW_RANGES.key(),
                "builds every ByteStringRange that repeated rowRange(...) calls take");
        return Collections.unmodifiableMap(map);
    }

    /**
     * The public setters of a builder: declared, public, and returning the builder itself.
     *
     * <p>That one return-type filter is what drops {@code build()}, {@code equals}, {@code
     * hashCode} and {@code toString} without naming any of them. Deliberately not filtered on
     * arity, because {@code TableCreateOptions.Builder.columnFamily} already has two shapes and an
     * arity filter would let a third slip in unmapped.
     *
     * <p>Two things it would miss, neither of which exists today: a setter inherited from a
     * superclass ({@code getDeclaredMethods} does not see one) and a setter declaring a supertype
     * as its return type. Both become reachable the moment one of these builders grows a fluent
     * base class, which is the point at which this filter needs revisiting.
     */
    private static Set<String> publicSettersOf(Class<?> builder) {
        return Arrays.stream(builder.getDeclaredMethods())
                .filter(m -> Modifier.isPublic(m.getModifiers()))
                .filter(m -> m.getReturnType() == builder)
                .map(Method::getName)
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    private static final Map<String, ConfigOption<?>> STAGED_OPTIONS =
            Map.of(
                    "markerFamily", BigtableConnectorOptions.SINK_STAGED_MARKER_FAMILY,
                    "maxStagedEntries", BigtableConnectorOptions.SINK_STAGED_MAX_ENTRIES,
                    "maxStagedBytes", BigtableConnectorOptions.SINK_STAGED_MAX_BYTES);

    @Test
    void everyStagedKnobIsMappedOrIsTheSharedRequestOptionsObject() {
        Set<String> expected = new HashSet<>(STAGED_OPTIONS.keySet());
        expected.add("requestOptions");
        assertThat(
                        publicSettersOf(
                                io.github.flink.gcp.connector.bigtable.sink.BigtableStagedOptions
                                        .Builder.class))
                .isEqualTo(expected);
    }

    @Test
    void everyWriterKnobHasAnOption() {
        assertThat(publicSettersOf(BigtableWriterOptions.Builder.class))
                .isEqualTo(WRITER_OPTIONS.keySet());
    }

    @Test
    void everySinkBuilderKnobIsMappedOrExempt() {
        Set<String> expected = new LinkedHashSet<>(SINK_BUILDER.keySet());
        expected.addAll(SINK_BUILDER_NO_DDL.keySet());

        assertThat(publicSettersOf(BigtableSinkBuilder.class)).isEqualTo(expected);
    }

    @Test
    void everyRequestKnobHasAnOption() {
        assertThat(publicSettersOf(BigtableRequestOptions.Builder.class))
                .isEqualTo(REQUEST_OPTIONS.keySet());
    }

    @Test
    void everyTableCreateKnobIsMappedOrExempt() {
        Set<String> expected = new LinkedHashSet<>(TABLE_CREATE_OPTIONS.keySet());
        expected.addAll(TABLE_CREATE_NO_DDL.keySet());

        assertThat(publicSettersOf(TableCreateOptions.Builder.class)).isEqualTo(expected);
    }

    @Test
    void everySourceBuilderKnobIsMappedOrExempt() {
        Set<String> expected = new LinkedHashSet<>(SOURCE_BUILDER.keySet());
        expected.addAll(SOURCE_BUILDER_NO_DDL.keySet());

        assertThat(publicSettersOf(BigtableSourceBuilder.class)).isEqualTo(expected);
    }

    @Test
    void everyChangeStreamSourceBuilderKnobIsMappedOrExempt() {
        Set<String> expected = new LinkedHashSet<>(CHANGE_STREAM_SOURCE_BUILDER.keySet());
        expected.addAll(CHANGE_STREAM_SOURCE_BUILDER_NO_DDL.keySet());

        assertThat(publicSettersOf(BigtableChangeStreamSourceBuilder.class)).isEqualTo(expected);
    }

    @Test
    void noOptionFeedsTwoSettersOfOneDirection() {
        List<String> sinkKeys =
                java.util.stream.Stream.concat(
                                WRITER_OPTIONS.values().stream(), SINK_BUILDER.values().stream())
                        .map(ConfigOption::key)
                        .collect(Collectors.toList());
        List<String> sourceKeys =
                SOURCE_BUILDER.values().stream()
                        .map(ConfigOption::key)
                        .collect(Collectors.toList());

        assertThat(sinkKeys).doesNotHaveDuplicates();
        assertThat(
                        java.util.stream.Stream.concat(
                                        REQUEST_OPTIONS.values().stream(),
                                        SINK_BUILDER.values().stream())
                                .map(ConfigOption::key)
                                .collect(Collectors.toList()))
                .doesNotHaveDuplicates();
        assertThat(sourceKeys).doesNotHaveDuplicates();
        assertThat(
                        CHANGE_STREAM_SOURCE_BUILDER.values().stream()
                                .map(ConfigOption::key)
                                .collect(Collectors.toList()))
                .doesNotHaveDuplicates();
    }

    @Test
    void sinkModesShareExactlyIdleTimeoutInstanceCapDestinationMetricsAndOrdering() {
        Set<String> bulk =
                WRITER_OPTIONS.values().stream().map(ConfigOption::key).collect(Collectors.toSet());
        Set<String> shared =
                REQUEST_OPTIONS.values().stream()
                        .map(ConfigOption::key)
                        .filter(bulk::contains)
                        .collect(Collectors.toSet());

        assertThat(shared)
                .containsExactlyInAnyOrder(
                        BigtableConnectorOptions.SINK_DESTINATION_IDLE_TIMEOUT.key(),
                        BigtableConnectorOptions.SINK_MAX_ACTIVE_INSTANCES.key(),
                        BigtableConnectorOptions.SINK_METRICS_PER_DESTINATION.key(),
                        BigtableConnectorOptions.SINK_ORDERING_MODE.key());
    }

    @Test
    void sourceModesShareExactlyTableProfileCredentialsEndpointClientMetricsAndTracing() {
        Set<String> bounded =
                SOURCE_BUILDER.values().stream().map(ConfigOption::key).collect(Collectors.toSet());
        Set<String> shared =
                CHANGE_STREAM_SOURCE_BUILDER.values().stream()
                        .map(ConfigOption::key)
                        .filter(bounded::contains)
                        .collect(Collectors.toSet());

        assertThat(shared)
                .containsExactlyInAnyOrder(
                        BigtableConnectorOptions.TABLE.key(),
                        BigtableConnectorOptions.SCAN_APP_PROFILE_ID.key(),
                        BigtableConnectorOptions.SERVICE_ACCOUNT_KEY_FILE.key(),
                        BigtableConnectorOptions.ENDPOINT.key(),
                        BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_FLINK.key(),
                        BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_CLOUD_MONITORING.key(),
                        BigtableConnectorOptions.OPENTELEMETRY_TRACING_ENABLED.key());
    }

    @Test
    void theDirectionsShareExactlyDestinationConnectionClientMetricsAndTracing() {
        // These shared keys feed a setter on each direction's builder, and nothing else may:
        // a sink.* key reaching the source builder — or the reverse — is a wiring slip.
        Set<String> sinkKeys = new HashSet<>();
        WRITER_OPTIONS.values().forEach(o -> sinkKeys.add(o.key()));
        SINK_BUILDER.values().forEach(o -> sinkKeys.add(o.key()));
        Set<String> shared =
                SOURCE_BUILDER.values().stream()
                        .map(ConfigOption::key)
                        .filter(sinkKeys::contains)
                        .collect(Collectors.toSet());

        assertThat(shared)
                .containsExactlyInAnyOrder(
                        BigtableConnectorOptions.TABLE.key(),
                        BigtableConnectorOptions.AUTHORIZED_VIEW_ID.key(),
                        BigtableConnectorOptions.SERVICE_ACCOUNT_KEY_FILE.key(),
                        BigtableConnectorOptions.ENDPOINT.key(),
                        BigtableConnectorOptions.EMULATOR_ENDPOINT.key(),
                        BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_FLINK.key(),
                        BigtableConnectorOptions.CLIENT_METRICS_EXPORT_TO_CLOUD_MONITORING.key(),
                        BigtableConnectorOptions.OPENTELEMETRY_TRACING_ENABLED.key());
    }

    @Test
    void everyDeclaredOptionIsAccountedFor() {
        Set<String> mapped = new HashSet<>();
        WRITER_OPTIONS.values().forEach(o -> mapped.add(o.key()));
        SINK_BUILDER.values().forEach(o -> mapped.add(o.key()));
        SOURCE_BUILDER.values().forEach(o -> mapped.add(o.key()));
        CHANGE_STREAM_SOURCE_BUILDER.values().forEach(o -> mapped.add(o.key()));
        REQUEST_OPTIONS.values().forEach(o -> mapped.add(o.key()));
        STAGED_OPTIONS.values().forEach(o -> mapped.add(o.key()));
        TABLE_CREATE_OPTIONS.values().forEach(o -> mapped.add(o.key()));
        mapped.add(BigtableConnectorOptions.SINK_CONDITIONAL_EMPTY_BRANCH_POLICY.key());
        mapped.addAll(NOT_A_SETTER.keySet());

        Set<String> declared = declaredKeys();
        assertThat(declared).isNotEmpty();
        // Both directions: an option added with no home here, and an entry above naming a key that
        // no longer exists.
        assertThat(declared).isEqualTo(mapped);
    }

    private static Set<String> declaredKeys() {
        return DeclaredOptions.all().stream()
                .map(ConfigOption::key)
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }
}
