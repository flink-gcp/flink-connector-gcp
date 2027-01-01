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

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.Configuration;

import io.github.flink.gcp.connector.spanner.sink.SpannerSinkBuilder;
import io.github.flink.gcp.connector.spanner.sink.SpannerWriterOptions;
import io.github.flink.gcp.connector.spanner.source.SpannerChangeStreamSourceBuilder;
import io.github.flink.gcp.connector.spanner.source.SpannerSourceBuilder;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Keeps the DDL surface equal to the DataStream builders it maps onto. */
class SpannerOptionParityTest {

    @Test
    void documentedSpecialTypeSeparatorsParseIntoDistinctPaths() {
        Configuration options =
                Configuration.fromMap(
                        Map.of(
                                "json-field-paths",
                                "metadata;nested.payload",
                                "uuid-field-paths",
                                "id;nested.id",
                                "generated-columns",
                                "total;tokens",
                                "proto-type-names",
                                "event:example.Event,nested.event:example.Nested"));

        assertThat(options.get(SpannerConnectorOptions.JSON_FIELD_PATHS))
                .containsExactly("metadata", "nested.payload");
        assertThat(options.get(SpannerConnectorOptions.UUID_FIELD_PATHS))
                .containsExactly("id", "nested.id");
        assertThat(options.get(SpannerConnectorOptions.GENERATED_COLUMNS))
                .containsExactly("total", "tokens");
        assertThat(options.get(SpannerConnectorOptions.PROTO_TYPE_NAMES))
                .containsExactlyInAnyOrderEntriesOf(
                        Map.of("event", "example.Event", "nested.event", "example.Nested"));
    }

    @Test
    void everyWriterKnobHasExactlyOneTableOption() {
        assertThat(publicSettersOf(SpannerWriterOptions.Builder.class))
                .containsExactlyInAnyOrder(
                        "maxBatchCells",
                        "maxBatchMutations",
                        "maxBatchBytes",
                        "rpcPriority",
                        "excludeTxnFromChangeStreams",
                        "transactionTag",
                        "batchWriteTimeout",
                        "recoveryInitialBackoff",
                        "recoveryMaxBackoff",
                        "recoveryMaxAttempts",
                        "orderingMode");

        assertThat(declaredKeys())
                .contains(
                        "sink.buffer-flush.max-cells",
                        "sink.buffer-flush.max-mutations",
                        "sink.buffer-flush.max-size",
                        "sink.rpc-priority",
                        "sink.exclude-txn-from-change-streams",
                        "sink.transaction-tag",
                        "sink.batch-write.timeout",
                        "sink.recovery.initial-backoff",
                        "sink.recovery.max-backoff",
                        "sink.recovery.max-attempts",
                        "sink.ordering-mode");
    }

    @Test
    void everySinkBuilderSetterIsMappedOrDeliberatelySuppliedByTheTableLayer() {
        assertThat(publicSettersOf(SpannerSinkBuilder.class))
                .containsExactlyInAnyOrder(
                        "database",
                        "serializer",
                        "writerOptions",
                        "failedMutationHandler",
                        "constraintViolationPolicy",
                        "serviceAccountKeyFile",
                        "endpoint",
                        "emulatorEndpoint",
                        "exportClientMetricsToFlink",
                        "exportClientMetricsToCloudMonitoring",
                        "enableOpenTelemetryTracing");

        // database is assembled from project/instance/database, serializer from the physical DDL,
        // writerOptions from the nine options above. Failure policy stays fail-job because a DDL
        // has no serializable FailureHandler to pair with a dropping constraint policy.
        assertThat(declaredKeys())
                .contains(
                        "project",
                        "instance",
                        "database",
                        "service-account-key-file",
                        "endpoint",
                        "emulator-endpoint",
                        "client-metrics.export-to-flink",
                        "client-metrics.export-to-cloud-monitoring",
                        "opentelemetry-tracing.enabled");
    }

    @Test
    void everySourceBuilderSetterIsMappedOrSuppliedByTheTableLayer() {
        assertThat(publicSettersOf(SpannerSourceBuilder.class))
                .containsExactlyInAnyOrder(
                        "database",
                        "readOperation",
                        "deserializer",
                        "timestampBound",
                        "maxPartitions",
                        "partitionSizeBytes",
                        "maxRowsPerFetch",
                        "maxBytesPerFetch",
                        "dataBoostEnabled",
                        "rpcPriority",
                        "directedReadOptions",
                        "serviceAccountKeyFile",
                        "endpoint",
                        "emulatorEndpoint",
                        "exportClientMetricsToFlink",
                        "exportClientMetricsToCloudMonitoring",
                        "enableOpenTelemetryTracing");

        // The database and read operation come from destination options and the projected DDL;
        // the planner supplies the RowData deserializer. Every remaining setter has one option.
        assertThat(declaredKeys())
                .contains(
                        "scan.index",
                        "scan.timestamp-bound.read-timestamp",
                        "scan.timestamp-bound.exact-staleness",
                        "scan.partition.max-partitions",
                        "scan.partition.size-bytes",
                        "scan.max-rows-per-fetch",
                        "scan.max-bytes-per-fetch",
                        "scan.data-boost-enabled",
                        "scan.rpc-priority",
                        "directed-read",
                        "service-account-key-file",
                        "endpoint",
                        "emulator-endpoint",
                        "client-metrics.export-to-flink",
                        "client-metrics.export-to-cloud-monitoring",
                        "opentelemetry-tracing.enabled");
    }

    @Test
    void everyChangeStreamBuilderSetterIsMappedOrDeliberatelyFixedByTheTableLayer() {
        assertThat(publicSettersOf(SpannerChangeStreamSourceBuilder.class))
                .containsExactlyInAnyOrder(
                        "database",
                        "changeStreamName",
                        "deserializer",
                        "startPosition",
                        "resumeFallback",
                        "boundedTimestamp",
                        "absentRetentionFallback",
                        "heartbeatInterval",
                        "rpcPriority",
                        "directedReadOptions",
                        "maxConcurrentQueriesPerSubtask",
                        "partitionHandoff",
                        "firstCheckpointTimeout",
                        "tableIncludeList",
                        "tableExcludeList",
                        "columnIncludeList",
                        "columnExcludeList",
                        "skipMessagesWithoutChange",
                        "serviceAccountKeyFile",
                        "endpoint",
                        "emulatorEndpoint",
                        "exportClientMetricsToFlink",
                        "exportClientMetricsToCloudMonitoring",
                        "enableOpenTelemetryTracing");

        // The table layer supplies database and RowData deserialization, and performs exact table
        // matching itself. It deliberately does not expose the builder's regex projections.
        assertThat(declaredKeys())
                .contains(
                        "scan.change-stream.name",
                        "scan.startup.mode",
                        "scan.startup.timestamp-millis",
                        "scan.resume-fallback.mode",
                        "scan.resume-fallback.timestamp-millis",
                        "scan.bounded.timestamp-millis",
                        "scan.change-stream.absent-retention-fallback",
                        "scan.change-stream.heartbeat-interval",
                        "scan.rpc-priority",
                        "directed-read",
                        "scan.max-concurrent-queries-per-subtask",
                        "scan.change-stream.partition-handoff",
                        "scan.first-checkpoint-timeout",
                        "service-account-key-file",
                        "endpoint",
                        "emulator-endpoint",
                        "client-metrics.export-to-flink",
                        "client-metrics.export-to-cloud-monitoring",
                        "opentelemetry-tracing.enabled");
    }

    @Test
    void everyDeclaredOptionHasAHomeInTheTableConnector() {
        assertThat(declaredKeys())
                .containsExactlyInAnyOrder(
                        "project",
                        "instance",
                        "database",
                        "table",
                        "named-schema",
                        "dialect",
                        "endpoint",
                        "emulator-endpoint",
                        "service-account-key-file",
                        "client-metrics.export-to-flink",
                        "client-metrics.export-to-cloud-monitoring",
                        "opentelemetry-tracing.enabled",
                        "directed-read",
                        "json-field-paths",
                        "uuid-field-paths",
                        "generated-columns",
                        "proto-type-names",
                        "enum-type-names",
                        "scan.mode",
                        "scan.change-stream.name",
                        "scan.change-stream.changelog-mode",
                        "scan.change-stream.commit-timestamp-column",
                        "scan.change-stream.sequence-column",
                        "scan.change-stream.mod-number-column",
                        "scan.change-stream.debezium.key-prefix",
                        "scan.startup.mode",
                        "scan.startup.timestamp-millis",
                        "scan.resume-fallback.mode",
                        "scan.resume-fallback.timestamp-millis",
                        "scan.bounded.timestamp-millis",
                        "scan.change-stream.absent-retention-fallback",
                        "scan.change-stream.heartbeat-interval",
                        "scan.max-concurrent-queries-per-subtask",
                        "scan.change-stream.partition-handoff",
                        "scan.first-checkpoint-timeout",
                        "scan.index",
                        "scan.partition.max-partitions",
                        "scan.partition.size-bytes",
                        "scan.max-rows-per-fetch",
                        "scan.max-bytes-per-fetch",
                        "scan.data-boost-enabled",
                        "scan.rpc-priority",
                        "scan.timestamp-bound.read-timestamp",
                        "scan.timestamp-bound.exact-staleness",
                        "lookup.async",
                        "sink.buffer-flush.max-cells",
                        "sink.buffer-flush.max-mutations",
                        "sink.buffer-flush.max-size",
                        "sink.rpc-priority",
                        "sink.exclude-txn-from-change-streams",
                        "sink.transaction-tag",
                        "sink.batch-write.timeout",
                        "sink.recovery.initial-backoff",
                        "sink.recovery.max-backoff",
                        "sink.recovery.max-attempts",
                        "sink.ordering-mode");
    }

    private static Set<String> publicSettersOf(Class<?> builder) {
        return Arrays.stream(builder.getDeclaredMethods())
                .filter(method -> Modifier.isPublic(method.getModifiers()))
                .filter(method -> method.getReturnType() == builder)
                .map(Method::getName)
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    private static Set<String> declaredKeys() {
        return DeclaredOptions.all().stream()
                .map(ConfigOption::key)
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }
}
