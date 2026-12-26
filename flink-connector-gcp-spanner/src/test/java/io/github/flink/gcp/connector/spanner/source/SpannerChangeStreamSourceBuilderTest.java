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

package io.github.flink.gcp.connector.spanner.source;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;
import org.apache.flink.util.Collector;
import org.apache.flink.util.InstantiationUtil;

import com.google.spanner.v1.DirectedReadOptions;
import com.google.spanner.v1.DirectedReadOptions.ExcludeReplicas;
import com.google.spanner.v1.DirectedReadOptions.ReplicaSelection;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerRpcPriority;
import io.github.flink.gcp.connector.spanner.TracingFramework;
import io.github.flink.gcp.connector.spanner.source.changestream.ChangeStreamPartitionSplit;
import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;
import io.github.flink.gcp.connector.spanner.source.changestream.Mod;
import io.github.flink.gcp.connector.spanner.source.changestream.ModType;
import io.github.flink.gcp.connector.spanner.source.changestream.SpannerChangeStreamRecordFilter;
import io.github.flink.gcp.connector.spanner.source.changestream.ValueCaptureType;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.DefaultSpannerChangeStreamCoordinatorClientFactory;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.SpannerChangeStreamCoordinatorClient;
import io.github.flink.gcp.connector.spanner.source.changestream.reader.DefaultSpannerChangeStreamQueryClientFactory;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.testutils.FakeSourceReaderContext;
import io.github.flink.gcp.connector.testutils.FakeSplitEnumeratorContext;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SpannerChangeStreamSourceBuilderTest {

    private static final DatabaseDestination DATABASE =
            DatabaseDestination.of("project", "instance", "database");

    /**
     * The query client factory stops the reader once it has the instance, so no client is needed.
     */
    @Test
    void theReaderResolvesTheTracingSupplierOnceAndCreatingTheEnumeratorDoesNot() {
        TracingFramework.reset();
        OpenTelemetry sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(SdkTracerProvider.builder().build())
                        .build();
        AtomicInteger calls = new AtomicInteger();
        List<OpenTelemetry> handedOver = new ArrayList<>();
        SpannerChangeStreamSourceBuilder<Long> builder =
                builder()
                        .queryClientFactory(
                                (clientMetrics, openTelemetry) -> {
                                    handedOver.add(openTelemetry);
                                    throw new IOException("stop here");
                                });
        SpannerChangeStreamSource<Long> untraced = builder.build();
        SpannerChangeStreamSource<Long> traced =
                builder.enableOpenTelemetryTracing(
                                () -> {
                                    calls.incrementAndGet();
                                    return sdk;
                                })
                        .build();

        traced.createEnumerator(new FakeSplitEnumeratorContext<>(1));
        assertThat(calls).hasValue(0);
        assertThatThrownBy(() -> traced.createReader(readerContext())).hasMessage("stop here");
        assertThat(calls).hasValue(1);
        assertThatThrownBy(() -> untraced.createReader(readerContext())).hasMessage("stop here");
        assertThat(handedOver).containsExactly(sdk, null);
    }

    /** A deserializer may build SpannerOptions of its own, which would choose OpenCensus. */
    @Test
    void aRefusedTracingInstanceFailsTheReaderBeforeItsDeserializerOpens() {
        TracingFramework.reset();
        SpannerChangeStreamSource<Long> source =
                builder()
                        .deserializer(new FailsToOpen())
                        .enableOpenTelemetryTracing(OpenTelemetry::noop)
                        .build();

        assertThatThrownBy(() -> source.createReader(readerContext()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider");
    }

    private static FakeSourceReaderContext readerContext() {
        return new FakeSourceReaderContext(
                InternalSourceReaderMetricGroup.mock(new MetricListener().getMetricGroup()));
    }

    @Test
    void carriesTheTracingSupplierThroughJobSubmissionAndRejectsANullOne() throws Exception {
        assertThat(tracing(builder -> builder)).isNull();
        // The no-argument form's supplier is the global one's enum constant, so it is the same
        // object after the round trip.
        assertThat(tracing(SpannerChangeStreamSourceBuilder::enableOpenTelemetryTracing))
                .isSameAs(OpenTelemetrySupplier.global());
        assertThat(
                        tracing(builder -> builder.enableOpenTelemetryTracing(OpenTelemetry::noop))
                                .get())
                .isSameAs(OpenTelemetry.noop());
        assertThatThrownBy(
                        () -> SpannerChangeStreamSource.builder().enableOpenTelemetryTracing(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("openTelemetrySupplier must not be null");
    }

    private static OpenTelemetrySupplier tracing(
            UnaryOperator<SpannerChangeStreamSourceBuilder<Long>> customizer) throws Exception {
        return InstantiationUtil.clone(customizer.apply(builder()).build())
                .getConfig()
                .getOpenTelemetrySupplier();
    }

    @Test
    void defaultsAndEveryOptionReachTheConfiguration() {
        SpannerChangeStreamSourceConfig<Long> defaults = config(builder());

        assertThat(defaults.getDatabase()).isEqualTo(DATABASE);
        assertThat(defaults.getChangeStreamName()).isEqualTo("changes");
        assertThat(defaults.getStartPosition()).isEqualTo(StartPosition.latest());
        assertThat(defaults.getResumeFallback()).isNull();
        assertThat(defaults.getAbsentRetentionFallback()).isEqualTo(Duration.ofDays(7));
        assertThat(defaults.getHeartbeatMillis()).isEqualTo(2_000);
        assertThat(defaults.getRpcPriority()).isEqualTo(SpannerRpcPriority.HIGH);
        assertThat(defaults.getMaxConcurrentQueriesPerSubtask()).isEqualTo(8);
        assertThat(defaults.getPartitionHandoff()).isEqualTo(PartitionHandoff.AFTER_CHECKPOINT);
        assertThat(defaults.getFirstCheckpointTimeout()).isEqualTo(Duration.ofMinutes(10));
        assertThat(defaults.getServiceAccountKeyFile()).isNull();
        assertThat(defaults.getRecordFilter().hasFilters()).isFalse();
        DataChangeRecord unfiltered = record("orders");
        assertThat(defaults.getRecordFilter().filter(unfiltered).getRecord()).isSameAs(unfiltered);
        assertThat(defaults.getQueryClientFactory())
                .isInstanceOf(DefaultSpannerChangeStreamQueryClientFactory.class);

        SpannerChangeStreamSourceConfig<Long> configured =
                config(
                        builder()
                                .startPosition(StartPosition.earliest())
                                .resumeFallback(StartPosition.latest())
                                .absentRetentionFallback(Duration.ofDays(3))
                                .heartbeatInterval(Duration.ofMillis(1_500))
                                .rpcPriority(SpannerRpcPriority.LOW)
                                .maxConcurrentQueriesPerSubtask(19)
                                .partitionHandoff(PartitionHandoff.IMMEDIATE)
                                .firstCheckpointTimeout(Duration.ZERO)
                                .tableIncludeList(Collections.singletonList("orders"))
                                .columnExcludeList(Collections.singletonList("orders\\.secret"))
                                .skipMessagesWithoutChange(true));

        assertThat(configured.getStartPosition()).isEqualTo(StartPosition.earliest());
        assertThat(configured.getResumeFallback()).isEqualTo(StartPosition.latest());
        assertThat(configured.getAbsentRetentionFallback()).isEqualTo(Duration.ofDays(3));
        assertThat(configured.getHeartbeatMillis()).isEqualTo(1_500);
        assertThat(configured.getRpcPriority()).isEqualTo(SpannerRpcPriority.LOW);
        assertThat(configured.getMaxConcurrentQueriesPerSubtask()).isEqualTo(19);
        assertThat(configured.getPartitionHandoff()).isEqualTo(PartitionHandoff.IMMEDIATE);
        assertThat(configured.getFirstCheckpointTimeout()).isZero();
        assertThat(configured.getRecordFilter().hasFilters()).isTrue();
        assertThat(configured.getRecordFilter().filter(record("orders")).getDisposition())
                .isEqualTo(
                        SpannerChangeStreamRecordFilter.Result.Disposition.SKIPPED_WITHOUT_CHANGE);
        assertThat(configured.getRecordFilter().filter(record("audit")).getDisposition())
                .isEqualTo(SpannerChangeStreamRecordFilter.Result.Disposition.TABLE_FILTERED);
    }

    @Test
    void sourceIsUnboundedAndDeclaresTheDeserializerType() {
        SpannerChangeStreamSource<Long> source = builder().build();

        assertThat(source.getBoundedness()).isEqualTo(Boundedness.CONTINUOUS_UNBOUNDED);
        assertThat(source.getProducedType()).isEqualTo(TypeInformation.of(Long.class));
    }

    @Test
    void sourceAndItsFactoriesSurviveJobGraphSerialization() throws Exception {
        SpannerChangeStreamSource<Long> copy =
                InstantiationUtil.clone(
                        builder()
                                .tableIncludeList(Collections.singletonList("orders"))
                                .columnExcludeList(Collections.singletonList("orders\\.secret"))
                                .skipMessagesWithoutChange(true)
                                .build());

        assertThat(copy.getConfig().getDatabase()).isEqualTo(DATABASE);
        assertThat(copy.getConfig().getChangeStreamName()).isEqualTo("changes");
        assertThat(copy.getProducedType()).isEqualTo(TypeInformation.of(Long.class));
        assertThat(copy.getConfig().getRecordFilter().hasFilters()).isTrue();
        assertThat(copy.getConfig().getRecordFilter().filter(record("orders")).getDisposition())
                .isEqualTo(
                        SpannerChangeStreamRecordFilter.Result.Disposition.SKIPPED_WITHOUT_CHANGE);
        assertThat(copy.getConfig().getRecordFilter().filter(record("audit")).getDisposition())
                .isEqualTo(SpannerChangeStreamRecordFilter.Result.Disposition.TABLE_FILTERED);
    }

    @Test
    void skipOnlyFilterRemainsInactiveAfterJobGraphSerialization() throws Exception {
        SpannerChangeStreamSource<Long> copy =
                InstantiationUtil.clone(builder().skipMessagesWithoutChange(true).build());

        assertThat(copy.getConfig().getRecordFilter().hasFilters()).isFalse();
    }

    @Test
    void carriesOnlyTheCredentialPathAndRejectsEmulatorConflicts() throws Exception {
        SpannerChangeStreamSource<Long> source =
                builderWithoutEndpoint()
                        .serviceAccountKeyFile("/var/run/secrets/spanner.json")
                        .build();
        SpannerChangeStreamSource<Long> copy = InstantiationUtil.clone(source);

        assertThat(copy.getConfig().getServiceAccountKeyFile())
                .isEqualTo("/var/run/secrets/spanner.json");
        assertThatThrownBy(() -> builderWithoutEndpoint().serviceAccountKeyFile("  "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be blank");
        assertThatThrownBy(
                        () ->
                                builderWithoutEndpoint()
                                        .serviceAccountKeyFile("key.json")
                                        .emulatorEndpoint("localhost:1")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("cannot be combined");
    }

    @Test
    void tableExcludeListReachesTheConfiguration() {
        SpannerChangeStreamSourceConfig<Long> configured =
                config(builder().tableExcludeList(Collections.singletonList("audit")));

        assertThat(configured.getRecordFilter().filter(record("orders")).getDisposition())
                .isEqualTo(SpannerChangeStreamRecordFilter.Result.Disposition.DELIVER);
        assertThat(configured.getRecordFilter().filter(record("audit")).getDisposition())
                .isEqualTo(SpannerChangeStreamRecordFilter.Result.Disposition.TABLE_FILTERED);
    }

    @Test
    void missingRequiredOptionsNameTheirSetters() {
        assertThatThrownBy(() -> SpannerChangeStreamSource.<Long>builder().build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("database(...)");
        assertThatThrownBy(
                        () -> SpannerChangeStreamSource.<Long>builder().database(DATABASE).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("changeStreamName(...)");
        assertThatThrownBy(
                        () ->
                                SpannerChangeStreamSource.<Long>builder()
                                        .database(DATABASE)
                                        .changeStreamName("changes")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("deserializer(...)");
    }

    @Test
    void invalidBoundsFailAtTheSetter() {
        // The messages name the setters, not their parameters: a DataStream caller wrote
        // heartbeatInterval(...), never "interval" (#1030).
        assertThatThrownBy(() -> builder().heartbeatInterval(Duration.ofMillis(999)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("heartbeatInterval must be between");
        assertThatThrownBy(() -> builder().heartbeatInterval(Duration.ofMillis(300_001)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> builder().heartbeatInterval(Duration.ofSeconds(1).plusNanos(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "heartbeatInterval must be expressible as whole milliseconds");
        assertThatThrownBy(() -> builder().absentRetentionFallback(Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("absentRetentionFallback must be longer than");
        assertThatThrownBy(() -> builder().maxConcurrentQueriesPerSubtask(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxConcurrentQueriesPerSubtask must be positive");
        assertThatThrownBy(() -> builder().absentRetentionFallback(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retention safety margin");
        assertThatThrownBy(() -> builder().absentRetentionFallback(Duration.ofMinutes(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retention safety margin");
        assertThatThrownBy(() -> builder().firstCheckpointTimeout(Duration.ofMillis(-1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("firstCheckpointTimeout must not be negative");
        assertThatThrownBy(
                        () ->
                                builder()
                                        .firstCheckpointTimeout(
                                                Duration.ofNanos(Long.MAX_VALUE).plusNanos(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("firstCheckpointTimeout must be at most");
        assertThatThrownBy(() -> builder().partitionHandoff(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("partitionHandoff must not be null");
        assertThatThrownBy(() -> builder().firstCheckpointTimeout(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("firstCheckpointTimeout must not be null");
        // A positive value under a millisecond would read as "wait indefinitely".
        assertThatThrownBy(() -> builder().firstCheckpointTimeout(Duration.ofNanos(500_000)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("firstCheckpointTimeout must be at least 1 millisecond");
        assertThat(
                        config(builder().firstCheckpointTimeout(Duration.ofNanos(Long.MAX_VALUE)))
                                .getFirstCheckpointTimeout())
                .isEqualTo(Duration.ofNanos(Long.MAX_VALUE));
        assertThat(
                        config(builder().firstCheckpointTimeout(Duration.ofMillis(1)))
                                .getFirstCheckpointTimeout())
                .isEqualTo(Duration.ofMillis(1));
    }

    @Test
    void invalidPatternsFailAtTheirSetterAndCollectionsAreDefensivelyCopied() {
        assertThatThrownBy(() -> builder().tableIncludeList(Collections.singletonList("[broken")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("tableIncludeList")
                .hasMessageContaining("index 0");

        List<String> patterns = new ArrayList<>(Collections.singletonList("orders"));
        SpannerChangeStreamSourceBuilder<Long> configured = builder().tableIncludeList(patterns);
        patterns.set(0, "audit");

        assertThat(config(configured).getRecordFilter().filter(record("orders")).getDisposition())
                .isEqualTo(SpannerChangeStreamRecordFilter.Result.Disposition.DELIVER);
    }

    @Test
    void includeAndExcludeListsForTheSameScopeAreMutuallyExclusiveAtBuild() {
        assertThatThrownBy(
                        () ->
                                builder()
                                        .tableIncludeList(Collections.singletonList("orders"))
                                        .tableExcludeList(Collections.singletonList("audit"))
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("tableIncludeList(...)")
                .hasMessageContaining("tableExcludeList(...)");
        assertThatThrownBy(
                        () ->
                                builder()
                                        .columnIncludeList(
                                                Collections.singletonList("orders\\.visible"))
                                        .columnExcludeList(
                                                Collections.singletonList("orders\\.secret"))
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("columnIncludeList(...)")
                .hasMessageContaining("columnExcludeList(...)");
    }

    @Test
    void namesAndNullsAreRejectedAtTheirSetter() {
        assertThatThrownBy(() -> builder().changeStreamName(" "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> builder().changeStreamName(" changes"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> builder().database(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> builder().deserializer(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> builder().startPosition(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> builder().resumeFallback(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> builder().heartbeatInterval(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> builder().rpcPriority(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> builder().tableIncludeList(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(
                        () -> builder().columnExcludeList(Arrays.asList("orders\\.secret", null)))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void rejectsAMalformedEmulatorEndpointWhereItIsTyped() {
        // The only setter on this builder that had no rejection test: the parse is shared, but a
        // caller reaches it through this class's own setter, and the message names that setter.
        assertThatThrownBy(() -> builderWithoutEndpoint().emulatorEndpoint("localhost"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("emulatorEndpoint must be host:port, was 'localhost'");
    }

    private static SpannerChangeStreamSourceBuilder<Long> builder() {
        return builderWithoutEndpoint().emulatorEndpoint("localhost:1");
    }

    private static SpannerChangeStreamSourceBuilder<Long> builderWithoutEndpoint() {
        return SpannerChangeStreamSource.<Long>builder()
                .database(DATABASE)
                .changeStreamName("changes")
                .deserializer(new CommitSecondDeserializer());
    }

    private static SpannerChangeStreamSourceConfig<Long> config(
            SpannerChangeStreamSourceBuilder<Long> builder) {
        return builder.build().getConfig();
    }

    private static DataChangeRecord record(String table) {
        return DataChangeRecord.builder()
                .commitTimestamp(Instant.parse("2026-08-12T00:00:00Z"))
                .recordSequence("1")
                .serverTransactionId("tx")
                .lastRecordInTransactionInPartition(true)
                .tableName(table)
                .columnTypes(
                        Arrays.asList(
                                new DataChangeRecord.ColumnType(
                                        "id", "{\"code\":\"INT64\"}", true, 1),
                                new DataChangeRecord.ColumnType(
                                        "secret", "{\"code\":\"STRING\"}", false, 2)))
                .mods(
                        Collections.singletonList(
                                new Mod("{\"id\":1}", "{\"secret\":\"hidden\"}", null)))
                .modType(ModType.UPDATE)
                .valueCaptureType(ValueCaptureType.NEW_VALUES)
                .numberOfRecordsInTransaction(1)
                .numberOfPartitionsInTransaction(1)
                .transactionTag("")
                .systemTransaction(false)
                .build();
    }

    private static final class FailsToOpen extends CommitSecondDeserializer {

        private static final long serialVersionUID = 1L;

        @Override
        public void open(DeserializationSchema.InitializationContext context) {
            throw new AssertionError("The deserializer was opened first.");
        }
    }

    private static class CommitSecondDeserializer
            implements SpannerChangeStreamDeserializationSchema<Long> {

        private static final long serialVersionUID = 1L;

        @Override
        public void deserialize(DataChangeRecord record, Collector<Long> out) {
            out.collect(record.getCommitTimestamp().getEpochSecond());
        }

        @Override
        public TypeInformation<Long> getProducedType() {
            return TypeInformation.of(Long.class);
        }
    }

    @Test
    void exportsClientMetricsOnlyToCloudMonitoringByDefault() {
        SpannerChangeStreamSourceConfig<Long> config = config(builderWithoutEndpoint());

        assertThat(config.isExportClientMetricsToFlink()).isFalse();
        assertThat(config.getCoordinatorClientFactory())
                .usingRecursiveComparison()
                .isEqualTo(
                        new DefaultSpannerChangeStreamCoordinatorClientFactory(
                                DATABASE,
                                "changes",
                                Duration.ofDays(7),
                                ClientEndpoint.serviceDefault(),
                                null,
                                true,
                                null));
    }

    @Test
    void carriesBothClientMetricsChoicesToTheCoordinatorAndTheReaders() {
        SpannerChangeStreamSourceConfig<Long> config =
                config(
                        builderWithoutEndpoint()
                                .exportClientMetricsToFlink(true)
                                .exportClientMetricsToCloudMonitoring(false));

        assertThat(config.isExportClientMetricsToFlink()).isTrue();
        assertThat(config.getCoordinatorClientFactory())
                .usingRecursiveComparison()
                .isEqualTo(
                        new DefaultSpannerChangeStreamCoordinatorClientFactory(
                                DATABASE,
                                "changes",
                                Duration.ofDays(7),
                                ClientEndpoint.serviceDefault(),
                                null,
                                false,
                                null));
        assertThat(config.getQueryClientFactory())
                .usingRecursiveComparison()
                .isEqualTo(
                        new DefaultSpannerChangeStreamQueryClientFactory(
                                DATABASE,
                                "changes",
                                config.getRpcPriority(),
                                config.getMaxConcurrentQueriesPerSubtask(),
                                ClientEndpoint.serviceDefault(),
                                null,
                                false,
                                null));
    }

    private static final List<ClientMetrics> RECEIVED_CLIENT_METRICS = new ArrayList<>();

    @Test
    void everyEnumeratorOnOneGroupRecordsIntoOneSetOfClientMetrics() throws Exception {
        // A coordinator reset builds the next enumerator on the same group, where a second
        // registration would be dropped; under the adaptive scheduler it also comes from a new
        // source object, so each enumerator here is built from a source of its own (#1908).
        runTwoEnumerators(true);

        assertThat(RECEIVED_CLIENT_METRICS).hasSize(2).doesNotContainNull();
        assertThat(RECEIVED_CLIENT_METRICS.get(1)).isSameAs(RECEIVED_CLIENT_METRICS.get(0));
    }

    @Test
    void noEnumeratorReceivesClientMetricsByDefault() throws Exception {
        runTwoEnumerators(false);

        assertThat(RECEIVED_CLIENT_METRICS).containsExactly(null, null);
    }

    private static void runTwoEnumerators(boolean exportToFlink) throws Exception {
        RECEIVED_CLIENT_METRICS.clear();
        FakeSplitEnumeratorContext<ChangeStreamPartitionSplit> context =
                new FakeSplitEnumeratorContext<>(1);
        context.registerReader(0);

        for (int i = 0; i < 2; i++) {
            SplitEnumerator<ChangeStreamPartitionSplit, ?> enumerator =
                    source(exportToFlink).createEnumerator(context);
            enumerator.start();
            context.runAsyncCalls();
            enumerator.close();
        }
    }

    private static SpannerChangeStreamSource<Long> source(boolean exportToFlink) {
        return builderWithoutEndpoint()
                .exportClientMetricsToFlink(exportToFlink)
                .coordinatorClientFactory(
                        clientMetrics -> {
                            RECEIVED_CLIENT_METRICS.add(clientMetrics);
                            return new SpannerChangeStreamCoordinatorClient() {
                                @Override
                                public Duration initialize() {
                                    return Duration.ofDays(7);
                                }

                                @Override
                                public void close() {}
                            };
                        })
                .build();
    }

    @Test
    void anEndpointReachesTheCoordinatorAndTheReadersThroughTheJobGraph() throws Exception {
        ClientEndpoint endpoint =
                ClientEndpoint.service(
                        ServiceEndpoint.parse(
                                "spanner.us-central1.rep.googleapis.com", "endpoint"));
        SpannerChangeStreamSourceConfig<Long> config =
                InstantiationUtil.clone(
                                builderWithoutEndpoint()
                                        .endpoint("spanner.us-central1.rep.googleapis.com")
                                        .serviceAccountKeyFile("/key.json")
                                        .build())
                        .getConfig();

        assertThat(config.getCoordinatorClientFactory())
                .usingRecursiveComparison()
                .isEqualTo(
                        new DefaultSpannerChangeStreamCoordinatorClientFactory(
                                DATABASE,
                                "changes",
                                Duration.ofDays(7),
                                endpoint,
                                "/key.json",
                                true,
                                null));
        assertThat(config.getQueryClientFactory())
                .usingRecursiveComparison()
                .isEqualTo(
                        new DefaultSpannerChangeStreamQueryClientFactory(
                                DATABASE,
                                "changes",
                                config.getRpcPriority(),
                                config.getMaxConcurrentQueriesPerSubtask(),
                                endpoint,
                                "/key.json",
                                true,
                                null));
    }

    @Test
    void anEndpointCannotBeCombinedWithAnEmulatorInEitherOrder() {
        assertThatThrownBy(
                        () -> builder().endpoint("spanner.us-central1.rep.googleapis.com").build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "endpoint(...) cannot be combined with emulatorEndpoint(...)");
        assertThatThrownBy(
                        () ->
                                builderWithoutEndpoint()
                                        .endpoint("spanner.us-central1.rep.googleapis.com")
                                        .emulatorEndpoint("localhost:1")
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "endpoint(...) cannot be combined with emulatorEndpoint(...)");
        assertThatThrownBy(() -> builderWithoutEndpoint().endpoint("dns:///localhost:1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("endpoint ");
    }

    @Test
    void carriesTheDirectedReadOptionsToTheCoordinatorAndTheReaders() {
        DirectedReadOptions directed =
                DirectedReadOptions.newBuilder()
                        .setExcludeReplicas(
                                ExcludeReplicas.newBuilder()
                                        .addReplicaSelections(
                                                ReplicaSelection.newBuilder()
                                                        .setType(ReplicaSelection.Type.READ_WRITE)))
                        .build();
        SpannerChangeStreamSourceConfig<Long> config =
                config(builderWithoutEndpoint().directedReadOptions(directed));

        assertThat(config.getCoordinatorClientFactory())
                .usingRecursiveComparison()
                .isEqualTo(
                        new DefaultSpannerChangeStreamCoordinatorClientFactory(
                                DATABASE,
                                "changes",
                                Duration.ofDays(7),
                                ClientEndpoint.serviceDefault(),
                                null,
                                true,
                                directed));
        assertThat(config.getQueryClientFactory())
                .usingRecursiveComparison()
                .isEqualTo(
                        new DefaultSpannerChangeStreamQueryClientFactory(
                                DATABASE,
                                "changes",
                                config.getRpcPriority(),
                                config.getMaxConcurrentQueriesPerSubtask(),
                                ClientEndpoint.serviceDefault(),
                                null,
                                true,
                                directed));
    }

    @Test
    void refusesDirectedReadOptionsThatSelectNoReplica() {
        assertThatThrownBy(
                        () ->
                                builderWithoutEndpoint()
                                        .directedReadOptions(
                                                DirectedReadOptions.newBuilder()
                                                        .setExcludeReplicas(
                                                                ExcludeReplicas
                                                                        .getDefaultInstance())
                                                        .build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "directedReadOptions must name at least one replica selection in"
                                + " excludeReplicas.");
    }
}
