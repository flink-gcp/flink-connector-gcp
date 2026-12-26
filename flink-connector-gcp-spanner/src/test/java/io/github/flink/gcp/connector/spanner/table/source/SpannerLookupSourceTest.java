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

package io.github.flink.gcp.connector.spanner.table.source;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.source.InputFormatProvider;
import org.apache.flink.table.connector.source.LookupTableSource.LookupContext;
import org.apache.flink.table.connector.source.LookupTableSource.LookupRuntimeProvider;
import org.apache.flink.table.connector.source.lookup.AsyncLookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.FullCachingLookupProvider;
import org.apache.flink.table.connector.source.lookup.LookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.PartialCachingAsyncLookupProvider;
import org.apache.flink.table.connector.source.lookup.PartialCachingLookupProvider;
import org.apache.flink.table.connector.source.lookup.cache.DefaultLookupCache;
import org.apache.flink.table.connector.source.lookup.cache.trigger.PeriodicCacheReloadTrigger;
import org.apache.flink.table.connector.source.lookup.cache.trigger.TimedCacheReloadTrigger;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.InstantiationUtil;

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutures;
import com.google.api.core.SettableApiFuture;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.ByteArray;
import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.CustomOpenTelemetryMetricsProvider;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.ErrorCode;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.KeyRange;
import com.google.cloud.spanner.KeySet;
import com.google.cloud.spanner.SpannerExceptionFactory;
import com.google.cloud.spanner.SpannerOptions;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.TimestampBound;
import com.google.cloud.spanner.Value;
import com.google.spanner.v1.DirectedReadOptions;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.spanner.ClosedEmulator;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.TestDirectedReads;
import io.github.flink.gcp.connector.spanner.TracingFramework;
import io.github.flink.gcp.connector.spanner.source.SpannerSourceConfig;
import io.github.flink.gcp.connector.spanner.source.batch.reader.BatchClientStructStreamOpener;
import io.github.flink.gcp.connector.spanner.table.SpannerClientMetricsConfig;
import io.github.flink.gcp.connector.spanner.table.SpannerLookupConfig;
import io.github.flink.gcp.connector.spanner.table.SpannerTableSchemaConverter;
import io.github.flink.gcp.connector.testutils.ServiceAccountKeyFiles;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SpannerLookupSourceTest {
    @TempDir Path tempDir;
    private static final DataType PHYSICAL =
            DataTypes.ROW(
                    DataTypes.FIELD("region", DataTypes.STRING().notNull()),
                    DataTypes.FIELD("account", DataTypes.BIGINT().notNull()),
                    DataTypes.FIELD("name", DataTypes.STRING()));
    private static final SpannerTableSchemaConverter SCHEMA =
            SpannerTableSchemaConverter.of(
                    (RowType) PHYSICAL.getLogicalType(),
                    new int[] {0, 1},
                    Dialect.GOOGLE_STANDARD_SQL,
                    Collections.emptyList(),
                    Collections.emptyMap(),
                    Collections.emptyMap());
    private static final SpannerTableSchemaConverter POSTGRESQL_DECIMAL_SCHEMA =
            SpannerTableSchemaConverter.of(
                    (RowType)
                            DataTypes.ROW(
                                            DataTypes.FIELD("id", DataTypes.BIGINT().notNull()),
                                            DataTypes.FIELD("amount", DataTypes.DECIMAL(5, 2)))
                                    .getLogicalType(),
                    new int[] {0},
                    Dialect.POSTGRESQL,
                    Collections.emptyList(),
                    Collections.emptyMap(),
                    Collections.emptyMap());
    private static final SpannerTableSchemaConverter UUID_SCHEMA =
            SpannerTableSchemaConverter.of(
                    (RowType)
                            DataTypes.ROW(
                                            DataTypes.FIELD(
                                                    "external_id", DataTypes.STRING().notNull()),
                                            DataTypes.FIELD("tenant", DataTypes.BIGINT().notNull()),
                                            DataTypes.FIELD("name", DataTypes.STRING()))
                                    .getLogicalType(),
                    new int[] {0, 1},
                    Dialect.GOOGLE_STANDARD_SQL,
                    Collections.emptyList(),
                    Collections.singletonList("external_id"),
                    Collections.emptyMap(),
                    Collections.emptyMap());

    @Test
    void acceptsAdditionalScalarEqualityKeysInEitherOrder() {
        assertThat(provider(config(), new int[][] {{2}, {1}, {0}}))
                .isInstanceOf(LookupFunctionProvider.class);
        assertThat(provider(config("lookup.async", "true"), new int[][] {{0}, {1}, {2}}))
                .isInstanceOf(AsyncLookupFunctionProvider.class);
    }

    @Test
    void selectsSyncAsyncAndPartialCacheProviders() {
        assertThat(provider(config(), new int[][] {{0}, {1}}))
                .isInstanceOf(LookupFunctionProvider.class);
        assertThat(provider(config("lookup.async", "true"), new int[][] {{0}, {1}}))
                .isInstanceOf(AsyncLookupFunctionProvider.class);
        assertThat(
                        provider(
                                config(
                                        "lookup.cache",
                                        "partial",
                                        "lookup.partial-cache.max-rows",
                                        "10"),
                                new int[][] {{0}, {1}}))
                .isInstanceOf(PartialCachingLookupProvider.class);
        assertThat(
                        provider(
                                config(
                                        "lookup.async",
                                        "true",
                                        "lookup.cache",
                                        "partial",
                                        "lookup.partial-cache.max-rows",
                                        "10"),
                                new int[][] {{0}, {1}}))
                .isInstanceOf(PartialCachingAsyncLookupProvider.class);
    }

    @Test
    void passesTheQualifiedTableToSyncAndAsyncPointReads() {
        LookupFunctionProvider sync =
                (LookupFunctionProvider)
                        provider(config("named-schema", "analytics"), new int[][] {{0}, {1}});
        AsyncLookupFunctionProvider async =
                (AsyncLookupFunctionProvider)
                        provider(
                                config("named-schema", "analytics", "lookup.async", "true"),
                                new int[][] {{0}, {1}});

        assertThat(((SpannerRowDataLookupFunction) sync.createLookupFunction()).rowLookup())
                .isInstanceOfSatisfying(
                        SpannerDatabaseRowLookup.class,
                        lookup -> assertThat(lookup.table()).isEqualTo("analytics.people"));
        assertThat(
                        ((SpannerRowDataAsyncLookupFunction) async.createAsyncLookupFunction())
                                .rowLookup())
                .isInstanceOfSatisfying(
                        SpannerDatabaseRowLookup.class,
                        lookup -> assertThat(lookup.table()).isEqualTo("analytics.people"));
    }

    @Test
    void passesTheCredentialPathToSyncAndAsyncPointReads() {
        LookupFunctionProvider sync =
                (LookupFunctionProvider)
                        provider(
                                config("service-account-key-file", "/var/run/secrets/spanner.json"),
                                new int[][] {{0}, {1}});
        AsyncLookupFunctionProvider async =
                (AsyncLookupFunctionProvider)
                        provider(
                                config(
                                        "service-account-key-file",
                                        "/var/run/secrets/spanner.json",
                                        "lookup.async",
                                        "true"),
                                new int[][] {{0}, {1}});

        assertThat(((SpannerRowDataLookupFunction) sync.createLookupFunction()).rowLookup())
                .isInstanceOfSatisfying(
                        SpannerDatabaseRowLookup.class,
                        lookup ->
                                assertThat(lookup.serviceAccountKeyFile())
                                        .isEqualTo("/var/run/secrets/spanner.json"));
        assertThat(
                        ((SpannerRowDataAsyncLookupFunction) async.createAsyncLookupFunction())
                                .rowLookup())
                .isInstanceOfSatisfying(
                        SpannerDatabaseRowLookup.class,
                        lookup ->
                                assertThat(lookup.serviceAccountKeyFile())
                                        .isEqualTo("/var/run/secrets/spanner.json"));
    }

    @Test
    void lookupLoadsTheCredentialPathWhenTheFunctionOpens() {
        String path = "/missing/spanner-service-account.json";
        SpannerDatabaseRowLookup lookup =
                new SpannerDatabaseRowLookup(
                        DatabaseDestination.of("p", "i", "d"),
                        "people",
                        Collections.singletonList("id"),
                        null,
                        null,
                        path,
                        SpannerClientMetricsConfig.unset(),
                        null,
                        null,
                        null,
                        null);

        assertThatThrownBy(() -> lookup.open(new UnregisteredMetricsGroup()))
                .isInstanceOf(java.io.IOException.class)
                .hasMessage("Failed to load the configured Spanner service-account key file.")
                .hasNoCause();
    }

    @Test
    void theLookupNamesTheOptionKeyWhenTheEndpointIsMalformed() {
        // The lookup holds the option's value and parses it when it opens, naming the WITH key
        // rather than a Java setter (#895). Since #1013 a SQL caller no longer gets this far:
        // SpannerDynamicTableFactory parses the same value at planning. What is pinned here is the
        // check behind the @Internal constructor, which is reached by constructing it directly.
        SpannerDatabaseRowLookup lookup =
                new SpannerDatabaseRowLookup(
                        DatabaseDestination.of("p", "i", "d"),
                        "people",
                        Collections.singletonList("id"),
                        null,
                        "localhost",
                        null,
                        SpannerClientMetricsConfig.unset(),
                        null,
                        null,
                        null,
                        null);

        // Through open() rather than settings(), so this also pins that the parse runs before the
        // client is built — the reason the case needs no emulator and no credentials.
        assertThatThrownBy(() -> lookup.open(new UnregisteredMetricsGroup()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("emulator-endpoint must be host:port, was 'localhost'");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void registersAndHandsTheClientMetricsWhenTheLookupOpens(boolean async) throws Exception {
        LookupRuntimeProvider provider =
                provider(
                        config(
                                "emulator-endpoint",
                                ClosedEmulator.target(),
                                "lookup.async",
                                String.valueOf(async),
                                "client-metrics.export-to-flink",
                                "true",
                                "client-metrics.export-to-cloud-monitoring",
                                "false"),
                        new int[][] {{0}, {1}});
        SpannerRowLookup rowLookup =
                async
                        ? ((SpannerRowDataAsyncLookupFunction)
                                        ((AsyncLookupFunctionProvider) provider)
                                                .createAsyncLookupFunction())
                                .rowLookup()
                        : ((SpannerRowDataLookupFunction)
                                        ((LookupFunctionProvider) provider).createLookupFunction())
                                .rowLookup();
        SpannerDatabaseRowLookup lookup = (SpannerDatabaseRowLookup) rowLookup;
        MetricListener listener = new MetricListener();

        // Nothing listens on the emulator endpoint, so the client's own emulator check fails the
        // open, after the series were registered: they come before the client.
        assertThatThrownBy(() -> lookup.open(listener.getMetricGroup()))
                .isInstanceOf(java.io.IOException.class);
        try {
            assertThat(listener.getCounter("rpcMethod", "CreateSession", "operations")).isPresent();
            assertThat(listener.getCounter("rpcMethod", "StreamingRead", "operations")).isPresent();
            SpannerOptions settings = lookup.settings();
            assertThat(settings.getClientMetricsProvider())
                    .isInstanceOf(CustomOpenTelemetryMetricsProvider.class);
            assertThat(settings.isEnableBuiltInMetrics()).isFalse();
        } finally {
            lookup.close();
        }
    }

    @Test
    void carriesTheCloudMonitoringChoiceIntoTheClientSettings() throws Exception {
        // No emulator: its branch turns the export off by itself, which would hide the choice.
        // settings() is read before open(), so no client is built.
        SpannerDatabaseRowLookup lookup =
                (SpannerDatabaseRowLookup)
                        ((SpannerRowDataLookupFunction)
                                        ((LookupFunctionProvider)
                                                        provider(
                                                                config(
                                                                        "client-metrics.export-to-cloud-monitoring",
                                                                        "false"),
                                                                new int[][] {{0}, {1}}))
                                                .createLookupFunction())
                                .rowLookup();

        assertThat(lookup.settings().isEnableBuiltInMetrics()).isFalse();
    }

    @Test
    void carriesTheDirectedReadOptionsIntoEveryLookupsClientSettings() throws Exception {
        // settings() is read before open(), so no client is built; the emulator endpoint keeps the
        // settings off application-default credentials.
        SpannerDatabaseRowLookup sync =
                (SpannerDatabaseRowLookup)
                        ((SpannerRowDataLookupFunction)
                                        ((LookupFunctionProvider)
                                                        provider(
                                                                config(
                                                                        "directed-read",
                                                                        TestDirectedReads
                                                                                .US_EAST1_READ_ONLY_JSON,
                                                                        "emulator-endpoint",
                                                                        ClosedEmulator.target()),
                                                                new int[][] {{0}, {1}}))
                                                .createLookupFunction())
                                .rowLookup();
        SpannerDatabaseRowLookup async =
                (SpannerDatabaseRowLookup)
                        ((SpannerRowDataAsyncLookupFunction)
                                        ((AsyncLookupFunctionProvider)
                                                        provider(
                                                                config(
                                                                        "directed-read",
                                                                        TestDirectedReads
                                                                                .US_EAST1_READ_ONLY_JSON,
                                                                        "lookup.async",
                                                                        "true",
                                                                        "emulator-endpoint",
                                                                        ClosedEmulator.target()),
                                                                new int[][] {{0}, {1}}))
                                                .createAsyncLookupFunction())
                                .rowLookup();

        assertThat(sync.settings().getDirectedReadOptions())
                .isEqualTo(TestDirectedReads.US_EAST1_READ_ONLY);
        assertThat(async.settings().getDirectedReadOptions())
                .isEqualTo(TestDirectedReads.US_EAST1_READ_ONLY);
    }

    @Test
    void theEndpointReachesEveryLookupsClientSettingsAndTheFullCache() throws Exception {
        String endpoint = "spanner.us-central1.rep.googleapis.com";
        // A key file keeps the settings off application-default credentials.
        String keyFile = ServiceAccountKeyFiles.create(tempDir).toString();
        SpannerDatabaseRowLookup sync =
                (SpannerDatabaseRowLookup)
                        ((SpannerRowDataLookupFunction)
                                        ((LookupFunctionProvider)
                                                        provider(
                                                                config(
                                                                        "endpoint",
                                                                        endpoint,
                                                                        "service-account-key-file",
                                                                        keyFile),
                                                                new int[][] {{0}, {1}}))
                                                .createLookupFunction())
                                .rowLookup();
        SpannerDatabaseRowLookup async =
                (SpannerDatabaseRowLookup)
                        ((SpannerRowDataAsyncLookupFunction)
                                        ((AsyncLookupFunctionProvider)
                                                        provider(
                                                                config(
                                                                        "endpoint",
                                                                        endpoint,
                                                                        "lookup.async",
                                                                        "true",
                                                                        "service-account-key-file",
                                                                        keyFile),
                                                                new int[][] {{0}, {1}}))
                                                .createAsyncLookupFunction())
                                .rowLookup();
        FullCachingLookupProvider fullCache =
                (FullCachingLookupProvider)
                        provider(
                                config(
                                        "lookup.cache",
                                        "full",
                                        "lookup.full-cache.periodic-reload.interval",
                                        "1 h",
                                        "endpoint",
                                        endpoint),
                                new int[][] {{0}});

        // settings() is read before open(), so no client is built or dialled.
        assertThat(InstantiationUtil.clone(sync).settings().getHost())
                .isEqualTo("https://" + endpoint + ":443");
        assertThat(InstantiationUtil.clone(async).settings().getHost())
                .isEqualTo("https://" + endpoint + ":443");
        SpannerSourceConfig<RowData> scan =
                ((SpannerFullCacheInputFormat)
                                ((InputFormatProvider) fullCache.getScanRuntimeProvider())
                                        .createInputFormat())
                        .getConfig();
        assertThat(scan.getOpener())
                .extracting("endpoint")
                .isEqualTo(ClientEndpoint.service(ServiceEndpoint.parse(endpoint, "endpoint")));
        assertThat(scan.getPlannerFactory())
                .extracting("endpoint")
                .isEqualTo(ClientEndpoint.service(ServiceEndpoint.parse(endpoint, "endpoint")));
    }

    @Test
    void theFullCacheLoadsThroughReadersRoutedByTheDirectedReadOptions() {
        FullCachingLookupProvider provider =
                (FullCachingLookupProvider)
                        provider(
                                config(
                                        "lookup.cache",
                                        "full",
                                        "lookup.full-cache.periodic-reload.interval",
                                        "1 h",
                                        "directed-read",
                                        TestDirectedReads.US_EAST1_READ_ONLY_JSON),
                                new int[][] {{0}});

        SpannerSourceConfig<RowData> scan =
                ((SpannerFullCacheInputFormat)
                                ((InputFormatProvider) provider.getScanRuntimeProvider())
                                        .createInputFormat())
                        .getConfig();
        assertThat(scan.getOpener())
                .usingRecursiveComparison()
                .withEqualsForType(Object::equals, DirectedReadOptions.class)
                .isEqualTo(
                        new BatchClientStructStreamOpener(
                                DatabaseDestination.of("p", "i", "d"),
                                ClientEndpoint.serviceDefault(),
                                true,
                                TestDirectedReads.US_EAST1_READ_ONLY));
    }

    @Test
    void refusesADirectedReadValueUnderItsKey() {
        assertThatThrownBy(
                        () ->
                                provider(
                                        config("directed-read", "{\"includeReplicas\":{}}"),
                                        new int[][] {{0}, {1}}))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "Option 'directed-read' is invalid: the value must name at least one"
                                + " replica selection in includeReplicas.");
        assertThatThrownBy(
                        () -> provider(config("directed-read", "us-east1"), new int[][] {{0}, {1}}))
                .isInstanceOf(ValidationException.class)
                .hasMessageStartingWith(
                        "Option 'directed-read' is invalid: the value is not DirectedReadOptions"
                                + " in protobuf JSON: ");
    }

    @Test
    void registersNothingWhenTheLookupDoesNotExportToFlink() throws Exception {
        SpannerDatabaseRowLookup lookup =
                new SpannerDatabaseRowLookup(
                        DatabaseDestination.of("p", "i", "d"),
                        "people",
                        Collections.singletonList("id"),
                        null,
                        ClosedEmulator.target(),
                        null,
                        SpannerClientMetricsConfig.unset(),
                        null,
                        null,
                        null,
                        null);
        MetricListener listener = new MetricListener();

        assertThatThrownBy(() -> lookup.open(listener.getMetricGroup()))
                .isInstanceOf(java.io.IOException.class);
        try {
            assertThat(listener.getCounter("rpcMethod", "StreamingRead", "operations")).isEmpty();
            assertThat(lookup.settings().getClientMetricsProvider())
                    .isNotInstanceOf(CustomOpenTelemetryMetricsProvider.class);
        } finally {
            lookup.close();
        }
    }

    @Test
    void theLookupHandsTheResolvedInstanceToItsClientSettings() throws Exception {
        TracingFramework.reset();
        OpenTelemetry sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(SdkTracerProvider.builder().build())
                        .build();

        assertThat(lookup(() -> sdk).settings().getOpenTelemetry()).isSameAs(sdk);
        assertThat(lookup(null).settings().getOpenTelemetry()).isSameAs(OpenTelemetry.noop());
        MetricListener listener = new MetricListener();
        AtomicInteger calls = new AtomicInteger();
        SpannerDatabaseRowLookup opened =
                lookup(
                        () -> {
                            calls.incrementAndGet();
                            return sdk;
                        });
        assertThatThrownBy(() -> opened.open(listener.getMetricGroup()))
                .isInstanceOf(java.io.IOException.class);
        opened.close();
        assertThat(calls).as("calls of the supplier by one open").hasValue(1);
        assertThatThrownBy(() -> lookup(OpenTelemetry::noop).open(listener.getMetricGroup()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider");
    }

    private static SpannerDatabaseRowLookup lookup(@Nullable OpenTelemetrySupplier supplier) {
        return new SpannerDatabaseRowLookup(
                DatabaseDestination.of("p", "i", "d"),
                "people",
                Collections.singletonList("id"),
                null,
                ClosedEmulator.target(),
                null,
                SpannerClientMetricsConfig.unset(),
                null,
                null,
                null,
                supplier);
    }

    @Test
    void lookupInjectsRuntimeCredentialsIntoClientSettings() throws Exception {
        SpannerDatabaseRowLookup lookup =
                new SpannerDatabaseRowLookup(
                        DatabaseDestination.of("p", "i", "d"),
                        "people",
                        Collections.singletonList("id"),
                        null,
                        null,
                        ServiceAccountKeyFiles.create(tempDir).toString(),
                        SpannerClientMetricsConfig.unset(),
                        null,
                        null,
                        null,
                        null);

        assertThat(lookup.settings().getCredentials() instanceof ServiceAccountCredentials)
                .isTrue();
    }

    @Test
    void requiresAllPrimaryKeyColumnsAndAcceptsPlannerKeyOrder() {
        assertThat(provider(config(), new int[][] {{1}, {0}}))
                .isInstanceOf(LookupFunctionProvider.class);
        assertThatThrownBy(() -> provider(config(), new int[][] {{0}}))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("every declared PRIMARY KEY");
        assertThatThrownBy(() -> provider(config(), new int[][] {{0}, {2}}))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("every declared PRIMARY KEY");
    }

    @Test
    void everyLookupKnobIsPartOfTheLookupIdentity() {
        SpannerLookupConfig base = configOf("lookup.partial-cache.max-rows", "10");

        assertThat(configOf("lookup.partial-cache.max-rows", "10"))
                .isEqualTo(base)
                .hasSameHashCodeAs(base);
        assertThat(base).isNotEqualTo("lookup");
        assertThat(configOf("lookup.partial-cache.max-rows", "11")).isNotEqualTo(base);
        assertThat(configOf("lookup.partial-cache.max-rows", "10", "lookup.cache", "partial"))
                .isNotEqualTo(base);
        assertThat(configOf("lookup.partial-cache.max-rows", "10", "lookup.async", "true"))
                .isNotEqualTo(base);
        assertThat(configOf("lookup.partial-cache.max-rows", "10", "lookup.max-retries", "5"))
                .isNotEqualTo(base);
        assertThat(
                        configOf(
                                "lookup.partial-cache.max-rows",
                                "10",
                                "lookup.partial-cache.cache-missing-key",
                                "false"))
                .isNotEqualTo(base);
        assertThat(
                        configOf(
                                "lookup.partial-cache.max-rows",
                                "10",
                                "lookup.partial-cache.expire-after-access",
                                "1 min"))
                .isNotEqualTo(base);
        assertThat(
                        configOf(
                                "lookup.partial-cache.max-rows",
                                "10",
                                "lookup.partial-cache.expire-after-write",
                                "1 min"))
                .isNotEqualTo(base);
        // The reload options are read only under FULL, so they are part of a FULL table's
        // identity and of no other.
        String[] fullBase = {
            "lookup.cache", "full",
            "lookup.full-cache.periodic-reload.interval", "1 h",
            "lookup.full-cache.timed-reload.iso-time", "10:15"
        };
        assertThat(configOf(fullBase)).isEqualTo(configOf(fullBase));
        assertThatThrownBy(() -> base.createFullReloadTrigger())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("is NONE");
        String[][] fullKnobs = {
            {"lookup.full-cache.reload-strategy", "timed"},
            {"lookup.full-cache.periodic-reload.interval", "2 h"},
            {"lookup.full-cache.periodic-reload.schedule-mode", "FIXED_RATE"},
            {"lookup.full-cache.timed-reload.iso-time", "10:16"},
            {"lookup.full-cache.timed-reload.interval-in-days", "2"}
        };
        for (String[] knob : fullKnobs) {
            String[] changed = Arrays.copyOf(fullBase, fullBase.length + 2);
            changed[fullBase.length] = knob[0];
            changed[fullBase.length + 1] = knob[1];
            assertThat(configOf(changed)).as(knob[0]).isNotEqualTo(configOf(fullBase));
            assertThat(configOf("lookup.partial-cache.max-rows", "10", knob[0], knob[1]))
                    .as("%s outside FULL", knob[0])
                    .isEqualTo(base);
        }
    }

    @Test
    void rejectsNestedAndRepeatedLookupKeys() {
        assertThatThrownBy(() -> provider(config(), new int[][] {{0, 1}, {1}}))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("every declared PRIMARY KEY");
        assertThatThrownBy(() -> provider(config(), new int[][] {{0}, {0}}))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("every declared PRIMARY KEY");
    }

    @Test
    void lookupKeysConvertNumericBytesDateAndTimestampKeyParts() throws Exception {
        SpannerTableSchemaConverter schema =
                SpannerTableSchemaConverter.of(
                        (RowType)
                                DataTypes.ROW(
                                                DataTypes.FIELD(
                                                        "amount",
                                                        DataTypes.DECIMAL(38, 9).notNull()),
                                                DataTypes.FIELD(
                                                        "payload", DataTypes.BYTES().notNull()),
                                                DataTypes.FIELD("day", DataTypes.DATE().notNull()),
                                                DataTypes.FIELD(
                                                        "at", DataTypes.TIMESTAMP_LTZ(9).notNull()),
                                                DataTypes.FIELD("name", DataTypes.STRING()))
                                        .getLogicalType(),
                        new int[] {0, 1, 2, 3},
                        Dialect.GOOGLE_STANDARD_SQL,
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyMap());
        FakeLookup lookup = new FakeLookup(Struct.newBuilder().set("name").to("Ada").build());
        SpannerRowDataLookupFunction function =
                new SpannerRowDataLookupFunction(
                        schema,
                        new int[] {4},
                        new int[] {0, 1, 2, 3},
                        0,
                        lookup,
                        SpannerFilterPushDown.State.empty().runtime());
        Instant instant = Instant.parse("2026-08-11T01:02:03.123456789Z");
        function.open(new FunctionContext(null));

        function.lookup(
                GenericRowData.of(
                        DecimalData.fromBigDecimal(new BigDecimal("12.340000000"), 38, 9),
                        new byte[] {1, 2, 3},
                        (int) LocalDate.parse("1969-12-31").toEpochDay(),
                        TimestampData.fromInstant(instant)));

        assertThat(lookup.keys)
                .containsExactly(
                        Key.of(
                                new BigDecimal("12.340000000"),
                                ByteArray.copyFrom(new byte[] {1, 2, 3}),
                                Date.fromYearMonthDay(1969, 12, 31),
                                Timestamp.ofTimeSecondsAndNanos(
                                        instant.getEpochSecond(), 123456789)));
        function.close();
    }

    @Test
    void fullCacheLoadsThroughTheBoundedScanOnAnyTopLevelScalarKey() throws Exception {
        for (int[][] keys : new int[][][] {{{2}}, {{0}}, {{2}, {1}, {0}}}) {
            FullCachingLookupProvider provider =
                    (FullCachingLookupProvider)
                            provider(
                                    config(
                                            "lookup.cache",
                                            "full",
                                            "lookup.full-cache.periodic-reload.interval",
                                            "1 h",
                                            "scan.data-boost-enabled",
                                            "true",
                                            "scan.timestamp-bound.exact-staleness",
                                            "10 s"),
                                    keys);

            assertThat(provider.getCacheReloadTrigger())
                    .isInstanceOf(PeriodicCacheReloadTrigger.class);
            SpannerFullCacheInputFormat format =
                    (SpannerFullCacheInputFormat)
                            ((InputFormatProvider) provider.getScanRuntimeProvider())
                                    .createInputFormat();
            SpannerSourceConfig<RowData> scan = format.getConfig();
            assertThat(scan.getReadOperation().getTable()).isEqualTo("people");
            assertThat(scan.getReadOperation().getColumns())
                    .containsExactly("region", "account", "name");
            assertThat(scan.isDataBoostEnabled()).isTrue();
            assertThat(scan.getTimestampBound())
                    .isEqualTo(
                            TimestampBound.ofExactStaleness(10_000_000_000L, TimeUnit.NANOSECONDS));
        }
        assertThat(
                        ((FullCachingLookupProvider)
                                        provider(
                                                config(
                                                        "lookup.cache",
                                                        "full",
                                                        "lookup.full-cache.reload-strategy",
                                                        "timed",
                                                        "lookup.full-cache.timed-reload.iso-time",
                                                        "10:15"),
                                                new int[][] {{2}}))
                                .getCacheReloadTrigger())
                .isInstanceOf(TimedCacheReloadTrigger.class);
    }

    @Test
    void fullCacheRefusesKeysItsIndexWouldCompareDifferentlyFromSql() {
        DataType physical =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.BIGINT().notNull()),
                        DataTypes.FIELD("score", DataTypes.DOUBLE()),
                        DataTypes.FIELD("ratio", DataTypes.FLOAT()),
                        DataTypes.FIELD("tags", DataTypes.ARRAY(DataTypes.STRING())),
                        DataTypes.FIELD("payload", DataTypes.BYTES()));
        SpannerTableSchemaConverter schema =
                SpannerTableSchemaConverter.of(
                        (RowType) physical.getLogicalType(),
                        new int[] {0},
                        Dialect.GOOGLE_STANDARD_SQL,
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyMap());
        SpannerDynamicSource source =
                new SpannerDynamicSource(
                        schema,
                        DatabaseDestination.of("p", "i", "d"),
                        "scores",
                        physical,
                        config(
                                "lookup.cache",
                                "full",
                                "lookup.full-cache.periodic-reload.interval",
                                "1 h"));

        assertThat(source.getLookupRuntimeProvider(context(new int[][] {{4}})))
                .isInstanceOf(FullCachingLookupProvider.class);
        for (String column : new String[] {"score", "ratio", "tags"}) {
            int index = ((RowType) physical.getLogicalType()).getFieldIndex(column);
            assertThatThrownBy(
                            () ->
                                    source.getLookupRuntimeProvider(
                                            context(new int[][] {{0}, {index}})))
                    .as(column)
                    .isInstanceOf(ValidationException.class)
                    .hasMessageContaining("other than FLOAT and DOUBLE")
                    .hasMessageContaining("'" + column + "'");
        }
        assertThatThrownBy(() -> source.getLookupRuntimeProvider(context(new int[][] {{3, 0}})))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("nested key path");
    }

    @Test
    void fullCacheRefusesAsyncLookupsAndAFixedReadTimestampDuringPlanning() {
        assertThatThrownBy(
                        () ->
                                configOf(
                                        "lookup.cache",
                                        "full",
                                        "lookup.full-cache.periodic-reload.interval",
                                        "1 h",
                                        "lookup.async",
                                        "true"))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("'lookup.async' cannot be true when 'lookup.cache' is FULL");
        assertThatThrownBy(
                        () ->
                                configOf(
                                        "lookup.cache",
                                        "full",
                                        "lookup.full-cache.periodic-reload.interval",
                                        "999 micros",
                                        "lookup.async",
                                        "true"))
                .as("the async refusal precedes the reload checks")
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("'lookup.async' cannot be true when 'lookup.cache' is FULL");
        assertThatThrownBy(
                        () ->
                                configOf(
                                        "lookup.cache",
                                        "full",
                                        "lookup.full-cache.periodic-reload.interval",
                                        "999 micros"))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "lookup.full-cache.periodic-reload.interval must be at least 1"
                                + " millisecond");
        configOf("lookup.cache", "full", "lookup.full-cache.periodic-reload.interval", "1 ms");
        assertThatThrownBy(
                        () ->
                                configOf(
                                        "lookup.cache",
                                        "full",
                                        "lookup.full-cache.reload-strategy",
                                        "timed",
                                        "lookup.full-cache.timed-reload.iso-time",
                                        "25:99"))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("'lookup.full-cache.timed-reload.iso-time'")
                .hasMessageContaining("'25:99'");
        assertThatThrownBy(() -> configOf("lookup.cache", "full"))
                .as("Flink's own trigger validation runs while the DDL is planned")
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("lookup.full-cache.periodic-reload.interval");
        assertThatThrownBy(
                        () ->
                                provider(
                                        config(
                                                "lookup.cache",
                                                "full",
                                                "lookup.full-cache.periodic-reload.interval",
                                                "1 h",
                                                "scan.timestamp-bound.read-timestamp",
                                                "2026-01-01T00:00:00Z"),
                                        new int[][] {{2}}))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("'scan.timestamp-bound.read-timestamp' cannot be set")
                .hasMessageContaining("'scan.timestamp-bound.exact-staleness'");
        // Only the lookup is refused: a scan of the same table may still read a fixed snapshot.
        new SpannerDynamicSource(
                SCHEMA,
                DatabaseDestination.of("p", "i", "d"),
                "people",
                PHYSICAL,
                config(
                        "lookup.cache",
                        "full",
                        "lookup.full-cache.periodic-reload.interval",
                        "1 h",
                        "scan.timestamp-bound.read-timestamp",
                        "2026-01-01T00:00:00Z"));
    }

    @Test
    void rejectsNegativeRetryBudgetsDuringPlanning() {
        assertThatThrownBy(() -> configOf("lookup.max-retries", "-1"))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("zero or greater");
    }

    @Test
    void mapsEveryPartialCacheOptionIntoFlinksCache() {
        PartialCachingLookupProvider provider =
                (PartialCachingLookupProvider)
                        provider(
                                config(
                                        "lookup.cache",
                                        "partial",
                                        "lookup.partial-cache.expire-after-access",
                                        "1 min",
                                        "lookup.partial-cache.expire-after-write",
                                        "2 min",
                                        "lookup.partial-cache.cache-missing-key",
                                        "false",
                                        "lookup.partial-cache.max-rows",
                                        "10"),
                                new int[][] {{0}, {1}});

        assertThat(provider.getCache())
                .isEqualTo(
                        DefaultLookupCache.newBuilder()
                                .expireAfterAccess(Duration.ofMinutes(1))
                                .expireAfterWrite(Duration.ofMinutes(2))
                                .cacheMissingKey(false)
                                .maximumSize(10)
                                .build());
    }

    @Test
    void encodesCompositeKeysInDeclaredOrderAndConvertsHitsAndMisses() throws Exception {
        FakeLookup lookup = new FakeLookup(Struct.newBuilder().set("name").to("Ada").build());
        SpannerRowDataLookupFunction function =
                new SpannerRowDataLookupFunction(
                        SCHEMA,
                        new int[] {2},
                        new int[] {1, 0},
                        0,
                        lookup,
                        SpannerFilterPushDown.State.empty().runtime());
        function.open(new FunctionContext(null));

        Collection<RowData> rows =
                function.lookup(GenericRowData.of(7L, StringData.fromString("eu")));

        assertThat(lookup.keys).containsExactly(Key.of("eu", 7L));
        assertThat(rows).containsExactly(GenericRowData.of(StringData.fromString("Ada")));
        lookup.row = null;
        assertThat(function.lookup(GenericRowData.of(8L, StringData.fromString("us")))).isEmpty();
        assertThat(function.lookup(GenericRowData.of(null, StringData.fromString("us")))).isEmpty();
        function.close();
        assertThat(lookup.closed).isTrue();
    }

    @Test
    void encodesUuidCompositeKeysInDeclaredOrderAndRejectsShortenedText() throws Exception {
        FakeLookup lookup = new FakeLookup(Struct.newBuilder().set("name").to("Ada").build());
        SpannerRowDataLookupFunction function =
                new SpannerRowDataLookupFunction(
                        UUID_SCHEMA,
                        new int[] {2},
                        new int[] {1, 0},
                        0,
                        lookup,
                        SpannerFilterPushDown.State.empty().runtime());
        function.open(new FunctionContext(null));

        function.lookup(
                GenericRowData.of(
                        7L, StringData.fromString("F81D4FAE-7DEC-11D0-A765-00A0C91E6BF6")));

        assertThat(lookup.keys)
                .containsExactly(
                        Key.of(UUID.fromString("f81d4fae-7dec-11d0-a765-00a0c91e6bf6"), 7L));
        assertThatThrownBy(
                        () ->
                                function.lookup(
                                        GenericRowData.of(7L, StringData.fromString("1-1-1-1-1"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("column 'external_id'");
        function.close();
    }

    @Test
    void syncAndAsyncLookupsUseExactPostgresqlDecimalConversion() {
        Struct exact = Struct.newBuilder().set("amount").to(Value.pgNumeric("12.34")).build();
        SpannerRowDataLookupFunction sync =
                new SpannerRowDataLookupFunction(
                        POSTGRESQL_DECIMAL_SCHEMA,
                        new int[] {1},
                        new int[] {0},
                        0,
                        new FakeLookup(exact),
                        SpannerFilterPushDown.State.empty().runtime());
        SpannerRowDataAsyncLookupFunction async =
                new SpannerRowDataAsyncLookupFunction(
                        POSTGRESQL_DECIMAL_SCHEMA,
                        new int[] {1},
                        new int[] {0},
                        0,
                        new FakeLookup(exact),
                        SpannerFilterPushDown.State.empty().runtime());

        assertThat(sync.lookup(GenericRowData.of(1L)))
                .singleElement()
                .satisfies(
                        row ->
                                assertThat(row.getDecimal(0, 5, 2).toBigDecimal())
                                        .isEqualByComparingTo("12.34"));
        assertThat(async.asyncLookup(GenericRowData.of(1L)).join())
                .singleElement()
                .satisfies(
                        row ->
                                assertThat(row.getDecimal(0, 5, 2).toBigDecimal())
                                        .isEqualByComparingTo("12.34"));

        Struct overflow = Struct.newBuilder().set("amount").to(Value.pgNumeric("1000.00")).build();
        SpannerRowDataLookupFunction overflowingSync =
                new SpannerRowDataLookupFunction(
                        POSTGRESQL_DECIMAL_SCHEMA,
                        new int[] {1},
                        new int[] {0},
                        0,
                        new FakeLookup(overflow),
                        SpannerFilterPushDown.State.empty().runtime());
        SpannerRowDataAsyncLookupFunction overflowingAsync =
                new SpannerRowDataAsyncLookupFunction(
                        POSTGRESQL_DECIMAL_SCHEMA,
                        new int[] {1},
                        new int[] {0},
                        0,
                        new FakeLookup(overflow),
                        SpannerFilterPushDown.State.empty().runtime());

        assertThatThrownBy(() -> overflowingSync.lookup(GenericRowData.of(1L)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("column 'amount'")
                .hasMessageContaining("DECIMAL(5, 2)");
        assertThatThrownBy(() -> overflowingAsync.asyncLookup(GenericRowData.of(1L)).join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage(
                        "Spanner column 'amount' cannot be represented exactly as Flink DECIMAL(5, 2). The value exceeds the declared precision.");
    }

    @Test
    void retriesOnlyTransientFailuresWithinTheSyncAndAsyncBudgets() throws Exception {
        RuntimeException transientFailure =
                SpannerExceptionFactory.newSpannerException(ErrorCode.UNAVAILABLE, "try again");
        RuntimeException permanentFailure =
                SpannerExceptionFactory.newSpannerException(ErrorCode.PERMISSION_DENIED, "denied");
        Struct hit = Struct.newBuilder().set("name").to("Ada").build();

        ScriptedLookup syncLookup = new ScriptedLookup().answer(transientFailure).answer(hit);
        SpannerRowDataLookupFunction sync =
                new SpannerRowDataLookupFunction(
                        SCHEMA,
                        new int[] {2},
                        new int[] {0, 1},
                        1,
                        syncLookup,
                        SpannerFilterPushDown.State.empty().runtime());
        assertThat(sync.lookup(GenericRowData.of(StringData.fromString("eu"), 7L))).hasSize(1);
        assertThat(syncLookup.keys).hasSize(2);

        ScriptedLookup asyncLookup = new ScriptedLookup().answer(transientFailure).answer(hit);
        SpannerRowDataAsyncLookupFunction async =
                new SpannerRowDataAsyncLookupFunction(
                        SCHEMA,
                        new int[] {2},
                        new int[] {0, 1},
                        1,
                        asyncLookup,
                        SpannerFilterPushDown.State.empty().runtime());
        assertThat(async.asyncLookup(GenericRowData.of(StringData.fromString("eu"), 7L)).join())
                .hasSize(1);
        assertThat(asyncLookup.keys).hasSize(2);

        ScriptedLookup permanentLookup = new ScriptedLookup().answer(permanentFailure).answer(hit);
        SpannerRowDataLookupFunction permanent =
                new SpannerRowDataLookupFunction(
                        SCHEMA,
                        new int[] {2},
                        new int[] {0, 1},
                        3,
                        permanentLookup,
                        SpannerFilterPushDown.State.empty().runtime());
        assertThatThrownBy(
                        () -> permanent.lookup(GenericRowData.of(StringData.fromString("eu"), 7L)))
                .isSameAs(permanentFailure);
        assertThat(permanentLookup.keys).hasSize(1);

        ScriptedLookup permanentAsyncLookup =
                new ScriptedLookup().answer(permanentFailure).answer(hit);
        SpannerRowDataAsyncLookupFunction permanentAsync =
                new SpannerRowDataAsyncLookupFunction(
                        SCHEMA,
                        new int[] {2},
                        new int[] {0, 1},
                        3,
                        permanentAsyncLookup,
                        SpannerFilterPushDown.State.empty().runtime());
        assertThatThrownBy(
                        () ->
                                permanentAsync
                                        .asyncLookup(
                                                GenericRowData.of(StringData.fromString("eu"), 7L))
                                        .join())
                .isInstanceOf(CompletionException.class)
                .hasCause(permanentFailure);
        assertThat(permanentAsyncLookup.keys).hasSize(1);
    }

    @Test
    void asyncLookupWaitsForALaterSpannerRead() {
        SettableApiFuture<Struct> pending = SettableApiFuture.create();
        ScriptedLookup lookup = new ScriptedLookup().answer(pending);
        SpannerRowDataAsyncLookupFunction function =
                new SpannerRowDataAsyncLookupFunction(
                        SCHEMA,
                        new int[] {2},
                        new int[] {0, 1},
                        3,
                        lookup,
                        SpannerFilterPushDown.State.empty().runtime());

        CompletableFuture<Collection<RowData>> result =
                function.asyncLookup(GenericRowData.of(StringData.fromString("eu"), 7L));
        assertThat(result).isNotDone();
        pending.set(Struct.newBuilder().set("name").to("Alice").build());

        assertThat(result.join()).hasSize(1);
        assertThat(result.join().iterator().next().getString(0).toString()).isEqualTo("Alice");
        assertThat(lookup.keys).containsExactly(Key.of("eu", 7L));
    }

    @Test
    void syncAndAsyncLookupsSkipKeysRejectedByAnExactPushedPredicate() {
        CallExpression regionIsEu =
                CallExpression.permanent(
                        BuiltInFunctionDefinitions.EQUALS,
                        List.of(
                                new FieldReferenceExpression("region", DataTypes.STRING(), 0, 0),
                                new ValueLiteralExpression("eu")),
                        DataTypes.BOOLEAN());
        SpannerFilterPushDown.RuntimeState filters =
                SpannerFilterPushDown.translate(
                                SCHEMA, Collections.singletonList(regionIsEu), false)
                        .runtime();
        FakeLookup syncLookup = new FakeLookup(null);
        FakeLookup asyncLookup = new FakeLookup(null);
        SpannerRowDataLookupFunction sync =
                new SpannerRowDataLookupFunction(
                        SCHEMA, new int[] {2}, new int[] {0, 1}, 0, syncLookup, filters);
        SpannerRowDataAsyncLookupFunction async =
                new SpannerRowDataAsyncLookupFunction(
                        SCHEMA, new int[] {2}, new int[] {0, 1}, 0, asyncLookup, filters);
        GenericRowData rejected = GenericRowData.of(StringData.fromString("us"), 7L);

        assertThat(sync.lookup(rejected)).isEmpty();
        assertThat(async.asyncLookup(rejected).join()).isEmpty();
        assertThat(syncLookup.keys).isEmpty();
        assertThat(asyncLookup.keys).isEmpty();
    }

    @Test
    void syncAndAsyncFloatLookupGatingPreservesZeroAndRejectsNan() {
        SpannerTableSchemaConverter floatSchema =
                SpannerTableSchemaConverter.of(
                        (RowType)
                                DataTypes.ROW(
                                                DataTypes.FIELD(
                                                        "ratio", DataTypes.DOUBLE().notNull()))
                                        .getLogicalType(),
                        new int[] {0},
                        Dialect.GOOGLE_STANDARD_SQL,
                        List.of(),
                        List.of(),
                        Map.of(),
                        Map.of());
        CallExpression atMostZero =
                CallExpression.permanent(
                        BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL,
                        List.of(
                                new FieldReferenceExpression("ratio", DataTypes.DOUBLE(), 0, 0),
                                new ValueLiteralExpression(-0.0d)),
                        DataTypes.BOOLEAN());
        SpannerFilterPushDown.RuntimeState filters =
                SpannerFilterPushDown.translate(floatSchema, List.of(atMostZero), false).runtime();
        FakeLookup syncLookup = new FakeLookup(null);
        FakeLookup asyncLookup = new FakeLookup(null);
        SpannerRowDataLookupFunction sync =
                new SpannerRowDataLookupFunction(
                        floatSchema, new int[] {0}, new int[] {0}, 0, syncLookup, filters);
        SpannerRowDataAsyncLookupFunction async =
                new SpannerRowDataAsyncLookupFunction(
                        floatSchema, new int[] {0}, new int[] {0}, 0, asyncLookup, filters);

        for (double rejected :
                new double[] {Double.NaN, Double.MIN_VALUE, Double.POSITIVE_INFINITY}) {
            assertThat(sync.lookup(GenericRowData.of(rejected))).isEmpty();
            assertThat(async.asyncLookup(GenericRowData.of(rejected)).join()).isEmpty();
        }
        assertThat(syncLookup.keys).isEmpty();
        assertThat(asyncLookup.keys).isEmpty();
        for (double accepted : new double[] {-0.0d, 0.0d, Double.NEGATIVE_INFINITY}) {
            sync.lookup(GenericRowData.of(accepted));
            async.asyncLookup(GenericRowData.of(accepted)).join();
        }
        assertThat(syncLookup.keys)
                .containsExactly(Key.of(-0.0d), Key.of(0.0d), Key.of(Double.NEGATIVE_INFINITY));
        assertThat(asyncLookup.keys).containsExactlyElementsOf(syncLookup.keys);
    }

    @Test
    void scanIndexDoesNotDisablePrimaryKeyLookupGating() {
        CallExpression regionIsEu =
                CallExpression.permanent(
                        BuiltInFunctionDefinitions.EQUALS,
                        List.of(
                                new FieldReferenceExpression("region", DataTypes.STRING(), 0, 0),
                                new ValueLiteralExpression("eu")),
                        DataTypes.BOOLEAN());
        SpannerFilterPushDown.RuntimeState filters =
                SpannerFilterPushDown.translate(SCHEMA, Collections.singletonList(regionIsEu), true)
                        .runtime();

        assertThat(filters.matchesPrimaryKey(Key.of("eu", 7L))).isTrue();
        assertThat(filters.matchesPrimaryKey(Key.of("us", 7L))).isFalse();
    }

    private static LookupRuntimeProvider provider(Configuration config, int[][] keys) {
        SpannerDynamicSource source =
                new SpannerDynamicSource(
                        SCHEMA, DatabaseDestination.of("p", "i", "d"), "people", PHYSICAL, config);
        return source.getLookupRuntimeProvider(context(keys));
    }

    private static Configuration config(String... values) {
        Configuration config = new Configuration();
        for (int i = 0; i < values.length; i += 2) {
            config.setString(values[i], values[i + 1]);
        }
        return config;
    }

    private static SpannerLookupConfig configOf(String... values) {
        return SpannerLookupConfig.from(config(values));
    }

    private static LookupContext context(int[][] keys) {
        return (LookupContext)
                Proxy.newProxyInstance(
                        LookupContext.class.getClassLoader(),
                        new Class<?>[] {LookupContext.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("getKeys")) {
                                return keys;
                            }
                            if (method.getName().equals("createTypeInformation")) {
                                return ScanRuntimeProviderContext.INSTANCE.createTypeInformation(
                                        (DataType) arguments[0]);
                            }
                            if (method.getName().equals("preferCustomShuffle")) {
                                return false;
                            }
                            throw new UnsupportedOperationException(method.toString());
                        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aCoarserTimestampKeyReadsItsBucketAndKeepsTheRowsCarryingTheProbe(boolean async)
            throws Exception {
        FakeLookup lookup = new FakeLookup(null);
        lookup.rangeRows.add(event(7L, "2026-08-11T01:02:03.123456789Z", 2L, "Ada"));
        lookup.rangeRows.add(event(7L, "2026-08-11T01:02:03.123999Z", 3L, "Bob"));
        lookup.rangeRows.add(event(7L, "2026-08-11T01:02:03.123Z", 2L, "Cy"));
        // The fake returns every row whatever the range, so these pin that the match compares the
        // truncated timestamp and the pinned prefix too, not only the parts after the range.
        lookup.rangeRows.add(event(7L, "2026-08-11T01:02:03.124Z", 2L, "Zed"));
        lookup.rangeRows.add(event(8L, "2026-08-11T01:02:03.123Z", 2L, "Other"));
        // A probe carrying digits beyond its own precision still names its bucket.
        RowData probe =
                GenericRowData.of(
                        7L,
                        TimestampData.fromInstant(Instant.parse("2026-08-11T01:02:03.1235Z")),
                        2L);

        Collection<RowData> rows = coarseLookup(lookup, async, probe);

        assertThat(lookup.keys).isEmpty();
        assertThat(lookup.ranges)
                .containsExactly(
                        KeySet.range(
                                KeyRange.closedOpen(
                                        Key.of(7L, timestamp("2026-08-11T01:02:03.123Z")),
                                        Key.of(7L, timestamp("2026-08-11T01:02:03.124Z")))));
        assertThat(rows)
                .extracting(row -> row.getString(0).toString())
                .containsExactly("Ada", "Cy");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aDescendingCoarserTimestampKeyReversesItsBucket(boolean async) throws Exception {
        FakeLookup lookup = new FakeLookup(null);
        lookup.descending = true;

        coarseLookup(
                lookup,
                async,
                GenericRowData.of(
                        7L,
                        TimestampData.fromInstant(Instant.parse("2026-08-11T01:02:03.123Z")),
                        2L));

        assertThat(lookup.ranges)
                .containsExactly(
                        KeySet.range(
                                KeyRange.openClosed(
                                        Key.of(7L, timestamp("2026-08-11T01:02:03.124Z")),
                                        Key.of(7L, timestamp("2026-08-11T01:02:03.123Z")))));
    }

    @Test
    void theLastBucketOfACoarserTimestampKeyRunsToTheEndOfItsPrefix() throws Exception {
        FakeLookup ascending = new FakeLookup(null);
        FakeLookup descending = new FakeLookup(null);
        descending.descending = true;
        RowData probe =
                GenericRowData.of(
                        7L,
                        TimestampData.fromInstant(Instant.parse("9999-12-31T23:59:59.999Z")),
                        2L);
        Key last = Key.of(7L, timestamp("9999-12-31T23:59:59.999Z"));

        coarseLookup(ascending, false, probe);
        coarseLookup(descending, false, probe);

        assertThat(ascending.ranges)
                .containsExactly(KeySet.range(KeyRange.closedClosed(last, Key.of(7L))));
        assertThat(descending.ranges)
                .containsExactly(KeySet.range(KeyRange.closedClosed(Key.of(7L), last)));
    }

    @Test
    void aTransientRangeReadFailureIsRetriedInBothModes() throws Exception {
        RuntimeException transientFailure =
                SpannerExceptionFactory.newSpannerException(ErrorCode.UNAVAILABLE, "try again");
        List<Struct> hit =
                Collections.singletonList(event(7L, "2026-08-11T01:02:03.123Z", 2L, "Ada"));
        RowData probe =
                GenericRowData.of(
                        7L,
                        TimestampData.fromInstant(Instant.parse("2026-08-11T01:02:03.123Z")),
                        2L);

        ScriptedLookup syncLookup = new ScriptedLookup().answer(transientFailure).answer(hit);
        SpannerRowDataLookupFunction sync =
                new SpannerRowDataLookupFunction(
                        coarseSchema(),
                        new int[] {3},
                        new int[] {0, 1, 2},
                        1,
                        syncLookup,
                        SpannerFilterPushDown.State.empty().runtime());
        sync.open(new FunctionContext(null));
        assertThat(sync.lookup(probe)).hasSize(1);
        assertThat(syncLookup.ranges).hasSize(2);

        ScriptedLookup asyncLookup = new ScriptedLookup().answer(transientFailure).answer(hit);
        SpannerRowDataAsyncLookupFunction async =
                new SpannerRowDataAsyncLookupFunction(
                        coarseSchema(),
                        new int[] {3},
                        new int[] {0, 1, 2},
                        1,
                        asyncLookup,
                        SpannerFilterPushDown.State.empty().runtime());
        async.open(new FunctionContext(null));
        assertThat(async.asyncLookup(probe).join()).hasSize(1);
        assertThat(asyncLookup.ranges).hasSize(2);
    }

    @Test
    void aLeadingCoarsePartRangesFromAnEmptyPrefixAndALaterOneIsMatched() throws Exception {
        SpannerTableSchemaConverter schema =
                SpannerTableSchemaConverter.of(
                        (RowType)
                                DataTypes.ROW(
                                                DataTypes.FIELD(
                                                        "seen_at",
                                                        DataTypes.TIMESTAMP_LTZ(3).notNull()),
                                                DataTypes.FIELD(
                                                        "until",
                                                        DataTypes.TIMESTAMP_LTZ(0).notNull()),
                                                DataTypes.FIELD("name", DataTypes.STRING()))
                                        .getLogicalType(),
                        new int[] {0, 1},
                        Dialect.GOOGLE_STANDARD_SQL,
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyMap());
        FakeLookup lookup = new FakeLookup(null);
        lookup.rangeRows.add(
                window("2026-08-11T01:02:03.123456Z", "2026-08-11T05:00:00.5Z", "Ada"));
        lookup.rangeRows.add(window("2026-08-11T01:02:03.123Z", "2026-08-11T05:00:01Z", "Bob"));
        SpannerRowDataLookupFunction function =
                new SpannerRowDataLookupFunction(
                        schema,
                        new int[] {2},
                        new int[] {0, 1},
                        0,
                        lookup,
                        SpannerFilterPushDown.State.empty().runtime());
        function.open(new FunctionContext(null));

        Collection<RowData> rows =
                function.lookup(
                        GenericRowData.of(
                                TimestampData.fromInstant(
                                        Instant.parse("2026-08-11T01:02:03.123Z")),
                                TimestampData.fromInstant(Instant.parse("2026-08-11T05:00:00Z"))));

        assertThat(lookup.ranges)
                .containsExactly(
                        KeySet.range(
                                KeyRange.closedOpen(
                                        Key.of(timestamp("2026-08-11T01:02:03.123Z")),
                                        Key.of(timestamp("2026-08-11T01:02:03.124Z")))));
        // The second coarse part is not ranged; its truncation is matched on the rows read.
        assertThat(rows).extracting(row -> row.getString(0).toString()).containsExactly("Ada");
    }

    private static Struct window(String seenAt, String until, String name) {
        return Struct.newBuilder()
                .set("seen_at")
                .to(Timestamp.parseTimestamp(seenAt))
                .set("until")
                .to(Timestamp.parseTimestamp(until))
                .set("name")
                .to(name)
                .build();
    }

    private static SpannerTableSchemaConverter coarseSchema() {
        return SpannerTableSchemaConverter.of(
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("tenant", DataTypes.BIGINT().notNull()),
                                        DataTypes.FIELD(
                                                "seen_at", DataTypes.TIMESTAMP_LTZ(3).notNull()),
                                        DataTypes.FIELD("seq", DataTypes.BIGINT().notNull()),
                                        DataTypes.FIELD("name", DataTypes.STRING()))
                                .getLogicalType(),
                new int[] {0, 1, 2},
                Dialect.GOOGLE_STANDARD_SQL,
                Collections.emptyList(),
                Collections.emptyMap(),
                Collections.emptyMap());
    }

    /** Looks up one probe on {@code (tenant, seen_at TIMESTAMP_LTZ(3), seq)}, projecting name. */
    private static Collection<RowData> coarseLookup(FakeLookup lookup, boolean async, RowData probe)
            throws Exception {
        SpannerTableSchemaConverter schema = coarseSchema();
        int[] projection = {3};
        int[] keyPositions = {0, 1, 2};
        if (async) {
            SpannerRowDataAsyncLookupFunction function =
                    new SpannerRowDataAsyncLookupFunction(
                            schema,
                            projection,
                            keyPositions,
                            0,
                            lookup,
                            SpannerFilterPushDown.State.empty().runtime());
            function.open(new FunctionContext(null));
            return function.asyncLookup(probe).get();
        }
        SpannerRowDataLookupFunction function =
                new SpannerRowDataLookupFunction(
                        schema,
                        projection,
                        keyPositions,
                        0,
                        lookup,
                        SpannerFilterPushDown.State.empty().runtime());
        function.open(new FunctionContext(null));
        return function.lookup(probe);
    }

    private static Struct event(long tenant, String seenAt, long seq, String name) {
        return Struct.newBuilder()
                .set("tenant")
                .to(tenant)
                .set("seen_at")
                .to(Timestamp.parseTimestamp(seenAt))
                .set("seq")
                .to(seq)
                .set("name")
                .to(name)
                .build();
    }

    private static Timestamp timestamp(String instant) {
        return Timestamp.parseTimestamp(instant);
    }

    private static final class FakeLookup implements SpannerRowLookup {
        private static final long serialVersionUID = 1L;
        private final List<Key> keys = new ArrayList<>();
        private final List<KeySet> ranges = new ArrayList<>();
        private final List<Struct> rangeRows = new ArrayList<>();
        @Nullable private Struct row;
        private boolean descending;
        private boolean closed;

        private FakeLookup(@Nullable Struct row) {
            this.row = row;
        }

        @Override
        public List<Struct> read(KeySet keys) {
            ranges.add(keys);
            return new ArrayList<>(rangeRows);
        }

        @Override
        public ApiFuture<List<Struct>> readAsync(KeySet keys) {
            ranges.add(keys);
            return ApiFutures.immediateFuture(new ArrayList<>(rangeRows));
        }

        @Override
        public boolean isKeyColumnDescending() {
            return descending;
        }

        @Override
        public void open(MetricGroup metricGroup) {}

        @Override
        public Struct read(Key key) {
            keys.add(key);
            return row;
        }

        @Override
        public ApiFuture<Struct> readAsync(Key key) {
            keys.add(key);
            return ApiFutures.immediateFuture(row);
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private static final class ScriptedLookup implements SpannerRowLookup {
        private static final long serialVersionUID = 1L;
        private final Deque<Object> answers = new ArrayDeque<>();
        private final List<Key> keys = new ArrayList<>();
        private final List<KeySet> ranges = new ArrayList<>();

        private ScriptedLookup answer(Object answer) {
            answers.add(answer);
            return this;
        }

        @Override
        public void open(MetricGroup metricGroup) {}

        @Override
        public Struct read(Key key) {
            keys.add(key);
            Object answer = answers.removeFirst();
            if (answer instanceof RuntimeException) {
                throw (RuntimeException) answer;
            }
            return (Struct) answer;
        }

        @Override
        public ApiFuture<Struct> readAsync(Key key) {
            keys.add(key);
            Object answer = answers.removeFirst();
            if (answer instanceof ApiFuture) {
                @SuppressWarnings("unchecked")
                ApiFuture<Struct> future = (ApiFuture<Struct>) answer;
                return future;
            }
            if (answer instanceof RuntimeException) {
                return ApiFutures.immediateFailedFuture((RuntimeException) answer);
            }
            return ApiFutures.immediateFuture((Struct) answer);
        }

        @Override
        @SuppressWarnings("unchecked")
        public List<Struct> read(KeySet keys) {
            ranges.add(keys);
            Object answer = answers.removeFirst();
            if (answer instanceof RuntimeException) {
                throw (RuntimeException) answer;
            }
            return (List<Struct>) answer;
        }

        @Override
        @SuppressWarnings("unchecked")
        public ApiFuture<List<Struct>> readAsync(KeySet keys) {
            ranges.add(keys);
            Object answer = answers.removeFirst();
            if (answer instanceof RuntimeException) {
                return ApiFutures.immediateFailedFuture((RuntimeException) answer);
            }
            return ApiFutures.immediateFuture((List<Struct>) answer);
        }

        @Override
        public boolean isKeyColumnDescending() {
            return false;
        }

        @Override
        public void close() {}
    }
}
