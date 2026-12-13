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

package io.github.flink.gcp.connector.pubsub.table;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.format.DecodingFormat;
import org.apache.flink.table.connector.format.EncodingFormat;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.DeserializationFormatFactory;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.factories.SerializationFormatFactory;

import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.table.OptionSetters;
import io.github.flink.gcp.connector.pubsub.PubSubTracing;
import io.github.flink.gcp.connector.pubsub.sink.TopicDestination;
import io.github.flink.gcp.connector.pubsub.source.PubSubSource;
import io.github.flink.gcp.connector.pubsub.source.SubscriptionDestination;
import io.github.flink.gcp.connector.pubsub.table.sink.PubSubDynamicSink;
import io.github.flink.gcp.connector.pubsub.table.sink.PublisherOptionsMapper;
import io.github.flink.gcp.connector.pubsub.table.sink.TopicCreateOptionsMapper;
import io.github.flink.gcp.connector.pubsub.table.source.PubSubDynamicSource;
import io.github.flink.gcp.connector.pubsub.table.source.PubSubWatermarkPushDownSource;
import io.github.flink.gcp.connector.pubsub.table.source.StartPositionMapper;
import io.github.flink.gcp.connector.pubsub.table.source.SubscriberOptionsMapper;
import io.github.flink.gcp.connector.pubsub.table.source.SubscriptionCreateOptionsMapper;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The {@code pubsub} table connector factory.
 *
 * <p>Only {@code project} and {@code format} are required. The destination of each direction —
 * {@code topic} for a sink, {@code subscription} for a source — is checked in the {@code create...}
 * method that needs it rather than declared required, because one factory serves both reading and
 * writing and a table used for only one of them must not be forced to configure the other.
 */
@Internal
public class PubSubDynamicTableFactory
        implements DynamicTableSinkFactory, DynamicTableSourceFactory {

    /** The value of {@code 'connector'} that selects this factory. */
    public static final String IDENTIFIER = "pubsub";

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return new HashSet<>(Arrays.asList(PubSubConnectorOptions.PROJECT, FactoryUtil.FORMAT));
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return new HashSet<>(
                Arrays.asList(
                        PubSubConnectorOptions.ENDPOINT,
                        PubSubConnectorOptions.EMULATOR_ENDPOINT,
                        PubSubConnectorOptions.SERVICE_ACCOUNT_KEY_FILE,
                        PubSubConnectorOptions.OPENTELEMETRY_TRACING_ENABLED,
                        PubSubConnectorOptions.SUBSCRIPTION,
                        PubSubConnectorOptions.SCAN_ORDERING_MODE,
                        PubSubConnectorOptions.SCAN_DESERIALIZATION_FAILURE_POLICY,
                        PubSubConnectorOptions.SCAN_FLOW_CONTROL_MAX_OUTSTANDING_ELEMENT_COUNT,
                        PubSubConnectorOptions.SCAN_FLOW_CONTROL_MAX_OUTSTANDING_REQUEST_BYTES,
                        PubSubConnectorOptions.SCAN_SUBSCRIBER_BUFFER_MAX_MESSAGES,
                        PubSubConnectorOptions.SCAN_SUBSCRIBER_BUFFER_MAX_BYTES,
                        PubSubConnectorOptions.SCAN_PAUSED_SPLIT_BUFFER_MAX_MESSAGES,
                        PubSubConnectorOptions.SCAN_PAUSED_SPLIT_BUFFER_MAX_BYTES,
                        PubSubConnectorOptions.SCAN_PARALLEL_PULL_COUNT,
                        PubSubConnectorOptions.SCAN_ACK_MAX_EXTENSION_PERIOD,
                        PubSubConnectorOptions.SCAN_ACK_MIN_DURATION_PER_EXTENSION,
                        PubSubConnectorOptions.SCAN_ACK_MAX_DURATION_PER_EXTENSION,
                        PubSubConnectorOptions.SCAN_ACK_AWAIT_CONFIRMATION,
                        PubSubConnectorOptions.SCAN_SHUTDOWN_TIMEOUT,
                        PubSubConnectorOptions.SCAN_MAX_RECORDS_PER_FETCH,
                        PubSubConnectorOptions.SCAN_FIRST_CHECKPOINT_TIMEOUT,
                        PubSubConnectorOptions.SCAN_RESTORE_DEDUPLICATION_ENABLED,
                        PubSubConnectorOptions.SCAN_RESTORE_DEDUPLICATION_TTL,
                        PubSubConnectorOptions.SCAN_RESTORE_DEDUPLICATION_MAX_BATCHES_IN_FLIGHT,
                        PubSubConnectorOptions.SCAN_WATERMARK_PUSH_DOWN_ENABLED,
                        PubSubConnectorOptions.SCAN_STARTUP_MODE,
                        PubSubConnectorOptions.SCAN_STARTUP_TIMESTAMP_MILLIS,
                        PubSubConnectorOptions.SCAN_AUTO_CREATE_TOPICS,
                        PubSubConnectorOptions.SCAN_AUTO_CREATE_ACK_DEADLINE,
                        PubSubConnectorOptions.SCAN_AUTO_CREATE_MESSAGE_ORDERING_ENABLED,
                        PubSubConnectorOptions.SCAN_AUTO_CREATE_MESSAGE_RETENTION,
                        PubSubConnectorOptions.SCAN_AUTO_CREATE_RETAIN_ACKED_MESSAGES,
                        PubSubConnectorOptions.SCAN_AUTO_CREATE_EXPIRATION_TTL,
                        PubSubConnectorOptions.SCAN_AUTO_CREATE_NEVER_EXPIRE,
                        PubSubConnectorOptions.SCAN_AUTO_CREATE_DEAD_LETTER_TOPIC,
                        PubSubConnectorOptions.SCAN_AUTO_CREATE_DEAD_LETTER_MAX_DELIVERY_ATTEMPTS,
                        PubSubConnectorOptions.SCAN_AUTO_CREATE_FILTER,
                        FactoryUtil.SOURCE_PARALLELISM,
                        PubSubConnectorOptions.TOPIC,
                        PubSubConnectorOptions.SINK_CREATE_DISPOSITION,
                        PubSubConnectorOptions.SINK_AUTO_CREATE_MESSAGE_RETENTION,
                        PubSubConnectorOptions.SINK_AUTO_CREATE_KMS_KEY_NAME,
                        PubSubConnectorOptions.SINK_AUTO_CREATE_STORAGE_POLICY_ALLOWED_REGIONS,
                        PubSubConnectorOptions.SINK_AUTO_CREATE_STORAGE_POLICY_ENFORCE_IN_TRANSIT,
                        PubSubConnectorOptions.SINK_BATCHING_ELEMENT_COUNT_THRESHOLD,
                        PubSubConnectorOptions.SINK_BATCHING_REQUEST_BYTE_THRESHOLD,
                        PubSubConnectorOptions.SINK_BATCHING_DELAY_THRESHOLD,
                        PubSubConnectorOptions.SINK_COMPRESSION_ENABLED,
                        PubSubConnectorOptions.SINK_COMPRESSION_BYTES_THRESHOLD,
                        PubSubConnectorOptions.SINK_RETRY_TOTAL_TIMEOUT,
                        PubSubConnectorOptions.SINK_RETRY_INITIAL_DELAY,
                        PubSubConnectorOptions.SINK_RETRY_DELAY_MULTIPLIER,
                        PubSubConnectorOptions.SINK_RETRY_MAX_DELAY,
                        PubSubConnectorOptions.SINK_RETRY_INITIAL_RPC_TIMEOUT,
                        PubSubConnectorOptions.SINK_RETRY_RPC_TIMEOUT_MULTIPLIER,
                        PubSubConnectorOptions.SINK_RETRY_MAX_RPC_TIMEOUT,
                        PubSubConnectorOptions.SINK_RETRY_MAX_ATTEMPTS,
                        PubSubConnectorOptions.SINK_MESSAGE_ORDERING_ENABLED,
                        PubSubConnectorOptions.SINK_IN_FLIGHT_MAX_MESSAGES,
                        PubSubConnectorOptions.SINK_IN_FLIGHT_MAX_BYTES,
                        PubSubConnectorOptions.SINK_MAX_CONSECUTIVE_REJECTIONS,
                        PubSubConnectorOptions.SINK_RECOVERY_INITIAL_BACKOFF,
                        PubSubConnectorOptions.SINK_RECOVERY_MAX_BACKOFF,
                        PubSubConnectorOptions.SINK_RECOVERY_MAX_ATTEMPTS,
                        PubSubConnectorOptions.SINK_PUBLISH_PROGRESS_TIMEOUT,
                        PubSubConnectorOptions.SINK_SHUTDOWN_TIMEOUT,
                        PubSubConnectorOptions.SINK_MAX_ACTIVE_PUBLISHERS,
                        PubSubConnectorOptions.SINK_DESTINATION_IDLE_TIMEOUT,
                        PubSubConnectorOptions.SINK_METRICS_PER_DESTINATION,
                        FactoryUtil.SINK_PARALLELISM));
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        EncodingFormat<SerializationSchema<RowData>> encodingFormat =
                helper.discoverEncodingFormat(SerializationFormatFactory.class, FactoryUtil.FORMAT);
        helper.validate();

        ReadableConfig config = helper.getOptions();
        validateCredentialsMode(config);
        boolean openTelemetryTracing = openTelemetryTracing(config);
        String topic =
                config.getOptional(PubSubConnectorOptions.TOPIC)
                        .orElseThrow(
                                () ->
                                        new ValidationException(
                                                String.format(
                                                        "Option '%s' is required to write to a"
                                                                + " '%s' table.",
                                                        PubSubConnectorOptions.TOPIC.key(),
                                                        IDENTIFIER)));
        // After the check that refuses an option outright; see validateEndpoints.
        validateEndpoints(config);
        return new PubSubDynamicSink(
                context.getObjectIdentifier().asSummaryString(),
                context.getPhysicalRowDataType(),
                encodingFormat,
                TopicDestination.of(config.get(PubSubConnectorOptions.PROJECT), topic),
                config.getOptional(PubSubConnectorOptions.SINK_CREATE_DISPOSITION).orElse(null),
                TopicCreateOptionsMapper.map(config),
                PublisherOptionsMapper.map(config),
                config.getOptional(PubSubConnectorOptions.SERVICE_ACCOUNT_KEY_FILE).orElse(null),
                config.getOptional(PubSubConnectorOptions.ENDPOINT).orElse(null),
                config.getOptional(PubSubConnectorOptions.EMULATOR_ENDPOINT).orElse(null),
                openTelemetryTracing,
                config.getOptional(FactoryUtil.SINK_PARALLELISM).orElse(null));
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        validateAutoCreateTopicsSyntax(context);
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        DecodingFormat<DeserializationSchema<RowData>> decodingFormat =
                helper.discoverDecodingFormat(
                        DeserializationFormatFactory.class, FactoryUtil.FORMAT);
        helper.validate();

        ReadableConfig config = helper.getOptions();
        validateCredentialsMode(config);
        boolean openTelemetryTracing = openTelemetryTracing(config);
        List<String> subscriptionNames =
                config.getOptional(PubSubConnectorOptions.SUBSCRIPTION)
                        .orElseThrow(
                                () ->
                                        new ValidationException(
                                                String.format(
                                                        "Option '%s' is required to read from a"
                                                                + " '%s' table.",
                                                        PubSubConnectorOptions.SUBSCRIPTION.key(),
                                                        IDENTIFIER)));
        // After the check that refuses an option outright; see validateEndpoints.
        validateEndpoints(config);
        String project = config.get(PubSubConnectorOptions.PROJECT);
        List<SubscriptionDestination> subscriptions = new ArrayList<>(subscriptionNames.size());
        for (String name : subscriptionNames) {
            subscriptions.add(SubscriptionDestination.of(project, name));
        }
        boolean restoreDeduplication =
                config.getOptional(PubSubConnectorOptions.SCAN_RESTORE_DEDUPLICATION_ENABLED)
                        .orElse(false);
        Duration restoreDeduplicationTtl = restoreDeduplicationTtl(config, restoreDeduplication);
        Integer restoreDeduplicationMaxBatchesInFlight =
                restoreDeduplicationMaxBatchesInFlight(config, restoreDeduplication);
        PubSubDynamicSource source =
                new PubSubDynamicSource(
                        context.getObjectIdentifier().asSummaryString(),
                        context.getPhysicalRowDataType(),
                        decodingFormat,
                        subscriptions,
                        SubscriptionCreateOptionsMapper.map(config),
                        StartPositionMapper.map(config),
                        config.getOptional(PubSubConnectorOptions.SCAN_ORDERING_MODE).orElse(null),
                        config.getOptional(
                                        PubSubConnectorOptions.SCAN_DESERIALIZATION_FAILURE_POLICY)
                                .orElse(null),
                        SubscriberOptionsMapper.map(config),
                        restoreDeduplication,
                        restoreDeduplicationTtl,
                        restoreDeduplicationMaxBatchesInFlight,
                        config.getOptional(PubSubConnectorOptions.SERVICE_ACCOUNT_KEY_FILE)
                                .orElse(null),
                        config.getOptional(PubSubConnectorOptions.ENDPOINT).orElse(null),
                        config.getOptional(PubSubConnectorOptions.EMULATOR_ENDPOINT).orElse(null),
                        openTelemetryTracing,
                        config.getOptional(FactoryUtil.SOURCE_PARALLELISM).orElse(null));
        // A separate class rather than a flag: the planner pushes a watermark into any source
        // implementing the ability, and pushing one has costs a table must opt into (#1837).
        return config.getOptional(PubSubConnectorOptions.SCAN_WATERMARK_PUSH_DOWN_ENABLED)
                        .orElse(false)
                ? PubSubWatermarkPushDownSource.of(source, config, context.getConfiguration())
                : source;
    }

    /**
     * Reads the restore-deduplication time-to-live, applying the builder's own bound under the
     * option key, and restates in DDL keys the builder's cross-field rejection of a time-to-live
     * without deduplication (ADR-0133 leaves cross-field checks to the table layer).
     */
    @Nullable
    private static Duration restoreDeduplicationTtl(
            ReadableConfig config, boolean restoreDeduplication) {
        Duration ttl =
                config.getOptional(PubSubConnectorOptions.SCAN_RESTORE_DEDUPLICATION_TTL)
                        .orElse(null);
        if (ttl == null) {
            return null;
        }
        if (!restoreDeduplication) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' is set but '%s' is not 'true'. Enable restore"
                                    + " deduplication, or remove the time-to-live.",
                            PubSubConnectorOptions.SCAN_RESTORE_DEDUPLICATION_TTL.key(),
                            PubSubConnectorOptions.SCAN_RESTORE_DEDUPLICATION_ENABLED.key()));
        }
        OptionSetters.accept(
                PubSubConnectorOptions.SCAN_RESTORE_DEDUPLICATION_TTL.key(),
                ttl,
                PubSubSource.<RowData>builder()::restoreDeduplicationTtl);
        return ttl;
    }

    /**
     * Reads the restore-deduplication forwarding window, applying the builder's own bound under the
     * option key, and restates in DDL keys the builder's cross-field rejection of a window without
     * deduplication.
     */
    @Nullable
    private static Integer restoreDeduplicationMaxBatchesInFlight(
            ReadableConfig config, boolean restoreDeduplication) {
        Integer window =
                config.getOptional(
                                PubSubConnectorOptions
                                        .SCAN_RESTORE_DEDUPLICATION_MAX_BATCHES_IN_FLIGHT)
                        .orElse(null);
        if (window == null) {
            return null;
        }
        if (!restoreDeduplication) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' is set but '%s' is not 'true'. Enable restore"
                                    + " deduplication, or remove the setting.",
                            PubSubConnectorOptions.SCAN_RESTORE_DEDUPLICATION_MAX_BATCHES_IN_FLIGHT
                                    .key(),
                            PubSubConnectorOptions.SCAN_RESTORE_DEDUPLICATION_ENABLED.key()));
        }
        OptionSetters.accept(
                PubSubConnectorOptions.SCAN_RESTORE_DEDUPLICATION_MAX_BATCHES_IN_FLIGHT.key(),
                window,
                PubSubSource.<RowData>builder()::restoreDeduplicationMaxBatchesInFlight);
        return window;
    }

    private static void validateAutoCreateTopicsSyntax(Context context) {
        String option = PubSubConnectorOptions.SCAN_AUTO_CREATE_TOPICS.key();
        Map<String, String> rawOptions = context.getCatalogTable().getOptions();
        boolean hasPackedMap = rawOptions.containsKey(option);
        boolean hasPrefixedEntry =
                rawOptions.keySet().stream().anyMatch(key -> key.startsWith(option + "."));
        if (hasPackedMap && hasPrefixedEntry) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' must use either the packed map syntax or prefixed map"
                                    + " entries, not both.",
                            option));
        }
    }

    private static void validateCredentialsMode(ReadableConfig config) {
        config.getOptional(PubSubConnectorOptions.SERVICE_ACCOUNT_KEY_FILE)
                .ifPresent(
                        path -> {
                            if (path.isBlank()) {
                                throw new ValidationException(
                                        String.format(
                                                "Option '%s' must not be blank.",
                                                PubSubConnectorOptions.SERVICE_ACCOUNT_KEY_FILE
                                                        .key()));
                            }
                        });
        if (config.getOptional(PubSubConnectorOptions.SERVICE_ACCOUNT_KEY_FILE).isPresent()
                && config.getOptional(PubSubConnectorOptions.EMULATOR_ENDPOINT).isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Options '%s' and '%s' cannot be combined: an emulator uses a"
                                    + " plaintext channel with no credentials. Remove one of the"
                                    + " two options.",
                            PubSubConnectorOptions.SERVICE_ACCOUNT_KEY_FILE.key(),
                            PubSubConnectorOptions.EMULATOR_ENDPOINT.key()));
        }
        if (config.getOptional(PubSubConnectorOptions.ENDPOINT).isPresent()
                && config.getOptional(PubSubConnectorOptions.EMULATOR_ENDPOINT).isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Options '%s' and '%s' cannot be combined: the first reaches the"
                                    + " service over TLS with credentials, the second an emulator"
                                    + " over plaintext without them. Remove one of the two"
                                    + " options.",
                            PubSubConnectorOptions.ENDPOINT.key(),
                            PubSubConnectorOptions.EMULATOR_ENDPOINT.key()));
        }
    }

    /**
     * Reads whether the client library's OpenTelemetry tracing is on, refusing it in the SQL
     * connector jar, where nothing outside the jar can supply the instance the client would record
     * into (ADR-0214). The builders refuse it too, but under their method's name, and only at
     * plan-to-runtime translation.
     */
    private static boolean openTelemetryTracing(ReadableConfig config) {
        boolean enabled =
                config.getOptional(PubSubConnectorOptions.OPENTELEMETRY_TRACING_ENABLED)
                        .orElse(false);
        String refusal =
                PubSubTracing.TRACING.optionRefusal(
                        enabled, PubSubConnectorOptions.OPENTELEMETRY_TRACING_ENABLED);
        if (refusal != null) {
            throw new ValidationException(refusal);
        }
        return enabled;
    }

    /**
     * Checks the production and the emulator endpoint's grammar, each under its option key rather
     * than the builder setter a SQL caller never wrote (issue #1019, {@code docs/adr/0127}, {@code
     * docs/adr/0213}).
     *
     * <p>Each value also reaches its parse through {@code PubSubSinkBuilder} or {@code
     * PubSubSourceBuilder} during plan-to-runtime translation, where the failure would name the
     * setter. Those setters keep their parse: it is the check a DataStream caller meets, where that
     * name is the right one.
     *
     * <p>Call it after every check that refuses an option outright, never before one: a DDL told to
     * remove {@code emulator-endpoint} beside {@code service-account-key-file} or {@code endpoint}
     * is not helped by an answer about either value's shape. It also follows the {@code topic} and
     * {@code subscription} requirements, so a table that has not said where it points hears that
     * first. The option mappers below run later and carry refusals of their own, so a DDL that
     * trips one of those and carries a malformed endpoint reads this message first.
     *
     * <p>The rejection is left as the {@code IllegalArgumentException} the parse throws, which
     * {@code FactoryUtil} wraps, matching {@code TopicDestination.of} rather than the {@code
     * ValidationException} the option checks in this class raise directly.
     */
    private static void validateEndpoints(ReadableConfig config) {
        config.getOptional(PubSubConnectorOptions.ENDPOINT)
                .ifPresent(
                        value ->
                                ServiceEndpoint.parse(
                                        value, PubSubConnectorOptions.ENDPOINT.key()));
        config.getOptional(PubSubConnectorOptions.EMULATOR_ENDPOINT)
                .ifPresent(
                        value ->
                                EmulatorEndpoint.parse(
                                        value, PubSubConnectorOptions.EMULATOR_ENDPOINT.key()));
    }
}
