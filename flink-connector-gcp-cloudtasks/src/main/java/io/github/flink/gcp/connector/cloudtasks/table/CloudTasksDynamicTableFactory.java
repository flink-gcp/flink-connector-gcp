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

package io.github.flink.gcp.connector.cloudtasks.table;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.connector.format.EncodingFormat;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.factories.SerializationFormatFactory;

import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.cloudtasks.CloudTasksTracing;
import io.github.flink.gcp.connector.cloudtasks.sink.QueueDestination;
import io.github.flink.gcp.connector.cloudtasks.table.sink.AppEngineTargetSpec;
import io.github.flink.gcp.connector.cloudtasks.table.sink.CloudTasksDynamicSink;
import io.github.flink.gcp.connector.cloudtasks.table.sink.HttpTargetSpec;
import io.github.flink.gcp.connector.cloudtasks.table.sink.TargetSpec;
import io.github.flink.gcp.connector.cloudtasks.table.sink.TaskRetryConfigMapper;
import io.github.flink.gcp.connector.cloudtasks.table.sink.WriterOptionsMapper;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/** Factory for the sink-only {@code cloud-tasks} table connector. */
@Internal
public class CloudTasksDynamicTableFactory implements DynamicTableSinkFactory {

    /** The value of {@code connector} that selects this factory. */
    public static final String IDENTIFIER = "cloud-tasks";

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return new HashSet<>(
                Arrays.asList(
                        CloudTasksConnectorOptions.PROJECT,
                        CloudTasksConnectorOptions.LOCATION,
                        CloudTasksConnectorOptions.QUEUE,
                        FactoryUtil.FORMAT));
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return new HashSet<>(
                Arrays.asList(
                        CloudTasksConnectorOptions.SINK_DELIVERY_GUARANTEE,
                        CloudTasksConnectorOptions.SINK_STAGED_NAME_RETENTION,
                        CloudTasksConnectorOptions.SINK_STAGED_CLOCK_SKEW_ALLOWANCE,
                        CloudTasksConnectorOptions.SINK_STAGED_REQUEST_TIMEOUT,
                        CloudTasksConnectorOptions.SINK_STAGED_MAX_TASKS,
                        CloudTasksConnectorOptions.SINK_STAGED_MAX_BYTES,
                        CloudTasksConnectorOptions.SINK_STAGED_VERIFY_QUEUE_RETENTION,
                        CloudTasksConnectorOptions.SINK_STAGED_EXPIRED_ENVELOPE_POLICY,
                        CloudTasksConnectorOptions.HTTP_URL,
                        CloudTasksConnectorOptions.TARGET_TYPE,
                        CloudTasksConnectorOptions.HTTP_METHOD,
                        CloudTasksConnectorOptions.HTTP_HEADERS,
                        CloudTasksConnectorOptions.HTTP_OIDC_SERVICE_ACCOUNT_EMAIL,
                        CloudTasksConnectorOptions.HTTP_OIDC_AUDIENCE,
                        CloudTasksConnectorOptions.HTTP_OAUTH_SERVICE_ACCOUNT_EMAIL,
                        CloudTasksConnectorOptions.HTTP_OAUTH_SCOPE,
                        CloudTasksConnectorOptions.APP_ENGINE_RELATIVE_URI,
                        CloudTasksConnectorOptions.APP_ENGINE_METHOD,
                        CloudTasksConnectorOptions.APP_ENGINE_HEADERS,
                        CloudTasksConnectorOptions.APP_ENGINE_SERVICE,
                        CloudTasksConnectorOptions.APP_ENGINE_VERSION,
                        CloudTasksConnectorOptions.APP_ENGINE_INSTANCE,
                        CloudTasksConnectorOptions.TASK_RETRY_MAX_ATTEMPTS,
                        CloudTasksConnectorOptions.TASK_RETRY_MAX_RETRY_DURATION,
                        CloudTasksConnectorOptions.TASK_RETRY_MIN_BACKOFF,
                        CloudTasksConnectorOptions.TASK_RETRY_MAX_BACKOFF,
                        CloudTasksConnectorOptions.TASK_RETRY_MAX_DOUBLINGS,
                        CloudTasksConnectorOptions.SERVICE_ACCOUNT_KEY_FILE,
                        CloudTasksConnectorOptions.ENDPOINT,
                        CloudTasksConnectorOptions.EMULATOR_ENDPOINT,
                        CloudTasksConnectorOptions.CLIENT_METRICS_EXPORT_TO_FLINK,
                        CloudTasksConnectorOptions.OPENTELEMETRY_TRACING_ENABLED,
                        CloudTasksConnectorOptions.SINK_IN_FLIGHT_MAX_TASKS,
                        CloudTasksConnectorOptions.SINK_CHANNEL_POOL_SIZE,
                        CloudTasksConnectorOptions.SINK_RECOVERY_INITIAL_BACKOFF,
                        CloudTasksConnectorOptions.SINK_RECOVERY_MAX_BACKOFF,
                        CloudTasksConnectorOptions.SINK_RECOVERY_MAX_ATTEMPTS,
                        CloudTasksConnectorOptions.SINK_RECOVERY_NOT_FOUND_INITIAL_BACKOFF,
                        CloudTasksConnectorOptions.SINK_RECOVERY_NOT_FOUND_MAX_BACKOFF,
                        CloudTasksConnectorOptions.SINK_RECOVERY_NOT_FOUND_MAX_ATTEMPTS,
                        CloudTasksConnectorOptions.SINK_METRICS_PER_DESTINATION,
                        FactoryUtil.SINK_PARALLELISM));
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        validateHeadersSyntax(context, CloudTasksConnectorOptions.HTTP_HEADERS);
        validateHeadersSyntax(context, CloudTasksConnectorOptions.APP_ENGINE_HEADERS);
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        EncodingFormat<SerializationSchema<RowData>> format =
                helper.discoverEncodingFormat(SerializationFormatFactory.class, FactoryUtil.FORMAT);
        helper.validate();

        String contentType = null;
        if (format instanceof HttpContentTypeEncodingFormat) {
            HttpContentTypeEncodingFormat httpFormat = (HttpContentTypeEncodingFormat) format;
            httpFormat.validatePhysicalDataType(context.getPhysicalRowDataType());
            contentType = httpFormat.getContentType();
        }

        ReadableConfig config = helper.getOptions();
        validateCredentials(config);
        validateTransport(config);
        CloudTasksTargetType targetType = config.get(CloudTasksConnectorOptions.TARGET_TYPE);
        validateTargetFamily(context, targetType);
        boolean openTelemetryTracing = openTelemetryTracing(config);
        // After the checks that refuse an option outright; see validateEndpoints.
        validateEndpoints(config);
        TargetSpec target =
                targetType == CloudTasksTargetType.HTTP
                        ? HttpTargetSpec.from(config, contentType)
                        : AppEngineTargetSpec.from(config, contentType);
        return new CloudTasksDynamicSink(
                context.getObjectIdentifier().asSummaryString(),
                context.getPhysicalRowDataType(),
                format,
                QueueDestination.of(
                        config.get(CloudTasksConnectorOptions.PROJECT),
                        config.get(CloudTasksConnectorOptions.LOCATION),
                        config.get(CloudTasksConnectorOptions.QUEUE)),
                target,
                TaskRetryConfigMapper.map(config),
                hasNotNullAddressMetadata(context, targetType),
                WriterOptionsMapper.map(config),
                WriterOptionsMapper.deliveryGuarantee(config),
                WriterOptionsMapper.mapStaged(config),
                config.getOptional(CloudTasksConnectorOptions.SERVICE_ACCOUNT_KEY_FILE)
                        .orElse(null),
                config.getOptional(CloudTasksConnectorOptions.ENDPOINT).orElse(null),
                config.getOptional(CloudTasksConnectorOptions.EMULATOR_ENDPOINT).orElse(null),
                config.getOptional(CloudTasksConnectorOptions.CLIENT_METRICS_EXPORT_TO_FLINK)
                        .orElse(null),
                openTelemetryTracing,
                config.getOptional(FactoryUtil.SINK_PARALLELISM).orElse(null));
    }

    /**
     * Reads whether the client library's OpenTelemetry tracing is on, refusing it in the SQL
     * connector jar, where nothing outside the jar can supply the instance the client would record
     * into (ADR-0214). The builder refuses it too, but under its method's name, and only at
     * plan-to-runtime translation.
     */
    private static boolean openTelemetryTracing(ReadableConfig config) {
        boolean enabled =
                config.getOptional(CloudTasksConnectorOptions.OPENTELEMETRY_TRACING_ENABLED)
                        .orElse(false);
        String refusal =
                CloudTasksTracing.TRACING.optionRefusal(
                        enabled, CloudTasksConnectorOptions.OPENTELEMETRY_TRACING_ENABLED);
        if (refusal != null) {
            throw new ValidationException(refusal);
        }
        return enabled;
    }

    private static boolean hasNotNullAddressMetadata(
            Context context, CloudTasksTargetType targetType) {
        String addressKey = targetType.addressMetadataKey();
        for (Column column : context.getCatalogTable().getResolvedSchema().getColumns()) {
            if (column instanceof Column.MetadataColumn) {
                Column.MetadataColumn metadata = (Column.MetadataColumn) column;
                String key = metadata.getMetadataKey().orElse(metadata.getName());
                if (addressKey.equals(key)
                        && !metadata.isVirtual()
                        && !metadata.getDataType().getLogicalType().isNullable()) {
                    return true;
                }
            }
        }
        return false;
    }

    private static void validateCredentials(ReadableConfig config) {
        String keyFile =
                config.getOptional(CloudTasksConnectorOptions.SERVICE_ACCOUNT_KEY_FILE)
                        .orElse(null);
        if (keyFile != null && keyFile.isBlank()) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' must not be blank.",
                            CloudTasksConnectorOptions.SERVICE_ACCOUNT_KEY_FILE.key()));
        }
        if (keyFile != null
                && config.getOptional(CloudTasksConnectorOptions.EMULATOR_ENDPOINT).isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Options '%s' and '%s' cannot be combined: an emulator uses a"
                                    + " plaintext channel with no credentials.",
                            CloudTasksConnectorOptions.SERVICE_ACCOUNT_KEY_FILE.key(),
                            CloudTasksConnectorOptions.EMULATOR_ENDPOINT.key()));
        }
        if (config.getOptional(CloudTasksConnectorOptions.ENDPOINT).isPresent()
                && config.getOptional(CloudTasksConnectorOptions.EMULATOR_ENDPOINT).isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Options '%s' and '%s' cannot be combined: the first reaches the"
                                    + " service over TLS with credentials, the second an emulator"
                                    + " over plaintext without them. Remove one of the two"
                                    + " options.",
                            CloudTasksConnectorOptions.ENDPOINT.key(),
                            CloudTasksConnectorOptions.EMULATOR_ENDPOINT.key()));
        }
    }

    private static void validateTransport(ReadableConfig config) {
        if (config.getOptional(CloudTasksConnectorOptions.SINK_CHANNEL_POOL_SIZE).isPresent()
                && config.getOptional(CloudTasksConnectorOptions.EMULATOR_ENDPOINT).isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Options '%s' and '%s' cannot be combined: an emulator always uses one"
                                    + " plaintext channel, so the pool would be silently ignored.",
                            CloudTasksConnectorOptions.SINK_CHANNEL_POOL_SIZE.key(),
                            CloudTasksConnectorOptions.EMULATOR_ENDPOINT.key()));
        }
    }

    /**
     * Checks the production and the emulator endpoint's grammar, each under its option key rather
     * than the builder setter a SQL caller never wrote (issue #1019, {@code docs/adr/0127}, {@code
     * docs/adr/0213}).
     *
     * <p>Each value also reaches its parse through {@code CloudTasksSinkBuilder} during
     * plan-to-runtime translation, where the failure would name the setter. Those setters keep
     * their parse: it is the check a DataStream caller meets, where that name is the right one.
     *
     * <p>Call it after every check that refuses an option outright, never before one: a DDL told to
     * remove {@code emulator-endpoint} beside {@code service-account-key-file}, {@code endpoint} or
     * {@code sink.channel-pool-size}, to remove a key of the other target family, or to remove
     * {@code opentelemetry-tracing.enabled} from a table the SQL connector jar plans, is not helped
     * by an answer about either value's shape. {@code HttpTargetSpec.from} and {@code
     * AppEngineTargetSpec.from} run later and refuse options too, so a DDL that trips one of those
     * and carries a malformed endpoint reads this message first.
     *
     * <p>The rejection is left as the {@code IllegalArgumentException} the parse throws, which
     * {@code FactoryUtil} wraps, rather than the {@code ValidationException} the option checks in
     * this class raise directly.
     */
    private static void validateEndpoints(ReadableConfig config) {
        config.getOptional(CloudTasksConnectorOptions.ENDPOINT)
                .ifPresent(
                        value ->
                                ServiceEndpoint.parse(
                                        value, CloudTasksConnectorOptions.ENDPOINT.key()));
        config.getOptional(CloudTasksConnectorOptions.EMULATOR_ENDPOINT)
                .ifPresent(
                        value ->
                                EmulatorEndpoint.parse(
                                        value, CloudTasksConnectorOptions.EMULATOR_ENDPOINT.key()));
    }

    private static void validateHeadersSyntax(
            Context context, ConfigOption<Map<String, String>> headersOption) {
        String option = headersOption.key();
        Map<String, String> raw = context.getCatalogTable().getOptions();
        boolean packed = raw.containsKey(option);
        boolean prefixed = raw.keySet().stream().anyMatch(key -> key.startsWith(option + "."));
        if (packed && prefixed) {
            throw new ValidationException(
                    String.format(
                            "Option '%s' must use either packed map syntax or prefixed entries,"
                                    + " not both.",
                            option));
        }
    }

    private static void validateTargetFamily(Context context, CloudTasksTargetType targetType) {
        String rejectedPrefix = targetType.rejectedOptionPrefix();
        for (String key : context.getCatalogTable().getOptions().keySet()) {
            if (key.startsWith(rejectedPrefix)) {
                throw new ValidationException(
                        String.format(
                                "Option '%s' does not belong to target.type '%s'.",
                                key, targetType));
            }
        }
    }
}
