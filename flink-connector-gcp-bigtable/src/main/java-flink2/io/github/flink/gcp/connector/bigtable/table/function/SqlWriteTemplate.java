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

package io.github.flink.gcp.connector.bigtable.table.function;

import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.types.Row;

import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.options.ResourceNames;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.table.OptionSetters;
import io.github.flink.gcp.connector.bigtable.BigtableDataClients;
import io.github.flink.gcp.connector.bigtable.BigtableTracing;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.sink.conditional.ConditionalMutation;
import io.github.flink.gcp.connector.bigtable.sink.conditional.ConditionalRequest;
import io.github.flink.gcp.connector.bigtable.sink.conditional.ConditionalRequests;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.ReadModifyWriteRequest;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.ReadModifyWriteRequests;
import io.github.flink.gcp.connector.bigtable.sink.readmodifywrite.ReadModifyWriteRule;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.BigtableRequestOptions;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.BigtableRow;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.RowOperation;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.writer.RowRequest;
import io.github.flink.gcp.connector.bigtable.table.CellValueCodec;

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Serializable plan state; no runtime client, credentials or session configuration is retained. */
@Internal
final class SqlWriteTemplate implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final int MAX_OPERATIONS = 100_000;
    final String name;
    final TableDestination destination;
    final String appProfileId;
    final String authorizedViewId;
    final String keyFile;
    final ClientEndpoint endpoint;
    final BigtableRequestOptions options;
    final boolean exportClientMetricsToFlink;
    final boolean exportClientMetricsToCloudMonitoring;
    final boolean openTelemetryTracing;
    private final CellValueCodec.FieldEncoder keyEncoder;
    private final SqlFilterTemplate predicate;
    private final List<SqlMutationTemplate> then;
    private final List<SqlMutationTemplate> otherwise;
    private final List<SqlRuleTemplate> rules;
    private final Map<SqlRuleTemplate.Cell, Boolean> finalIncrements;

    private SqlWriteTemplate(
            String name,
            TableDestination destination,
            String appProfileId,
            String authorizedViewId,
            String keyFile,
            ClientEndpoint endpoint,
            BigtableRequestOptions options,
            boolean exportClientMetricsToFlink,
            boolean exportClientMetricsToCloudMonitoring,
            boolean openTelemetryTracing,
            CellValueCodec.FieldEncoder keyEncoder,
            SqlFilterTemplate predicate,
            List<SqlMutationTemplate> then,
            List<SqlMutationTemplate> otherwise,
            List<SqlRuleTemplate> rules) {
        this.name = name;
        this.destination = destination;
        this.appProfileId = appProfileId;
        this.authorizedViewId = authorizedViewId;
        this.keyFile = keyFile;
        this.endpoint = endpoint;
        this.options = options;
        this.exportClientMetricsToFlink = exportClientMetricsToFlink;
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
        this.openTelemetryTracing = openTelemetryTracing;
        this.keyEncoder = keyEncoder;
        this.predicate = predicate;
        this.then = List.copyOf(then);
        this.otherwise = List.copyOf(otherwise);
        this.rules = List.copyOf(rules);
        Map<SqlRuleTemplate.Cell, Boolean> finalOperations = new HashMap<>();
        rules.forEach(rule -> finalOperations.put(rule.cell, rule.increment));
        finalIncrements = Map.copyOf(finalOperations);
    }

    static SqlWriteTemplate compile(
            String name, boolean conditional, ReadableConfig config, List<DataType> argumentTypes) {
        if (name.isBlank() || !name.equals(name.strip()) || name.contains(".")) {
            throw new ValidationException(
                    "Bigtable function settings name must be nonblank, without dots or edge whitespace.");
        }
        if (config.get(ExecutionConfigOptions.TABLE_EXEC_ASYNC_SCALAR_MAX_ATTEMPTS) != 1) {
            throw new ValidationException(
                    "Bigtable async SQL writes require SET 'table.exec.async-scalar.max-attempts' = '1'; an automatic retry can repeat a committed write.");
        }
        if (config.get(ExecutionConfigOptions.TABLE_EXEC_ASYNC_SCALAR_MAX_CONCURRENT_OPERATIONS)
                <= 0) {
            throw new ValidationException(
                    "Option 'table.exec.async-scalar.max-concurrent-operations' must be positive.");
        }
        Map<String, String> selected = new HashMap<>();
        config.getOptional(BigtableSqlFunctionOptions.FUNCTIONS)
                .orElse(Map.of())
                .forEach(
                        (key, value) -> {
                            if (key.startsWith(name + ".")) {
                                selected.put(key.substring(name.length() + 1), value);
                            }
                        });
        SqlSettingMap settings = new SqlSettingMap("bigtable.functions." + name + ".", selected);
        String project = component(settings, "project");
        String instance = component(settings, "instance");
        String table = component(settings, "table");
        String appProfile = settings.optional("app-profile-id");
        if (appProfile != null && appProfile.isBlank()) {
            throw settings.error("app-profile-id", "must not be blank");
        }
        String authorizedView = optionalComponent(settings, "authorized-view-id");
        String keyFile = settings.optional("service-account-key-file");
        String serviceEndpoint = settings.optional("endpoint");
        String emulatorEndpoint = settings.optional("emulator-endpoint");
        if (keyFile != null && keyFile.isBlank()) {
            throw settings.error("service-account-key-file", "must not be blank");
        }
        if (keyFile != null && emulatorEndpoint != null) {
            throw settings.error(
                    "service-account-key-file", "cannot be combined with emulator-endpoint");
        }
        // Refused before either value is parsed. A function opens Data API clients only, so it
        // takes no admin endpoint (ADR-0213).
        if (serviceEndpoint != null && emulatorEndpoint != null) {
            throw settings.error("endpoint", "cannot be combined with emulator-endpoint");
        }
        boolean openTelemetryTracing = tracing(settings);
        ClientEndpoint endpoint =
                ClientEndpoint.of(
                        serviceEndpoint == null
                                ? null
                                : ServiceEndpoint.parse(serviceEndpoint, settings.key("endpoint")),
                        emulatorEndpoint == null
                                ? null
                                : EmulatorEndpoint.parse(
                                        emulatorEndpoint, settings.key("emulator-endpoint")));
        BigtableRequestOptions.Builder builder =
                BigtableRequestOptions.builder().maxActiveInstances(1);
        String timeout = settings.optional("request-timeout");
        if (timeout != null) {
            Duration duration =
                    OptionSetters.convert(
                            settings.key("request-timeout"),
                            timeout,
                            value ->
                                    Configuration.fromMap(Map.of("request-timeout", value))
                                            .get(
                                                    ConfigOptions.key("request-timeout")
                                                            .durationType()
                                                            .noDefaultValue()));
            OptionSetters.accept(
                    settings.key("request-timeout"), duration, builder::requestTimeout);
        }
        BigtableRequestOptions options = builder.build();
        boolean exportClientMetricsToFlink =
                flag(
                        settings,
                        "client-metrics.export-to-flink",
                        BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK);
        boolean exportClientMetricsToCloudMonitoring =
                flag(
                        settings,
                        "client-metrics.export-to-cloud-monitoring",
                        BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_CLOUD_MONITORING);
        try {
            long outerMillis =
                    config.get(ExecutionConfigOptions.TABLE_EXEC_ASYNC_SCALAR_TIMEOUT).toMillis();
            if (outerMillis <= options.getRequestTimeout().toMillis()) {
                throw settings.error(
                        "request-timeout",
                        "must be shorter than table.exec.async-scalar.timeout after millisecond conversion");
            }
        } catch (ArithmeticException e) {
            throw new ValidationException(
                    "Option 'table.exec.async-scalar.timeout' must fit in milliseconds.");
        }
        SqlFilterTemplate predicate = null;
        List<SqlMutationTemplate> then = new ArrayList<>();
        List<SqlMutationTemplate> otherwise = new ArrayList<>();
        List<SqlRuleTemplate> rules = new ArrayList<>();
        if (conditional) {
            predicate = SqlFilterTemplate.parse(settings.section("predicate"), argumentTypes);
            for (SqlSettingMap mutation : bounded(settings, "then")) {
                then.add(SqlMutationTemplate.parse(mutation, argumentTypes));
            }
            for (SqlSettingMap mutation : bounded(settings, "otherwise")) {
                otherwise.add(SqlMutationTemplate.parse(mutation, argumentTypes));
            }
            if (then.isEmpty() && otherwise.isEmpty()) {
                throw settings.error("then", "and otherwise cannot both be empty");
            }
        } else {
            for (SqlSettingMap rule : bounded(settings, "rules")) {
                rules.add(SqlRuleTemplate.parse(rule, argumentTypes));
            }
            if (rules.isEmpty()) {
                throw settings.error("rules", "requires at least one rule");
            }
        }
        settings.finish();
        CellValueCodec.checkSupported("row key", argumentTypes.get(1).getLogicalType());
        return new SqlWriteTemplate(
                name,
                TableDestination.of(project, instance, table),
                appProfile,
                authorizedView,
                keyFile,
                endpoint,
                options,
                exportClientMetricsToFlink,
                exportClientMetricsToCloudMonitoring,
                openTelemetryTracing,
                CellValueCodec.encoder(argumentTypes.get(1).getLogicalType()),
                predicate,
                then,
                otherwise,
                rules);
    }

    private static String component(SqlSettingMap settings, String property) {
        return OptionSetters.convert(
                settings.key(property),
                settings.required(property),
                value -> ResourceNames.checkComponent(value, property));
    }

    /** {@link #component} for a setting that may be absent, which then yields {@code null}. */
    private static String optionalComponent(SqlSettingMap settings, String property) {
        String value = settings.optional(property);
        return value == null
                ? null
                : OptionSetters.convert(
                        settings.key(property),
                        value,
                        raw -> ResourceNames.checkComponent(raw, property));
    }

    /** Reads a Boolean setting as Flink reads a Boolean option, naming the full key on failure. */
    private static boolean flag(SqlSettingMap settings, String property, boolean defaultValue) {
        String value = settings.optional(property);
        if (value == null) {
            return defaultValue;
        }
        return OptionSetters.convert(
                settings.key(property),
                value,
                raw ->
                        Configuration.fromMap(Map.of(property, raw))
                                .get(ConfigOptions.key(property).booleanType().noDefaultValue()));
    }

    /**
     * Reads the tracing setting, refusing it in the SQL connector jar as the table factory does.
     */
    private static boolean tracing(SqlSettingMap settings) {
        String property = "opentelemetry-tracing.enabled";
        boolean enabled = flag(settings, property, false);
        String refusal =
                BigtableTracing.TRACING.optionRefusal(
                        enabled,
                        ConfigOptions.key(settings.key(property)).booleanType().noDefaultValue());
        if (refusal != null) {
            throw new ValidationException(refusal);
        }
        return enabled;
    }

    private static List<SqlSettingMap> bounded(SqlSettingMap settings, String property) {
        List<SqlSettingMap> values = settings.numbered(property);
        if (values.size() > MAX_OPERATIONS) {
            throw settings.error(property, "exceeds the 100,000-operation limit");
        }
        return values;
    }

    /** The one RPC this function's requests call. */
    RowOperation operation() {
        return predicate != null
                ? RowOperation.CHECK_AND_MUTATE_ROW
                : RowOperation.READ_MODIFY_WRITE_ROW;
    }

    RowRequest<?> request(RowData input) {
        if (input.isNullAt(0)) {
            throw new ValidationException("Bigtable SQL write row key must not be NULL.");
        }
        ByteString key = ByteString.copyFrom(keyEncoder.encode(input, 0));
        if (key.isEmpty()) {
            throw new ValidationException("Bigtable SQL write row key must not be empty.");
        }
        if (predicate != null) {
            List<ConditionalMutation> whenTrue = new ArrayList<>();
            List<ConditionalMutation> whenFalse = new ArrayList<>();
            then.forEach(mutation -> whenTrue.add(mutation.instantiate(input)));
            otherwise.forEach(mutation -> whenFalse.add(mutation.instantiate(input)));
            return ConditionalRequests.adapt(
                    ConditionalRequest.of(key, predicate.instantiate(input), whenTrue, whenFalse));
        }
        List<ReadModifyWriteRule> requestRules = new ArrayList<>();
        rules.forEach(rule -> requestRules.add(rule.instantiate(input)));
        return ReadModifyWriteRequests.adapt(ReadModifyWriteRequest.of(key, requestRules));
    }

    Object result(Object response) {
        if (predicate != null) {
            return (Boolean) response;
        }
        BigtableRow row = (BigtableRow) response;
        Row[] cells = new Row[row.getCells().size()];
        for (int i = 0; i < cells.length; i++) {
            BigtableRow.Cell cell = row.getCells().get(i);
            byte[] value = cell.getValue().toByteArray();
            Long integer = null;
            if (Boolean.TRUE.equals(
                    finalIncrements.get(
                            new SqlRuleTemplate.Cell(cell.getFamily(), cell.getQualifier())))) {
                if (value.length != Long.BYTES) {
                    throw new IllegalStateException(
                            "Bigtable returned an increment cell without an eight-byte value.");
                }
                integer = ByteBuffer.wrap(value).getLong();
            }
            cells[i] =
                    Row.of(
                            cell.getFamily(),
                            cell.getQualifier().toByteArray(),
                            value,
                            cell.getTimestampMicros(),
                            integer);
        }
        return Row.of(row.getKey().toByteArray(), cells);
    }
}
