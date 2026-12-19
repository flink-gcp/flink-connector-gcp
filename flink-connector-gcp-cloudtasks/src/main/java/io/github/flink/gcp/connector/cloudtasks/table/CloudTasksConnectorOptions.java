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

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;

import com.google.cloud.tasks.v2.HttpMethod;
import io.github.flink.gcp.connector.cloudtasks.sink.CloudTasksDeliveryGuarantee;
import io.github.flink.gcp.connector.cloudtasks.sink.CloudTasksStagedOptions;

import java.time.Duration;
import java.util.Map;

/**
 * The {@code WITH} options of the {@code cloud-tasks} table connector.
 *
 * <p>A mapped option is declared without a default — its default lives on the writer options object
 * it feeds and is applied by not calling the setter. The table-owned target selection and method
 * options carry their own {@code defaultValue()}. No description restates a default — a builder's,
 * an option's own {@code defaultValue()}, or the value absence selects: the reference and table
 * docs pages carry a default with its derivation, and a test rejects the restatement phrases. "The
 * default HTTP method" naming a per-row-overridable option's role, and a constraint absence imposes
 * ("the table must declare ..."), are deliberately outside that rule: neither states a value.
 */
@PublicEvolving
public final class CloudTasksConnectorOptions {

    /** The task-creation delivery guarantee, separate from handler execution. */
    public static final ConfigOption<CloudTasksDeliveryGuarantee> SINK_DELIVERY_GUARANTEE =
            ConfigOptions.key("sink.delivery-guarantee")
                    .enumType(CloudTasksDeliveryGuarantee.class)
                    .noDefaultValue()
                    .withDescription(
                            "The task-creation delivery guarantee, separate from handler execution.");

    /** Assumed queue name retention; the pre-provisioned queue must cover this duration. */
    public static final ConfigOption<Duration> SINK_STAGED_NAME_RETENTION =
            ConfigOptions.key("sink.staged.name-retention")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "Assumed queue name retention; the pre-provisioned queue must cover this duration.");

    /** Allowance for relative clock error between staging and send authorization. */
    public static final ConfigOption<Duration> SINK_STAGED_CLOCK_SKEW_ALLOWANCE =
            ConfigOptions.key("sink.staged.clock-skew-allowance")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "Allowance for relative clock error between staging and send authorization.");

    /** Absolute client deadline budget for each staged CreateTask attempt. */
    public static final ConfigOption<Duration> SINK_STAGED_REQUEST_TIMEOUT =
            ConfigOptions.key("sink.staged.request-timeout")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "Absolute client deadline budget for each staged CreateTask attempt.");

    /** Maximum tasks held in one writer staging batch; overflow fails the job. */
    public static final ConfigOption<Integer> SINK_STAGED_MAX_TASKS =
            ConfigOptions.key("sink.staged.max-tasks")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Maximum tasks held in one writer staging batch; overflow fails the job.");

    /** Maximum accounted bytes in one writer staging batch, including envelope overhead. */
    public static final ConfigOption<Long> SINK_STAGED_MAX_BYTES =
            ConfigOptions.key("sink.staged.max-bytes")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "Maximum accounted bytes in one writer staging batch, including envelope overhead.");

    /** Whether the committer checks queue name retention before creating tasks. */
    public static final ConfigOption<Boolean> SINK_STAGED_VERIFY_QUEUE_RETENTION =
            ConfigOptions.key("sink.staged.verify-queue-retention")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the committer checks queue name retention before creating tasks.");

    /**
     * The explicit recovery decision for expired envelopes; overrides accept loss or duplicate
     * risk.
     */
    public static final ConfigOption<CloudTasksStagedOptions.ExpiredEnvelopePolicy>
            SINK_STAGED_EXPIRED_ENVELOPE_POLICY =
                    ConfigOptions.key("sink.staged.expired-envelope-policy")
                            .enumType(CloudTasksStagedOptions.ExpiredEnvelopePolicy.class)
                            .noDefaultValue()
                            .withDescription(
                                    "The explicit recovery decision for expired envelopes; overrides accept loss or duplicate risk.");

    /**
     * The task request target. 'http' preserves the external HTTP target; 'app-engine' selects an
     * App Engine request in the queue's project and region.
     */
    public static final ConfigOption<CloudTasksTargetType> TARGET_TYPE =
            ConfigOptions.key("target.type")
                    .enumType(CloudTasksTargetType.class)
                    .defaultValue(CloudTasksTargetType.HTTP)
                    .withDescription(
                            "The task request target. 'http' preserves the external HTTP target;"
                                    + " 'app-engine' selects an App Engine request in the queue's"
                                    + " project and region.");

    /** The Google Cloud project owning the task queue. */
    public static final ConfigOption<String> PROJECT =
            ConfigOptions.key("project")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The Google Cloud project owning the task queue.");

    /** The region containing the task queue. */
    public static final ConfigOption<String> LOCATION =
            ConfigOptions.key("location")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The region containing the task queue.");

    /** The queue id. The connector never creates a queue. */
    public static final ConfigOption<String> QUEUE =
            ConfigOptions.key("queue")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The queue id. The connector never creates a queue.");

    /**
     * The default absolute HTTP target URL. A non-null 'url' metadata value overrides it per row.
     * When omitted, the table must declare a NOT NULL writable 'url' metadata column.
     */
    public static final ConfigOption<String> HTTP_URL =
            ConfigOptions.key("http.url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The default absolute HTTP target URL. A non-null 'url' metadata value"
                                    + " overrides it per row. When omitted, the table must declare"
                                    + " a NOT NULL writable 'url' metadata column.");

    /**
     * The default HTTP method. A non-null 'http-method' metadata value overrides it per row. Only
     * POST, PUT and PATCH carry the encoded body.
     */
    public static final ConfigOption<HttpMethod> HTTP_METHOD =
            ConfigOptions.key("http.method")
                    .enumType(HttpMethod.class)
                    .defaultValue(HttpMethod.POST)
                    .withDescription(
                            "The default HTTP method. A non-null 'http-method' metadata value"
                                    + " overrides it per row. Only POST, PUT and PATCH carry the"
                                    + " encoded body.");

    /** Default HTTP headers. Row metadata overrides a matching header name case-insensitively. */
    public static final ConfigOption<Map<String, String>> HTTP_HEADERS =
            ConfigOptions.key("http.headers")
                    .mapType()
                    .noDefaultValue()
                    .withDescription(
                            "Default HTTP headers. Row metadata overrides a matching header name"
                                    + " case-insensitively.");

    /**
     * Service account used to mint an OIDC token for Cloud Run, Cloud Run functions, or another
     * handler that validates Google OIDC tokens.
     */
    public static final ConfigOption<String> HTTP_OIDC_SERVICE_ACCOUNT_EMAIL =
            ConfigOptions.key("http.oidc.service-account-email")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Service account used to mint an OIDC token for Cloud Run, Cloud Run"
                                    + " functions, or another handler that validates Google OIDC"
                                    + " tokens.");

    /** OIDC audience. Requires http.oidc.service-account-email. */
    public static final ConfigOption<String> HTTP_OIDC_AUDIENCE =
            ConfigOptions.key("http.oidc.audience")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("OIDC audience. Requires http.oidc.service-account-email.");

    /**
     * Service account used to mint an OAuth access token for a Google API endpoint on
     * *.googleapis.com.
     */
    public static final ConfigOption<String> HTTP_OAUTH_SERVICE_ACCOUNT_EMAIL =
            ConfigOptions.key("http.oauth.service-account-email")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Service account used to mint an OAuth access token for a Google API"
                                    + " endpoint on *.googleapis.com.");

    /** OAuth scope. Requires http.oauth.service-account-email. */
    public static final ConfigOption<String> HTTP_OAUTH_SCOPE =
            ConfigOptions.key("http.oauth.scope")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("OAuth scope. Requires http.oauth.service-account-email.");

    /**
     * The default App Engine path and optional query. A non-null 'relative-uri' metadata value
     * overrides it per row. When omitted, the table must declare writable 'relative-uri' metadata
     * as STRING NOT NULL.
     */
    public static final ConfigOption<String> APP_ENGINE_RELATIVE_URI =
            ConfigOptions.key("app-engine.relative-uri")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The default App Engine path and optional query. A non-null"
                                    + " 'relative-uri' metadata value overrides it per row. When"
                                    + " omitted, the table must declare writable 'relative-uri'"
                                    + " metadata as STRING NOT NULL.");

    /**
     * The default App Engine request method. A non-null 'http-method' metadata value overrides it
     * per row. Only POST and PUT carry the encoded body.
     */
    public static final ConfigOption<HttpMethod> APP_ENGINE_METHOD =
            ConfigOptions.key("app-engine.method")
                    .enumType(HttpMethod.class)
                    .defaultValue(HttpMethod.POST)
                    .withDescription(
                            "The default App Engine request method. A non-null 'http-method'"
                                    + " metadata value overrides it per row. Only POST and PUT"
                                    + " carry the encoded body.");

    /**
     * Default App Engine request headers. Row metadata overrides a matching header name
     * case-insensitively.
     */
    public static final ConfigOption<Map<String, String>> APP_ENGINE_HEADERS =
            ConfigOptions.key("app-engine.headers")
                    .mapType()
                    .noDefaultValue()
                    .withDescription(
                            "Default App Engine request headers. Row metadata overrides a"
                                    + " matching header name case-insensitively.");

    /**
     * The default App Engine service. A non-null 'app-engine-service' metadata value overrides it
     * per row.
     */
    public static final ConfigOption<String> APP_ENGINE_SERVICE =
            ConfigOptions.key("app-engine.service")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The default App Engine service. A non-null 'app-engine-service'"
                                    + " metadata value overrides it per row.");

    /**
     * The default App Engine version. A non-null 'app-engine-version' metadata value overrides it
     * per row.
     */
    public static final ConfigOption<String> APP_ENGINE_VERSION =
            ConfigOptions.key("app-engine.version")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The default App Engine version. A non-null 'app-engine-version'"
                                    + " metadata value overrides it per row.");

    /**
     * The default App Engine instance. A non-null 'app-engine-instance' metadata value overrides it
     * per row; instance routing requires a manually scaled service.
     */
    public static final ConfigOption<String> APP_ENGINE_INSTANCE =
            ConfigOptions.key("app-engine.instance")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The default App Engine instance. A non-null 'app-engine-instance'"
                                    + " metadata value overrides it per row; instance routing"
                                    + " requires a manually scaled service.");

    /**
     * Dispatch attempts per task, including the first; -1 is unlimited. Cloud Tasks stops retrying
     * a task only once both this and task.retry.max-retry-duration are satisfied. Setting any
     * task.retry option replaces the queue's retry configuration for the table's tasks.
     */
    public static final ConfigOption<Integer> TASK_RETRY_MAX_ATTEMPTS =
            ConfigOptions.key("task.retry.max-attempts")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Dispatch attempts per task, including the first; -1 is"
                                    + " unlimited. Cloud Tasks stops retrying a task only once both"
                                    + " this and task.retry.max-retry-duration are satisfied. Setting"
                                    + " any task.retry option replaces the queue's retry configuration"
                                    + " for the table's tasks.");

    /**
     * The time, measured from the task's first attempt, after which a failed dispatch may stop
     * being retried; 0 is unlimited. Cloud Tasks stops retrying a task only once both this and
     * task.retry.max-attempts are satisfied. Setting any task.retry option replaces the queue's
     * retry configuration for the table's tasks.
     */
    public static final ConfigOption<Duration> TASK_RETRY_MAX_RETRY_DURATION =
            ConfigOptions.key("task.retry.max-retry-duration")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The time, measured from the task's first attempt, after which"
                                    + " a failed dispatch may stop being retried; 0 is unlimited."
                                    + " Cloud Tasks stops retrying a task only once both this and"
                                    + " task.retry.max-attempts are satisfied. Setting any task.retry"
                                    + " option replaces the queue's retry configuration for the"
                                    + " table's tasks.");

    /**
     * The shortest interval Cloud Tasks schedules between a failed dispatch and its retry. Setting
     * any task.retry option replaces the queue's retry configuration for the table's tasks.
     */
    public static final ConfigOption<Duration> TASK_RETRY_MIN_BACKOFF =
            ConfigOptions.key("task.retry.min-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The shortest interval Cloud Tasks schedules between a failed"
                                    + " dispatch and its retry. Setting any task.retry option"
                                    + " replaces the queue's retry configuration for the table's"
                                    + " tasks.");

    /**
     * The longest interval Cloud Tasks schedules between a failed dispatch and its retry. Setting
     * any task.retry option replaces the queue's retry configuration for the table's tasks.
     */
    public static final ConfigOption<Duration> TASK_RETRY_MAX_BACKOFF =
            ConfigOptions.key("task.retry.max-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The longest interval Cloud Tasks schedules between a failed"
                                    + " dispatch and its retry. Setting any task.retry option"
                                    + " replaces the queue's retry configuration for the table's"
                                    + " tasks.");

    /**
     * How many times the dispatch retry interval doubles before it grows linearly. Setting any
     * task.retry option replaces the queue's retry configuration for the table's tasks.
     */
    public static final ConfigOption<Integer> TASK_RETRY_MAX_DOUBLINGS =
            ConfigOptions.key("task.retry.max-doublings")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "How many times the dispatch retry interval doubles before it"
                                    + " grows linearly. Setting any task.retry option replaces the"
                                    + " queue's retry configuration for the table's tasks.");

    /**
     * Path to a service-account JSON key file readable from every eligible TaskManager. Cannot be
     * combined with emulator-endpoint.
     */
    public static final ConfigOption<String> SERVICE_ACCOUNT_KEY_FILE =
            ConfigOptions.key("service-account-key-file")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Path to a service-account JSON key file readable from every eligible"
                                    + " TaskManager. Cannot be combined with emulator-endpoint.");

    /**
     * The production endpoint the sink's clients reach over TLS with their credentials, in place of
     * the default one: a Private Service Connect endpoint or a TLS proxy, written as host,
     * host:port, https://host or https://host:port. Cannot be combined with emulator-endpoint.
     */
    public static final ConfigOption<String> ENDPOINT =
            ConfigOptions.key("endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The production endpoint the sink's clients reach over TLS with their"
                                    + " credentials, in place of the default one: a Private Service"
                                    + " Connect endpoint or a TLS proxy, written as host, host:port,"
                                    + " https://host or https://host:port. Cannot be combined with"
                                    + " emulator-endpoint.");

    /**
     * Host and port of a Cloud Tasks emulator. It uses plaintext with no credentials and is for
     * tests only.
     */
    public static final ConfigOption<String> EMULATOR_ENDPOINT =
            ConfigOptions.key("emulator-endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Host and port of a Cloud Tasks emulator. It uses plaintext with no"
                                    + " credentials and is for tests only.");

    /**
     * Whether the Cloud Tasks client's RPC metrics are exported through Flink's metric system as
     * rpcMethod.CreateTask.* series of the writer or, with exactly-once delivery, the committer.
     */
    public static final ConfigOption<Boolean> CLIENT_METRICS_EXPORT_TO_FLINK =
            ConfigOptions.key("client-metrics.export-to-flink")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the Cloud Tasks client's RPC metrics are exported through"
                                    + " Flink's metric system as rpcMethod.CreateTask.* series of"
                                    + " the writer or, with exactly-once delivery, the"
                                    + " committer.");

    /**
     * Whether the Cloud Tasks client library records OpenTelemetry spans for the calls the sink
     * makes, into the global OpenTelemetry instance of each TaskManager, such as an OpenTelemetry
     * Java agent's. Not available in the flink-sql-connector-gcp-cloudtasks jar.
     */
    public static final ConfigOption<Boolean> OPENTELEMETRY_TRACING_ENABLED =
            ConfigOptions.key("opentelemetry-tracing.enabled")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the Cloud Tasks client library records OpenTelemetry spans for"
                                    + " the calls the sink makes, into the global OpenTelemetry"
                                    + " instance of each TaskManager, such as an OpenTelemetry"
                                    + " Java agent's. Not available in the"
                                    + " flink-sql-connector-gcp-cloudtasks jar.");

    /** The cap on outstanding task creations per sink subtask. */
    public static final ConfigOption<Integer> SINK_IN_FLIGHT_MAX_TASKS =
            ConfigOptions.key("sink.in-flight.max-tasks")
                    .intType()
                    .noDefaultValue()
                    .withDescription("The cap on outstanding task creations per sink subtask.");

    /** The number of gRPC channels the client opens. */
    public static final ConfigOption<Integer> SINK_CHANNEL_POOL_SIZE =
            ConfigOptions.key("sink.channel-pool-size")
                    .intType()
                    .noDefaultValue()
                    .withDescription("The number of gRPC channels the client opens.");

    /** The first backoff for transient CreateTask failures. */
    public static final ConfigOption<Duration> SINK_RECOVERY_INITIAL_BACKOFF =
            ConfigOptions.key("sink.recovery.initial-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The first backoff for transient CreateTask failures.");

    /** The cap on the transient-failure retry backoff. */
    public static final ConfigOption<Duration> SINK_RECOVERY_MAX_BACKOFF =
            ConfigOptions.key("sink.recovery.max-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The cap on the transient-failure retry backoff.");

    /** The maximum transient-failure attempts, including the first. */
    public static final ConfigOption<Integer> SINK_RECOVERY_MAX_ATTEMPTS =
            ConfigOptions.key("sink.recovery.max-attempts")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The maximum transient-failure attempts, including the first.");

    /** The first backoff of the separate NOT_FOUND retry budget. */
    public static final ConfigOption<Duration> SINK_RECOVERY_NOT_FOUND_INITIAL_BACKOFF =
            ConfigOptions.key("sink.recovery.not-found.initial-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The first backoff of the separate NOT_FOUND retry budget.");

    /** The cap on the NOT_FOUND retry backoff. */
    public static final ConfigOption<Duration> SINK_RECOVERY_NOT_FOUND_MAX_BACKOFF =
            ConfigOptions.key("sink.recovery.not-found.max-backoff")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The cap on the NOT_FOUND retry backoff.");

    /** The maximum NOT_FOUND attempts, including the first. */
    public static final ConfigOption<Integer> SINK_RECOVERY_NOT_FOUND_MAX_ATTEMPTS =
            ConfigOptions.key("sink.recovery.not-found.max-attempts")
                    .intType()
                    .noDefaultValue()
                    .withDescription("The maximum NOT_FOUND attempts, including the first.");

    /** Whether to register per-queue send counters. */
    public static final ConfigOption<Boolean> SINK_METRICS_PER_DESTINATION =
            ConfigOptions.key("sink.metrics.per-destination")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription("Whether to register per-queue send counters.");

    private CloudTasksConnectorOptions() {}
}
