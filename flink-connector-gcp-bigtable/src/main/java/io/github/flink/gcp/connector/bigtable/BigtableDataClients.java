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

package io.github.flink.gcp.connector.bigtable;

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.Preconditions;

import com.google.api.gax.core.CredentialsProvider;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import com.google.cloud.bigtable.data.v2.stub.metrics.CustomOpenTelemetryMetricsProvider;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.opentelemetry.api.OpenTelemetry;

import javax.annotation.Nullable;

/**
 * How this connector points a {@code BigtableDataClient} at an instance: the default or a
 * configured production endpoint (ADR-0213), each over application-default credentials or a
 * runtime-loaded service-account provider, or an emulator over a plaintext channel with no
 * credentials.
 *
 * <p>At the module root rather than beside either direction, because every data-client boundary of
 * this connector takes it — the sink, both sources and the table layer all build the same settings
 * from the same inputs. The admin clients' one endpoint branch is in {@link BigtableClients}, since
 * their settings hold nothing but credentials, an endpoint and a transport. A second copy of either
 * branch is exactly the thing that reads green on a machine with credentials and red in CI — the
 * failure ADR-0064 exists to describe.
 *
 * <p>Only what every path shares lives here. Per-caller tuning — the sink's batch thresholds, and
 * whatever a source may one day need — is applied by the caller on top of the builder this hands
 * back, which is why the return type is the builder rather than the settings. The client is then
 * opened from that builder with {@link BigtableClients#openData(BigtableDataSettings.Builder)}, on
 * the connector's event-loop group.
 *
 * <p>Retry settings are deliberately untouched, on every path. The client retries {@code
 * MutateRows} per entry, resumes a broken {@code ReadRows} stream from the last key it saw, and
 * resumes a broken {@code ReadChangeStream} from its last continuation token. Only a failure that
 * outlives the client's own retry budget reaches the connector, and on the Change Streams path the
 * reader turns that into a terminal failure so Flink restarts from the checkpointed token. So
 * nothing here owns a retry loop, and nothing has a retry knob to map. The single-row request
 * family is the one caller that touches a call's settings on top of this builder — {@code
 * DefaultSingleRowClientFactory} pins {@code CheckAndMutateRow} and {@code ReadModifyWriteRow} to a
 * single attempt under its configured deadline — and it leaves the retryable-code sets as the
 * client ships them, which for those two RPCs is empty (ADR-0148).
 */
@Internal
public final class BigtableDataClients {

    private BigtableDataClients() {}

    /**
     * Returns the key under which every client pool shares one client per instance: the project and
     * instance a destination names, in the one spelling the pools and the per-instance bookkeeping
     * all use.
     *
     * @param destination the table whose instance the key names
     * @return the instance key
     */
    public static String instanceKey(TableDestination destination) {
        return destination.getProject() + "/" + destination.getInstance();
    }

    /**
     * Builds the settings for a client that talks to a destination's instance.
     *
     * @param destination the table whose project and instance the client is bound to; the table
     *     itself is named per call, not in the settings
     * @param appProfileId the application profile to route through, or {@code null} for the
     *     instance's default
     * @param endpoint the Data API endpoint: the default, a production endpoint reached over TLS
     *     with the credentials, or an emulator (plaintext, no credentials)
     * @param credentialsOverride the runtime-loaded service-account provider, or {@code null} to
     *     preserve application-default credentials
     * @return the settings builder, for the caller to tune and build
     * @throws IllegalArgumentException if both an emulator endpoint and credentials are given
     * @throws IllegalStateException if {@code BIGTABLE_EMULATOR_HOST} is set to a non-empty value
     *     and the endpoint is not an emulator, since the client library would then point the client
     *     at that host, or fail on a value it cannot parse
     */
    public static BigtableDataSettings.Builder settings(
            TableDestination destination,
            @Nullable String appProfileId,
            ClientEndpoint endpoint,
            @Nullable CredentialsProvider credentialsOverride) {
        Preconditions.checkNotNull(destination, "destination must not be null");
        return settings(
                destination.getProject(),
                destination.getInstance(),
                appProfileId,
                endpoint,
                credentialsOverride);
    }

    /**
     * Builds the settings for a client that reads a target's instance; the table, authorized view
     * or materialized view itself is named per call, not in the settings.
     *
     * @param target what the client reads
     * @param appProfileId the application profile to route through, or {@code null} for the
     *     instance's default
     * @param endpoint the Data API endpoint
     * @param credentialsOverride the runtime-loaded service-account provider, or {@code null} to
     *     preserve application-default credentials
     * @return the settings builder, for the caller to tune and build
     * @throws IllegalArgumentException if both an emulator endpoint and credentials are given
     * @throws IllegalStateException if {@code BIGTABLE_EMULATOR_HOST} is set to a non-empty value
     *     and the endpoint is not an emulator
     */
    public static BigtableDataSettings.Builder settings(
            BigtableReadTarget target,
            @Nullable String appProfileId,
            ClientEndpoint endpoint,
            @Nullable CredentialsProvider credentialsOverride) {
        Preconditions.checkNotNull(target, "target must not be null");
        return settings(
                target.getProject(),
                target.getInstance(),
                appProfileId,
                endpoint,
                credentialsOverride);
    }

    private static BigtableDataSettings.Builder settings(
            String project,
            String instance,
            @Nullable String appProfileId,
            ClientEndpoint endpoint,
            @Nullable CredentialsProvider credentialsOverride) {
        Preconditions.checkNotNull(endpoint, "endpoint must not be null");
        EmulatorHostVariableChecks.checkUnsetFor(endpoint);
        EmulatorEndpoint emulator = endpoint.getEmulatorEndpoint();
        BigtableDataSettings.Builder settings =
                emulator == null
                        ? BigtableDataSettings.newBuilder()
                        : BigtableDataSettings.newBuilderForEmulator(
                                emulator.getHost(), emulator.getPort());
        ServiceEndpoint service = endpoint.getServiceEndpoint();
        if (service != null) {
            // On the stub settings, not the channel provider: an endpoint set there turns off the
            // library's switch to the mTLS host, and the provider keeps its defaults and the lease.
            settings.stubSettings().setEndpoint(service.getTarget());
        }
        settings.setProjectId(project).setInstanceId(instance);
        if (credentialsOverride != null) {
            Preconditions.checkArgument(
                    emulator == null,
                    "credentialsOverride cannot be combined with an emulator endpoint");
            settings.setCredentialsProvider(credentialsOverride);
        }
        if (appProfileId != null) {
            settings.setAppProfileId(appProfileId);
        }
        return settings;
    }

    /**
     * Whether a component exports its client's own metrics to Flink when nothing chooses: every
     * builder starts from it, and a Table component without a builder resolves an unset option to
     * it, so the default lives in one place (ADR-0139).
     */
    public static final boolean DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK = false;

    /**
     * Whether a client keeps its built-in Cloud Monitoring export when nothing chooses; one place,
     * as {@link #DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK} is.
     */
    public static final boolean DEFAULT_EXPORT_CLIENT_METRICS_TO_CLOUD_MONITORING = true;

    /**
     * Applies the two client-metrics choices to settings built by {@link
     * #settings(TableDestination, String, ClientEndpoint, CredentialsProvider)} or its read-target
     * overload.
     *
     * <p>On the classic stub path they are independent in the client (2.85.0, {@code
     * BigtableClientContext}). The built-in Cloud Monitoring exporter is created when internal
     * metrics are enabled, whatever the metrics provider; a {@code
     * CustomOpenTelemetryMetricsProvider} adds a second recorder beside it rather than replacing
     * it, and {@code NoopMetricsProvider} does not remove it. So exporting to Flink leaves the
     * Cloud Monitoring export running, and {@code disableInternalMetrics()} is how this method
     * stops it. Since 2.91.0 the client also leaves the exporter out by itself ({@code
     * shouldEnableBuiltinMetrics}) unless a metrics endpoint is set: without credentials, and,
     * logging a {@code WARNING}, beside a data endpoint outside the universe domain or off port
     * 443, or a regional, Private Service Connect, private or restricted one. On the session (vRPC)
     * path too, {@code MetricsImpl.newTableTracer} records into the second recorder whether or not
     * internal metrics are on.
     *
     * <p>The provider is set on the emulator path too. The emulator builder sets {@code
     * NoopMetricsProvider}, and a later provider replaces it: the client then records against the
     * emulator like any other endpoint, which is what lets an emulator test observe the client's
     * series. The emulator builder has already disabled the Cloud Monitoring export.
     *
     * @param settings the settings to apply them to
     * @param clientMetrics the client metrics to record into, or {@code null} to export nothing to
     *     Flink
     * @param exportToCloudMonitoring whether the client keeps its built-in Cloud Monitoring export
     */
    public static void applyClientMetrics(
            BigtableDataSettings.Builder settings,
            @Nullable ClientMetrics clientMetrics,
            boolean exportToCloudMonitoring) {
        if (clientMetrics != null) {
            settings.setMetricsProvider(
                    CustomOpenTelemetryMetricsProvider.create(clientMetrics.openTelemetry()));
        }
        if (!exportToCloudMonitoring) {
            settings.disableInternalMetrics();
        }
    }

    /**
     * Makes the client record OpenTelemetry spans into the given instance, or leaves it recording
     * none (ADR-0230). It is independent of the client metrics: the data client keeps its metrics
     * recorders beside the tracer factory set here.
     *
     * @param settings the settings to apply it to
     * @param openTelemetry the instance the owning component resolved on its TaskManager, or {@code
     *     null} when tracing is off
     */
    public static void applyTracing(
            BigtableDataSettings.Builder settings, @Nullable OpenTelemetry openTelemetry) {
        if (openTelemetry != null) {
            settings.stubSettings().setTracerFactory(BigtableTracing.tracerFactory(openTelemetry));
        }
    }
}
