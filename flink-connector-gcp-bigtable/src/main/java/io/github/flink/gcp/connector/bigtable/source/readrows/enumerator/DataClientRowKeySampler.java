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

package io.github.flink.gcp.connector.bigtable.source.readrows.enumerator;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;

import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import com.google.cloud.bigtable.data.v2.models.KeyOffset;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.PerCallClientRunner;
import io.github.flink.gcp.connector.bigtable.BigtableClients;
import io.github.flink.gcp.connector.bigtable.BigtableDataClients;
import io.github.flink.gcp.connector.bigtable.BigtableTargets;
import io.github.flink.gcp.connector.bigtable.ProfileEndpointChecks;
import io.github.flink.gcp.connector.bigtable.TableDestination;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Samples row keys through a {@code google-cloud-bigtable} {@link BigtableDataClient}.
 *
 * <p>Named after the client its {@link #close()} releases, which is the connector's convention for
 * the real implementation of a seam.
 *
 * <p>The sampler runs on the coordinator's side of the job, so its client lives only as long as the
 * one call it is opened for: {@link #sample(TableDestination)} opens a client, samples and closes
 * it, and {@link #close()} cancels a sample still in flight (ADR-0208, {@link
 * PerCallClientRunner}). The enumerator samples a table once and then has no further use for a
 * client, so nothing is lost by not keeping one.
 *
 * <p>That client never keeps the built-in Cloud Monitoring export, whatever the source's choice:
 * the export's own {@code MetricServiceClient} would put a channel on gRPC's event-loop group on
 * the JobManager, which the connector's group exists to avoid, and a client opened for one call
 * would report under a client id of its own. The source's choice governs the readers' clients.
 * Client metrics exported to Flink are unaffected.
 *
 * <p>The application profile is carried, and has to be: a Data Boost profile applies to {@code
 * SampleRowKeys} as well as to {@code ReadRows}, so a sampler that ignored it would plan a scan on
 * one kind of compute and then run it on another.
 *
 * <p>The client's retry configuration is left alone for the sample. It retries {@code
 * SampleRowKeys} on the transient codes under a total timeout of its own, so a failure that reaches
 * the enumerator has already exhausted the retry the client owns. Before it, with an endpoint and a
 * profile configured, {@link ProfileEndpointChecks} sends its own calls without retries, on this
 * sampler's runner.
 *
 * <p>One sampler belongs to one enumerator: {@link DefaultRowKeySamplerFactory} mints it, and the
 * source mints one per {@code createEnumerator} and {@code restoreEnumerator}. That is what makes
 * the one-way closed state correct — it ends this object rather than poisoning one the next
 * enumerator will also be handed ({@code docs/adr/0128}).
 */
@Internal
public final class DataClientRowKeySampler implements RowKeySampler {

    @Nullable private final String authorizedViewId;
    @Nullable private final String appProfileId;
    private final ClientEndpoint endpoint;

    /**
     * Runs each sample on a client of its own: {@link #sample(TableDestination)} runs on the
     * executor {@code SplitEnumeratorContext#callAsync} hands the work to, while {@link #close()}
     * can run on another thread, normally Flink's closer thread, the one it starts to close the
     * source coordinator.
     */
    private final PerCallClientRunner runner = new PerCallClientRunner("Bigtable row key sampler");

    /** What the enumerator loaded and pushed in, or {@code null} for ADC; cleared on close. */
    @Nullable private volatile CredentialsProvider credentials;

    /** What the enumerator registered and pushed in; cleared on close. */
    @Nullable private volatile ClientMetrics clientMetrics;

    /** The profile check's calls, which a test scripts; {@code null} sends them on the runner. */
    @Nullable private ProfileEndpointChecks.Probe probe;

    /**
     * Creates the sampler.
     *
     * @param appProfileId the application profile to route through, or {@code null} for the
     *     instance's default
     * @param authorizedViewId the authorized view of the sampled table to sample through, or {@code
     *     null} to sample the table itself
     * @param endpoint the Data API endpoint
     */
    public DataClientRowKeySampler(
            @Nullable String appProfileId,
            @Nullable String authorizedViewId,
            ClientEndpoint endpoint) {
        this.authorizedViewId = authorizedViewId;
        this.appProfileId = appProfileId;
        this.endpoint = endpoint;
    }

    @Override
    public List<RowKeySample> sample(TableDestination table) throws IOException {
        // Before the sample, which the client would retry for ten minutes when a regional
        // endpoint answers a Data Boost profile UNAVAILABLE (#2496).
        ProfileEndpointChecks.checkServed(
                "The Bigtable scan",
                BigtableTargets.describe(table, authorizedViewId),
                appProfileId,
                endpoint,
                probe != null ? probe : profile -> sampleOnce(table, profile));
        // The TargetId overload, not the String one: that one is deprecated. The target is the
        // authorized view the readers read when one is configured: a principal granted only the
        // view cannot sample the table, and the split boundaries need not match the view's rows.
        List<KeyOffset> keyOffsets =
                runner.call(
                        () -> settingsBuilder(table),
                        BigtableClients::openData,
                        client ->
                                client.sampleRowKeysAsync(
                                        BigtableTargets.of(table, authorizedViewId)));
        List<RowKeySample> samples = new ArrayList<>(keyOffsets.size());
        for (KeyOffset keyOffset : keyOffsets) {
            samples.add(RowKeySample.of(keyOffset.getKey(), keyOffset.getOffsetBytes()));
        }
        return samples;
    }

    /**
     * Samples once, without retries, through the given profile, on this sampler's runner so that
     * {@link #close()} cancels it as it cancels the sample.
     */
    @Nullable
    private StatusCode.Code sampleOnce(TableDestination table, @Nullable String profile)
            throws IOException {
        try {
            runner.call(
                    () -> probeSettingsBuilder(table, profile),
                    BigtableClients::openData,
                    client ->
                            client.sampleRowKeysAsync(BigtableTargets.of(table, authorizedViewId)));
            return null;
        } catch (ApiException e) {
            return e.getStatusCode().getCode();
        }
    }

    /** Scripts the profile check's calls, for the module's tests. */
    @VisibleForTesting
    void useProbe(ProfileEndpointChecks.Probe probe) {
        this.probe = probe;
    }

    /**
     * Builds the settings of the profile check's clients. Visible to the module's tests, which see
     * the runtime credentials and the profile reach them, and the retries turned off.
     */
    @VisibleForTesting
    BigtableDataSettings probeSettings(TableDestination table, @Nullable String profile) {
        return probeSettingsBuilder(table, profile).build();
    }

    private BigtableDataSettings.Builder probeSettingsBuilder(
            TableDestination table, @Nullable String profile) {
        return ProfileEndpointChecks.probeSettings(table, profile, endpoint, credentials);
    }

    @Override
    public void close() {
        // Closed first: a sample that has not opened its client by now is refused, so none can
        // build settings from the credentials cleared below and reach Bigtable as the process's
        // application default credentials.
        runner.close();
        credentials = null;
        clientMetrics = null;
    }

    /**
     * Builds the client settings. Visible to the module's tests because the mapping is otherwise
     * observable only through the client's behaviour: an application profile that never reaches the
     * client looks exactly like one that does.
     */
    @VisibleForTesting
    public BigtableDataSettings settings(TableDestination table) throws IOException {
        return settingsBuilder(table).build();
    }

    private BigtableDataSettings.Builder settingsBuilder(TableDestination table) {
        BigtableDataSettings.Builder settings =
                BigtableDataClients.settings(table, appProfileId, endpoint, credentials);
        BigtableDataClients.applyClientMetrics(settings, clientMetrics, false);
        return settings;
    }

    @Override
    public void useCredentials(@Nullable CredentialsProvider credentials) {
        this.credentials = credentials;
    }

    @Override
    public void useClientMetrics(@Nullable ClientMetrics clientMetrics) {
        this.clientMetrics = clientMetrics;
    }
}
