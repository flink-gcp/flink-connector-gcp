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
import org.apache.flink.util.function.SupplierWithException;

import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.PerCallClientRunner;
import io.opentelemetry.api.OpenTelemetry;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.Collections;

/**
 * Checks, before a read component starts, that its application profile is served at its configured
 * Data API endpoint.
 *
 * <p>Google serves no Data Boost profile through a regional endpoint, and the service answers every
 * call through one with {@code UNAVAILABLE: The service is currently unavailable.} and no error
 * details, which the client retries as transient for up to ten minutes per {@code SampleRowKeys} or
 * point read by default. Measured in #1993's real-service check of 2026-12-12, a scan's planning
 * failed only after 592 seconds; a lookup would block its task for as long per read, or fail on
 * Flink's async timeout with no cause at all (#2496).
 *
 * <p>Telling a Data Boost profile from another takes the Admin API, which a read job is not
 * expected to be granted, and the answer alone does not tell it from an outage. The check therefore
 * compares calls instead, each a {@code SampleRowKeys} without retries, which reads no rows: one
 * through the profile; when that is answered {@code UNAVAILABLE}, one through the instance's
 * default profile; and when the endpoint answers that one, the profile once more. The profile is
 * reported as not served only when it is answered {@code UNAVAILABLE} both times while the default
 * profile is served between them: a momentary failure of the first call passes on the third, and an
 * outage of the endpoint fails the default profile's call and leaves the component's own retries to
 * decide, as before. Any other answer also changes nothing.
 *
 * <p>It runs only where it can apply, a configured production endpoint and a named profile, so a
 * job at the default endpoint or the emulator, or without a profile, makes no extra call and loads
 * nothing for it. Where it runs it costs one short-lived client per call, one call for a served
 * profile and three for a refused one, each time a scan plans, a lookup opens or a FULL lookup
 * cache first loads.
 */
@Internal
public final class ProfileEndpointChecks {

    /**
     * Bound on each call, which otherwise takes the client's five-minute {@code SampleRowKeys}
     * attempt timeout: a stalled endpoint must not hold a component's start that long.
     */
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(30);

    private ProfileEndpointChecks() {}

    /** Sends one call without retries and returns how it failed. */
    @FunctionalInterface
    public interface Probe {

        /**
         * Samples the target's row keys once, through the given profile.
         *
         * @param appProfileId the profile, or {@code null} for the instance's default
         * @return the failure's status, or {@code null} when the call succeeded
         * @throws IOException if the call cannot be made, such as when its client cannot be created
         *     or the wait for it is interrupted
         */
        @Nullable
        StatusCode.Code sampleOnce(@Nullable String appProfileId) throws IOException;
    }

    /** Creates the probe a lookup's or a FULL cache's check sends its calls through. */
    @FunctionalInterface
    public interface ProbeFactory {

        /**
         * Creates the probe.
         *
         * @param target what to sample
         * @param endpoint the Data API endpoint
         * @param credentials the credentials, or {@code null} for application-default credentials
         * @param openTelemetry the instance the calls record spans into, or {@code null} for none
         * @return the probe
         */
        Probe create(
                BigtableReadTarget target,
                ClientEndpoint endpoint,
                @Nullable CredentialsProvider credentials,
                @Nullable OpenTelemetry openTelemetry);
    }

    /**
     * Returns whether the check runs at all for the given endpoint and profile.
     *
     * @param endpoint the component's Data API endpoint
     * @param appProfileId its application profile, or {@code null}
     * @return whether both a production endpoint and a profile are configured
     */
    public static boolean applies(ClientEndpoint endpoint, @Nullable String appProfileId) {
        return endpoint.getServiceEndpoint() != null && appProfileId != null;
    }

    /**
     * Refuses to start a component whose application profile its configured endpoint does not
     * serve, sending the calls on a client of their own each.
     *
     * @param component what is starting, as the message names it, such as "The Bigtable lookup"
     * @param target the table, authorized view or materialized view the component reads
     * @param appProfileId the application profile it routes through, or {@code null}
     * @param endpoint its Data API endpoint
     * @param credentials loads its credentials, or supplies {@code null} for application-default
     *     credentials; called only where the check applies
     * @param openTelemetry the instance the component's own client records its OpenTelemetry spans
     *     into, for these calls to record into as well, or {@code null} when tracing is off
     * @param probes creates the probe, which the module's tests script, or {@code null} to send
     *     real calls
     * @throws IOException if the profile is not served, or a call cannot be made
     */
    public static void checkServed(
            String component,
            BigtableReadTarget target,
            @Nullable String appProfileId,
            ClientEndpoint endpoint,
            SupplierWithException<CredentialsProvider, IOException> credentials,
            @Nullable OpenTelemetry openTelemetry,
            @Nullable ProbeFactory probes)
            throws IOException {
        if (!applies(endpoint, appProfileId)) {
            return;
        }
        ProbeFactory factory = probes == null ? ProfileEndpointChecks::clientProbe : probes;
        checkServed(
                component,
                target.toString(),
                appProfileId,
                endpoint,
                factory.create(target, endpoint, credentials.get(), openTelemetry));
    }

    /** Sends each call on a client of its own. */
    private static Probe clientProbe(
            BigtableReadTarget target,
            ClientEndpoint endpoint,
            @Nullable CredentialsProvider credentials,
            @Nullable OpenTelemetry openTelemetry) {
        return profile -> sampleOnce(target, profile, endpoint, credentials, openTelemetry);
    }

    /**
     * Refuses to start a component whose application profile its configured endpoint does not
     * serve, with the calls sent by the caller: the scan's sampler sends them on its own runner, so
     * that closing the enumerator cancels them, and the module's tests script them.
     *
     * @param component what is starting, as the message names it
     * @param target the table, authorized view or materialized view the calls sample, as the
     *     message names it
     * @param appProfileId the application profile it routes through, or {@code null}
     * @param endpoint its Data API endpoint
     * @param probe sends each call
     * @throws IOException if the profile is not served, or a call cannot be made
     */
    public static void checkServed(
            String component,
            String target,
            @Nullable String appProfileId,
            ClientEndpoint endpoint,
            Probe probe)
            throws IOException {
        if (!applies(endpoint, appProfileId)
                || probe.sampleOnce(appProfileId) != StatusCode.Code.UNAVAILABLE
                || probe.sampleOnce(null) != null
                || probe.sampleOnce(appProfileId) != StatusCode.Code.UNAVAILABLE) {
            return;
        }
        throw new IOException(
                component
                        + " cannot start: the configured endpoint "
                        + endpoint
                        + " answered application profile '"
                        + appProfileId
                        + "' UNAVAILABLE twice for "
                        + target
                        + ", and served the instance's default application profile in between."
                        + " The known cause is a Data Boost profile at a regional endpoint, which"
                        + " Google does not serve and answers this way on every call. Read through"
                        + " that profile at the default endpoint, or use a profile without Data"
                        + " Boost that routes to a cluster in the endpoint's region.");
    }

    /**
     * Builds the settings of a client that samples once, without retries and within a bounded time:
     * the answer to compare is the first one, not the last of ten minutes.
     *
     * @param target what to sample
     * @param appProfileId the profile, or {@code null} for the instance's default
     * @param endpoint the Data API endpoint
     * @param credentials the credentials, or {@code null} for application-default credentials
     * @param openTelemetry the instance the client records spans into, or {@code null} for none
     * @return the settings
     */
    public static BigtableDataSettings.Builder probeSettings(
            BigtableReadTarget target,
            @Nullable String appProfileId,
            ClientEndpoint endpoint,
            @Nullable CredentialsProvider credentials,
            @Nullable OpenTelemetry openTelemetry) {
        BigtableDataSettings.Builder settings =
                BigtableDataClients.settings(target, appProfileId, endpoint, credentials);
        settings.stubSettings()
                .sampleRowKeysSettings()
                .setRetryableCodes(Collections.emptySet())
                .setRetrySettings(
                        settings
                                .stubSettings()
                                .sampleRowKeysSettings()
                                .getRetrySettings()
                                .toBuilder()
                                .setMaxAttempts(1)
                                .setInitialRpcTimeoutDuration(CALL_TIMEOUT)
                                .setMaxRpcTimeoutDuration(CALL_TIMEOUT)
                                .setTotalTimeoutDuration(CALL_TIMEOUT)
                                .build());
        // No built-in export to Cloud Monitoring for a client that lives for one call.
        BigtableDataClients.applyClientMetrics(settings, null, false);
        BigtableDataClients.applyTracing(settings, openTelemetry);
        return settings;
    }

    @Nullable
    private static StatusCode.Code sampleOnce(
            BigtableReadTarget target,
            @Nullable String appProfileId,
            ClientEndpoint endpoint,
            @Nullable CredentialsProvider credentials,
            @Nullable OpenTelemetry openTelemetry)
            throws IOException {
        // On a runner of its own, as the scan's sampler sends these calls: it waits
        // interruptibly, restores an interrupt between closing the client and releasing its
        // event-loop lease, and keeps a close failure suppressed on the call's (ADR-0208).
        PerCallClientRunner runner = new PerCallClientRunner("Bigtable profile check");
        try {
            runner.call(
                    () -> probeSettings(target, appProfileId, endpoint, credentials, openTelemetry),
                    BigtableClients::openData,
                    client -> client.sampleRowKeysAsync(target.toTargetId()));
            return null;
        } catch (ApiException e) {
            return e.getStatusCode().getCode();
        } finally {
            runner.close();
        }
    }
}
