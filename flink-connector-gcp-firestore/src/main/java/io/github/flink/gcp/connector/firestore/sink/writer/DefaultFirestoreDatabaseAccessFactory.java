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

package io.github.flink.gcp.connector.firestore.sink.writer;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;

import com.google.api.gax.retrying.RetrySettings;
import com.google.auth.Credentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.firestore.BulkWriterOptions;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.FirestoreOptions;
import com.google.cloud.firestore.v1.FirestoreSettings;
import io.github.flink.gcp.connector.base.lifecycle.Closers;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.firestore.DatabaseDestination;
import io.github.flink.gcp.connector.firestore.FirestoreClients;
import io.github.flink.gcp.connector.firestore.sink.FirestoreWriterOptions;
import io.opentelemetry.api.OpenTelemetry;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Opens the production {@link FirestoreDatabaseAccess}: a Firestore client for the configured
 * database and one single-thread executor every {@code BulkWriter} of the access runs on.
 *
 * <p>The executor is the access's own rather than the library's, for two reasons. A {@code
 * BulkWriter} given an executor owns no threads, so one that is replaced can simply be dropped —
 * replacing is how the writer recovers from the library's pending-operation leak — and one that is
 * closed does not have to be: {@code BulkWriter.close()} flushes and waits without a bound, which a
 * failing writer must not do. And shutting that one executor down in {@link
 * FirestoreDatabaseAccess#close()} cancels every batch send and backoff retry still scheduled on
 * it. One thread is enough because the library runs its listeners under a single internal lock
 * anyway.
 */
@Internal
public final class DefaultFirestoreDatabaseAccessFactory implements FirestoreDatabaseAccessFactory {

    /**
     * The attempts the client library gives every call when it is left at its default retry
     * settings: {@code GrpcFirestoreRpc} (google-cloud-firestore 3.46.0) sets five on top of the
     * generated call settings, which bound {@code BatchWrite} by time alone. Retry overrides start
     * from the generated {@code BatchWrite} settings with this count, so an unset knob keeps what
     * the library does without any.
     */
    @VisibleForTesting static final int LIBRARY_DEFAULT_MAX_ATTEMPTS = 5;

    /** The ceiling of an unset {@code maxOpsPerSecond}: a pause of up to 59 hours is safe. */
    static final int DEFAULT_MAX_OPS_PER_SECOND = 10_000;

    /**
     * The constant rate that stands for disabled throttling: a pause of up to 29 hours is safe, and
     * a subtask with the most writes in flight reaches it only if Firestore answers within 25 ms.
     */
    static final int UNTHROTTLED_OPS_PER_SECOND = 20_000;

    private final DatabaseDestination database;
    private final FirestoreWriterOptions writerOptions;
    private final ClientEndpoint endpoint;
    @Nullable private final Credentials credentials;
    @Nullable private final OpenTelemetry openTelemetry;

    /**
     * Creates the factory.
     *
     * @param database the database to write to
     * @param writerOptions the writer options the {@code BulkWriter}s are configured from
     * @param endpoint where the clients send their calls
     * @param credentials credentials loaded from a configured key file, or {@code null} for ADC
     * @param openTelemetry the instance the writer resolved, which the client records its spans
     *     into, or {@code null} when tracing is off
     */
    public DefaultFirestoreDatabaseAccessFactory(
            DatabaseDestination database,
            FirestoreWriterOptions writerOptions,
            ClientEndpoint endpoint,
            @Nullable Credentials credentials,
            @Nullable OpenTelemetry openTelemetry) {
        this.database = database;
        this.writerOptions = writerOptions;
        this.endpoint = endpoint;
        this.credentials = credentials;
        this.openTelemetry = openTelemetry;
    }

    @Override
    public FirestoreDatabaseAccess create(BulkWriterRetryPolicy retryPolicy) throws IOException {
        GrpcEventLoops.LeasedClient<Firestore> client =
                FirestoreClients.open(database, endpoint, clientSettings());
        ScheduledExecutorService executor = null;
        try {
            executor =
                    Executors.newSingleThreadScheduledExecutor(
                            runnable -> {
                                Thread thread =
                                        new Thread(runnable, "firestore-bulk-writer-" + database);
                                thread.setDaemon(true);
                                return thread;
                            });
            ScheduledExecutorService bulkWriterExecutor = executor;
            BulkWriterOptions options = bulkWriterOptions(writerOptions, bulkWriterExecutor);
            return new BulkWriterDatabaseAccess(client, bulkWriterExecutor, options, retryPolicy);
        } catch (Throwable e) {
            ScheduledExecutorService created = executor;
            Closers.closeAllSuppressing(e, created == null ? null : created::shutdownNow, client);
            throw e;
        }
    }

    /**
     * Maps the writer options onto the library's, leaving an unset starting rate to its default.
     *
     * <p>The library always gets a ceiling. Its rate limiter counts tokens in an {@code int}, which
     * overflows at about {@code rate * (1 + seconds since the last request) = 2^31}, and it then
     * refuses writes. With no ceiling the ramp-up gets there within about 190 minutes, and with the
     * library's own throttling disabled it starts there, so disabled throttling is a constant rate
     * instead. At these default rates only a long pause overflows; the job's checkpoint timeout
     * ends that stall (docs/adr/0171).
     *
     * <p>The rates are checked again here, because a Java-deserialized options object never passed
     * through its builder. At a rate of zero the library would never send.
     */
    @VisibleForTesting
    static BulkWriterOptions bulkWriterOptions(
            FirestoreWriterOptions writerOptions, ScheduledExecutorService executor) {
        Integer initial = writerOptions.getInitialOpsPerSecond();
        Integer max = writerOptions.getMaxOpsPerSecond();
        checkRate(initial, "initialOpsPerSecond");
        checkRate(max, "maxOpsPerSecond");
        BulkWriterOptions.Builder options = BulkWriterOptions.builder().setExecutor(executor);
        if (!writerOptions.isThrottlingEnabled()) {
            if (initial != null || max != null) {
                throw new IllegalArgumentException(
                        "initialOpsPerSecond and maxOpsPerSecond need throttlingEnabled(true)");
            }
            return options.setInitialOpsPerSecond(UNTHROTTLED_OPS_PER_SECOND)
                    .setMaxOpsPerSecond(UNTHROTTLED_OPS_PER_SECOND)
                    .build();
        }
        if (initial != null) {
            options.setInitialOpsPerSecond(initial);
        }
        if (max == null) {
            max = Math.max(DEFAULT_MAX_OPS_PER_SECOND, initial == null ? 0 : initial);
        }
        return options.setMaxOpsPerSecond(max).build();
    }

    /**
     * The client's settings: the database, endpoint and credentials, any retry overrides, and the
     * writer's OpenTelemetry instance, if any.
     */
    @VisibleForTesting
    FirestoreOptions.Builder clientSettings() {
        return FirestoreClients.settings(
                database, endpoint, credentials, retrySettings(writerOptions), openTelemetry);
    }

    /**
     * Builds the transport retry settings: the library's {@code BatchWrite} settings overlaid with
     * the set {@code retry*} knobs, or {@code null} when none is set, which leaves the library's
     * own settings in place.
     *
     * <p>An override is checked against the value it is paired with, set or the library's: gax
     * refuses a maximum retry delay shorter than the initial one, and a maximum attempt timeout
     * shorter than the initial one, and this names the options instead. The library applies
     * settings equal to gax's {@code ServiceOptions} defaults as if none were given, so overrides
     * that land exactly on those are refused rather than silently dropped. The sink's builder calls
     * this too, so both refusals happen before the job is submitted.
     *
     * @param writerOptions the writer options
     * @return the settings, or {@code null} to keep the library's
     * @throws IllegalArgumentException if a maximum is shorter than its initial value, or the
     *     overrides equal gax's defaults
     */
    @Nullable
    public static RetrySettings retrySettings(FirestoreWriterOptions writerOptions) {
        return retrySettings(
                writerOptions,
                "retryInitialDelay",
                "retryMaxDelay",
                "retryInitialRpcTimeout",
                "retryMaxRpcTimeout",
                "The retry* options");
    }

    /**
     * {@link #retrySettings(FirestoreWriterOptions)} with the failure messages naming the knobs as
     * the caller spells them: the Table API passes its option keys, so a refusal names what the
     * {@code WITH} clause contains rather than a builder setter.
     *
     * @param writerOptions the writer options
     * @param initialDelayName the name of the initial retry delay
     * @param maxDelayName the name of the maximum retry delay
     * @param initialRpcTimeoutName the name of the initial attempt timeout
     * @param maxRpcTimeoutName the name of the maximum attempt timeout
     * @param allName how to name the retry knobs as a whole, at the start of a sentence
     * @return the settings, or {@code null} to keep the library's
     * @throws IllegalArgumentException if a maximum is shorter than its initial value, or the
     *     overrides equal gax's defaults
     */
    @Nullable
    public static RetrySettings retrySettings(
            FirestoreWriterOptions writerOptions,
            String initialDelayName,
            String maxDelayName,
            String initialRpcTimeoutName,
            String maxRpcTimeoutName,
            String allName) {
        if (writerOptions.getRetryTotalTimeout() == null
                && writerOptions.getRetryInitialDelay() == null
                && writerOptions.getRetryDelayMultiplier() == null
                && writerOptions.getRetryMaxDelay() == null
                && writerOptions.getRetryInitialRpcTimeout() == null
                && writerOptions.getRetryRpcTimeoutMultiplier() == null
                && writerOptions.getRetryMaxRpcTimeout() == null
                && writerOptions.getRetryMaxAttempts() == null) {
            return null;
        }
        RetrySettings.Builder retry =
                FirestoreSettings.newBuilder().batchWriteSettings().getRetrySettings().toBuilder()
                        .setMaxAttempts(LIBRARY_DEFAULT_MAX_ATTEMPTS);
        if (writerOptions.getRetryTotalTimeout() != null) {
            retry.setTotalTimeoutDuration(writerOptions.getRetryTotalTimeout());
        }
        if (writerOptions.getRetryInitialDelay() != null) {
            retry.setInitialRetryDelayDuration(writerOptions.getRetryInitialDelay());
        }
        if (writerOptions.getRetryDelayMultiplier() != null) {
            retry.setRetryDelayMultiplier(writerOptions.getRetryDelayMultiplier());
        }
        if (writerOptions.getRetryMaxDelay() != null) {
            retry.setMaxRetryDelayDuration(writerOptions.getRetryMaxDelay());
        }
        if (writerOptions.getRetryInitialRpcTimeout() != null) {
            retry.setInitialRpcTimeoutDuration(writerOptions.getRetryInitialRpcTimeout());
        }
        if (writerOptions.getRetryRpcTimeoutMultiplier() != null) {
            retry.setRpcTimeoutMultiplier(writerOptions.getRetryRpcTimeoutMultiplier());
        }
        if (writerOptions.getRetryMaxRpcTimeout() != null) {
            retry.setMaxRpcTimeoutDuration(writerOptions.getRetryMaxRpcTimeout());
        }
        if (writerOptions.getRetryMaxAttempts() != null) {
            retry.setMaxAttempts(writerOptions.getRetryMaxAttempts());
        }
        checkPair(
                retry.getMaxRetryDelayDuration(),
                writerOptions.getRetryMaxDelay() != null,
                maxDelayName,
                retry.getInitialRetryDelayDuration(),
                writerOptions.getRetryInitialDelay() != null,
                initialDelayName);
        checkPair(
                retry.getMaxRpcTimeoutDuration(),
                writerOptions.getRetryMaxRpcTimeout() != null,
                maxRpcTimeoutName,
                retry.getInitialRpcTimeoutDuration(),
                writerOptions.getRetryInitialRpcTimeout() != null,
                initialRpcTimeoutName);
        RetrySettings settings = retry.build();
        if (settings.equals(ServiceOptions.getDefaultRetrySettings())) {
            throw new IllegalArgumentException(
                    allName
                            + " add up to gax's default retry settings, "
                            + settings
                            + ", which the Firestore client library treats as unset and replaces"
                            + " with its own BatchWrite settings. Change one of them, or unset them"
                            + " all to use the library's settings.");
        }
        return settings;
    }

    private static void checkPair(
            Duration max,
            boolean maxSet,
            String maxName,
            Duration initial,
            boolean initialSet,
            String initialName) {
        if (max.compareTo(initial) < 0) {
            throw new IllegalArgumentException(
                    String.format(
                            "%s (%s%s) must not be shorter than %s (%s%s). Raise the first or lower the"
                                    + " second.",
                            maxName,
                            max,
                            maxSet ? "" : ", the library's value because it is unset",
                            initialName,
                            initial,
                            initialSet ? "" : ", the library's value because it is unset"));
        }
    }

    private static void checkRate(@Nullable Integer rate, String name) {
        if (rate != null && rate < 1) {
            throw new IllegalArgumentException(name + " must be at least 1, was " + rate);
        }
    }
}
