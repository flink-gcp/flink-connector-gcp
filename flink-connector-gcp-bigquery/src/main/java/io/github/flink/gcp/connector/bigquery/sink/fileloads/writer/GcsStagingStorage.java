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

package io.github.flink.gcp.connector.bigquery.sink.fileloads.writer;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;

import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.ServiceOptions;
import com.google.cloud.WriteChannel;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.cloud.storage.StorageRetryStrategy;
import io.github.flink.gcp.connector.base.retry.Retries;
import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.bigquery.BigQueryCredentials;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.List;

/**
 * {@link StagingStorage} over the Cloud Storage client with configured credentials or ADC.
 *
 * <p>GCS resumable uploads buffer one chunk in memory per open object. The writer passes {@code
 * FileLoadsOptions#getStagingUploadChunkBytes()}, whose 4 MiB default is lower than the client's 16
 * MiB to bound the writer's footprint, which grows with the number of concurrently open
 * destinations.
 *
 * <p>The client is created lazily so instances can be constructed on the client side, serialized
 * into the job graph, and only connect once running.
 *
 * <p>A configured endpoint is the client's host, so uploads and deletions go there over TLS with
 * the configured credentials (ADR-0213). A resumable upload is opened at the endpoint, and its
 * chunks then go to the session URL the service answers with; measured on 2026-12-12, an upload
 * opened at {@code storage.us-central1.rep.googleapis.com} was given a session URL on that same
 * host. With an endpoint, deletions are sent one request per object, because Cloud Storage's
 * regional endpoints refuse JSON batch requests (see {@link #deleteObjects(List, RetrySchedule)}).
 *
 * <p>The client takes the sink's {@code stagingRetry*} settings and retries the calls of an upload
 * itself. It does not retry a deletion that fails transiently, so {@link #deleteObjects(List,
 * RetrySchedule)} does, on the committer's schedule.
 */
@Internal
public final class GcsStagingStorage implements StagingStorage {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(GcsStagingStorage.class);

    /**
     * Objects per submitted batch. The client already splits a batch into requests of 100, the most
     * the GCS batch API accepts, but it stops at the first request that fails as a whole;
     * submitting each 100 separately still attempts the rest. The committer's deleter passes no
     * more than this to one call, so a call is one request in flight: one batch, or, with an
     * endpoint, one {@code DELETE} at a time.
     */
    private static final int DELETE_BATCH_SIZE = MAX_OBJECTS_PER_DELETE_CALL;

    private transient volatile Storage storage;
    @Nullable private final String serviceAccountKeyFile;
    @Nullable private final ServiceEndpoint endpoint;
    @Nullable private final RetrySettings retrySettings;

    /** Creates staging storage using application-default credentials. */
    public GcsStagingStorage() {
        this(null, null, null);
    }

    /**
     * Creates staging storage with optional runtime-loaded service-account credentials, an optional
     * production endpoint and optional retry settings.
     *
     * @param serviceAccountKeyFile the configured key-file path, or {@code null} for ADC
     * @param endpoint the configured Cloud Storage endpoint, or {@code null} for the API's default
     * @param retrySettings the client's retry settings, or {@code null} for the library's default
     */
    public GcsStagingStorage(
            @Nullable String serviceAccountKeyFile,
            @Nullable ServiceEndpoint endpoint,
            @Nullable RetrySettings retrySettings) {
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.endpoint = endpoint;
        this.retrySettings = retrySettings;
    }

    /**
     * Returns the client's retry settings for the given options: the library's defaults, with the
     * five the options carry replaced.
     *
     * @param options the FILE_LOADS options
     * @return the retry settings
     */
    public static RetrySettings retrySettings(FileLoadsOptions options) {
        return ServiceOptions.getDefaultRetrySettings().toBuilder()
                .setInitialRetryDelayDuration(options.getStagingRetryInitialDelay())
                .setRetryDelayMultiplier(options.getStagingRetryDelayMultiplier())
                .setMaxRetryDelayDuration(options.getStagingRetryMaxDelay())
                .setMaxAttempts(options.getStagingRetryMaxAttempts())
                .setTotalTimeoutDuration(options.getStagingRetryTotalTimeout())
                .build();
    }

    /** Creates staging storage over an already built client, for tests. */
    @VisibleForTesting
    static GcsStagingStorage withClient(Storage storage) {
        return withClient(storage, null);
    }

    /** Creates staging storage over an already built client, as if configured with an endpoint. */
    @VisibleForTesting
    static GcsStagingStorage withClient(Storage storage, @Nullable ServiceEndpoint endpoint) {
        GcsStagingStorage staging = new GcsStagingStorage(null, endpoint, null);
        staging.storage = storage;
        return staging;
    }

    /** Returns the configured key-file path, or {@code null} for ADC. */
    @VisibleForTesting
    @Nullable
    public String getServiceAccountKeyFile() {
        return serviceAccountKeyFile;
    }

    /** Returns the configured Cloud Storage endpoint, or {@code null} for the API's default. */
    @VisibleForTesting
    @Nullable
    public ServiceEndpoint getEndpoint() {
        return endpoint;
    }

    /** Returns the configured retry settings, or {@code null} for the library's default. */
    @VisibleForTesting
    @Nullable
    public RetrySettings getRetrySettings() {
        return retrySettings;
    }

    /**
     * {@inheritDoc}
     *
     * <p>The upload is opened only if no object of that name exists. The client treats the request
     * that opens a resumable upload as idempotent only under a generation precondition; without one
     * it sends that request once, and a transient {@code 503} fails the task. With the precondition
     * it retries that request within its retry settings, as it retries the chunks and the
     * finalization sent to the session in any case. The writer gives each staging file a name of
     * its own, so a {@code 412} means a name collision, and it is thrown rather than retried.
     */
    @Override
    public WritableByteChannel createObject(String gcsUri, int chunkBytes) throws IOException {
        BlobInfo blobInfo = BlobInfo.newBuilder(BlobId.fromGsUtilUri(gcsUri)).build();
        WriteChannel channel = storage().writer(blobInfo, Storage.BlobWriteOption.doesNotExist());
        // The writer's staging uploader relies on this client's behaviour: it aligns its buffer to
        // 256 KiB, which FileLoadsOptions already requires, so the buffer is exactly one chunk, and
        // a full chunk written while the buffer is empty is sent without being copied. The buffer
        // is
        // allocated only by a write that leaves a remainder, such as a file's last, partial chunk.
        channel.setChunkSize(chunkBytes);
        return channel;
    }

    /**
     * {@inheritDoc}
     *
     * <p>The batch is built here rather than through {@code Storage.delete(BlobId...)}, which
     * reports a missing object and a refused deletion alike as {@code false}. Concurrent calls
     * share one client, which the HTTP transport allows; each builds its own batch. A request that
     * fails as a whole is logged here with its cause. The result's first failure is the first
     * refused deletion, such as one missing the {@code storage.objects.delete} permission, or, when
     * none was refused, the last transient failure, which may be a whole request's.
     *
     * <p>With a configured endpoint each object is deleted by a request of its own, through {@code
     * Storage.delete(BlobId)}, which returns {@code false} for a missing object and throws for a
     * refused one. A JSON batch is not sent there: Cloud Storage's regional endpoints refuse it,
     * and measured on 2026-12-12 {@code storage.us-central1.rep.googleapis.com} answered a batch
     * with {@code 404 Invalid batch request URL path} and deleted nothing. The connector does not
     * tell a regional endpoint from a Private Service Connect one, so every configured endpoint
     * takes this path.
     *
     * <p>The client retries neither path on a transient failure: it does not retry the requests
     * inside a batch, and it treats a deletion without a generation as not idempotent. It resends
     * one only after refreshing its credentials. The objects whose deletion failed with an error
     * the client would retry on an idempotent call, or that got no answer, are therefore sent again
     * here on the given schedule, until none is left or its attempts are spent; see {@link
     * #isTransient(Throwable)}. A deletion is safe to repeat because a staged file is never
     * rewritten: it is uploaded once, under a {@code doesNotExist} precondition. A repeat that
     * finds the object gone counts it as not found. Any other failure, such as a refused
     * permission, is counted at once.
     *
     * <p>An attempt is one pass over the objects still to delete: one batch request without an
     * endpoint, and one request per object, sent one after another, with one. An interrupt, which
     * the committer's deleter sends to a running batch when it closes, ends the wait for a retry,
     * and on either path it is checked before each request is started, so the objects still waiting
     * or not yet started are counted as not deleted; a request already started when it arrives
     * completes. The interrupt status is left set.
     */
    @Override
    public DeletionResult deleteObjects(List<String> gcsUris, RetrySchedule retries) {
        Storage client;
        try {
            client = storage();
        } catch (IOException | RuntimeException e) {
            // Once for the call, rather than once per request or per object for the same cause.
            LOG.warn("Could not open the client to delete {} staging objects", gcsUris.size(), e);
            return new DeletionResult(0, 0, gcsUris.size(), null);
        }
        DeletionTally tally = new DeletionTally();
        List<String> pending = gcsUris;
        for (int attempt = 1; ; attempt++) {
            List<String> retryable =
                    endpoint == null
                            ? deleteInBatches(client, pending, tally)
                            : deleteEachObject(client, pending, tally);
            if (retryable.isEmpty()) {
                break;
            }
            if (attempt >= retries.maxAttempts()) {
                tally.giveUp(retryable.size());
                break;
            }
            try {
                Retries.sleep(
                        retries.backoffMs(attempt),
                        "Interrupted while waiting to retry the deletion of "
                                + retryable.size()
                                + " staging objects");
            } catch (IOException e) {
                // The interrupt status is left set; the objects still waiting are not deleted.
                tally.giveUp(retryable.size());
                LOG.warn(e.getMessage());
                break;
            }
            pending = retryable;
        }
        return tally.result();
    }

    /**
     * Deletes the objects in batches of {@code DELETE_BATCH_SIZE}, counting each outcome, and
     * returns the objects to try again. An interrupt is checked before each batch is built, and the
     * objects of the batches not started are counted as not deleted; the interrupt status is left
     * set.
     */
    private static List<String> deleteInBatches(
            Storage client, List<String> gcsUris, DeletionTally tally) {
        List<String> retryable = new ArrayList<>();
        for (int from = 0; from < gcsUris.size(); from += DELETE_BATCH_SIZE) {
            if (Thread.currentThread().isInterrupted()) {
                tally.failed += gcsUris.size() - from;
                LOG.warn(
                        "Interrupted before a batched delete; {} staging objects were not tried",
                        gcsUris.size() - from);
                break;
            }
            List<String> chunk =
                    gcsUris.subList(from, Math.min(from + DELETE_BATCH_SIZE, gcsUris.size()));
            List<StorageBatchResult<Boolean>> results = new ArrayList<>(chunk.size());
            RuntimeException requestFailure = null;
            boolean submitted = false;
            try {
                StorageBatch batch = client.batch();
                for (String gcsUri : chunk) {
                    results.add(batch.delete(BlobId.fromGsUtilUri(gcsUri)));
                }
                submitted = true;
                batch.submit();
            } catch (RuntimeException e) {
                // Not a count of failed deletions: the results read below say which objects were
                // deleted or not found before the request failed, such as in a truncated response.
                requestFailure = e;
                LOG.warn(
                        "Could not complete a batched delete of {} staging objects",
                        chunk.size(),
                        e);
            }
            // An object without an answer was either never sent, because building the batch
            // failed, or its answer never arrived, because the request failed as a whole or its
            // response ended early. It is tried again unless the request failed with an error
            // that is not transient. A failure while the response was read that is not even a
            // StorageException, such as a multipart body cut short, left the request without an
            // answer and counts as transient too; so does a response that closed before every
            // part, which fails nothing. A failure while the batch was built that is not a
            // StorageException, such as a URI that cannot be named, does not.
            boolean unansweredRetryable =
                    requestFailure == null
                            || (requestFailure instanceof StorageException
                                    ? isTransient(requestFailure)
                                    : submitted);
            for (int i = 0; i < chunk.size(); i++) {
                StorageBatchResult<Boolean> result = i < results.size() ? results.get(i) : null;
                if (result == null || !result.completed()) {
                    if (unansweredRetryable) {
                        tally.retryLater(requestFailure);
                        retryable.add(chunk.get(i));
                    } else {
                        tally.failed++;
                    }
                    continue;
                }
                try {
                    if (Boolean.TRUE.equals(result.get())) {
                        tally.deleted++;
                    } else {
                        tally.notFound++;
                    }
                } catch (StorageException e) {
                    if (isTransient(e)) {
                        tally.retryLater(e);
                        retryable.add(chunk.get(i));
                    } else {
                        tally.fail(e);
                    }
                }
            }
        }
        return retryable;
    }

    /**
     * Deletes the objects one request each, in order, counting each outcome, and returns the
     * objects to try again. A refusal is counted and the next object is still tried. An interrupt
     * is checked before each request, and the objects not tried are counted as not deleted; the
     * interrupt status is left set.
     */
    private static List<String> deleteEachObject(
            Storage client, List<String> gcsUris, DeletionTally tally) {
        List<String> retryable = new ArrayList<>();
        for (int i = 0; i < gcsUris.size(); i++) {
            if (Thread.currentThread().isInterrupted()) {
                tally.failed += gcsUris.size() - i;
                LOG.warn(
                        "Interrupted while deleting staging objects one at a time; {} were not"
                                + " tried",
                        gcsUris.size() - i);
                break;
            }
            try {
                if (client.delete(BlobId.fromGsUtilUri(gcsUris.get(i)))) {
                    tally.deleted++;
                } else {
                    tally.notFound++;
                }
            } catch (StorageException e) {
                if (isTransient(e)) {
                    tally.retryLater(e);
                    retryable.add(gcsUris.get(i));
                } else {
                    tally.fail(e);
                }
            } catch (RuntimeException e) {
                tally.failed++;
                LOG.warn("Could not delete a staging object", e);
            }
        }
        return retryable;
    }

    /**
     * Whether the client would retry this failure on an idempotent call, which is what a deletion
     * of a staged file is: a status it retries, such as a {@code 429} or a {@code 503}, or a
     * request that got no answer, such as one on a reset connection. The decision is the client's
     * own default strategy, the one the staging client is built with, so a deletion is retried on
     * exactly the failures an upload call is.
     */
    @VisibleForTesting
    static boolean isTransient(Throwable failure) {
        return StorageRetryStrategy.getDefaultStorageRetryStrategy()
                .getIdempotentHandler()
                .shouldRetry(failure, null);
    }

    /** The outcome of one {@link #deleteObjects(List, RetrySchedule)} call, across its attempts. */
    private static final class DeletionTally {

        int deleted;
        int notFound;
        int failed;
        @Nullable Exception firstFailure;
        @Nullable Exception lastRetryableFailure;

        /** Counts a deletion that failed with an error that is not retried. */
        void fail(StorageException failure) {
            failed++;
            if (firstFailure == null) {
                firstFailure = failure;
            }
        }

        /**
         * Records the error of a deletion that is to be tried again, if it has one: a deletion a
         * response that closed early left unanswered has none.
         */
        void retryLater(@Nullable Exception failure) {
            if (failure != null) {
                lastRetryableFailure = failure;
            }
        }

        /**
         * Counts the deletions still waiting for a retry as failed, naming the last retryable error
         * when no other failure was recorded.
         */
        void giveUp(int remaining) {
            failed += remaining;
            if (firstFailure == null) {
                firstFailure = lastRetryableFailure;
            }
        }

        DeletionResult result() {
            return new DeletionResult(deleted, notFound, failed, firstFailure);
        }
    }

    /**
     * Closes the client, if this instance ever built one. A client is built on the first {@link
     * #createObject} or {@link #deleteObjects}, so an instance that only ever crossed the job graph
     * has nothing to release.
     *
     * <p>On the HTTP transport this instance builds, the SDK's {@code close()} is the interface's
     * inherited no-op — {@code StorageImpl} does not override it. The call is here for the
     * contract, not for a leak that has been observed.
     */
    @Override
    public void close() throws Exception {
        Storage built = storage;
        if (built != null) {
            built.close();
        }
    }

    /**
     * Builds the client on the HTTP transport, the {@code StorageOptions} default. Two things rely
     * on that transport. {@link #deleteObjects(List, RetrySchedule)} calls {@code Storage.batch()},
     * which the gRPC client rejects as HTTP-only. {@code StagedFileWriter.abort()} leaves the
     * upload channel unclosed, which on HTTP holds only a heap buffer; what an abandoned gRPC write
     * holds has not been checked. Revisit both before switching the transport.
     *
     * <p>Built under this instance's lock because the committer's staged-file deleter calls {@link
     * #deleteObjects(List, RetrySchedule)} from several threads at once, and the first of them
     * builds the client. {@link #close()} does not take that lock, so a build stalled reading a key
     * file cannot hold teardown past the deleter's bound.
     */
    @VisibleForTesting
    Storage storage() throws IOException {
        Storage built = storage;
        if (built != null) {
            return built;
        }
        synchronized (this) {
            if (storage == null) {
                storage =
                        serviceAccountKeyFile == null && endpoint == null && retrySettings == null
                                ? StorageOptions.getDefaultInstance().getService()
                                : productionOptions(serviceAccountKeyFile, endpoint, retrySettings)
                                        .getService();
            }
            return storage;
        }
    }

    /**
     * Builds production options carrying the configured service-account credentials and retry
     * settings and sent to the configured endpoint, any of which may be absent. An endpoint is the
     * client's host, {@code https://host:port}, after which the client puts the JSON API's {@code
     * storage/v1}, {@code upload/storage/v1} and {@code batch/storage/v1} paths.
     */
    @VisibleForTesting
    static StorageOptions productionOptions(
            @Nullable String serviceAccountKeyFile,
            @Nullable ServiceEndpoint endpoint,
            @Nullable RetrySettings retrySettings)
            throws IOException {
        StorageOptions.Builder options = StorageOptions.newBuilder();
        if (serviceAccountKeyFile != null) {
            options.setCredentials(BigQueryCredentials.load(serviceAccountKeyFile));
        }
        if (endpoint != null) {
            options.setHost(endpoint.getHttpsUrl());
        }
        if (retrySettings != null) {
            options.setRetrySettings(retrySettings);
        }
        return options.build();
    }
}
