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

import com.google.cloud.WriteChannel;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.bigquery.BigQueryCredentials;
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
 * regional endpoints refuse JSON batch requests (see {@link #deleteObjects(List)}).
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

    /** Creates staging storage using application-default credentials. */
    public GcsStagingStorage() {
        this(null, null);
    }

    /**
     * Creates staging storage with optional runtime-loaded service-account credentials and an
     * optional production endpoint.
     *
     * @param serviceAccountKeyFile the configured key-file path, or {@code null} for ADC
     * @param endpoint the configured Cloud Storage endpoint, or {@code null} for the API's default
     */
    public GcsStagingStorage(
            @Nullable String serviceAccountKeyFile, @Nullable ServiceEndpoint endpoint) {
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.endpoint = endpoint;
    }

    /** Creates staging storage over an already built client, for tests. */
    @VisibleForTesting
    static GcsStagingStorage withClient(Storage storage) {
        return withClient(storage, null);
    }

    /** Creates staging storage over an already built client, as if configured with an endpoint. */
    @VisibleForTesting
    static GcsStagingStorage withClient(Storage storage, @Nullable ServiceEndpoint endpoint) {
        GcsStagingStorage staging = new GcsStagingStorage(null, endpoint);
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
     * fails as a whole is logged here with its cause; the result's first failure is a per-object
     * one, such as a missing {@code storage.objects.delete} permission.
     *
     * <p>With a configured endpoint each object is deleted by a request of its own, through {@code
     * Storage.delete(BlobId)}, which returns {@code false} for a missing object and throws for a
     * refused one. A JSON batch is not sent there: Cloud Storage's regional endpoints refuse it,
     * and measured on 2026-12-12 {@code storage.us-central1.rep.googleapis.com} answered a batch
     * with {@code 404 Invalid batch request URL path} and deleted nothing. The connector does not
     * tell a regional endpoint from a Private Service Connect one, so every configured endpoint
     * takes this path.
     */
    @Override
    public DeletionResult deleteObjects(List<String> gcsUris) {
        if (endpoint != null) {
            return deleteEachObject(gcsUris);
        }
        int deleted = 0;
        int failed = 0;
        int notFound = 0;
        StorageException firstFailure = null;
        for (int from = 0; from < gcsUris.size(); from += DELETE_BATCH_SIZE) {
            List<String> chunk =
                    gcsUris.subList(from, Math.min(from + DELETE_BATCH_SIZE, gcsUris.size()));
            List<StorageBatchResult<Boolean>> results = new ArrayList<>(chunk.size());
            try {
                StorageBatch batch = storage().batch();
                for (String gcsUri : chunk) {
                    results.add(batch.delete(BlobId.fromGsUtilUri(gcsUri)));
                }
                batch.submit();
            } catch (IOException | RuntimeException e) {
                // Not a count of failed deletions: the results read below say which objects were
                // deleted or not found before the request failed, such as in a truncated response.
                LOG.warn(
                        "Could not complete a batched delete of {} staging objects",
                        chunk.size(),
                        e);
            }
            // An object with no result, or whose result never arrived because its request failed
            // as a whole, counts as a failure: nothing says it was deleted.
            failed += chunk.size() - results.size();
            for (StorageBatchResult<Boolean> result : results) {
                if (!result.completed()) {
                    failed++;
                    continue;
                }
                try {
                    if (Boolean.TRUE.equals(result.get())) {
                        deleted++;
                    } else {
                        notFound++;
                    }
                } catch (StorageException e) {
                    failed++;
                    if (firstFailure == null) {
                        firstFailure = e;
                    }
                }
            }
        }
        return new DeletionResult(deleted, notFound, failed, firstFailure);
    }

    /**
     * Deletes the objects one request each, in order. A refusal is counted and the next object is
     * still tried. An interrupt, which the committer's deleter sends to a running batch when it
     * closes, stops the loop before the next request, and the objects not tried are counted as not
     * deleted; the interrupt status is left set.
     */
    private DeletionResult deleteEachObject(List<String> gcsUris) {
        Storage client;
        try {
            client = storage();
        } catch (IOException | RuntimeException e) {
            // Once for the call, as the batch path logs a request that fails as a whole, rather
            // than once per object for the same cause.
            LOG.warn("Could not open the client to delete {} staging objects", gcsUris.size(), e);
            return new DeletionResult(0, 0, gcsUris.size(), null);
        }
        int deleted = 0;
        int failed = 0;
        int notFound = 0;
        StorageException firstFailure = null;
        for (int i = 0; i < gcsUris.size(); i++) {
            if (Thread.currentThread().isInterrupted()) {
                failed += gcsUris.size() - i;
                LOG.warn(
                        "Interrupted while deleting staging objects one at a time; {} were not"
                                + " tried",
                        gcsUris.size() - i);
                break;
            }
            try {
                if (client.delete(BlobId.fromGsUtilUri(gcsUris.get(i)))) {
                    deleted++;
                } else {
                    notFound++;
                }
            } catch (StorageException e) {
                failed++;
                if (firstFailure == null) {
                    firstFailure = e;
                }
            } catch (RuntimeException e) {
                failed++;
                LOG.warn("Could not delete a staging object", e);
            }
        }
        return new DeletionResult(deleted, notFound, failed, firstFailure);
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
     * on that transport. {@link #deleteObjects(List)} calls {@code Storage.batch()}, which the gRPC
     * client rejects as HTTP-only. {@code StagedFileWriter.abort()} leaves the upload channel
     * unclosed, which on HTTP holds only a heap buffer; what an abandoned gRPC write holds has not
     * been checked. Revisit both before switching the transport.
     *
     * <p>Built under this instance's lock because the committer's staged-file deleter calls {@link
     * #deleteObjects(List)} from several threads at once, and the first of them builds the client.
     * {@link #close()} does not take that lock, so a build stalled reading a key file cannot hold
     * teardown past the deleter's bound.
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
                        serviceAccountKeyFile == null && endpoint == null
                                ? StorageOptions.getDefaultInstance().getService()
                                : productionOptions(serviceAccountKeyFile, endpoint).getService();
            }
            return storage;
        }
    }

    /**
     * Builds production options carrying the configured service-account credentials and sent to the
     * configured endpoint, either of which may be absent. An endpoint is the client's host, {@code
     * https://host:port}, after which the client puts the JSON API's {@code storage/v1}, {@code
     * upload/storage/v1} and {@code batch/storage/v1} paths.
     */
    @VisibleForTesting
    static StorageOptions productionOptions(
            @Nullable String serviceAccountKeyFile, @Nullable ServiceEndpoint endpoint)
            throws IOException {
        StorageOptions.Builder options = StorageOptions.newBuilder();
        if (serviceAccountKeyFile != null) {
            options.setCredentials(BigQueryCredentials.load(serviceAccountKeyFile));
        }
        if (endpoint != null) {
            options.setHost(endpoint.getHttpsUrl());
        }
        return options.build();
    }
}
