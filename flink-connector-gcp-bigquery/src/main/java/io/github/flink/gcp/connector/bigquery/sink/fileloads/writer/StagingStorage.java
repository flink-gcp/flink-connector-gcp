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

import io.github.flink.gcp.connector.base.retry.RetrySchedule;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.nio.channels.WritableByteChannel;
import java.util.List;

/**
 * The Cloud Storage staging area of the FILE_LOADS write method.
 *
 * <p>Abstracts the GCS client so writer and orchestration logic are unit-testable.
 */
@Internal
public interface StagingStorage extends Serializable, AutoCloseable {

    /**
     * The most objects one Cloud Storage batch request accepts, and so the most the committer's
     * staged-file deleter passes to one {@link #deleteObjects(List, RetrySchedule)} call: one call
     * is one request in flight.
     */
    int MAX_OBJECTS_PER_DELETE_CALL = 100;

    /**
     * Opens a new staging object for writing. The object becomes visible atomically when the
     * returned channel is closed; a channel abandoned without closing creates no visible object.
     *
     * <p>The channel buffers up to {@code chunkBytes} and sends each full chunk as it fills. It may
     * be used from one thread at a time, not necessarily the one that opened it.
     *
     * @param gcsUri the object URI ({@code gs://bucket/name})
     * @param chunkBytes the upload chunk size, a positive multiple of 256 KiB
     * @return the channel to write the object contents to
     * @throws IOException if the object cannot be opened
     */
    WritableByteChannel createObject(String gcsUri, int chunkBytes) throws IOException;

    /**
     * Deletes the given staging objects, best-effort: a failure is counted in the result and never
     * thrown. An object that no longer exists is not a failure, because an earlier attempt of the
     * same commit may have deleted it.
     *
     * <p>Called concurrently, each call with its own objects, by the committer's staged-file
     * deleter, so an implementation must tolerate concurrent calls. The deleter, not the
     * implementation, reports the outcome.
     *
     * <p>A deletion that fails transiently is sent again on {@code retries}, the committer's budget
     * for it; an implementation whose deletions cannot fail transiently ignores it.
     *
     * @param gcsUris the object URIs to delete
     * @param retries the schedule a deletion that failed transiently is retried on
     * @return how many of the objects were deleted, were already gone, or could not be deleted
     */
    DeletionResult deleteObjects(List<String> gcsUris, RetrySchedule retries);

    /**
     * Releases whatever client this staging area holds. Called once per instance at task teardown,
     * by both the writer and the committer, each of which deserializes its own instance.
     *
     * <p>Redeclared here rather than inherited silently from {@link AutoCloseable}, and carrying no
     * {@code default} body, because an implementation that owns a client must be made to say what
     * it does with it: the defect this method exists for was a client that no teardown path
     * reached.
     *
     * <p>An implementation whose client re-reports at teardown a failure this connector has already
     * consumed must absorb it, as ADR-0003 requires of every client-wrapping SPI here. The Cloud
     * Storage implementation does not have to, and that ADR records the measurement rather than
     * leaving the next implementation to guess.
     *
     * @throws Exception if the client cannot be released
     */
    @Override
    void close() throws Exception;

    /** The outcome of one {@link #deleteObjects(List, RetrySchedule)} call. */
    final class DeletionResult {

        private final int deleted;
        private final int notFound;
        private final int failed;
        @Nullable private final Exception firstFailure;

        /**
         * Creates a result.
         *
         * @param deleted the objects this call deleted
         * @param notFound the objects that were already gone
         * @param failed the objects whose deletion failed or was never confirmed
         * @param firstFailure the first per-object or request failure, if any, naming its cause
         */
        public DeletionResult(
                int deleted, int notFound, int failed, @Nullable Exception firstFailure) {
            this.deleted = deleted;
            this.notFound = notFound;
            this.failed = failed;
            this.firstFailure = firstFailure;
        }

        /** Returns a result in which every one of the given number of objects was deleted. */
        @VisibleForTesting
        public static DeletionResult allDeleted(int objects) {
            return new DeletionResult(objects, 0, 0, null);
        }

        /** Returns the objects this call deleted. */
        public int getDeleted() {
            return deleted;
        }

        /** Returns the objects that were already gone. */
        public int getNotFound() {
            return notFound;
        }

        /** Returns the objects whose deletion failed or was never confirmed. */
        public int getFailed() {
            return failed;
        }

        /** Returns the first failure, if any; it names the cause of the failed deletions. */
        @Nullable
        public Exception getFirstFailure() {
            return firstFailure;
        }
    }
}
