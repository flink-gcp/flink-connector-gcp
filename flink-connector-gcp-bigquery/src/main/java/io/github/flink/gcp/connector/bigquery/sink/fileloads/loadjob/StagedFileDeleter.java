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

package io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.concurrent.ExecutorThreadFactory;

import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.committer.FileLoadsCommitterMetrics;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.writer.StagingStorage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Deletes a commit's staged files once its loads, copies and terminal queries have succeeded and
 * its temporary-table cleanup has returned normally — the only point {@link LoadJobOrchestrator}
 * hands them over — for the committer's lifetime.
 *
 * <p>A commit's files are split into delete batches of at most {@link
 * StagingStorage#MAX_OBJECTS_PER_DELETE_CALL} objects, as many as keep every one of the {@code
 * maxConcurrentBatches} slots busy for the same number of rounds, but never so many that a batch
 * falls below {@value #MIN_OBJECTS_PER_BATCH} objects. A batch request of 100 objects took Cloud
 * Storage as long however many were in flight when measured (#2442), so the deletion time follows
 * the number of batches in flight rather than their size; the batch size bounds the number of
 * requests. With one slot, or a single batch, a synchronous deletion runs on the caller's thread
 * and starts no thread.
 *
 * <p>In the background mode {@link #delete} returns once the batches are handed over. At most one
 * commit's deletion is outstanding: the next call waits for every one of its batches before handing
 * over its own, so a deletion that falls behind becomes checkpoint backpressure again rather than
 * an unbounded queue. {@link #close()} waits a bounded time for an outstanding deletion and
 * abandons the rest to the staging bucket's lifecycle rule.
 *
 * <p>Deletion is best-effort in either mode: a failed deletion never fails the commit. Files it
 * does not delete are counted in {@code stagingFilesNotDeleted} and left to the lifecycle rule, as
 * the files of a failed commit attempt already are. A restored commit that finds its files deleted
 * is answered by its jobs' deterministic ids, as it is after a synchronous deletion.
 *
 * <p>Each batch is a {@link FutureTask} that counts its outcome before it completes, so a JVM-fatal
 * error or {@link OutOfMemoryError} a batch meets is held by its future, after its files are
 * counted, and never reaches a thread's uncaught-exception handler. A committer thread rethrows it:
 * the one waiting for a synchronous deletion, as soon as that batch completes and whatever its
 * siblings are doing, or, for a background deletion, the next commit once every batch of the
 * deletion has ended. An error a synchronous deletion meets after its waiter was interrupted is not
 * rethrown; that waiter's task is being cancelled already.
 */
@Internal
public final class StagedFileDeleter implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(StagedFileDeleter.class);

    /**
     * The fewest objects a batch is split down to, so that spreading a small commit over the slots
     * does not turn it into requests of one object each.
     */
    @VisibleForTesting static final int MIN_OBJECTS_PER_BATCH = 10;

    /** How long {@link #close()} waits for an outstanding deletion before abandoning it. */
    private static final long CLOSE_TIMEOUT_SECONDS = 30;

    private final StagingStorage storage;
    private final RetrySchedule retries;
    private final int maxConcurrentBatches;
    private final boolean background;
    private final FileLoadsCommitterMetrics metrics;
    private final long closeTimeoutNanos;
    private final ThreadFactory threadFactory;

    /** Created on the first deletion that needs a thread; confined to the committer thread. */
    @Nullable private ThreadPoolExecutor executor;

    /** The background deletion still outstanding, if any; confined to the committer thread. */
    @Nullable private Deletion outstanding;

    /**
     * Creates a deleter.
     *
     * @param storage the staging storage the files are deleted from
     * @param retries the schedule a deletion that failed transiently is retried on
     * @param maxConcurrentBatches the delete batches in flight at once, positive
     * @param background whether {@link #delete} returns before the deletion completes
     * @param metrics the committer metrics the outcome is counted in
     */
    public StagedFileDeleter(
            StagingStorage storage,
            RetrySchedule retries,
            int maxConcurrentBatches,
            boolean background,
            FileLoadsCommitterMetrics metrics) {
        this(
                storage,
                retries,
                maxConcurrentBatches,
                background,
                metrics,
                TimeUnit.SECONDS.toNanos(CLOSE_TIMEOUT_SECONDS));
    }

    @VisibleForTesting
    StagedFileDeleter(
            StagingStorage storage,
            RetrySchedule retries,
            int maxConcurrentBatches,
            boolean background,
            FileLoadsCommitterMetrics metrics,
            long closeTimeoutNanos) {
        this(
                storage,
                retries,
                maxConcurrentBatches,
                background,
                metrics,
                closeTimeoutNanos,
                new ExecutorThreadFactory("bigquery-file-loads-staging-delete"));
    }

    @VisibleForTesting
    StagedFileDeleter(
            StagingStorage storage,
            RetrySchedule retries,
            int maxConcurrentBatches,
            boolean background,
            FileLoadsCommitterMetrics metrics,
            long closeTimeoutNanos,
            ThreadFactory threadFactory) {
        Preconditions.checkArgument(
                maxConcurrentBatches > 0,
                "maxConcurrentBatches must be positive: %s",
                maxConcurrentBatches);
        this.storage = Preconditions.checkNotNull(storage);
        this.retries = Preconditions.checkNotNull(retries);
        this.maxConcurrentBatches = maxConcurrentBatches;
        this.background = background;
        this.metrics = Preconditions.checkNotNull(metrics);
        this.closeTimeoutNanos = closeTimeoutNanos;
        this.threadFactory = Preconditions.checkNotNull(threadFactory);
    }

    /**
     * Returns a deleter that deletes one batch at a time on the caller's thread and starts no
     * thread, for the orchestrator constructors tests build without a committer.
     */
    @VisibleForTesting
    static StagedFileDeleter serial(
            StagingStorage storage, RetrySchedule retries, FileLoadsCommitterMetrics metrics) {
        return new StagedFileDeleter(storage, retries, 1, false, metrics);
    }

    /**
     * Deletes one commit's staged files. Synchronous unless the deleter is in background mode. It
     * never throws for a failed deletion; it throws only a JVM-fatal error or an {@link
     * OutOfMemoryError} a batch of this deletion met, or, in background mode, one a batch of the
     * previous deletion met.
     *
     * <p>An interruption while waiting, for the previous background deletion or for this one,
     * restores the thread's interrupt status and returns. Files not yet handed over are counted as
     * not deleted; batches already handed over keep running until they finish or {@link #close()}
     * stops them.
     *
     * @param gcsUris the commit's staged files
     * @param checkpointId the commit's checkpoint, or {@code null} for a batch run, for the log
     */
    void delete(List<String> gcsUris, @Nullable Long checkpointId) {
        if (gcsUris.isEmpty()) {
            return;
        }
        if (outstanding != null) {
            try {
                outstanding.awaitEveryBatch();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                metrics.stagingFilesNotDeleted().inc(gcsUris.size());
                LOG.warn(
                        "Did not delete {} staging objects{}: interrupted while waiting for the"
                                + " previous deletion; the staging bucket's lifecycle rule is"
                                + " expected to expire them",
                        gcsUris.size(),
                        forCheckpoint(checkpointId));
                return;
            }
            Deletion previous = outstanding;
            outstanding = null;
            previous.rethrowFatal();
        }
        List<List<String>> batches = split(gcsUris, maxConcurrentBatches);
        Deletion deletion = new Deletion(gcsUris.size(), batches.size(), checkpointId);
        metrics.stagingDeletionsHandedOver(gcsUris.size());
        if (!background && (maxConcurrentBatches == 1 || batches.size() == 1)) {
            for (int i = 0; i < batches.size(); i++) {
                try {
                    deletion.runBatch(batches.get(i));
                } catch (Throwable fatal) {
                    // Only a JVM-fatal error leaves runBatch; the batches after it are never
                    // sent, so they are counted here rather than left pending.
                    try {
                        for (List<String> unsent : batches.subList(i + 1, batches.size())) {
                            deletion.finish(unsent.size(), 0, 0, unsent.size(), fatal);
                        }
                    } catch (Throwable countingFailure) {
                        // Such as a log appender that throws: it must not replace the error, and
                        // an appender rethrowing the error it was handed throws that same object.
                        if (countingFailure != fatal) {
                            fatal.addSuppressed(countingFailure);
                        }
                    }
                    throw fatal;
                }
            }
            return;
        }
        handOver(deletion, batches);
        if (background) {
            outstanding = deletion;
            return;
        }
        try {
            deletion.awaitEveryBatchOrFatal();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.warn(
                    "Interrupted while deleting {} staging objects{}; the deletions already handed"
                            + " over continue until the committer closes",
                    gcsUris.size(),
                    forCheckpoint(checkpointId));
        }
    }

    /**
     * Waits up to 30 seconds for an outstanding deletion, then stops it: queued batches are
     * abandoned and counted as not deleted, and running ones are interrupted. Returns at once when
     * nothing is outstanding. Never throws; an interruption is restored.
     */
    @Override
    public void close() {
        ThreadPoolExecutor pool = executor;
        if (pool == null) {
            return;
        }
        pool.shutdown();
        boolean terminated = false;
        try {
            terminated = pool.awaitTermination(closeTimeoutNanos, TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (terminated) {
            return;
        }
        int abandoned = 0;
        for (Runnable dropped : pool.shutdownNow()) {
            BatchTask task = (BatchTask) dropped;
            task.deletion.finish(task.size, 0, 0, task.size, null);
            task.cancel(false);
            abandoned += task.size;
        }
        LOG.warn(
                "Stopped the outstanding staging deletion at close: abandoned {} queued staging"
                        + " objects and interrupted the running batches, whose objects are"
                        + " counted as they end; the staging bucket's lifecycle rule is expected"
                        + " to expire what is left",
                abandoned);
    }

    /**
     * Hands every batch to the pool. A batch the pool cannot take, such as when a thread cannot be
     * started, and every batch after it, is counted as not deleted: the commit's jobs have already
     * succeeded, so the failure is logged and the commit goes on, unless it is JVM-fatal.
     */
    private void handOver(Deletion deletion, List<List<String>> batches) {
        for (int i = 0; i < batches.size(); i++) {
            BatchTask task = new BatchTask(deletion, batches.get(i));
            try {
                executor().execute(task);
                deletion.submitted++;
            } catch (Throwable t) {
                int left = 0;
                for (List<String> batch : batches.subList(i, batches.size())) {
                    deletion.finish(batch.size(), 0, 0, batch.size(), t);
                    left += batch.size();
                }
                if (ExceptionUtils.isJvmFatalOrOutOfMemoryError(t)) {
                    ExceptionUtils.rethrow(t);
                }
                LOG.warn(
                        "Could not hand {} staging objects to the deletion threads; the staging"
                                + " bucket's lifecycle rule is expected to expire them",
                        left,
                        t);
                return;
            }
        }
    }

    private ThreadPoolExecutor executor() {
        if (executor == null) {
            executor =
                    new ThreadPoolExecutor(
                            maxConcurrentBatches,
                            maxConcurrentBatches,
                            0L,
                            TimeUnit.MILLISECONDS,
                            new LinkedBlockingQueue<>(),
                            threadFactory);
        }
        return executor;
    }

    /**
     * Splits the files into batches of at most {@link StagingStorage#MAX_OBJECTS_PER_DELETE_CALL}
     * objects. The batch count is rounded up to a multiple of the slots, so every round of batches
     * fills them, and capped so no batch falls below {@value #MIN_OBJECTS_PER_BATCH} objects; fewer
     * files than that make one batch. With one slot it sends as many requests as one batch at a
     * time always has.
     */
    @VisibleForTesting
    static List<List<String>> split(List<String> gcsUris, int maxConcurrentBatches) {
        int objects = gcsUris.size();
        long perRound = (long) StagingStorage.MAX_OBJECTS_PER_DELETE_CALL * maxConcurrentBatches;
        long rounds = (objects + perRound - 1) / perRound;
        long minimumSized = objects / MIN_OBJECTS_PER_BATCH;
        int batchCount = (int) Math.max(1, Math.min(rounds * maxConcurrentBatches, minimumSized));
        List<List<String>> batches = new ArrayList<>(batchCount);
        for (int i = 0; i < batchCount; i++) {
            int from = (int) ((long) objects * i / batchCount);
            int to = (int) ((long) objects * (i + 1) / batchCount);
            batches.add(new ArrayList<>(gcsUris.subList(from, to)));
        }
        return batches;
    }

    private static String forCheckpoint(@Nullable Long checkpointId) {
        return checkpointId != null ? " for checkpoint " + checkpointId : "";
    }

    /**
     * One batch handed to the pool. Its future completes after the batch is counted, holding a
     * JVM-fatal error if the batch met one, and joins its deletion's completion queue; a type of
     * its own so a batch {@link #close()} drops can be counted. It keeps the batch's size, not its
     * URIs: the future releases its callable, and with it the URIs, once it completes, while a
     * background deletion stays outstanding until the next commit.
     */
    private static final class BatchTask extends FutureTask<Void> {
        private final Deletion deletion;
        private final int size;

        private BatchTask(Deletion deletion, List<String> batch) {
            super(
                    () -> {
                        deletion.runBatch(batch);
                        return null;
                    });
            this.deletion = deletion;
            this.size = batch.size();
        }

        @Override
        protected void done() {
            deletion.completed.add(this);
        }
    }

    /** One commit's deletion, aggregated over its batches and reported once when they all end. */
    private final class Deletion {
        private final int objects;
        private final AtomicInteger remainingBatches;
        @Nullable private final Long checkpointId;
        private final long startedNanos = System.nanoTime();
        private final AtomicInteger deleted = new AtomicInteger();
        private final AtomicInteger notFound = new AtomicInteger();
        private final AtomicInteger failed = new AtomicInteger();
        private final AtomicReference<Throwable> firstFailure = new AtomicReference<>();

        /** The batches' futures, in the order they complete. */
        private final BlockingQueue<BatchTask> completed = new LinkedBlockingQueue<>();

        /** Batches handed to the pool; confined to the committer thread. */
        private int submitted;

        /** Completed batches the committer thread has taken from the queue; confined to it. */
        private int taken;

        /** The first JVM-fatal error a taken batch held; confined to the committer thread. */
        @Nullable private Throwable fatal;

        private Deletion(int objects, int batches, @Nullable Long checkpointId) {
            this.objects = objects;
            this.remainingBatches = new AtomicInteger(batches);
            this.checkpointId = checkpointId;
        }

        /** Waits for every handed-over batch, remembering the first fatal error among them. */
        private void awaitEveryBatch() throws InterruptedException {
            while (taken < submitted) {
                Throwable error = errorOf(completed.take());
                taken++;
                if (fatal == null) {
                    fatal = error;
                }
            }
        }

        /** Waits for every handed-over batch, but rethrows the first fatal error at once. */
        private void awaitEveryBatchOrFatal() throws InterruptedException {
            while (taken < submitted) {
                Throwable error = errorOf(completed.take());
                taken++;
                if (error != null) {
                    ExceptionUtils.rethrow(error);
                }
            }
        }

        private void rethrowFatal() {
            if (fatal != null) {
                ExceptionUtils.rethrow(fatal);
            }
        }

        /**
         * Deletes one batch and counts it however it ends. The SPI never throws for a failed
         * deletion; a throw is a defect in an implementation, counted as the batch failing, and
         * rethrown only when it is JVM-fatal, into the batch's future or, inline, to the caller.
         */
        private void runBatch(List<String> batch) {
            StagingStorage.DeletionResult result = null;
            Throwable thrown = null;
            try {
                result = storage.deleteObjects(batch, retries);
            } catch (Throwable t) {
                thrown = t;
            }
            if (result != null) {
                finish(
                        batch.size(),
                        result.getDeleted(),
                        result.getNotFound(),
                        result.getFailed(),
                        result.getFirstFailure());
                return;
            }
            finish(batch.size(), 0, 0, batch.size(), thrown);
            if (ExceptionUtils.isJvmFatalOrOutOfMemoryError(thrown)) {
                ExceptionUtils.rethrow(thrown);
            }
        }

        private void finish(
                int batchObjects,
                int batchDeleted,
                int batchNotFound,
                int batchFailed,
                @Nullable Throwable batchFailure) {
            deleted.addAndGet(batchDeleted);
            notFound.addAndGet(batchNotFound);
            failed.addAndGet(batchFailed);
            if (batchFailure != null) {
                firstFailure.compareAndSet(null, batchFailure);
            }
            metrics.stagingFilesDeleted().inc(batchDeleted);
            metrics.stagingFilesNotDeleted().inc(batchFailed);
            metrics.stagingDeletionsEnded(batchObjects);
            // The batch that brings the count to zero reports, exactly once.
            if (remainingBatches.decrementAndGet() == 0) {
                report();
            }
        }

        private void report() {
            long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
            if (notFound.get() > 0) {
                LOG.debug(
                        "{} of {} staging objects{} were already deleted",
                        notFound.get(),
                        objects,
                        forCheckpoint(checkpointId));
            }
            if (failed.get() > 0) {
                // The first per-object failure, if any, names the cause, such as a missing
                // storage.objects.delete permission.
                LOG.warn(
                        "Failed to delete {} of {} staging objects{}; a bucket lifecycle rule is"
                                + " recommended to expire leftovers",
                        failed.get(),
                        objects,
                        forCheckpoint(checkpointId),
                        firstFailure.get());
            }
            LOG.info(
                    "Deleted {} of {} staging objects{} in {} ms",
                    deleted.get(),
                    objects,
                    forCheckpoint(checkpointId),
                    millis);
        }
    }

    /** The JVM-fatal error a completed batch's future holds, or {@code null}. */
    @Nullable
    private static Throwable errorOf(BatchTask task) {
        try {
            task.get();
            return null;
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (CancellationException | InterruptedException e) {
            // A cancelled batch was dropped and counted at close; a completed future never
            // blocks, so an interrupt here cannot come from waiting on it.
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return null;
        }
    }
}
