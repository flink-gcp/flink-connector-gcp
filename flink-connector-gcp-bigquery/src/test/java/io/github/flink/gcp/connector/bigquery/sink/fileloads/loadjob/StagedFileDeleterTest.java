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

import org.apache.flink.metrics.SimpleCounter;

import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.committer.FileLoadsCommitterMetrics;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.writer.StagingStorage;
import io.github.flink.gcp.connector.testutils.LogCapture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A storage callback here runs on a pool thread, where a failed assertion would be counted as a
 * failed batch rather than fail the test; the callbacks therefore return a failed batch instead of
 * asserting, each test asserts on the counts afterwards, and the class timeout turns a deletion
 * that never ends into a failure instead of a hang.
 */
@Timeout(60)
class StagedFileDeleterTest {

    /** The deleter hands this to every call; the recording storage ignores it otherwise. */
    private static final RetrySchedule RETRIES = new RetrySchedule(1, 1, 1, 0);

    private static final long TEST_TIMEOUT_SECONDS = 10;

    private final FileLoadsCommitterMetrics metrics =
            FileLoadsCommitterMetrics.unregistered(new SimpleCounter());

    @Test
    void oneSlotKeepsTheHundredObjectBatches() {
        List<List<String>> batches = StagedFileDeleter.split(uris(1_000), 1);

        assertThat(batches).hasSize(10).allSatisfy(batch -> assertThat(batch).hasSize(100));
        assertThat(flatten(batches)).containsExactlyElementsOf(uris(1_000));
    }

    @Test
    void batchesAreRoundedUpToFillEverySlotInEveryRound() {
        // 1,000 objects need ten 100-object batches; on eight slots that is two rounds, the second
        // two-thirds empty. Sixteen batches of 62 or 63 fill both rounds.
        List<List<String>> batches = StagedFileDeleter.split(uris(1_000), 8);

        assertThat(batches)
                .hasSize(16)
                .allSatisfy(batch -> assertThat(batch).hasSizeBetween(62, 63));
        assertThat(flatten(batches)).containsExactlyElementsOf(uris(1_000));
    }

    @Test
    void aSmallCommitIsNotSplitBelowTheMinimumBatch() {
        assertThat(StagedFileDeleter.split(uris(50), 8))
                .hasSize(5)
                .allSatisfy(batch -> assertThat(batch).hasSize(10));
        // Eleven or nineteen files are one batch, not two below the minimum.
        assertThat(StagedFileDeleter.split(uris(11), 8)).hasSize(1);
        assertThat(StagedFileDeleter.split(uris(19), 8)).hasSize(1);
        assertThat(StagedFileDeleter.split(uris(20), 8))
                .hasSize(2)
                .allSatisfy(batch -> assertThat(batch).hasSize(10));
        assertThat(StagedFileDeleter.split(uris(5), 8))
                .singleElement()
                .satisfies(batch -> assertThat(batch).hasSize(5));
    }

    @Test
    void noBatchExceedsTheServiceLimitAtTheLargestSetting() {
        List<List<String>> batches = StagedFileDeleter.split(uris(10_001), 64);

        assertThat(batches)
                .allSatisfy(
                        batch ->
                                assertThat(batch)
                                        .hasSizeBetween(
                                                StagedFileDeleter.MIN_OBJECTS_PER_BATCH,
                                                StagingStorage.MAX_OBJECTS_PER_DELETE_CALL));
        assertThat(batches.size() % 64).isZero();
        assertThat(flatten(batches)).containsExactlyElementsOf(uris(10_001));
    }

    @Test
    void oneSlotDeletesOnTheCallersThreadAndStartsNone() {
        RecordingStorage storage = new RecordingStorage(RecordingStorage::deleteAll);
        StagedFileDeleter deleter = new StagedFileDeleter(storage, RETRIES, 1, false, metrics);

        deleter.delete(uris(250), 7L);

        assertThat(storage.threads).containsOnly(Thread.currentThread().getName());
        assertThat(storage.batchSizes).containsExactly(83, 83, 84);
        assertThat(storage.schedules)
                .as("every batch retries on the deleter's schedule")
                .containsExactly(RETRIES);
        assertThat(metrics.stagingFilesDeleted().getCount()).isEqualTo(250);
        assertThat(metrics.pendingStagingFileDeletions()).isZero();
        deleter.close();
    }

    @Test
    void aSingleBatchRunsOnTheCallersThreadWhateverTheSlots() {
        RecordingStorage storage = new RecordingStorage(RecordingStorage::deleteAll);
        StagedFileDeleter deleter = new StagedFileDeleter(storage, RETRIES, 8, false, metrics);

        deleter.delete(uris(15), 7L);

        assertThat(storage.batchSizes).containsExactly(15);
        assertThat(storage.threads).containsOnly(Thread.currentThread().getName());
        deleter.close();
    }

    @Test
    void severalSlotsSendTheirBatchesAtOnceAndReportOnce() {
        // Every call waits until four are in flight, so the deletion succeeds only if four
        // batches really run at the same time.
        CountDownLatch fourInFlight = new CountDownLatch(4);
        RecordingStorage storage =
                new RecordingStorage(
                        batch -> {
                            fourInFlight.countDown();
                            return await(fourInFlight)
                                    ? RecordingStorage.deleteAll(batch)
                                    : RecordingStorage.failAll(batch);
                        });
        StagedFileDeleter deleter = new StagedFileDeleter(storage, RETRIES, 4, false, metrics);

        try (LogCapture logs = LogCapture.of(StagedFileDeleter.class, LogCapture.Level.INFO)) {
            deleter.delete(uris(400), 7L);

            assertThat(logs.getMessages())
                    .singleElement()
                    .satisfies(
                            message ->
                                    assertThat(message)
                                            .startsWith(
                                                    "Deleted 400 of 400 staging objects for"
                                                            + " checkpoint 7 in "));
        } finally {
            deleter.close();
        }
        assertThat(storage.batchSizes).hasSize(4);
        assertThat(storage.threads)
                .hasSize(4)
                .allSatisfy(
                        name -> assertThat(name).startsWith("bigquery-file-loads-staging-delete"));
        assertThat(metrics.stagingFilesDeleted().getCount()).isEqualTo(400);
        assertThat(metrics.pendingStagingFileDeletions()).isZero();
    }

    @Test
    void aCommitsOutcomeIsReportedOnceWithTheFirstFailure() {
        IllegalStateException refused = new IllegalStateException("403 refused");
        AtomicInteger calls = new AtomicInteger();
        RecordingStorage storage =
                new RecordingStorage(
                        batch ->
                                calls.getAndIncrement() == 0
                                        ? new StagingStorage.DeletionResult(
                                                batch.size() - 3, 1, 2, refused)
                                        : RecordingStorage.deleteAll(batch));
        StagedFileDeleter deleter = new StagedFileDeleter(storage, RETRIES, 1, false, metrics);

        try (LogCapture logs = LogCapture.of(StagedFileDeleter.class, LogCapture.Level.DEBUG)) {
            deleter.delete(uris(200), 7L);

            assertThat(logs.getMessages())
                    .hasSize(3)
                    .startsWith(
                            "1 of 200 staging objects for checkpoint 7 were already deleted",
                            "Failed to delete 2 of 200 staging objects for checkpoint 7; a bucket"
                                    + " lifecycle rule is recommended to expire leftovers");
            assertThat(logs.getMessages().get(2))
                    .startsWith("Deleted 197 of 200 staging objects for checkpoint 7 in ");
            assertThat(logs.getEvents().get(1).getThrowable()).isSameAs(refused);
        }
        assertThat(metrics.stagingFilesDeleted().getCount()).isEqualTo(197);
        assertThat(metrics.stagingFilesNotDeleted().getCount()).isEqualTo(2);
        deleter.close();
    }

    @Test
    void aStorageThatThrowsCountsItsBatchAsNotDeletedAndTheDeletionStillEnds() {
        // An Error that is not JVM-fatal, such as a linkage or assertion error, must end the batch
        // too: left uncounted, a background deletion would never end and the next commit would
        // wait for it forever.
        AtomicInteger calls = new AtomicInteger();
        RecordingStorage storage =
                new RecordingStorage(
                        batch -> {
                            if (calls.getAndIncrement() == 0) {
                                throw new IllegalStateException("defective implementation");
                            }
                            throw new AssertionError("not JVM-fatal");
                        });
        StagedFileDeleter deleter = new StagedFileDeleter(storage, RETRIES, 2, true, metrics);
        try {
            deleter.delete(uris(40), null);
            deleter.delete(uris("next", 20), null);
        } finally {
            deleter.close();
        }

        assertThat(metrics.stagingFilesNotDeleted().getCount()).isEqualTo(60);
        assertThat(metrics.pendingStagingFileDeletions()).isZero();
    }

    @Test
    void inTheBackgroundTheCommitReturnsAndTheNextWaitsForTheDeletion() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        RecordingStorage storage =
                new RecordingStorage(
                        batch ->
                                !batch.get(0).startsWith("gs://b/first") || await(release)
                                        ? RecordingStorage.deleteAll(batch)
                                        : RecordingStorage.failAll(batch));
        StagedFileDeleter deleter = new StagedFileDeleter(storage, RETRIES, 2, true, metrics);
        AtomicBoolean nextReturned = new AtomicBoolean();
        Thread next =
                new Thread(
                        () -> {
                            deleter.delete(uris("second", 100), 2L);
                            nextReturned.set(true);
                        });
        try {
            deleter.delete(uris("first", 100), 1L);
            assertThat(metrics.pendingStagingFileDeletions()).isEqualTo(100);

            next.start();
            // The next commit must reach the wait for the previous deletion and stay in it; a
            // commit that did not wait would hand its files over and return instead.
            awaitWaiting(next);
            assertThat(nextReturned).isFalse();
            // Nothing of the next commit was handed over before the wait either: both slots are
            // busy, so a batch handed over early would sit queued and only the gauge shows it.
            assertThat(metrics.pendingStagingFileDeletions()).isEqualTo(100);
        } finally {
            release.countDown();
            next.join(TimeUnit.SECONDS.toMillis(TEST_TIMEOUT_SECONDS));
            deleter.close();
        }

        assertThat(nextReturned).isTrue();
        assertThat(metrics.stagingFilesDeleted().getCount()).isEqualTo(200);
        assertThat(metrics.pendingStagingFileDeletions()).isZero();
    }

    @Test
    void aFatalErrorReachesTheWaitingCommitterThread() {
        // Rethrown on the pool thread, the error would reach Flink's fatal-exit handler and end
        // this test JVM; the committer thread that waits for the deletion must receive it instead.
        RecordingStorage storage =
                new RecordingStorage(
                        batch -> {
                            throw new OutOfMemoryError("staging delete");
                        });
        StagedFileDeleter deleter = new StagedFileDeleter(storage, RETRIES, 2, false, metrics);
        try {
            assertThatThrownBy(() -> deleter.delete(uris(40), 1L))
                    .isInstanceOf(OutOfMemoryError.class)
                    .hasMessage("staging delete");
        } finally {
            deleter.close();
        }
        assertThat(metrics.stagingFilesNotDeleted().getCount()).isEqualTo(40);
        assertThat(metrics.pendingStagingFileDeletions()).isZero();
    }

    @Test
    void aFatalInlineBatchCountsTheBatchesItNeverSent() {
        RecordingStorage storage =
                new RecordingStorage(
                        batch -> {
                            throw new OutOfMemoryError("staging delete");
                        });
        StagedFileDeleter deleter = new StagedFileDeleter(storage, RETRIES, 1, false, metrics);

        assertThatThrownBy(() -> deleter.delete(uris(250), 1L))
                .isInstanceOf(OutOfMemoryError.class);

        assertThat(storage.batchSizes).containsExactly(83);
        assertThat(metrics.stagingFilesNotDeleted().getCount()).isEqualTo(250);
        assertThat(metrics.stagingFilesDeleted().getCount()).isZero();
        assertThat(metrics.pendingStagingFileDeletions()).isZero();
        deleter.close();
    }

    @Test
    void aFatalErrorReachesTheWaiterWhileAnotherBatchIsStalled() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean stalledBatchEnded = new AtomicBoolean();
        // The first batch handed over stalls and the second fails, so a waiter that took the
        // batches in the order they were handed over would wait on the stalled one.
        RecordingStorage storage =
                new RecordingStorage(
                        batch -> {
                            if (!batch.contains("gs://b/part-0.avro")) {
                                throw new OutOfMemoryError("staging delete");
                            }
                            boolean released = await(release);
                            stalledBatchEnded.set(true);
                            return released
                                    ? RecordingStorage.deleteAll(batch)
                                    : RecordingStorage.failAll(batch);
                        });
        StagedFileDeleter deleter = new StagedFileDeleter(storage, RETRIES, 2, false, metrics);
        try {
            assertThatThrownBy(() -> deleter.delete(uris(40), 1L))
                    .isInstanceOf(OutOfMemoryError.class);
            // The other batch is still held, so the error did not wait for it, and the failed
            // batch was counted before the error reached the waiter.
            assertThat(stalledBatchEnded).isFalse();
            assertThat(metrics.stagingFilesNotDeleted().getCount()).isEqualTo(20);
            assertThat(metrics.pendingStagingFileDeletions()).isEqualTo(20);
        } finally {
            release.countDown();
            deleter.close();
        }
        assertThat(metrics.stagingFilesNotDeleted().getCount()).isEqualTo(20);
        assertThat(metrics.stagingFilesDeleted().getCount()).isEqualTo(20);
    }

    @Test
    void aFatalBackgroundBatchFailsTheNextCommitOnceItsSiblingsHaveEnded() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Thread> fatalThread = new AtomicReference<>();
        RecordingStorage storage =
                new RecordingStorage(
                        batch -> {
                            if (batch.contains("gs://b/first-0.avro")) {
                                return await(release)
                                        ? RecordingStorage.deleteAll(batch)
                                        : RecordingStorage.failAll(batch);
                            }
                            fatalThread.set(Thread.currentThread());
                            throw new OutOfMemoryError("staging delete");
                        });
        StagedFileDeleter deleter = new StagedFileDeleter(storage, RETRIES, 2, true, metrics);
        AtomicReference<Throwable> nextFailure = new AtomicReference<>();
        Thread next =
                new Thread(
                        () -> {
                            try {
                                deleter.delete(uris("second", 40), 2L);
                            } catch (Throwable t) {
                                nextFailure.set(t);
                            }
                        });
        try {
            deleter.delete(uris("first", 40), 1L);
            // The fatal batch has ended, been counted and published its future: its thread is
            // idle in the pool again. Its sibling is still held.
            awaitNotDeleted(20);
            awaitThread(fatalThread);
            awaitWaiting(fatalThread.get());
            next.start();
            awaitWaiting(next);
            assertThat(nextFailure).hasValue(null);
        } finally {
            release.countDown();
            next.join(TimeUnit.SECONDS.toMillis(TEST_TIMEOUT_SECONDS));
            deleter.close();
        }
        // The next commit waited for every batch, then failed on the error without handing over
        // its own files.
        assertThat(nextFailure.get()).isInstanceOf(OutOfMemoryError.class);
        assertThat(storage.uris).noneMatch(uri -> uri.startsWith("gs://b/second"));
        assertThat(metrics.stagingFilesDeleted().getCount()).isEqualTo(20);
    }

    @Test
    void aThreadThatCannotStartLeavesTheCommitSucceeding() {
        RecordingStorage storage = new RecordingStorage(RecordingStorage::deleteAll);
        StagedFileDeleter deleter =
                new StagedFileDeleter(
                        storage,
                        RETRIES,
                        4,
                        false,
                        metrics,
                        TimeUnit.SECONDS.toNanos(TEST_TIMEOUT_SECONDS),
                        runnable -> {
                            throw new SecurityException("no threads here");
                        });

        try (LogCapture warnings = LogCapture.of(StagedFileDeleter.class)) {
            deleter.delete(uris(400), 1L);

            assertThat(warnings.getMessages())
                    .contains(
                            "Could not hand 400 staging objects to the deletion threads; the"
                                    + " staging bucket's lifecycle rule is expected to expire"
                                    + " them");
        } finally {
            deleter.close();
        }
        assertThat(storage.batchSizes).isEmpty();
        assertThat(metrics.stagingFilesNotDeleted().getCount()).isEqualTo(400);
        assertThat(metrics.pendingStagingFileDeletions()).isZero();
    }

    @Test
    void closeWaitsForAnOutstandingDeletion() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        RecordingStorage storage =
                new RecordingStorage(
                        batch ->
                                await(release)
                                        ? RecordingStorage.deleteAll(batch)
                                        : RecordingStorage.failAll(batch));
        StagedFileDeleter deleter = new StagedFileDeleter(storage, RETRIES, 1, true, metrics);
        deleter.delete(uris(30), 1L);

        Thread closer = new Thread(deleter::close);
        closer.start();
        try {
            closer.join(200);
            assertThat(closer.isAlive()).isTrue();
        } finally {
            release.countDown();
            closer.join(TimeUnit.SECONDS.toMillis(TEST_TIMEOUT_SECONDS));
        }

        assertThat(closer.isAlive()).isFalse();
        assertThat(metrics.stagingFilesDeleted().getCount()).isEqualTo(30);
        assertThat(metrics.stagingFilesNotDeleted().getCount()).isZero();
    }

    @Test
    void closeAbandonsAnOutstandingDeletionAfterItsBound() {
        // One slot: the first batch ignores the interrupt and keeps blocking until released, the
        // other two stay queued, so close() must return while the running batch is still pending.
        CountDownLatch stuck = new CountDownLatch(1);
        RecordingStorage storage =
                new RecordingStorage(
                        batch -> {
                            try {
                                new CountDownLatch(1).await();
                                return RecordingStorage.deleteAll(batch);
                            } catch (InterruptedException e) {
                                await(stuck);
                                return RecordingStorage.failAll(batch);
                            }
                        });
        StagedFileDeleter deleter =
                new StagedFileDeleter(
                        storage, RETRIES, 1, true, metrics, TimeUnit.MILLISECONDS.toNanos(50));
        deleter.delete(uris(300), 1L);

        try (LogCapture warnings = LogCapture.of(StagedFileDeleter.class)) {
            deleter.close();

            assertThat(warnings.getMessages())
                    .contains(
                            "Stopped the outstanding staging deletion at close: abandoned 200"
                                    + " queued staging objects and interrupted the running"
                                    + " batches, whose objects are counted as they end; the"
                                    + " staging bucket's lifecycle rule is expected to expire"
                                    + " what is left");
        }
        // close() returned with the interrupted batch still running; it reports itself as it ends.
        assertThat(metrics.pendingStagingFileDeletions()).isEqualTo(100);
        stuck.countDown();
        awaitPendingDrained();
        assertThat(metrics.stagingFilesNotDeleted().getCount()).isEqualTo(300);
        assertThat(metrics.stagingFilesDeleted().getCount()).isZero();
    }

    @Test
    void closeReturnsAtOnceWhenNothingIsOutstanding() {
        RecordingStorage storage = new RecordingStorage(RecordingStorage::deleteAll);
        StagedFileDeleter deleter =
                new StagedFileDeleter(
                        storage,
                        RETRIES,
                        4,
                        true,
                        metrics,
                        TimeUnit.SECONDS.toNanos(TEST_TIMEOUT_SECONDS));
        deleter.delete(uris(100), 1L);
        awaitPendingDrained();

        long started = System.nanoTime();
        deleter.close();

        assertThat(System.nanoTime() - started).isLessThan(TimeUnit.SECONDS.toNanos(5));
        assertThat(metrics.stagingFilesNotDeleted().getCount()).isZero();
    }

    @Test
    void anInterruptedWaitForThePreviousDeletionLeavesTheFilesAndTheInterrupt() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        RecordingStorage storage =
                new RecordingStorage(
                        batch ->
                                await(release)
                                        ? RecordingStorage.deleteAll(batch)
                                        : RecordingStorage.failAll(batch));
        StagedFileDeleter deleter = new StagedFileDeleter(storage, RETRIES, 1, true, metrics);
        AtomicBoolean interruptedAfter = new AtomicBoolean();
        try {
            deleter.delete(uris("first", 50), 1L);
            Thread next =
                    new Thread(
                            () -> {
                                Thread.currentThread().interrupt();
                                deleter.delete(uris("second", 30), 2L);
                                interruptedAfter.set(Thread.currentThread().isInterrupted());
                            });
            next.start();
            next.join(TimeUnit.SECONDS.toMillis(TEST_TIMEOUT_SECONDS));
        } finally {
            release.countDown();
            deleter.close();
        }

        assertThat(interruptedAfter).isTrue();
        assertThat(metrics.stagingFilesNotDeleted().getCount()).isEqualTo(30);
        assertThat(storage.uris).noneMatch(uri -> uri.startsWith("gs://b/second"));
        assertThat(metrics.stagingFilesDeleted().getCount()).isEqualTo(50);
        assertThat(metrics.pendingStagingFileDeletions()).isZero();
    }

    @Test
    void anInterruptedSynchronousWaitReturnsWithTheInterruptAndTheBatchesFinishLater()
            throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        RecordingStorage storage =
                new RecordingStorage(
                        batch ->
                                await(release)
                                        ? RecordingStorage.deleteAll(batch)
                                        : RecordingStorage.failAll(batch));
        StagedFileDeleter deleter = new StagedFileDeleter(storage, RETRIES, 2, false, metrics);
        AtomicBoolean interruptedAfter = new AtomicBoolean();
        try {
            Thread committer =
                    new Thread(
                            () -> {
                                Thread.currentThread().interrupt();
                                deleter.delete(uris(40), 1L);
                                interruptedAfter.set(Thread.currentThread().isInterrupted());
                            });
            committer.start();
            committer.join(TimeUnit.SECONDS.toMillis(TEST_TIMEOUT_SECONDS));
            assertThat(interruptedAfter).isTrue();
        } finally {
            release.countDown();
            deleter.close();
        }

        assertThat(metrics.stagingFilesDeleted().getCount()).isEqualTo(40);
        assertThat(metrics.pendingStagingFileDeletions()).isZero();
    }

    /** Waits until the thread is parked, as it is in the wait for the previous deletion. */
    private static void awaitWaiting(Thread thread) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TEST_TIMEOUT_SECONDS);
        while (thread.getState() != Thread.State.WAITING
                && thread.getState() != Thread.State.TERMINATED
                && System.nanoTime() < deadline) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
        }
        assertThat(thread.getState())
                .as("state of the next commit")
                .isEqualTo(Thread.State.WAITING);
    }

    private static void awaitThread(AtomicReference<Thread> thread) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TEST_TIMEOUT_SECONDS);
        while (thread.get() == null && System.nanoTime() < deadline) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
        }
        assertThat(thread.get()).as("the batch thread").isNotNull();
    }

    private void awaitNotDeleted(long expected) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TEST_TIMEOUT_SECONDS);
        while (metrics.stagingFilesNotDeleted().getCount() != expected
                && System.nanoTime() < deadline) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
        }
        assertThat(metrics.stagingFilesNotDeleted().getCount())
                .as("staged files counted as not deleted")
                .isEqualTo(expected);
    }

    private void awaitPendingDrained() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TEST_TIMEOUT_SECONDS);
        while (metrics.pendingStagingFileDeletions() != 0 && System.nanoTime() < deadline) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
        }
        assertThat(metrics.pendingStagingFileDeletions())
                .as("staged files still pending deletion")
                .isZero();
    }

    /** Waits for the latch; false when it did not open in time, so the caller fails its batch. */
    private static boolean await(CountDownLatch latch) {
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    return latch.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static List<String> uris(int count) {
        return uris("part", count);
    }

    private static List<String> uris(String prefix, int count) {
        List<String> uris = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            uris.add("gs://b/" + prefix + "-" + i + ".avro");
        }
        return uris;
    }

    private static List<String> flatten(List<List<String>> batches) {
        List<String> all = new ArrayList<>();
        batches.forEach(all::addAll);
        return all;
    }

    /** Records each call's batch and thread, and answers it through a scripted function. */
    private static final class RecordingStorage implements StagingStorage {
        private static final long serialVersionUID = 1L;

        private final transient Function<List<String>, DeletionResult> answer;
        private final List<Integer> batchSizes = new CopyOnWriteArrayList<>();
        private final List<String> uris = new CopyOnWriteArrayList<>();
        private final Set<String> threads = ConcurrentHashMap.newKeySet();
        private final Set<RetrySchedule> schedules = ConcurrentHashMap.newKeySet();

        private RecordingStorage(Function<List<String>, DeletionResult> answer) {
            this.answer = answer;
        }

        static DeletionResult deleteAll(List<String> batch) {
            return DeletionResult.allDeleted(batch.size());
        }

        static DeletionResult failAll(List<String> batch) {
            return new DeletionResult(0, 0, batch.size(), null);
        }

        @Override
        public WritableByteChannel createObject(String gcsUri, int chunkBytes) {
            throw new UnsupportedOperationException();
        }

        @Override
        public DeletionResult deleteObjects(List<String> gcsUris, RetrySchedule retries) {
            batchSizes.add(gcsUris.size());
            uris.addAll(gcsUris);
            threads.add(Thread.currentThread().getName());
            schedules.add(retries);
            return answer.apply(gcsUris);
        }

        @Override
        public void close() {}
    }
}
