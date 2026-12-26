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

import com.google.api.core.ApiFuture;
import com.google.cloud.firestore.BulkWriter;
import com.google.cloud.firestore.BulkWriterOptions;
import com.google.cloud.firestore.WriteResult;
import io.github.flink.gcp.connector.firestore.AbstractFirestoreEmulatorITCase;
import io.github.flink.gcp.connector.firestore.sink.FirestoreWriterOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Pins the {@code BulkWriter} defects the sink works around, against the client library as the
 * build resolves it, so a release that fixes one fails here and its workaround in {@link
 * FirestoreWriter} or {@link DefaultFirestoreDatabaseAccessFactory} is then re-examined rather than
 * kept on faith.
 *
 * <p>It also holds two defects that google-cloud-firestore 3.56.0 fixed. The options accept a rate
 * below the library's batch size only because of the second fix, so a regression fails here.
 *
 * <p>All of it is client-side logic, so the emulator is a faithful stage. The failed-write test
 * asserts an absence with a short wait beside a positive control that completes in milliseconds on
 * the same emulator: the wait bounds how long the absence is observed, not how long a healthy write
 * takes.
 */
class BulkWriterDefectsITCase extends AbstractFirestoreEmulatorITCase {

    /** How long a write that the defect strands is watched for, beside a control that answers. */
    private static final long ABSENCE_SECONDS = 3;

    private ScheduledExecutorService executor;
    private String collection;

    @BeforeEach
    void setUp() throws Exception {
        executor = Executors.newSingleThreadScheduledExecutor();
        collection = uniqueCollection();
    }

    @AfterEach
    void tearDown() {
        executor.shutdownNow();
    }

    @Test
    void failedWritesKeepTheirPendingSlotsUntilNothingMoreIsSent() throws Exception {
        List<ApiFuture<WriteResult>> seed = new ArrayList<>();
        BulkWriter seeding = bulkWriter();
        for (int i = 0; i < FirestoreWriter.PENDING_OPERATION_LIMIT; i++) {
            seed.add(seeding.set(client().document(collection + "/d" + i), Map.of("v", 1L)));
        }
        seeding.flush();
        for (ApiFuture<WriteResult> future : seed) {
            future.get(30, TimeUnit.SECONDS);
        }

        BulkWriter bulkWriter = bulkWriter();
        refuse(bulkWriter, 0, FirestoreWriter.PENDING_OPERATION_LIMIT - 1);

        // One slot short of the ceiling the same BulkWriter still sends: the ceiling is 500.
        ApiFuture<WriteResult> below =
                bulkWriter.set(client().document(collection + "/below"), Map.of("v", 1L));
        bulkWriter.flush();
        assertThat(below.get(30, TimeUnit.SECONDS)).isNotNull();

        refuse(bulkWriter, FirestoreWriter.PENDING_OPERATION_LIMIT - 1, 1);
        ApiFuture<WriteResult> stranded =
                bulkWriter.set(client().document(collection + "/after"), Map.of("v", 1L));
        bulkWriter.flush();
        assertThatThrownBy(() -> stranded.get(ABSENCE_SECONDS, TimeUnit.SECONDS))
                .as("a write after %s failures", FirestoreWriter.PENDING_OPERATION_LIMIT)
                .isInstanceOf(TimeoutException.class);

        BulkWriter replacement = bulkWriter();
        ApiFuture<WriteResult> control =
                replacement.set(client().document(collection + "/control"), Map.of("v", 1L));
        replacement.flush();
        assertThat(control.get(30, TimeUnit.SECONDS)).isNotNull();
    }

    @Test
    void aSynchronousRefusalLeavesTheRestOfTheBatchIntact() throws Exception {
        BulkWriter bulkWriter = bulkWriter();
        ApiFuture<WriteResult> before =
                bulkWriter.set(client().document(collection + "/before"), Map.of("v", 1L));
        assertThatThrownBy(
                        () ->
                                bulkWriter.set(
                                        client().document(collection + "/refused"),
                                        Map.of("v", (short) 1)))
                .isInstanceOf(IllegalArgumentException.class);
        ApiFuture<WriteResult> after =
                bulkWriter.set(client().document(collection + "/after"), Map.of("v", 1L));
        ApiFuture<Void> flush = bulkWriter.flush();

        assertThat(before.get(30, TimeUnit.SECONDS)).isNotNull();
        assertThat(after.get(30, TimeUnit.SECONDS)).isNotNull();
        flush.get(30, TimeUnit.SECONDS);
        assertThat(read(collection + "/after").exists()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 19})
    void aRateBelowTheBatchSizeSendsMoreWritesThanTheRate(int maxOpsPerSecond) throws Exception {
        assertThat(maxOpsPerSecond).isLessThan(BulkWriter.MAX_BATCH_SIZE);
        BulkWriter throttled = bulkWriter(maxOpsPerSecond);
        List<ApiFuture<WriteResult>> writes = new ArrayList<>();
        for (int i = 0; i <= maxOpsPerSecond; i++) {
            writes.add(throttled.set(client().document(collection + "/d" + i), Map.of("v", 1L)));
        }
        throttled.flush();
        for (ApiFuture<WriteResult> future : writes) {
            assertThat(future.get(30, TimeUnit.SECONDS)).isNotNull();
        }
    }

    /**
     * The defect behind the sink's default ceiling, and behind its rate for disabled throttling.
     */
    @Test
    void theLibrarysOwnUncappedRatesOverflowItsRateLimiter() throws Exception {
        assertThat(refusals(BulkWriterOptions.builder().setThrottlingEnabled(false), Duration.ZERO))
                .as("throttling disabled, from the start")
                .isPositive();
        assertThat(refusals(BulkWriterOptions.builder(), Duration.ofHours(4)))
                .as("no ceiling, four hours in")
                .isPositive();
        assertThat(refusals(BulkWriterOptions.builder(), Duration.ofHours(3)))
                .as("no ceiling, three hours in")
                .isZero();
    }

    @Test
    void theSinksDefaultRatesKeepRefillingUnderSteadyTraffic() throws Exception {
        for (FirestoreWriterOptions options :
                List.of(
                        FirestoreWriterOptions.defaults(),
                        FirestoreWriterOptions.builder().throttlingEnabled(false).build())) {
            for (Duration age : List.of(Duration.ZERO, Duration.ofHours(4), Duration.ofDays(3))) {
                assertThat(refusals(sinkOptions(options), age))
                        .as("%s at age %s", options, age)
                        .isZero();
            }
        }
    }

    /** What the ceiling leaves: the documented pause after which the job has to restart. */
    @Test
    void aPauseOverflowsTheRateLimiterUnderTheSinksCeilings() throws Exception {
        FirestoreWriterOptions unthrottled =
                FirestoreWriterOptions.builder().throttlingEnabled(false).build();

        assertThat(sendsAfterPause(FirestoreWriterOptions.defaults(), Duration.ofHours(59)))
                .isTrue();
        assertThat(sendsAfterPause(FirestoreWriterOptions.defaults(), Duration.ofHours(60)))
                .isFalse();
        assertThat(sendsAfterPause(unthrottled, Duration.ofHours(29))).isTrue();
        assertThat(sendsAfterPause(unthrottled, Duration.ofHours(30))).isFalse();
    }

    private BulkWriterOptions.Builder sinkOptions(FirestoreWriterOptions options) {
        return DefaultFirestoreDatabaseAccessFactory.bulkWriterOptions(options, executor)
                .toBuilder();
    }

    /**
     * Sends a write a second for {@code age}, then 400 a second for a minute, and counts the
     * refusals in that minute. The minute asks for more than any of the sink's ceilings holds in
     * reserve, so it passes only if the limiter refills, and for less than the 500 a second a new
     * limiter allows. The time is passed in, so nothing waits.
     */
    private int refusals(BulkWriterOptions.Builder options, Duration age) throws Exception {
        Limiter limiter = new Limiter(options);
        long begin = age.toMillis();
        for (long at = 0; at < begin; at += 1_000) {
            limiter.tryMakeRequest(1, at);
        }
        int refused = 0;
        for (long at = begin; at < begin + 60_000; at += 10) {
            if (!limiter.tryMakeRequest(4, at)) {
                refused++;
            }
        }
        return refused;
    }

    /** Whether the writes of the ten minutes after a pause that follows a full ramp-up are sent. */
    private boolean sendsAfterPause(FirestoreWriterOptions options, Duration pause)
            throws Exception {
        Limiter limiter = new Limiter(sinkOptions(options));
        // Not on the ramp-up's own time: a write a second until the rate has reached its ceiling.
        long at = 0;
        for (; at < Duration.ofHours(2).toMillis(); at += 1_000) {
            assertThat(limiter.tryMakeRequest(1, at)).isTrue();
        }
        at += pause.toMillis();
        for (long end = at + Duration.ofMinutes(10).toMillis(); at < end; at += 100) {
            if (!limiter.tryMakeRequest(BulkWriter.MAX_BATCH_SIZE, at)) {
                return false;
            }
        }
        return true;
    }

    /** The package-private rate limiter of a {@code BulkWriter}, on times since its creation. */
    private final class Limiter {

        private final Object limiter;
        private final Method tryMakeRequest;
        private final long start;

        private Limiter(BulkWriterOptions.Builder options) throws Exception {
            BulkWriter bulkWriter = client().bulkWriter(options.setExecutor(executor).build());
            Method accessor = BulkWriter.class.getDeclaredMethod("getRateLimiter");
            accessor.setAccessible(true);
            limiter = accessor.invoke(bulkWriter);
            tryMakeRequest = limiter.getClass().getMethod("tryMakeRequest", int.class, long.class);
            tryMakeRequest.setAccessible(true);
            Field startTime = limiter.getClass().getDeclaredField("startTimeMillis");
            startTime.setAccessible(true);
            start = startTime.getLong(limiter);
        }

        private boolean tryMakeRequest(int writes, long sinceStart) throws Exception {
            return (boolean) tryMakeRequest.invoke(limiter, writes, start + sinceStart);
        }
    }

    /** Sends {@code count} creates of seeded documents from {@code first}, each refused. */
    private void refuse(BulkWriter bulkWriter, int first, int count) {
        List<ApiFuture<WriteResult>> refused = new ArrayList<>();
        for (int i = first; i < first + count; i++) {
            refused.add(bulkWriter.create(client().document(collection + "/d" + i), Map.of()));
        }
        bulkWriter.flush();
        for (ApiFuture<WriteResult> future : refused) {
            assertThatThrownBy(() -> future.get(30, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class);
        }
    }

    private BulkWriter bulkWriter() {
        return client().bulkWriter(BulkWriterOptions.builder().setExecutor(executor).build());
    }

    private BulkWriter bulkWriter(int maxOpsPerSecond) {
        return client().bulkWriter(
                        BulkWriterOptions.builder()
                                .setMaxOpsPerSecond(maxOpsPerSecond)
                                .setExecutor(executor)
                                .build());
    }
}
