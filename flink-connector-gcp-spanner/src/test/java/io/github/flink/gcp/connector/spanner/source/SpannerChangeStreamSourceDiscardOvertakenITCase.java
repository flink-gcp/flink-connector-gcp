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

package io.github.flink.gcp.connector.spanner.source;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.AccessExecutionVertex;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.operators.StreamMap;
import org.apache.flink.streaming.runtime.tasks.StreamTask;
import org.apache.flink.test.junit5.InjectMiniCluster;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.Collector;

import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;
import io.github.flink.gcp.connector.spanner.source.changestream.enumerator.SpannerChangeStreamCoordinatorClient;
import io.github.flink.gcp.connector.spanner.source.changestream.reader.RestoreScriptedQueryClientFactory;
import io.github.flink.gcp.connector.spanner.source.changestream.reader.RestoreScriptedQueryClientFactory.Run;
import io.github.flink.gcp.connector.spanner.source.changestream.reader.RestoreScriptedQueryClientFactory.Step;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.testutils.Awaits;
import io.github.flink.gcp.connector.testutils.FlinkVersions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

import static io.github.flink.gcp.connector.spanner.source.changestream.reader.RestoreScriptedQueryClientFactory.INITIAL;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Restores a job from an unaligned checkpoint whose barrier overtook a retention fallback's
 * instruction to discard the restored reader splits (#2409).
 *
 * <p>The first job checkpoints a ledger two hours old. The second restores it under a one-hour
 * retention, so the coordinator falls back to a fresh ledger and tells the reader to discard what
 * it restored. An operator chained to the source holds the task thread in a timer mail until that
 * instruction is queued behind it and the checkpoint's trigger is queued too, which makes the
 * mailbox, not timing, decide which of the two the reader handles first. A failure after that
 * checkpoint completes restarts the second job's reader from it while the coordinator stays, and
 * the third job restores the same checkpoint; neither may read the discarded ledger.
 */
@Timeout(300)
class SpannerChangeStreamSourceDiscardOvertakenITCase {

    @RegisterExtension
    static final MiniClusterExtension CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(2)
                            .build());

    private static final String EVENT_MAIL = "dispatch operator event";
    private static final String CHECKPOINT_MAIL = "checkpoint ";

    private static final Map<String, Hold> HOLDS = new ConcurrentHashMap<>();
    private static final Map<String, CountDownLatch> INITIALIZATIONS = new ConcurrentHashMap<>();
    private static final Map<String, AtomicBoolean> FAILURES = new ConcurrentHashMap<>();
    private static final Map<String, Run> SCRIPTS = new ConcurrentHashMap<>();

    /** The size of the script's log when the injected failure was thrown, or -1. */
    private static final Map<String, AtomicInteger> FAILED_AT = new ConcurrentHashMap<>();

    @TempDir Path temporary;

    @Test
    void aCheckpointWhoseTriggerOvertakesTheDiscardDoesNotRestoreTheDiscardedLedger(
            @InjectMiniCluster MiniCluster cluster) throws Exception {
        String run = UUID.randomUUID().toString();
        Run script =
                RestoreScriptedQueryClientFactory.register(run)
                        .partition(
                                INITIAL,
                                20,
                                Step.data(1),
                                Step.await("second-record"),
                                Step.data(2),
                                Step.await("never"));
        SCRIPTS.put(run, script);
        Supplier<String> diagnosis = () -> "log=" + script.log;

        JobClient first = start(run, Duration.ofDays(7), false, null);
        awaitRunning(cluster, first);
        Awaits.await(
                "the first ledger to read",
                Duration.ofSeconds(30),
                () -> script.reached.contains(INITIAL + ":second-record"),
                diagnosis);
        String expiring = cluster.triggerCheckpoint(first.getJobID()).get(60, TimeUnit.SECONDS);
        stop(first);

        Hold hold = new Hold();
        HOLDS.put(run, hold);
        AtomicBoolean failure = new AtomicBoolean();
        FAILURES.put(run, failure);
        AtomicInteger failedAt = new AtomicInteger(-1);
        FAILED_AT.put(run, failedAt);
        CountDownLatch initialization = new CountDownLatch(1);
        INITIALIZATIONS.put(run, initialization);
        Instant fallbackNotBefore = Instant.now();
        int secondStart = script.log.size();
        JobClient second = start(run, Duration.ofHours(1), true, expiring);
        String overtaken;
        try {
            awaitRunning(cluster, second);
            assertThat(hold.entered.await(30, TimeUnit.SECONDS)).as(hold::toString).isTrue();
            initialization.countDown();
            assertThat(hold.eventQueued.await(30, TimeUnit.SECONDS))
                    .as(() -> "the initialization event to queue behind the held mail: " + hold)
                    .isTrue();
            overtaken = cluster.triggerCheckpoint(second.getJobID()).get(60, TimeUnit.SECONDS);
            assertThat(hold.released.await(30, TimeUnit.SECONDS)).as(hold::toString).isTrue();

            // The next record fails the task: Flink restarts its region from the checkpoint just
            // completed and keeps the coordinator.
            Awaits.await(
                    "the second job to open the fallback ledger",
                    Duration.ofSeconds(30),
                    () -> opensFrom(script, secondStart, fallbackNotBefore),
                    diagnosis);
            failure.set(true);
            script.open("second-record");
            Awaits.await(
                    "the restarted reader to open the fallback ledger",
                    Duration.ofSeconds(60),
                    () ->
                            failedAt.get() >= 0
                                    && opensFrom(script, failedAt.get(), fallbackNotBefore),
                    diagnosis);
        } finally {
            stop(second);
        }
        assertThat(hold.failure).as(hold::toString).isNull();
        // From Flink 2.1 an unaligned checkpoint's trigger is an urgent mail, which overtakes the
        // initialization. From 2.5 (FLINK-41442) operator events are urgent too and keep their
        // place. A patch release that carries the fix fails here; #2411 says what to update then.
        boolean triggerOvertakes = FlinkVersions.isAtLeast(2, 1) && !FlinkVersions.isAtLeast(2, 5);
        assertThat(hold.queueOrder.get(0))
                .as(hold::toString)
                .startsWith(triggerOvertakes ? CHECKPOINT_MAIL : EVENT_MAIL);

        assertThat(opens(script, failedAt.get()))
                .as("after the failover: %s", diagnosis.get())
                .allSatisfy(position -> assertThat(position).isAfterOrEqualTo(fallbackNotBefore));

        int third = script.log.size();
        JobClient restored = start(run, Duration.ofHours(1), false, overtaken);
        try {
            awaitRunning(cluster, restored);
            Awaits.await(
                    "the restored job to open the fallback ledger",
                    Duration.ofSeconds(60),
                    () -> opensFrom(script, third, fallbackNotBefore),
                    diagnosis);
        } finally {
            stop(restored);
        }
        assertThat(opens(script, third))
                .as(diagnosis.get())
                .isNotEmpty()
                .allSatisfy(position -> assertThat(position).isAfterOrEqualTo(fallbackNotBefore));
    }

    /** Whether a query opened at or after {@code notBefore} after entry {@code from} of the log. */
    private static boolean opensFrom(Run script, int from, Instant notBefore) {
        return opens(script, from).stream().anyMatch(position -> !position.isBefore(notBefore));
    }

    /** The positions at which queries opened after entry {@code from} of the log. */
    private static List<Instant> opens(Run script, int from) {
        List<Instant> positions = new ArrayList<>();
        List<String> log;
        synchronized (script.log) {
            log = new ArrayList<>(script.log.subList(from, script.log.size()));
        }
        String prefix = "open " + INITIAL + " at ";
        for (String line : log) {
            if (line.startsWith(prefix)) {
                positions.add(Instant.parse(line.substring(prefix.length())));
            }
        }
        return positions;
    }

    private JobClient start(String run, Duration retention, boolean held, String restorePath)
            throws Exception {
        Configuration config = new Configuration();
        if (held) {
            config.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
            config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 1);
            config.set(
                    RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY,
                    Duration.ofMillis(100));
        } else {
            config.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        }
        config.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        config.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        config.set(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY,
                temporary.resolve("checkpoints").toUri().toString());
        config.set(CheckpointingOptions.ENABLE_UNALIGNED, true);
        config.set(CheckpointingOptions.ALIGNED_CHECKPOINT_TIMEOUT, Duration.ZERO);
        if (restorePath != null) {
            config.set(StateRecoveryOptions.SAVEPOINT_PATH, restorePath);
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
        // Only the checkpoints the test triggers.
        env.enableCheckpointing(Duration.ofHours(1).toMillis());
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(Duration.ofHours(1).toMillis());
        env.setParallelism(1);
        env.fromSource(
                        SpannerChangeStreamSource.<String>builder()
                                .database(DatabaseDestination.of("project", "instance", "database"))
                                .changeStreamName("changes")
                                .deserializer(new Sequences())
                                .startPosition(StartPosition.ago(Duration.ofHours(2)))
                                .resumeFallback(StartPosition.latest())
                                .coordinatorClientFactory(
                                        clientMetrics -> new RetentionClient(run, retention, held))
                                .queryClientFactory(new RestoreScriptedQueryClientFactory(run))
                                .build(),
                        WatermarkStrategy.noWatermarks(),
                        "spanner")
                .uid("spanner")
                .transform("hold", Types.STRING, new HoldingMap(run))
                .uid("hold")
                .sinkTo(new DiscardingSink<>())
                .uid("sink");
        return env.executeAsync("discard-overtaken");
    }

    private static void stop(JobClient job) throws Exception {
        job.cancel().get(30, TimeUnit.SECONDS);
        Awaits.await(
                "the job to stop",
                Duration.ofSeconds(30),
                () -> status(job).isGloballyTerminalState());
    }

    private static JobStatus status(JobClient job) {
        try {
            return job.getJobStatus().get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            return JobStatus.FAILED;
        }
    }

    private static void awaitRunning(MiniCluster cluster, JobClient job)
            throws InterruptedException {
        Awaits.await(
                "every task to run",
                Duration.ofSeconds(30),
                () -> {
                    if (status(job) != JobStatus.RUNNING) {
                        return false;
                    }
                    try {
                        for (AccessExecutionVertex vertex :
                                cluster.getExecutionGraph(job.getJobID())
                                        .get(5, TimeUnit.SECONDS)
                                        .getAllExecutionVertices()) {
                            if (vertex.getExecutionState() != ExecutionState.RUNNING) {
                                return false;
                            }
                        }
                        return true;
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                });
    }

    /** Reports a fixed retention, after the test opens its gate when the job is held. */
    private static final class RetentionClient implements SpannerChangeStreamCoordinatorClient {

        private final String run;
        private final Duration retention;
        private final boolean held;

        private RetentionClient(String run, Duration retention, boolean held) {
            this.run = run;
            this.retention = retention;
            this.held = held;
        }

        @Override
        public Duration initialize() throws InterruptedException {
            if (held && !INITIALIZATIONS.get(run).await(60, TimeUnit.SECONDS)) {
                throw new IllegalStateException("The test never released initialization.");
            }
            return retention;
        }

        @Override
        public void close() {}
    }

    /** What the held mail observed of the task's mailbox. */
    private static final class Hold {
        private final AtomicBoolean armed = new AtomicBoolean(true);
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch eventQueued = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private volatile List<String> queueOrder = new ArrayList<>();
        private volatile Throwable failure;

        @Override
        public String toString() {
            return "hold{queue=" + queueOrder + ", failure=" + failure + '}';
        }

        /**
         * Runs in a mail on the task thread and returns once the checkpoint's trigger is queued, so
         * that the mailbox's own order decides what the task handles next.
         */
        private void hold(StreamTask<?, ?> task) {
            entered.countDown();
            try {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                while (System.nanoTime() < deadline) {
                    List<String> queued = queued(task);
                    if (queued.stream().anyMatch(mail -> mail.startsWith(EVENT_MAIL))) {
                        eventQueued.countDown();
                    }
                    List<String> relevant = new ArrayList<>();
                    for (String mail : queued) {
                        if (mail.startsWith(EVENT_MAIL) || mail.startsWith(CHECKPOINT_MAIL)) {
                            relevant.add(mail);
                        }
                    }
                    queueOrder = relevant;
                    if (relevant.stream().anyMatch(mail -> mail.startsWith(CHECKPOINT_MAIL))) {
                        return;
                    }
                    Thread.sleep(5);
                }
                failure = new AssertionError("The checkpoint's trigger was never queued.");
            } catch (Throwable e) {
                failure = e;
            } finally {
                released.countDown();
            }
        }

        /** The descriptions of the mails queued in the task's mailbox, in the order it serves. */
        private static List<String> queued(StreamTask<?, ?> task) throws Exception {
            Object processor = field(StreamTask.class, "mailboxProcessor").get(task);
            Object mailbox = field(processor.getClass(), "mailbox").get(processor);
            ReentrantLock lock = (ReentrantLock) field(mailbox.getClass(), "lock").get(mailbox);
            List<String> descriptions = new ArrayList<>();
            lock.lock();
            try {
                // With FLINK-41442, urgent mails wait in a queue of their own, served first. Asked
                // of the class, so that a patch release carrying it fails on the order instead.
                boolean separateUrgentQueue =
                        Arrays.stream(mailbox.getClass().getDeclaredFields())
                                .anyMatch(field -> field.getName().equals("urgentQueue"));
                for (String queue :
                        separateUrgentQueue ? List.of("urgentQueue", "queue") : List.of("queue")) {
                    for (Object mail :
                            (Collection<?>) field(mailbox.getClass(), queue).get(mailbox)) {
                        descriptions.add(mail.toString());
                    }
                }
            } finally {
                lock.unlock();
            }
            return descriptions;
        }

        private static Field field(Class<?> type, String name) throws NoSuchFieldException {
            for (Class<?> current = type; current != null; current = current.getSuperclass()) {
                try {
                    Field field = current.getDeclaredField(name);
                    field.setAccessible(true);
                    return field;
                } catch (NoSuchFieldException e) {
                    // Declared on a superclass.
                }
            }
            throw new NoSuchFieldException(type + "#" + name);
        }
    }

    /**
     * A pass-through map whose first open in a held job holds the task thread in a timer mail, and
     * that fails once on a record when the test asks it to.
     */
    private static final class HoldingMap extends StreamMap<String, String> {

        private static final long serialVersionUID = 1L;

        private final String run;

        HoldingMap(String run) {
            super(new Identity(run));
            this.run = run;
        }

        @Override
        public void open() throws Exception {
            super.open();
            Hold hold = HOLDS.get(run);
            if (hold != null && hold.armed.compareAndSet(true, false)) {
                StreamTask<?, ?> task = getContainingTask();
                getProcessingTimeService()
                        .registerTimer(
                                getProcessingTimeService().getCurrentProcessingTime(),
                                timestamp -> hold.hold(task));
            }
        }
    }

    private static final class Identity implements MapFunction<String, String> {

        private static final long serialVersionUID = 1L;

        private final String run;

        Identity(String run) {
            this.run = run;
        }

        @Override
        public String map(String value) {
            AtomicBoolean failure = FAILURES.get(run);
            if (failure != null && failure.compareAndSet(true, false)) {
                FAILED_AT.get(run).set(SCRIPTS.get(run).log.size());
                throw new IllegalStateException("The test fails this task once.");
            }
            return value;
        }
    }

    private static final class Sequences
            implements SpannerChangeStreamDeserializationSchema<String> {

        private static final long serialVersionUID = 1L;

        @Override
        public void deserialize(DataChangeRecord record, Collector<String> out) {
            out.collect(record.getRecordSequence());
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return TypeInformation.of(String.class);
        }
    }
}
