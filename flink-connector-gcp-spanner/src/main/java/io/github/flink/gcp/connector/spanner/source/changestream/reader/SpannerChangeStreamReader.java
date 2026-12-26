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

package io.github.flink.gcp.connector.spanner.source.changestream.reader;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.lifecycle.Closers;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.SpannerClientMetrics;
import io.github.flink.gcp.connector.spanner.source.SpannerChangeStreamSourceConfig;
import io.github.flink.gcp.connector.spanner.source.changestream.ChangeStreamPartitionSplit;
import io.github.flink.gcp.connector.spanner.source.changestream.ChangeStreamPartitionSplitState;
import io.github.flink.gcp.connector.spanner.source.changestream.ChildPartitionsEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.PartitionFinishedAckEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.PartitionFinishedEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.PartitionProgressEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.PartitionsRestoredEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.ReaderPolledEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.SpannerChangeStreamInitializationEvent;
import io.github.flink.gcp.connector.spanner.source.changestream.SpannerChangeStreamRecordFilter;
import io.github.flink.gcp.connector.spanner.source.changestream.SpannerChangeStreamWatermarkEvent;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerChangeStreamDeserializationSchema;
import io.opentelemetry.api.OpenTelemetry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/**
 * Reads several Spanner Change Streams partition queries concurrently in one source subtask.
 *
 * <h2>Threading, and the one-slot handover</h2>
 *
 * <p>Two threads meet here. The client's callback thread delivers a record, a completion or a
 * failure; the task thread drains it in {@link #pollNext}. They meet at exactly one place per query
 * — {@code ActiveQuery.handover}, an {@code AtomicReference} holding <b>at most one undrained
 * result</b>. The callback publishes with a compare-and-set and throws if it finds the slot
 * occupied, because a second undrained result would mean the query had resumed before the mailbox
 * consumed the first, and the memory this reader holds would stop being bounded.
 *
 * <p>That bound is what the callback's {@code PAUSE} return buys, and it is why {@code resume()} is
 * called from {@code pollNext} <em>after</em> the result has been emitted, never from the callback.
 * Everything Flink-facing — collecting to the output, sending coordinator events, advancing split
 * progress — happens on the task thread as a result, so no user code and no Flink output is ever
 * reached from a client thread.
 *
 * <p>{@link #isAvailable()} is the other crossing: the callback completes the future and {@code
 * pollNext} replaces it once it has drained everything. Both sides hold {@code availabilityLock}
 * for that, which is the only lock in this class.
 *
 * <h2>Capacity</h2>
 *
 * <p>At most {@code maxConcurrentQueriesPerSubtask} queries are open at once. Splits beyond that
 * sit in a FIFO that is part of {@link #snapshotState}, so a restored reader that was over capacity
 * stays over capacity rather than dropping the excess. A split is requested from the enumerator
 * only when active and queued together leave room, and only one request is ever outstanding.
 *
 * <h2>What ends a query, and what that reports</h2>
 *
 * <p>A query that fails <b>fails the task and keeps its split</b>: the split is still in {@link
 * #snapshotState}, so recovery re-opens it at the checkpointed position. Only a query that ended
 * successfully sends a {@link PartitionFinishedEvent}, because that event is what lets the
 * coordinator schedule the partition's children — sending it for a failed query would advance the
 * lineage past a partition nobody finished reading.
 *
 * <h2>A finish stays checkpointed until the coordinator acknowledges it</h2>
 *
 * <p>Flink restores reader-to-coordinator events sent between the coordinator's snapshot and this
 * reader's barrier into neither side, so a finish sent there would leave the partition running in
 * the restored ledger with no reader holding it. A finished split therefore stays in {@link
 * #snapshotState}, with the child-partitions reports it forwarded, until a {@link
 * PartitionFinishedAckEvent} arrives. A restored reader sends those reports and the finish again
 * once the coordinator is initialized, and the coordinator applies them only if it has not already.
 * Flink holds the acknowledgement itself back until this reader's barrier, so the split is in the
 * snapshot of any checkpoint whose coordinator snapshot missed the finish. This is Flink CDC's
 * {@code finishedUnackedSplits}. A re-sent finish says that nothing was emitted: what the earlier
 * attempt emitted before the restored checkpoint is downstream already.
 *
 * <p>Flink creates a split output for every split a reader restores, finished ones included, and
 * this reader otherwise releases an output only when a query finishes. It therefore releases the
 * output of each restored finished split, and of each restored split it drops, at the top of the
 * next {@link #pollNext(ReaderOutput)}, unless a split with the same id is queued or running again
 * by then: that split shares the output, and its own finish releases it. In streaming execution,
 * Flink fails the task on releasing an output it does not hold, so no output is released twice. An
 * output nothing emits to would otherwise stay registered for the task attempt and, under a
 * timestamp-based watermark strategy without idleness, hold the split-local watermark at {@code
 * Long.MIN_VALUE}; the coordinator's source watermark, which goes through the main output, is
 * unaffected.
 *
 * <h2>Progress reports</h2>
 *
 * <p>The coordinator learns positions from two reports, never from one event per record. When a
 * checkpoint completes, the reader sends the positions it snapshotted for it, as Flink CDC's {@code
 * IncrementalSourceReaderWithCommit} commits its offsets, and the coordinator's watermark frontier
 * follows those. At most once a second it also sends its current positions, which the coordinator
 * uses only while the job completes no checkpoint, so it stops sending them once a checkpoint
 * completes. From {@link #start} it names the unfinished splits it restored, so that a coordinator
 * a region failover kept can take back a finish its ledger still holds as pending.
 *
 * <h2>Time</h2>
 *
 * <p>A data record is emitted at its own commit timestamp. The watermark is not this reader's to
 * compute: the coordinator owns the unfinished-ledger frontier and broadcasts it, and this reader
 * emits it through the <em>main</em> source output rather than a per-split one, so a partition no
 * reader currently holds still counts toward Flink's minimum. Heartbeats never reach the user
 * deserializer; they advance the position this reader reports back to the coordinator.
 *
 * <p>Queries do not open until the coordinator's initialization event arrives, because a restored
 * split must not reach Spanner before the coordinator has decided whether its position is still
 * within retention.
 *
 * <h2>Restored splits of a discarded ledger</h2>
 *
 * <p>Every split carries the generation of the ledger that created it, and the initialization event
 * names the coordinator's. The reader drops each restored split of another generation, queued or
 * finished, before it opens a query or reports a restored finish: the coordinator discarded that
 * ledger when it fell back from expired positions. Until then it keeps every restored finished
 * split in restore order, because after rescaling one reader can restore a discarded ledger's
 * finished split and the current ledger's under the same id. Reports sent before the initialization
 * name each split's generation, and so do the positions a snapshot records for a completion to
 * report, since a snapshot can capture the restored splits before the initialization drops them.
 *
 * <p>See {@code docs/adr/0101} for the evidence behind these choices, and {@code docs/adr/0099} for
 * the coordinator protocol these events belong to.
 */
@Internal
public final class SpannerChangeStreamReader<T>
        implements SourceReader<T, ChangeStreamPartitionSplit> {

    private static final Logger LOG = LoggerFactory.getLogger(SpannerChangeStreamReader.class);

    /** How often, at most, the reader reports its current positions. */
    private static final long LIVE_PROGRESS_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);

    /** How many snapshots' positions, at most, wait for a completion to report them. */
    private static final int MAX_RECORDED_CHECKPOINTS = 16;

    private final SourceReaderContext context;
    private final DatabaseDestination database;
    private final int maximumQueries;
    private final SpannerChangeStreamQueryClient client;
    private final SpannerChangeStreamReaderMetrics metrics;
    private final SpannerChangeStreamRecordEmitter<T> emitter;
    private final Deque<ChangeStreamPartitionSplit> queued = new ArrayDeque<>();
    private final Map<String, ActiveQuery> active = new LinkedHashMap<>();

    /** Finished splits the coordinator has not acknowledged, in finish order. */
    private final Map<String, ChangeStreamPartitionSplit> finishedUnacknowledged =
            new LinkedHashMap<>();

    /**
     * Restored finished splits, in restore order, until the initialization keeps those of the
     * coordinator's ledger generation; two can share an id, so they are not keyed by it.
     */
    private final List<ChangeStreamPartitionSplit> restoredFinished = new ArrayList<>();

    /** Restored splits no query will finish, whose outputs Flink created and nothing released. */
    private final Set<String> outputsToRelease = new LinkedHashSet<>();

    private final Object availabilityLock = new Object();
    private CompletableFuture<Void> availability = new CompletableFuture<>();

    private boolean started;
    private boolean coordinatorInitialized;
    private boolean requestOutstanding;
    private boolean noMoreSplits;

    /** Positions each checkpoint's snapshot recorded, until a completion reports them. */
    private final TreeMap<Long, List<PartitionProgressEvent.Progress>> checkpointProgress =
            new TreeMap<>();

    private final LongSupplier nanoTime;
    private long lastLiveReportNanos;
    private long maxCompletedCheckpointId = Long.MIN_VALUE;
    private long pendingSourceWatermark = Long.MIN_VALUE;
    private long emittedSourceWatermark = Long.MIN_VALUE;
    private boolean sourceWatermarkPending;

    /**
     * The latest checkpoint whose snapshot this reader took and has not yet reported from a poll,
     * or {@code Long.MIN_VALUE}. The report tells the coordinator the reader is still running.
     */
    private long unreportedSnapshot = Long.MIN_VALUE;

    private volatile boolean closed;

    /**
     * Creates the reader and its client.
     *
     * @param context the reader context
     * @param config the source's configuration
     * @param openTelemetry the instance the client records spans into, or {@code null} when tracing
     *     is off
     * @throws Exception if the client cannot be created
     */
    public SpannerChangeStreamReader(
            SourceReaderContext context,
            SpannerChangeStreamSourceConfig<T> config,
            @Nullable OpenTelemetry openTelemetry)
            throws Exception {
        this(
                context,
                config.getDatabase(),
                config.getDeserializer(),
                config.getRecordFilter(),
                config.getMaxConcurrentQueriesPerSubtask(),
                config.getQueryClientFactory()
                        .create(clientMetrics(context, config), openTelemetry));
    }

    /**
     * Registers the client metrics on the reader's group, before the client exists: its factory
     * reads the dialect while it builds it.
     *
     * <p>The reader's client creates a session for its database handle and sends every dialect read
     * and Change Streams query as a streaming query.
     */
    @Nullable
    private static ClientMetrics clientMetrics(
            SourceReaderContext context, SpannerChangeStreamSourceConfig<?> config) {
        return config.isExportClientMetricsToFlink() && context.metricGroup() != null
                ? SpannerClientMetrics.register(
                        context.metricGroup(),
                        SpannerClientMetrics.CREATE_SESSION,
                        SpannerClientMetrics.EXECUTE_STREAMING_SQL)
                : null;
    }

    @VisibleForTesting
    SpannerChangeStreamReader(
            SourceReaderContext context,
            DatabaseDestination database,
            SpannerChangeStreamDeserializationSchema<T> deserializer,
            int maximumQueries,
            SpannerChangeStreamQueryClient client) {
        this(
                context,
                database,
                deserializer,
                SpannerChangeStreamRecordFilter.none(),
                maximumQueries,
                client);
    }

    @VisibleForTesting
    SpannerChangeStreamReader(
            SourceReaderContext context,
            DatabaseDestination database,
            SpannerChangeStreamDeserializationSchema<T> deserializer,
            SpannerChangeStreamRecordFilter recordFilter,
            int maximumQueries,
            SpannerChangeStreamQueryClient client) {
        this(
                context,
                database,
                deserializer,
                recordFilter,
                Preconditions.checkNotNull(recordFilter, "recordFilter must not be null")
                        .hasFilters(),
                maximumQueries,
                client);
    }

    @VisibleForTesting
    SpannerChangeStreamReader(
            SourceReaderContext context,
            DatabaseDestination database,
            SpannerChangeStreamDeserializationSchema<T> deserializer,
            SpannerChangeStreamRecordFilter recordFilter,
            boolean filtersActive,
            int maximumQueries,
            SpannerChangeStreamQueryClient client) {
        this(
                context,
                database,
                deserializer,
                recordFilter,
                filtersActive,
                maximumQueries,
                client,
                System::nanoTime);
    }

    @VisibleForTesting
    SpannerChangeStreamReader(
            SourceReaderContext context,
            DatabaseDestination database,
            SpannerChangeStreamDeserializationSchema<T> deserializer,
            SpannerChangeStreamRecordFilter recordFilter,
            boolean filtersActive,
            int maximumQueries,
            SpannerChangeStreamQueryClient client,
            LongSupplier nanoTime) {
        this.nanoTime = Preconditions.checkNotNull(nanoTime, "nanoTime must not be null");
        this.context = Preconditions.checkNotNull(context, "context must not be null");
        this.database = Preconditions.checkNotNull(database, "database must not be null");
        Preconditions.checkArgument(maximumQueries > 0, "maximumQueries must be positive");
        this.maximumQueries = maximumQueries;
        this.client = Preconditions.checkNotNull(client, "client must not be null");
        this.metrics = new SpannerChangeStreamReaderMetrics(context.metricGroup());
        this.emitter =
                new SpannerChangeStreamRecordEmitter<>(
                        deserializer, recordFilter, filtersActive, context, metrics);
    }

    @Override
    public void start() {
        started = true;
        lastLiveReportNanos = nanoTime.getAsLong();
        if (!queued.isEmpty()) {
            List<PartitionsRestoredEvent.RestoredSplit> restored = new ArrayList<>();
            for (ChangeStreamPartitionSplit split : queued) {
                restored.add(PartitionsRestoredEvent.RestoredSplit.of(split));
            }
            context.sendSourceEventToCoordinator(new PartitionsRestoredEvent(restored));
        }
        startAfterCoordinatorInitialization();
    }

    @Override
    public void handleSourceEvents(SourceEvent sourceEvent) {
        if (sourceEvent instanceof SpannerChangeStreamInitializationEvent) {
            SpannerChangeStreamInitializationEvent initialization =
                    (SpannerChangeStreamInitializationEvent) sourceEvent;
            Preconditions.checkState(
                    !coordinatorInitialized,
                    "Spanner Change Streams reader received initialization more than once.");
            keepRestoredSplitsOf(initialization.getLedgerGeneration());
            acceptSourceWatermark(initialization.getSourceWatermark());
            coordinatorInitialized = true;
            reportRestoredFinishes();
            startAfterCoordinatorInitialization();
            return;
        }
        if (sourceEvent instanceof PartitionFinishedAckEvent) {
            finishedUnacknowledged.remove(((PartitionFinishedAckEvent) sourceEvent).getSplitId());
            signalAvailable();
            return;
        }
        if (sourceEvent instanceof SpannerChangeStreamWatermarkEvent) {
            Preconditions.checkState(
                    coordinatorInitialized,
                    "Spanner Change Streams reader received a watermark before initialization.");
            acceptSourceWatermark(
                    ((SpannerChangeStreamWatermarkEvent) sourceEvent).getSourceWatermark());
            return;
        }
        throw new IllegalArgumentException(
                "Unsupported Spanner Change Streams reader event " + sourceEvent + ".");
    }

    /**
     * Drops the restored splits of a ledger generation other than the coordinator's. No query
     * opened and no split was assigned before initialization, so every queued split is a restored
     * one. A restored finished split's output is already due for release.
     */
    private void keepRestoredSplitsOf(long generation) {
        int dropped = 0;
        for (Iterator<ChangeStreamPartitionSplit> it = queued.iterator(); it.hasNext(); ) {
            ChangeStreamPartitionSplit split = it.next();
            if (split.getLedgerGeneration() != generation) {
                it.remove();
                outputsToRelease.add(split.splitId());
                dropped++;
            }
        }
        for (ChangeStreamPartitionSplit split : restoredFinished) {
            if (split.getLedgerGeneration() == generation) {
                finishedUnacknowledged.put(split.splitId(), split);
            } else {
                dropped++;
            }
        }
        restoredFinished.clear();
        if (dropped > 0) {
            LOG.info(
                    "Dropping {} restored Spanner Change Streams split(s) of a ledger generation"
                            + " other than the coordinator's, {}.",
                    dropped,
                    generation);
            metrics.queued(queued);
            signalAvailable();
        }
    }

    private void startAfterCoordinatorInitialization() {
        if (!started || !coordinatorInitialized) {
            return;
        }
        startQueuedQueries();
        requestIfCapacity();
    }

    @Override
    public InputStatus pollNext(ReaderOutput<T> output) throws Exception {
        reportPolledSnapshot();
        releaseRestoredOutputs(output);
        if (sourceWatermarkPending) {
            output.emitWatermark(new Watermark(pendingSourceWatermark));
            emittedSourceWatermark = pendingSourceWatermark;
            sourceWatermarkPending = false;
            resetAvailability();
            if (sourceWatermarkPending || firstAvailable() != null) {
                return InputStatus.MORE_AVAILABLE;
            }
            return finished() ? InputStatus.END_OF_INPUT : InputStatus.NOTHING_AVAILABLE;
        }
        ActiveQuery query = firstAvailable();
        if (query == null) {
            resetAvailability();
            return finished() ? InputStatus.END_OF_INPUT : InputStatus.NOTHING_AVAILABLE;
        }

        QueryResult result = query.handover.getAndSet(null);
        Preconditions.checkNotNull(result, "available query must have a result");
        if (result.error != null) {
            resetAvailability();
            throw new IOException(queryFailureMessage("read", query.state.toSplit()), result.error);
        }
        if (result.finished) {
            finishQuery(query, output);
        } else {
            emit(result.record, query, output);
            metrics.resumed(query.timing);
            query.handle.resume();
        }
        reportLiveProgressIfDue();
        resetAvailability();
        if (firstAvailable() != null) {
            return InputStatus.MORE_AVAILABLE;
        }
        return finished() ? InputStatus.END_OF_INPUT : InputStatus.NOTHING_AVAILABLE;
    }

    /**
     * Releases the outputs Flink created for restored splits that no query will finish. A split
     * queued or running under the same id shares the output, and its finish releases it.
     */
    private void releaseRestoredOutputs(ReaderOutput<T> output) {
        if (outputsToRelease.isEmpty()) {
            return;
        }
        for (String splitId : outputsToRelease) {
            if (!active.containsKey(splitId) && !isQueued(splitId)) {
                output.releaseOutputForSplit(splitId);
            }
        }
        outputsToRelease.clear();
    }

    private boolean isQueued(String splitId) {
        for (ChangeStreamPartitionSplit split : queued) {
            if (split.splitId().equals(splitId)) {
                return true;
            }
        }
        return false;
    }

    private void emit(SpannerChangeStreamRecord record, ActiveQuery query, ReaderOutput<T> output)
            throws Exception {
        SourceOutput<T> splitOutput = output.createOutputForSplit(query.splitId);
        emitter.emitRecord(record, splitOutput, query.state);
    }

    private void finishQuery(ActiveQuery query, ReaderOutput<T> output) {
        ChangeStreamPartitionSplit split = query.state.toFinishedSplit();
        finishedUnacknowledged.put(split.splitId(), split);
        context.sendSourceEventToCoordinator(
                new PartitionFinishedEvent(
                        split.splitId(),
                        split.getCurrentPosition(),
                        split.getWatermark(),
                        query.state.hasEmittedRecords()));
        query.handle.close();
        active.remove(split.splitId());
        output.releaseOutputForSplit(split.splitId());
        startQueuedQueries();
        requestIfCapacity();
    }

    @Override
    public List<ChangeStreamPartitionSplit> snapshotState(long checkpointId) {
        List<ChangeStreamPartitionSplit> state = new ArrayList<>();
        for (ActiveQuery query : active.values()) {
            state.add(query.state.toSplit());
        }
        state.addAll(queued);
        List<PartitionProgressEvent.Progress> progress = new ArrayList<>(state.size());
        for (ChangeStreamPartitionSplit split : state) {
            progress.add(PartitionProgressEvent.Progress.of(split));
        }
        checkpointProgress.put(checkpointId, progress);
        // Savepoints and failing checkpoints are never reported; an older entry only matters as a
        // floor for a completion, which a newer one serves as well.
        while (checkpointProgress.size() > MAX_RECORDED_CHECKPOINTS) {
            checkpointProgress.pollFirstEntry();
        }
        state.addAll(finishedUnacknowledged.values());
        state.addAll(restoredFinished);
        // Wakes an idle reader, so even one waiting for a split reports from its next poll.
        unreportedSnapshot = Math.max(unreportedSnapshot, checkpointId);
        signalAvailable();
        return state;
    }

    /**
     * Tells the coordinator, from a poll, that this reader took its latest snapshot and still runs.
     * A source that a stop-with-savepoint stopped is never polled after that snapshot, so the
     * coordinator sends it nothing that could reach it after it finished. A reader that has read
     * all its input reports nothing: it needs nothing more, and under a {@code HybridSource} the
     * next source's coordinator would receive the report.
     */
    private void reportPolledSnapshot() {
        if (unreportedSnapshot == Long.MIN_VALUE) {
            return;
        }
        if (finished()) {
            unreportedSnapshot = Long.MIN_VALUE;
            return;
        }
        context.sendSourceEventToCoordinator(new ReaderPolledEvent(unreportedSnapshot));
        unreportedSnapshot = Long.MIN_VALUE;
    }

    /**
     * Reports the positions the completed checkpoint recorded. A completion can stand for earlier
     * checkpoints whose own notification never came, so the latest recorded at or before it is the
     * one reported.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        if (checkpointId <= maxCompletedCheckpointId) {
            return;
        }
        maxCompletedCheckpointId = checkpointId;
        Map.Entry<Long, List<PartitionProgressEvent.Progress>> covered =
                checkpointProgress.floorEntry(checkpointId);
        checkpointProgress.headMap(checkpointId, true).clear();
        if (covered != null && !covered.getValue().isEmpty()) {
            context.sendSourceEventToCoordinator(
                    PartitionProgressEvent.committed(covered.getValue()));
        }
    }

    /** Forgets what an aborted checkpoint's snapshot recorded; no completion may report it. */
    @Override
    public void notifyCheckpointAborted(long checkpointId) {
        checkpointProgress.remove(checkpointId);
    }

    /**
     * Sends the active splits' current positions at most once per {@code
     * LIVE_PROGRESS_INTERVAL_NANOS}.
     */
    private void reportLiveProgressIfDue() {
        // The coordinator uses live positions only in a job whose checkpoints do not complete.
        if (maxCompletedCheckpointId != Long.MIN_VALUE) {
            return;
        }
        long now = nanoTime.getAsLong();
        if (active.isEmpty() || now - lastLiveReportNanos < LIVE_PROGRESS_INTERVAL_NANOS) {
            return;
        }
        lastLiveReportNanos = now;
        List<PartitionProgressEvent.Progress> progress = new ArrayList<>(active.size());
        for (ActiveQuery query : active.values()) {
            progress.add(PartitionProgressEvent.Progress.of(query.state.toSplit()));
        }
        context.sendSourceEventToCoordinator(PartitionProgressEvent.live(progress));
    }

    /**
     * Sends the child reports and the finish of every restored finished split again. Flink adds a
     * reader's restored splits before the reader can receive the coordinator's initialization, and
     * no query runs before it, so every finished split this reader holds then is a restored one.
     * The coordinator applies the ones its restored ledger is missing and acknowledges every one.
     */
    private void reportRestoredFinishes() {
        if (finishedUnacknowledged.isEmpty()) {
            return;
        }
        LOG.info(
                "Reporting the finish of {} restored Spanner Change Streams partition(s) again;"
                        + " the coordinator had not acknowledged it before the checkpoint.",
                finishedUnacknowledged.size());
        for (ChangeStreamPartitionSplit split : finishedUnacknowledged.values()) {
            for (ChildPartitionsEvent children : split.getFinishReport()) {
                context.sendSourceEventToCoordinator(children);
            }
            context.sendSourceEventToCoordinator(
                    new PartitionFinishedEvent(
                            split.splitId(),
                            split.getCurrentPosition(),
                            split.getWatermark(),
                            false));
        }
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        synchronized (availabilityLock) {
            if (sourceWatermarkPending
                    || unreportedSnapshot != Long.MIN_VALUE
                    || !outputsToRelease.isEmpty()
                    || firstAvailable() != null
                    || finished()) {
                return CompletableFuture.completedFuture(null);
            }
            return availability;
        }
    }

    @Override
    public void addSplits(List<ChangeStreamPartitionSplit> splits) {
        requestOutstanding = false;
        for (ChangeStreamPartitionSplit split : splits) {
            if (split.awaitsFinishAcknowledgement()) {
                // Only a restore hands this reader a finished split: the coordinator assigns
                // unfinished ones. Flink created an output for it, which nothing will emit to.
                restoredFinished.add(split);
                outputsToRelease.add(split.splitId());
            } else {
                queued.add(split);
            }
        }
        metrics.queued(queued);
        if (started && coordinatorInitialized) {
            startQueuedQueries();
            requestIfCapacity();
        }
    }

    @Override
    public void notifyNoMoreSplits() {
        requestOutstanding = false;
        noMoreSplits = true;
        signalAvailable();
    }

    private void startQueuedQueries() {
        while (!closed && active.size() < maximumQueries && !queued.isEmpty()) {
            ChangeStreamPartitionSplit split = queued.removeFirst();
            ActiveQuery query = new ActiveQuery(split);
            active.put(split.splitId(), query);
            try {
                query.handle = client.open(split, query);
                metrics.opened(query.timing);
            } catch (Exception e) {
                metrics.openFailed(query.timing);
                active.remove(split.splitId());
                queued.addFirst(split);
                metrics.queued(queued);
                throw new FlinkRuntimeException(queryFailureMessage("open", split), e);
            }
        }
        metrics.queued(queued);
    }

    private void requestIfCapacity() {
        if (!closed
                && started
                && coordinatorInitialized
                && !noMoreSplits
                && !requestOutstanding
                && active.size() + queued.size() < maximumQueries) {
            requestOutstanding = true;
            context.sendSplitRequest();
        }
    }

    private ActiveQuery firstAvailable() {
        for (ActiveQuery query : active.values()) {
            if (query.handover.get() != null) {
                return query;
            }
        }
        return null;
    }

    private boolean finished() {
        return noMoreSplits
                && active.isEmpty()
                && queued.isEmpty()
                && finishedUnacknowledged.isEmpty()
                && restoredFinished.isEmpty();
    }

    private void signalAvailable() {
        synchronized (availabilityLock) {
            availability.complete(null);
        }
    }

    private void resetAvailability() {
        synchronized (availabilityLock) {
            if (!sourceWatermarkPending
                    && firstAvailable() == null
                    && !finished()
                    && availability.isDone()) {
                availability = new CompletableFuture<>();
            }
        }
    }

    private void acceptSourceWatermark(long sourceWatermark) {
        Preconditions.checkArgument(
                sourceWatermark >= pendingSourceWatermark,
                "Spanner Change Streams source watermark moved backwards from %s to %s.",
                pendingSourceWatermark,
                sourceWatermark);
        if (sourceWatermark <= emittedSourceWatermark
                || sourceWatermark == pendingSourceWatermark) {
            return;
        }
        pendingSourceWatermark = sourceWatermark;
        sourceWatermarkPending = true;
        signalAvailable();
    }

    private String queryFailureMessage(String operation, ChangeStreamPartitionSplit split) {
        String message =
                "Failed to "
                        + operation
                        + " Spanner Change Streams split "
                        + split.splitId()
                        + " from "
                        + database
                        + ".";
        if (split.getPartitionToken() != null) {
            return message;
        }
        return message
                + " This initial query starts at "
                + split.getStartTimestamp()
                + ". Spanner requires the initial start timestamp to be within retention, not in"
                + " the future, and at or after the change stream was created. If the stream was"
                + " created recently, use StartPosition.latest() or StartPosition.at(...) with a"
                + " timestamp after its DDL completed.";
    }

    @Override
    public void close() throws Exception {
        closed = true;
        List<AutoCloseable> closing = new ArrayList<>();
        for (ActiveQuery query : active.values()) {
            if (query.handle != null) {
                closing.add(query.handle);
            }
        }
        closing.add(client);
        active.clear();
        queued.clear();
        finishedUnacknowledged.clear();
        restoredFinished.clear();
        outputsToRelease.clear();
        checkpointProgress.clear();
        metrics.closed();
        signalAvailable();
        Closers.closeAll(closing);
    }

    private final class ActiveQuery
            implements SpannerChangeStreamQueryClient.SpannerChangeStreamQueryListener {

        private final ChangeStreamPartitionSplitState state;
        private final String splitId;
        private final AtomicReference<QueryResult> handover = new AtomicReference<>();
        private final SpannerChangeStreamReaderMetrics.QueryTiming timing;
        private SpannerChangeStreamQueryClient.QueryHandle handle;

        private ActiveQuery(ChangeStreamPartitionSplit split) {
            this.state = new ChangeStreamPartitionSplitState(split);
            this.splitId = split.splitId();
            this.timing = metrics.opening(split);
        }

        @Override
        public void record(SpannerChangeStreamRecord record) {
            metrics.recordReturned(timing, record instanceof SpannerChangeStreamRecord.Heartbeat);
            publish(QueryResult.record(record));
        }

        @Override
        public void finished() {
            metrics.terminated(timing);
            publish(QueryResult.finished());
        }

        @Override
        public void failed(Throwable error) {
            metrics.terminated(timing);
            if (!closed) {
                publish(QueryResult.failed(error));
            }
        }

        private void publish(QueryResult result) {
            if (closed) {
                return;
            }
            if (!handover.compareAndSet(null, result)) {
                throw new IllegalStateException(
                        "Spanner Change Streams query produced more than one undrained result for "
                                + splitId
                                + ".");
            }
            signalAvailable();
        }
    }

    private static final class QueryResult {

        private final SpannerChangeStreamRecord record;
        private final boolean finished;
        private final Throwable error;

        private QueryResult(SpannerChangeStreamRecord record, boolean finished, Throwable error) {
            this.record = record;
            this.finished = finished;
            this.error = error;
        }

        private static QueryResult record(SpannerChangeStreamRecord record) {
            return new QueryResult(record, false, null);
        }

        private static QueryResult finished() {
            return new QueryResult(null, true, null);
        }

        private static QueryResult failed(Throwable error) {
            return new QueryResult(null, false, error);
        }
    }
}
