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

package io.github.flink.gcp.connector.base.source;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.base.lifecycle.Closers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * A bounded source's split enumerator that plans once, asynchronously, and then hands the plan out
 * one split per request.
 *
 * <p>Assignment is pull-based: a reader asks for a split when it starts with none and asks again
 * whenever it finishes one, so a split that takes longer than its siblings does not hold up a
 * subtask that could be reading another. A request that arrives before the plan exists is parked
 * and served, in arrival order, as soon as it does.
 *
 * <p>The first such request is also what starts the planning call; {@link #start()} plans nothing.
 * A checkpoint taken after every subtask of a bounded source finished holds no enumerator state for
 * it, so a failover that restores such a checkpoint gives Flink nothing to restore the enumerator
 * from: it creates a new one and starts it (measured on Flink 1.20.6 and 2.2.1). The subtasks are
 * restored as finished and request nothing, so a plan made in {@link #start()} would spend the
 * planning call, a billed query for one connector, on splits nobody reads.
 *
 * <p>The enumerator keeps <em>no</em> record of which subtask holds which split. Its whole state is
 * a queue of unassigned splits and the flag saying the plan exists, and every question a ledger
 * would answer is answered instead by what this class is handed — a request, or a returned split.
 * That is deliberate: the reference implementation the first of these enumerators was drawn from
 * records in its own change log a "critical data loss bug in reader split handling", fixed "by
 * signaling no-more-splits per reader and removing completed readers from queue" (read 2026-08-09).
 * What that establishes is that assignment and completion is where a hand-written enumerator goes
 * wrong quietly — and the per-reader half of it is something Flink's coordinator already does.
 *
 * <p>It does: {@code SourceCoordinator} suppresses a further split request from a subtask it has
 * already told there are no more splits, and clears that only when the subtask is reset. Since a
 * reset is also what returns a failed reader's splits ({@link #addSplitsBack}), a returned split is
 * always reachable by the subtask that comes back for it — but a <em>different</em> subtask that
 * already finished will not pick it up, because its requests no longer reach here.
 *
 * <p>The metrics follow the same rule. Counting assignments and returns needs no reconciliation,
 * while a gauge of currently-assigned splits would need the ledger this class exists without; the
 * unassigned side is Flink's own gauge, reading the queue directly — a best-effort read, since the
 * reporter thread samples a queue the coordinator thread mutates. Every enumerator built on the
 * source's metric group shares one registration of each, through {@link EnumeratorMetrics}, so the
 * counters keep counting and the gauge follows the current enumerator across coordinator resets.
 *
 * <p><b>What a connector supplies</b> is the planning step and the words for it: {@link #restore()}
 * (a checkpointed plan is never recomputed), {@link #onPlanningStarted()}, {@link #plan()}, {@link
 * #onPlanned(Object)}, {@link #registerCounters(EnumeratorMetrics)} and {@link
 * #snapshotState(long)}. Everything else here is {@code final}: the queue, the parking, the
 * assignment protocol, the guard that keeps a completion arriving after teardown quiet while a
 * planning failure it drops is still logged, and the close of the one seam the enumerator owns.
 *
 * <p>Every method runs on the coordinator thread — including {@link #onPlanned(Object)}, which the
 * completion handler calls — so nothing here synchronizes. The two exceptions are named where they
 * are: {@link #plan()} runs off it, and so, as a rule, does {@link #close()}, which runs on Flink's
 * closer thread, the one {@code ComponentClosingUtils.closeAsyncWithTimeout} starts to close the
 * source coordinator (Flink 1.20.5 and 2.2.1), or on the coordinator thread when a {@code
 * HybridSource} switches past the source.
 *
 * <p>Logging goes to a logger named after the concrete subclass, so a log configuration scoped to
 * one connector keeps matching every line this protocol emits.
 *
 * @param <SplitT> the split type
 * @param <StateT> the checkpointed enumerator state
 * @param <PlanT> what the asynchronous planning call answers with
 */
@Internal
public abstract class PullAssignmentSplitEnumerator<SplitT extends SourceSplit, StateT, PlanT>
        implements SplitEnumerator<SplitT, StateT> {

    private final Logger log = LoggerFactory.getLogger(getClass());

    /** The enumerator context; a subclass reads the parallelism it plans against. */
    protected final SplitEnumeratorContext<SplitT> context;

    private final AutoCloseable planner;
    private final String splitNoun;
    private final String closeFailureMessage;

    /**
     * Keeps a trace of a planning failure the completion handler does not report because the
     * enumerator closed first.
     */
    private final AsyncStartupFailureReporter planFailures;

    /** Splits no reader currently holds, in assignment order. */
    private final Deque<SplitT> pending = new ArrayDeque<>();

    /** Subtasks that asked for a split before the plan existed, in the order they asked. */
    private final Set<Integer> awaitingPlan = new LinkedHashSet<>();

    private boolean planned;

    /** Whether the planning call was made, so that only the first request makes it. */
    private boolean planningStarted;

    /**
     * Written by {@link #close()}, usually on Flink's closer thread, read by the completion
     * handler.
     */
    private volatile boolean closed;

    private EnumeratorCounters counters = EnumeratorCounters.unregistered();

    /**
     * Replaced at {@link #start()}; volatile because {@link #close()} can run on another thread.
     */
    private volatile EnumeratorMetrics metrics = EnumeratorMetrics.unregistered();

    /**
     * Creates the enumerator.
     *
     * @param context the enumerator context
     * @param planner the seam the planning call goes through; the enumerator owns it and closes it
     * @param splitNoun what this connector calls one split, as it reads mid-sentence ("read stream
     *     split"), used in the assignment log lines
     * @param planFailureMessage what the job fails with when the planning call fails; the source
     *     cannot start. A line logged for a planning failure the job is not failed with carries it
     *     too (see {@link AsyncStartupFailureReporter})
     * @param closeFailureMessage what the WARN log line and the {@link java.io.IOException} say
     *     when the seam refuses to close; at job shutdown the log line is the one an operator sees,
     *     since Flink's source coordinator drops what {@link #close()} throws. Both messages are
     *     whole sentences rather than nouns this class writes around, so a call site that swapped
     *     them would say so
     */
    protected PullAssignmentSplitEnumerator(
            SplitEnumeratorContext<SplitT> context,
            AutoCloseable planner,
            String splitNoun,
            String planFailureMessage,
            String closeFailureMessage) {
        this.context = Preconditions.checkNotNull(context, "context must not be null");
        this.planner = Preconditions.checkNotNull(planner, "planner must not be null");
        this.splitNoun = Preconditions.checkNotNull(splitNoun, "splitNoun must not be null");
        this.closeFailureMessage =
                Preconditions.checkNotNull(
                        closeFailureMessage, "closeFailureMessage must not be null");
        this.planFailures =
                new AsyncStartupFailureReporter(
                        log,
                        Preconditions.checkNotNull(
                                planFailureMessage, "planFailureMessage must not be null"));
    }

    @Override
    public final void start() {
        registerMetrics();
        // Without a restored plan, the first split request starts the planning call.
        planned = restore();
    }

    /**
     * Restores a checkpointed plan, if there is one.
     *
     * <p>An implementation adds the restored splits with {@link #addPlannedSplits(Collection)},
     * takes whatever else its state carries, and says what it restored. Answering {@code true}
     * means the plan exists and <em>must not</em> be recomputed: a second planning call would
     * describe the source at a second instant, under the split ids the readers are already holding.
     *
     * @return whether a plan was restored, in which case no planning call is made
     */
    protected abstract boolean restore();

    /** Reports what is about to be planned, on the coordinator thread, before the call is made. */
    protected abstract void onPlanningStarted();

    /**
     * Plans the source's splits.
     *
     * <p>Runs <em>off</em> the coordinator thread, once, and only when nothing was restored and a
     * reader asked for a split. Its result reaches {@link #onPlanned(Object)}; a failure fails the
     * job with the message this enumerator was built with.
     *
     * @return whatever the connector plans from
     * @throws Exception if the planning call fails
     */
    protected abstract PlanT plan() throws Exception;

    /**
     * Takes the plan, on the coordinator thread.
     *
     * <p>An implementation adds the planned splits with {@link #addPlannedSplits(Collection)},
     * keeps whatever its checkpointed state needs, and reports the plan — which is the only place a
     * skewed or unexpectedly small plan shows itself before any split is read.
     *
     * @param plan what {@link #plan()} answered with
     */
    protected abstract void onPlanned(PlanT plan);

    /**
     * Registers this connector's three enumerator counters on the group Flink supplied.
     *
     * <p>Called once, from {@link #start()}. Registering here rather than in this class keeps every
     * metric name in the connector that owns it; see {@link EnumeratorCounters}. A counter taken
     * from {@link EnumeratorMetrics#counter(String)} is the one every enumerator of the source
     * shares, which is what keeps it reported after a coordinator reset.
     *
     * @param metrics this enumerator's view of the source's enumerator metrics
     * @return the registered counters
     */
    protected abstract EnumeratorCounters registerCounters(EnumeratorMetrics metrics);

    /**
     * Adds splits to the unassigned queue, in assignment order.
     *
     * @param splits the splits a restore or a plan produced
     */
    protected final void addPlannedSplits(Collection<? extends SplitT> splits) {
        pending.addAll(splits);
    }

    /**
     * Returns whether the plan exists, which is what a checkpoint records so a restore does not
     * plan again.
     *
     * <p>Not the same statement as "the queue is non-empty": a plan that has been fully handed out
     * must not be recomputed either.
     *
     * @return whether the source has been planned
     */
    protected final boolean isPlanned() {
        return planned;
    }

    /**
     * Returns the unassigned splits, as a copy a checkpoint can keep.
     *
     * @return the splits no reader currently holds, in assignment order
     */
    protected final List<SplitT> pendingSplits() {
        return new ArrayList<>(pending);
    }

    /**
     * Returns how many splits no reader currently holds.
     *
     * @return the unassigned split count
     */
    protected final int pendingSplitCount() {
        return pending.size();
    }

    /**
     * Runs on the coordinator thread once the planning call finishes, so it needs no
     * synchronization. Throwing is how a split enumerator fails the job from an asynchronous call.
     *
     * <p>Flink runs it on a closed enumerator, or never once it has shut the coordinator's executor
     * down, so a planning failure it does not report is logged by {@code planFailures} instead.
     */
    private void onPlanCompleted(@Nullable PlanT plan, @Nullable Throwable error) {
        if (error != null) {
            // Claimed before the closed flag is read. close() closes the reporter first, which
            // then refuses, so a teardown does not become a job failure; the failure is logged by
            // the reporter's close or where the work threw it.
            FlinkRuntimeException failure = planFailures.claim(error);
            if (failure == null) {
                return;
            }
            throw failure;
        }
        if (closed) {
            // The job is being torn down; a plan landing now is not handed to a
            // context that is being torn down.
            return;
        }
        onPlanned(plan);
        planned = true;
        counters.plansCompleted().inc();
        List<Integer> waiting = new ArrayList<>(awaitingPlan);
        awaitingPlan.clear();
        for (int subtaskId : waiting) {
            serve(subtaskId);
        }
    }

    /**
     * Registers the enumerator's metrics.
     *
     * <p>{@code SplitEnumeratorContext#metricGroup()} carries no nullability annotation, and a
     * context that answered with nothing would otherwise fail the job at startup over its metrics;
     * {@link EnumeratorMetrics} hands such an enumerator unreported counters instead. Flink's own
     * contexts always provide a group.
     */
    private void registerMetrics() {
        metrics = EnumeratorMetrics.of(context.metricGroup());
        counters =
                Preconditions.checkNotNull(
                        registerCounters(metrics), "registerCounters must not answer null");
        metrics.unassignedSplitsGauge(() -> (long) pending.size());
        if (closed) {
            // close() ran first, on Flink's closer thread, and closed the view this replaced: let
            // go of what was just bound rather than leave it reading a closed enumerator.
            metrics.close();
        }
    }

    @Override
    public final void addReader(int subtaskId) {
        // Assignment is pull-based: a reader with no splits asks for one when it starts, and asks
        // again whenever it finishes one. Nothing to do when it merely registers.
    }

    @Override
    public final void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        if (!planned) {
            if (closed) {
                // Flink closes the enumerator while requests may still be queued on the
                // coordinator thread, and a plan made now would be paid for and dropped.
                return;
            }
            log.info(
                    "Source subtask {} asked for a {} before the source was planned; it waits for"
                            + " the plan.",
                    subtaskId,
                    splitNoun);
            awaitingPlan.add(subtaskId);
            if (!planningStarted) {
                planningStarted = true;
                onPlanningStarted();
                context.callAsync(planFailures.observing(this::plan), this::onPlanCompleted);
            }
            return;
        }
        serve(subtaskId);
    }

    /** Hands a subtask the next unassigned split, or finishes it when there is none left. */
    private void serve(int subtaskId) {
        if (!context.registeredReaders().containsKey(subtaskId)) {
            // It failed while it was parked. Its splits, if it held any, come back through
            // addSplitsBack, and it asks again when it restarts.
            log.info("Source subtask {} is no longer registered; skipping its request.", subtaskId);
            return;
        }
        SplitT split = pending.poll();
        if (split == null) {
            // Nothing left right now. Nothing records that this subtask was told so: if a failed
            // reader returns a split later, this subtask is served again when it next asks.
            log.info("No {} left for source subtask {}.", splitNoun, subtaskId);
            context.signalNoMoreSplits(subtaskId);
            return;
        }
        log.info("Assigning {} to source subtask {}.", split, subtaskId);
        counters.splitsAssigned().inc();
        context.assignSplits(
                new SplitsAssignment<>(
                        Collections.singletonMap(subtaskId, Collections.singletonList(split))));
    }

    @Override
    public final void addSplitsBack(List<SplitT> splits, int subtaskId) {
        pending.addAll(splits);
        counters.splitsReturned().inc(splits.size());
        log.info(
                "Source subtask {} returned {} {}(s); they are reassigned on the next request.",
                subtaskId,
                splits.size(),
                splitNoun);
    }

    @Override
    public final void close() throws IOException {
        // Usually runs on Flink's closer thread, possibly while the planning call is still in
        // flight; the flag is volatile so the completion handler sees it and stays quiet. The
        // reporter closes first, so a planning failure the handler has not reported is logged, and
        // one the close of the planner may cause is told apart.
        planFailures.close();
        closed = true;
        try {
            Closers.closeAll(planner);
        } catch (Throwable e) {
            // SourceCoordinator.close() closes an enumerator through IOUtils.closeQuietly, which
            // drops whatever close() throws (Flink 1.20.5 and 2.2.1), so at job shutdown this is
            // the failure's only trace.
            log.warn(closeFailureMessage, e);
            if (e instanceof Error) {
                throw (Error) e;
            }
            throw new IOException(closeFailureMessage, e);
        } finally {
            // After the planner, so that an Error from a gauge's last read cannot leave it open.
            metrics.close();
        }
    }
}
