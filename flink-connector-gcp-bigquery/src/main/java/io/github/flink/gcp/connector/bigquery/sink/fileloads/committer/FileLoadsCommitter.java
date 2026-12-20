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

package io.github.flink.gcp.connector.bigquery.sink.fileloads.committer;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.metrics.groups.SinkCommitterMetricGroup;
import org.apache.flink.util.Preconditions;

import com.google.cloud.bigquery.BigQuery;
import io.github.flink.gcp.connector.base.lifecycle.Closers;
import io.github.flink.gcp.connector.bigquery.BigQueryTracing;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySinkConfig;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsCommittable;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsOptions;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob.BigQueryLoadJobRunner;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob.DestinationCommitExecutor;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob.LoadJobOrchestrator;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob.LoadJobRunner;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob.StagedFileDeleter;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.writer.StagingStorage;
import io.github.flink.gcp.connector.bigquery.sink.tables.BigQueryTableAdmin;
import io.github.flink.gcp.connector.bigquery.sink.tables.RetryingTableAdmin;
import io.github.flink.gcp.connector.bigquery.sink.tables.TableAdmin;
import io.opentelemetry.api.OpenTelemetry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * The real FILE_LOADS commit: turns one committable batch — a whole batch run, or one checkpoint of
 * a streaming run — into BigQuery load jobs through a {@link LoadJobOrchestrator}.
 *
 * <p>The pre-commit topology routes every writer subtask's committables to one committer subtask (a
 * global exchange; in streaming behind the checkpoint-stamping stage), so a single instance sees
 * all files and can group them per destination table. Running the loads <em>in the committer</em> —
 * not in a post-commit topology — is what makes the final batch of a streaming job safe: the
 * framework commits it during the final-checkpoint wait of task shutdown, before the job can
 * terminate, whereas records emitted to a post-commit topology at that point are not guaranteed to
 * be processed. Everything not yet committed rides in the framework's committer state and is
 * re-committed on restore; job ids are derived from the committables themselves (which carry their
 * originating Flink job id), so the runner re-attaches instead of double-loading even when the
 * restore runs under a new Flink job id.
 *
 * <p>Loads are synchronous: a commit returns only when every load, copy, and terminal query job of
 * its batch has completed. It then hands its staged files to the staged-file deleter, which deletes
 * them best-effort, on this thread's time unless {@code backgroundStagingDeleteEnabled} is set; the
 * deleter's own Javadoc says when a commit waits for a deletion. Independent destinations run
 * through a bounded, committer-lifetime worker pool; each worker owns its BigQuery client. Each
 * commit-wide job wave is submitted across all destinations before it is awaited, preserving
 * server-side job parallelism while bounding concurrent client calls. In streaming execution a slow
 * destination therefore delays the next checkpoint — the backpressure mechanism — and an ordinary
 * destination failure stops new dispatch, drains every job already submitted in the wave, and fails
 * the Flink job with every retry input left in place. A JVM-fatal failure aborts its current worker
 * action immediately.
 */
@Internal
public final class FileLoadsCommitter implements Committer<FileLoadsCommittable> {

    private static final Logger LOG = LoggerFactory.getLogger(FileLoadsCommitter.class);

    private static final long QUOTA_WARN_THROTTLE_MS = 10 * 60 * 1_000L;

    private final BigQuerySinkConfig<?> config;

    private final FileLoadsOptions options;
    private final StagingStorage storage;
    private final DestinationCommitExecutor.WorkerFactory workerFactory;
    private final DestinationCommitExecutor destinationExecutor;
    private final StagedFileDeleter stagedFileDeleter;

    /**
     * Metrics for the FILE_LOADS commit side. The load-job counter turns "the checkpoint took a
     * while" into "the checkpoint issued N load jobs"; the aggregate destination and duration
     * gauges expose whether that time is queued or active without per-destination cardinality. The
     * overflow path's copy jobs are deliberately not counted because the counter says load jobs.
     *
     * <p>The framework registers the standard committer metrics ({@code totalCommittables} and
     * friends) itself; nothing here has to.
     */
    private final FileLoadsCommitterMetrics metrics;

    /** Committer-lifetime collaborators; the clients they hold are expensive to build. */
    private DestinationCommitExecutor.Worker testWorker;

    private long lastStreamingCommitMillis;
    private long lastQuotaWarnMillis;

    /**
     * Creates the committer.
     *
     * @param config the sink configuration
     * @param options the FILE_LOADS options
     * @param storage the staging storage (post-load cleanup)
     * @param metricGroup the committer's metric group
     */
    public FileLoadsCommitter(
            BigQuerySinkConfig<?> config,
            FileLoadsOptions options,
            StagingStorage storage,
            SinkCommitterMetricGroup metricGroup) {
        this(config, options, storage, metricGroup, productionWorkerFactory(config, options));
    }

    @VisibleForTesting
    FileLoadsCommitter(
            BigQuerySinkConfig<?> config,
            FileLoadsOptions options,
            StagingStorage storage,
            SinkCommitterMetricGroup metricGroup,
            Supplier<LoadJobRunner> runnerFactory,
            Supplier<TableAdmin> tableAdminFactory) {
        this(
                config,
                options,
                storage,
                metricGroup,
                () ->
                        new DestinationCommitExecutor.Worker(
                                runnerFactory.get(), tableAdminFactory.get()));
    }

    @VisibleForTesting
    FileLoadsCommitter(
            BigQuerySinkConfig<?> config,
            FileLoadsOptions options,
            StagingStorage storage,
            SinkCommitterMetricGroup metricGroup,
            DestinationCommitExecutor.WorkerFactory workerFactory) {
        this.config = config;
        this.options = options;
        this.storage = storage;
        this.metrics = new FileLoadsCommitterMetrics(metricGroup);
        this.workerFactory = workerFactory;
        this.destinationExecutor =
                new DestinationCommitExecutor(
                        options.getMaxConcurrentDestinations(), workerFactory, metrics);
        this.stagedFileDeleter =
                new StagedFileDeleter(
                        storage,
                        options.toStagingDeleteSchedule(),
                        options.getMaxConcurrentStagingDeleteBatches(),
                        options.isBackgroundStagingDeleteEnabled(),
                        metrics);
    }

    @Override
    public void commit(Collection<CommitRequest<FileLoadsCommittable>> requests)
            throws IOException {
        if (requests.isEmpty()) {
            return;
        }
        // The framework commits one checkpoint at a time, so every committable of a call shares
        // one (possibly null) checkpoint id and one originating Flink job id, and so one run's job
        // project and load-job budget, and either all of them or none were staged by a version
        // before #2289. A mix would break the per-checkpoint job-id attribution, look for previous
        // attempts' jobs in two projects, partition one commit two ways, or name one commit's
        // tables two ways, so it fails loudly instead of being split up. Recorded temporary
        // datasets may differ, one per destination.
        List<FileLoadsCommittable> committables = new ArrayList<>(requests.size());
        for (CommitRequest<FileLoadsCommittable> request : requests) {
            committables.add(request.getCommittable());
        }
        FileLoadsCommittable first = committables.get(0);
        for (FileLoadsCommittable committable : committables) {
            Preconditions.checkState(
                    Objects.equals(committable.getCheckpointId(), first.getCheckpointId())
                            && committable.getFlinkJobId().equals(first.getFlinkJobId())
                            && Objects.equals(committable.getJobProject(), first.getJobProject())
                            && committable.getMaxLoadJobBytes() == first.getMaxLoadJobBytes()
                            && committable.isStagedByOlderVersion()
                                    == first.isStagedByOlderVersion(),
                    "A commit batch mixes checkpoints, Flink job ids, job projects, load-job"
                            + " budgets, or files staged before and after #2289: %s vs %s",
                    first,
                    committable);
        }
        Long checkpointId = first.getCheckpointId();
        if (checkpointId != null) {
            warnIfCommitsAreTooFrequent();
        }
        // A thrown IOException fails the ongoing commit; requests stay in committer state and are
        // re-committed after the restart (deterministic job ids re-attach on the retry).
        new LoadJobOrchestrator(
                        config,
                        options,
                        stagedFileDeleter,
                        first.getFlinkJobId(),
                        checkpointId,
                        jobProject(first.getJobProject()),
                        metrics.loadJobsSubmitted(),
                        destinationExecutor)
                .run(committables);
        // Requests left unsignaled are treated as committed.
    }

    /**
     * The project this commit's jobs run in and are looked up under, or {@code null} for the job
     * client's own project.
     *
     * <p>The committables' own project when they carry one: a job that a previous attempt at this
     * commit created is there, whatever this run configures. Committables that carry none, written
     * while {@code parentProject} was unset or by a version without it, commit where this run's
     * configuration says. A job that sets the option to the project its jobs already ran in
     * therefore finds them (#2178).
     *
     * @param stagedJobProject the project the committables carry, or {@code null}
     * @return the project, or {@code null} for the client's own
     */
    @Nullable
    private String jobProject(@Nullable String stagedJobProject) {
        return stagedJobProject != null ? stagedJobProject : config.getParentProject();
    }

    /**
     * The admin this committer creates and reconciles destination tables through.
     *
     * <p>Package-private rather than private so a test can assert that the public constructor's
     * default factory wraps it for the creation retry (#383): every other test here injects its own
     * factory, so a default that stopped wrapping would leave them all green.
     */
    @VisibleForTesting
    TableAdmin tableAdmin() {
        return testWorker().tableAdmin();
    }

    private DestinationCommitExecutor.Worker testWorker() {
        if (testWorker == null) {
            try {
                testWorker = workerFactory.create();
            } catch (IOException failure) {
                throw new IllegalStateException("Could not create FILE_LOADS test worker", failure);
            }
        }
        return testWorker;
    }

    /**
     * Builds the factory of the committer's workers, each with a client, a job runner and a table
     * admin of its own.
     *
     * <p>The OpenTelemetry supplier is called here, once per committer, rather than in the factory:
     * the executor creates workers lazily, when a commit needs one, on the committer's thread or on
     * its own, so calling it there would run user code once per worker and leave a no-op instance
     * unrefused until a checkpoint completes. The workers share the instance.
     */
    @VisibleForTesting
    static DestinationCommitExecutor.WorkerFactory productionWorkerFactory(
            BigQuerySinkConfig<?> config, FileLoadsOptions options) {
        OpenTelemetry openTelemetry =
                BigQueryTracing.TRACING.resolve(config.getOpenTelemetrySupplier());
        BigQueryLoadJobRunner.SharedJobs sharedJobs = new BigQueryLoadJobRunner.SharedJobs();
        return () -> {
            BigQuery client = jobClient(config, openTelemetry);
            LoadJobRunner runner =
                    new BigQueryLoadJobRunner(
                            client,
                            config.getLocation(),
                            options.toLoadJobPollSchedule(),
                            sharedJobs);
            // Wrapped for the reason the storage writers' admins are (#383). Each worker owns one
            // client and admin, so SDK clients and table-admin caches never cross worker threads.
            // Only the concurrent submitted-job registry is shared: the global wait phase may
            // assign a job to a different worker from the global submission phase.
            TableAdmin tableAdmin =
                    new RetryingTableAdmin(
                            new BigQueryTableAdmin(client), options.toSchemaReconcileSchedule());
            return new DestinationCommitExecutor.Worker(runner, tableAdmin);
        };
    }

    /**
     * Builds the client every FILE_LOADS job is created and looked up through.
     *
     * <p>With {@code parentProject} the client takes that project, so it never needs the
     * environment to name one; every job id of such a sink names its project anyway (see {@link
     * #jobProject}). Without it the client takes the project the client library resolves, where
     * every commit whose committables record no project runs its jobs, as before the option
     * existed. Either way it goes to the sink's configured REST endpoint, if there is one; the
     * builder refuses an emulator endpoint for this write method.
     *
     * @param config the sink configuration
     * @param openTelemetry the instance the client records its spans into, or {@code null} for no
     *     tracing
     */
    @VisibleForTesting
    static BigQuery jobClient(BigQuerySinkConfig<?> config, @Nullable OpenTelemetry openTelemetry)
            throws IOException {
        Preconditions.checkState(
                !config.getRestEndpoint().isEmulator(),
                "FILE_LOADS has no emulator endpoint; the builder refuses one.");
        String parentProject = config.getParentProject();
        try {
            return BigQueryTableAdmin.productionOptions(
                            config.getServiceAccountKeyFile(),
                            config.getRestEndpoint().getServiceEndpoint(),
                            parentProject,
                            openTelemetry)
                    .getService();
        } catch (IllegalArgumentException failure) {
            if (parentProject != null) {
                throw failure;
            }
            // The client library's own message says to set a project on its builder, which a sink
            // user has no access to; this one names what they can set.
            throw new IllegalArgumentException(
                    "Could not build the BigQuery client that FILE_LOADS creates its jobs through."
                            + " Without parentProject(...) ('sink.parent-project' in SQL) it takes"
                            + " the project the client library resolves, and none was found: set"
                            + " parentProject(...), or give the environment a default project,"
                            + " such as GOOGLE_CLOUD_PROJECT.",
                    failure);
        }
    }

    /**
     * Runtime backstop for the graph-construction interval guard (which cannot see cluster-side
     * checkpoint configuration): warns when streaming commits arrive faster than the configured
     * minimum checkpoint interval — the same threshold the graph-side guard enforces, so an
     * explicit {@code minCheckpointInterval} opt-in silences this warning too.
     */
    private void warnIfCommitsAreTooFrequent() {
        long warnGapMs = options.getMinCheckpointInterval().toMillis();
        long now = System.currentTimeMillis();
        if (lastStreamingCommitMillis > 0
                && now - lastStreamingCommitMillis < warnGapMs
                && now - lastQuotaWarnMillis > QUOTA_WARN_THROTTLE_MS) {
            LOG.warn(
                    "Checkpoints are completing less than {} ms apart; each checkpoint issues a"
                            + " direct load or an overflow copy per destination table, and"
                            + " BigQuery allows 1,500 modifications per standard table per day"
                            + " (2 min = 720/day, 1 min ="
                            + " 1,440/day). Increase the checkpoint interval for sustained"
                            + " streaming.",
                    warnGapMs);
            lastQuotaWarnMillis = now;
        }
        lastStreamingCommitMillis = now;
    }

    /**
     * Shuts down the destination worker pool, then the staged-file deleter, then releases the
     * staging client. Worker-pool shutdown waits up to 30 seconds for an orderly stop and, if
     * needed, another 30 seconds after interrupting the workers. The deleter returns at once when
     * no deletion is outstanding, and otherwise waits up to 30 seconds before abandoning the rest
     * to the staging bucket's lifecycle rule. The committer holds its own staging client, not the
     * writer's: the global exchange that {@code BigQueryFileLoadsSink.addPreCommitTopology} ends
     * with puts the committer in a vertex of its own, so it deserializes its own copy of the sink
     * and builds its own client. The writer closing its copy releases nothing here.
     *
     * <p>The lazily built {@link LoadJobRunner} and {@link TableAdmin} are not released here
     * because neither declares a {@code close()}, and neither has to: closing {@code
     * com.google.cloud.bigquery.BigQuery}, the client behind both, releases only the {@code
     * BigQueryReadClient}s its Arrow query paths create, and neither of them takes one.
     *
     * @throws Exception if the worker pool or staging client cannot close
     */
    @Override
    public void close() throws Exception {
        Closers.closeAll(destinationExecutor::close, stagedFileDeleter::close, storage::close);
    }
}
