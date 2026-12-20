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

package io.github.flink.gcp.connector.bigquery.source.query;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.Preconditions;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.JobId;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.JobStatus;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableDefinition;
import com.google.cloud.bigquery.TableId;
import io.github.flink.gcp.connector.base.retry.Retries;
import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigquery.BigQueryTracing;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.tables.BigQueryTableAdmin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;

/**
 * Runs the source's query through the REST {@link BigQuery} client.
 *
 * <p><b>Where the result lands is the caller's choice, and the two places differ in who cleans
 * up.</b> With no result dataset the job is submitted with no destination table at all, and
 * BigQuery writes the result into its own anonymous dataset, expires it after about a day and
 * charges no storage for it — nothing here creates a resource, so nothing here has to remove one.
 * Naming a dataset instead puts the result in a table this class creates there, and the expiration
 * it sets on that table is the only cleanup: a job's teardown also runs on a JobManager failover,
 * where the restored job goes on reading the read session that table backs, so deleting on teardown
 * would break the recovery it appears to tidy up after.
 *
 * <p><b>The job id is random by default, and nothing is ever reused then</b>: a failover that
 * rebuilds the enumerator before a checkpoint has recorded the plan re-plans and runs the query
 * again. Against the anonymous dataset, once the first query has completed, that can be answered
 * from cache — free, landing on the same table (measured) — while BigQuery keeps the cached result;
 * against a named dataset it writes a second result table that expires on its own. A {@link
 * QuerySpec} carrying a {@link QueryJobIdentity} opts into the deterministic id instead, under
 * which a re-plan finds the previous attempt's job and reuses it; what the identity is derived
 * from, and why reuse has a bounded window at all, is that class's record. BigQuery keeps a
 * finished job's id for six months and refuses to reuse one, which shapes that second path: a
 * failed id is probed past to {@code _rN} ids exactly as {@code BigQueryLoadJobRunner} probes, and
 * an id from an expired window is never submitted again because the window rides in the id.
 *
 * <p><b>That chain is walked by {@code QueryJobReuseOrchestrator} rather than here.</b> What stays
 * is every call that needs the client: the ones both paths make — submit, poll, land, and the
 * expiration backstop — and the result-table existence check only the deterministic path asks for.
 * The division is the client, not the path: it is opened here, on first use, and stays private, so
 * a collaborator that could reach past these would be a second place able to open one. That class
 * is built for one {@link #run(QuerySpec)} call and calls back into them; which id it tries next,
 * and whether what it found may be adopted, is its own record.
 *
 * <p>The client is opened on first use rather than in the constructor: this object is built where
 * the job graph is, and a client built there would demand credentials on the submitting machine.
 */
@Internal
public final class BigQueryQueryRunner implements QueryRunner {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(BigQueryQueryRunner.class);

    /**
     * How long a result table this class created is kept.
     *
     * <p>Not a knob, and the read session's own lifetime is why it does not need to be: a session
     * expires six hours after it is created and a bounded read has to finish inside that, so a day
     * cannot cut a read short however the job is restarted meanwhile. It matches what BigQuery
     * applies to the anonymous tables of the other path, so the two behave alike.
     */
    @VisibleForTesting static final Duration RESULT_TABLE_EXPIRATION = Duration.ofHours(24);

    /**
     * How the completion of the query job is polled for.
     *
     * <p>Deliberately not exposed, as the sink's schema-wait schedule is not: a query runs once per
     * plan, on the JobManager, and no workload makes a particular poll interval the right answer.
     *
     * <p>The polling carries <b>no attempt bound</b>, matching {@code BigQueryLoadJobRunner}, and
     * here the service is what makes that terminate: BigQuery ends a query job at its own execution
     * limit, and bounds the time one waits in its query queue with the project's queue timeout — a
     * {@code BATCH} job can wait there far longer than an interactive one — so the job reaches
     * {@code DONE}, successfully or not, without anything on this side counting. A bound short
     * enough to be useful would be short enough to abandon a legitimately long query, which is the
     * opposite of the problem ADR-0084 solved for {@code ReadRows}, where the client would have
     * retried for a day without the service ever ending anything. The schedule's own {@code
     * maxAttempts} is therefore unread; the type requires one.
     */
    private static final RetrySchedule POLL_SCHEDULE =
            new RetrySchedule(500, 10_000, Integer.MAX_VALUE, RetrySchedule.DEFAULT_JITTER_RATIO);

    /**
     * The job label a deterministic-id submission carries, with a value drawn for that submission
     * alone, so that its job can be told apart from one another submission created under the same
     * id (#2572).
     *
     * <p>A label is the one per-submission mark the service keeps on the job and returns with it
     * that changes nothing about the query: BigQuery answers a query that differs from a cached one
     * only in its labels from the cache (measured 2026-12-20), and the job's id, its creator, its
     * creation time and the request that created it all fail to tell two submissions apart. The
     * label is visible on the job and in {@code INFORMATION_SCHEMA.JOBS}, and is set only under
     * {@code reuseQueryResultWithin(...)}; a random id needs no such mark.
     */
    @VisibleForTesting static final String SUBMISSION_LABEL = "flink_gcp_submission";

    @Nullable private final String serviceAccountKeyFile;
    private final ClientEndpoint endpoint;
    @Nullable private final OpenTelemetrySupplier openTelemetrySupplier;

    private transient BigQuery client;

    /**
     * Creates the runner.
     *
     * @param endpoint where the REST calls go: the default endpoint, a production endpoint or an
     *     emulator
     */
    public BigQueryQueryRunner(ClientEndpoint endpoint) {
        this(null, endpoint, null);
    }

    /**
     * Creates the runner, recording the client's spans into the instance the supplier returns.
     *
     * @param serviceAccountKeyFile the service-account key-file path, or {@code null} for ADC
     * @param endpoint where the REST calls go: the default endpoint, a production endpoint or an
     *     emulator
     * @param openTelemetrySupplier supplies the instance the client records its spans into, called
     *     when the client is opened; or {@code null} for no tracing
     */
    public BigQueryQueryRunner(
            @Nullable String serviceAccountKeyFile,
            ClientEndpoint endpoint,
            @Nullable OpenTelemetrySupplier openTelemetrySupplier) {
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.endpoint = Preconditions.checkNotNull(endpoint, "endpoint must not be null");
        this.openTelemetrySupplier = openTelemetrySupplier;
    }

    @VisibleForTesting
    BigQueryQueryRunner(BigQuery client) {
        this.serviceAccountKeyFile = null;
        this.endpoint = ClientEndpoint.serviceDefault();
        this.openTelemetrySupplier = null;
        this.client = client;
    }

    @VisibleForTesting
    ClientEndpoint endpoint() {
        return endpoint;
    }

    @VisibleForTesting
    @Nullable
    OpenTelemetrySupplier openTelemetrySupplier() {
        return openTelemetrySupplier;
    }

    @Override
    public QueryResult run(QuerySpec spec) throws IOException {
        QueryJobIdentity identity = spec.getJobIdentity();
        if (identity == null) {
            // One string for both names, so the job and the table it wrote are found from each
            // other in a log line or in the BigQuery console.
            String queryJobId =
                    QueryJobIdentity.PREFIX + UUID.randomUUID().toString().replace("-", "");
            LOG.info("Running the BigQuery source's query as job {}: {}", queryJobId, spec);
            Submitted submitted =
                    submit(jobId(spec, queryJobId), configuration(spec, queryJobId), spec);
            // Read rather than written as false: a random id is no other submission's, so the
            // ownership this reports is always this submission's here — but stating that twice is
            // how two paths drift apart.
            return new QueryResult(
                    landed(await(submitted.job, spec), spec), !submitted.byThisSubmission);
        }
        return new QueryJobReuseOrchestrator(this, identity, spec).run();
    }

    /**
     * Whether the job has finished and reports an error — the one state that can never be reused,
     * since BigQuery keeps the failed id for six months and refuses it.
     *
     * <p>{@code null} is not failed, and that is load-bearing: a response without a status says
     * nothing about how the job ended, and such a job must be attached to and polled rather than
     * probed past. The job the SDK's own already-exists absorber returns is one (measured
     * 2026-08-08 against google-cloud-bigquery 2.68.0, ADR-0018), which is why {@link
     * #submit(JobId, QueryJobConfiguration, QuerySpec)} looks such a job up again before anything
     * judges it.
     */
    static boolean isFailed(@Nullable JobStatus status) {
        return status != null
                && status.getState() == JobStatus.State.DONE
                && status.getError() != null;
    }

    /**
     * Returns the finished job's result table where it no longer exists, or {@code null}.
     *
     * <p>{@code null} — adopt the job — covers three cases deliberately. A job that is not {@code
     * DONE} without error has no result table to check: a running one's table is created when it
     * completes, a statusless one is attached to and polled, and a failed one was probed past
     * before this is asked. A completed job naming no destination at all is a contract violation,
     * and adopting it is what routes it to {@link #landed}'s report rather than guessing here. Only
     * a job whose named table answers {@code getTable} with nothing is refused — one more use of
     * the call {@link #expire}'s backstop already makes, not a new client surface.
     */
    @Nullable
    TableId vanishedResultTable(Job job, String project) throws IOException {
        if (!isDone(job) || isFailed(job.getStatus())) {
            return null;
        }
        TableId landed = ((QueryJobConfiguration) job.getConfiguration()).getDestinationTable();
        if (landed == null) {
            return null;
        }
        try {
            return client(project).getTable(landed) == null ? landed : null;
        } catch (BigQueryException e) {
            throw new IOException(
                    "Failed to look up the result table "
                            + landed.getDataset()
                            + "."
                            + landed.getTable()
                            + " of the BigQuery query job "
                            + job.getJobId().getJob()
                            + " before reusing it.",
                    e);
        }
    }

    /**
     * Returns the id a job is submitted and looked up under.
     *
     * <p>It always names the location, which is why the source requires one: BigQuery scopes a job
     * to (project, location, id). Every job this runner submits carries an id of its own, so the
     * client library treats a conflict on it as the job already being there and fetches it under
     * this id — after a lost submission response, for one — and that fetch finds a job outside the
     * US and EU multi-regions only through the location named here.
     */
    static JobId jobId(QuerySpec spec, String queryJobId) {
        return JobId.newBuilder()
                .setJob(queryJobId)
                .setProject(spec.getProject())
                .setLocation(spec.getLocation())
                .build();
    }

    static QueryJobConfiguration configuration(QuerySpec spec, String queryJobId) {
        QueryJobConfiguration.Builder configuration =
                QueryJobConfiguration.newBuilder(spec.getSql()).setPriority(priority(spec));
        if (spec.getResultDataset() != null) {
            configuration
                    .setDestinationTable(
                            TableId.of(spec.getProject(), spec.getResultDataset(), queryJobId))
                    .setWriteDisposition(JobInfo.WriteDisposition.WRITE_TRUNCATE);
        }
        if (spec.getResultKmsKeyName() != null) {
            // Applies to the anonymous dataset's result too (measured), and BigQuery keys its
            // result cache by it, so a run without the key never returns a keyed run's result.
            configuration.setDestinationEncryptionConfiguration(
                    BigQueryTableAdmin.encryptionConfiguration(spec.getResultKmsKeyName()));
        }
        return configuration.build();
    }

    /**
     * Maps the specification's priority onto the client's.
     *
     * <p>Stated on every job, {@code INTERACTIVE} included, although BigQuery applies that one to a
     * job stating none: the job's configuration then says what it ran at, whoever reads it.
     */
    private static QueryJobConfiguration.Priority priority(QuerySpec spec) {
        switch (spec.getPriority()) {
            case BATCH:
                return QueryJobConfiguration.Priority.BATCH;
            case INTERACTIVE:
                return QueryJobConfiguration.Priority.INTERACTIVE;
            default:
                throw new IllegalStateException("Unknown query priority " + spec.getPriority());
        }
    }

    /**
     * Reads the table the completed job's result landed in, and backstops its expiration when that
     * table is in a named result dataset.
     *
     * <p>The expiration is set on a reused job's table too, not only on a fresh submission's: the
     * attempt that submitted the job may have died before setting one, and re-applying it merely
     * moves the expiration to a day from now.
     */
    TableDestination landed(Job done, QuerySpec spec) throws IOException {
        TableId landed = ((QueryJobConfiguration) done.getConfiguration()).getDestinationTable();
        if (landed == null) {
            // BigQuery fills the destination in on the completed job whether or not one was asked
            // for, so this is a contract violation rather than a case to fall back from — and
            // guessing a table here would read someone else's data.
            throw new IOException(
                    "The BigQuery query job "
                            + done.getJobId().getJob()
                            + " completed but reported no result table, so there is nothing to"
                            + " read.");
        }
        if (spec.getResultDataset() != null) {
            expire(landed, spec.getProject());
        }
        TableDestination result =
                TableDestination.of(landed.getProject(), landed.getDataset(), landed.getTable());
        LOG.info(
                "The BigQuery source's query job {} wrote its result to {}; the read session is"
                        + " created against that table.",
                done.getJobId().getJob(),
                result);
        return result;
    }

    @Override
    public boolean isView(TableDestination table) throws IOException {
        TableId id = BigQueryTableAdmin.toTableId(table);
        Table live;
        try {
            live = client(table.getProject()).getTable(id);
        } catch (BigQueryException e) {
            throw new IOException(
                    "Failed to look up " + table + " to see whether it is a view.", e);
        }
        if (live == null) {
            // Reported here rather than left to the read session, which is the call that would
            // otherwise meet it: this lookup has already been made, and unlike the session it can
            // tell "absent" from "not a table".
            throw new IOException("The BigQuery table or view " + table + " does not exist.");
        }
        TableDefinition definition = live.getDefinition();
        return isViewType(definition == null ? null : definition.getType());
    }

    /**
     * Returns whether a table type is one the Storage Read API cannot read directly.
     *
     * <p>Split from the lookup so the decision is testable without a {@link Table} or a client at
     * all: the vendor-package helper mints a {@code Table} ({@code docs/adr/0067}), but a static
     * predicate needs neither the mint nor a stub. What is left in {@link #isView} is the round
     * trip itself, which the gated real-GCP case covers.
     *
     * <p>Only the two view types answer {@code true}. An external table and a snapshot are read
     * differently — an external table the API also refuses, a snapshot it accepts — and neither is
     * a view, so materializing them would be answering a question nobody asked.
     *
     * @param type the type the service reported, or {@code null} if it reported none
     * @return whether it is a logical or materialized view
     */
    @VisibleForTesting
    static boolean isViewType(@Nullable TableDefinition.Type type) {
        // equals rather than ==: Type is a StringEnumValue and not a Java enum, so a value from a
        // newer service arrives as a fresh instance rather than as one of these constants.
        return TableDefinition.Type.VIEW.equals(type)
                || TableDefinition.Type.MATERIALIZED_VIEW.equals(type);
    }

    /**
     * What {@link #submit(JobId, QueryJobConfiguration, QuerySpec)} produced: the job, and whether
     * this submission created it.
     */
    static final class Submitted {
        final Job job;
        final boolean byThisSubmission;

        Submitted(Job job, boolean byThisSubmission) {
            this.job = job;
            this.byThisSubmission = byThisSubmission;
        }
    }

    /**
     * Submits the job and reports whether this submission created it, answering the runner's {@link
     * IOException} rather than the client's type.
     *
     * <p>The only submission either path makes. Under a deterministic id, which {@code
     * reuseQueryResultWithin(...)} sets unless the Flink job name is unavailable, the job found
     * there may be another submission's: a coordinator this one is failing over from, most likely,
     * that submitted the id between this attempt's look-up and its create. The client library hides
     * most of those conflicts. For a job id the caller names, it answers "Already Exists: Job" by
     * fetching the job and returning it as if it had been created, when the job's creation time
     * lies between a day ago and the local clock's now; it answers this submission's own retried
     * insert, after a lost response, the same way. A conflict reaches the {@code catch} below only
     * when the library lets it through, as when the local clock is behind the service's, and it is
     * just as ambiguous there.
     *
     * <p>So whose job it is is read from the job, never from how it came back. A deterministic-id
     * submission carries {@code SUBMISSION_LABEL} with a value drawn once per call, which the
     * library's retries of that insert send unchanged; the job is this submission's exactly when it
     * reports that value. A job whose configuration reports no such label was created by another
     * submission, including one an older connector version made. A job reporting no query
     * configuration, which neither the service nor the library's field selection produces, decides
     * nothing and is taken as this submission's, the conservative reading: a failed job of its own
     * fails the attempt (#2181), where another submission's would be probed past.
     *
     * <p>A job the library fetched carries no status, and is looked up again before it is returned,
     * so that the caller judges whether it failed on what the service reports. A conflict whose job
     * then cannot be found is reported as the submission failure it is, with the conflict kept as a
     * suppressed exception because it names the one thing the look-up failure does not.
     */
    Submitted submit(JobId jobId, QueryJobConfiguration configuration, QuerySpec spec)
            throws IOException {
        // A random id is no other submission's, so only a deterministic one carries the label.
        String submission =
                spec.getJobIdentity() == null
                        ? null
                        : UUID.randomUUID().toString().replace("-", "");
        QueryJobConfiguration sent =
                submission == null ? configuration : labelled(configuration, submission);
        // Opened before the try: a failure to open the client, the OpenTelemetry supplier's
        // included, is not a conflict, and must not reach the handler that looks the job up.
        BigQuery client = client(spec.getProject());
        Job job;
        try {
            job = client.create(JobInfo.of(jobId, sent));
        } catch (BigQueryException e) {
            job = conflictingJob(client, jobId, e);
        }
        if (job.getStatus() == null) {
            // Outside the try, so that a failure of this look-up is never handled as a conflict.
            job = lookUpAfterSubmitting(client, jobId);
        }
        return new Submitted(job, isThisSubmissions(job, submission));
    }

    /**
     * Returns the configuration labelled with the submission's value, the only label {@link
     * #configuration(QuerySpec, String)} ever carries.
     */
    private static QueryJobConfiguration labelled(
            QueryJobConfiguration configuration, String submission) {
        return configuration.toBuilder()
                .setLabels(Collections.singletonMap(SUBMISSION_LABEL, submission))
                .build();
    }

    /** Returns the job a conflicting create met, or throws the create's failure as the runner's. */
    private static Job conflictingJob(BigQuery client, JobId jobId, BigQueryException e)
            throws IOException {
        if (e.getCode() == HttpURLConnection.HTTP_CONFLICT) {
            Job existing;
            try {
                existing = client.getJob(jobId);
            } catch (BigQueryException lookupFailure) {
                lookupFailure.addSuppressed(e);
                throw new IOException(
                        "Failed to submit the BigQuery query job " + jobId.getJob() + ".",
                        lookupFailure);
            }
            if (existing != null) {
                return existing;
            }
        }
        throw new IOException("Failed to submit the BigQuery query job " + jobId.getJob() + ".", e);
    }

    /** Looks up, in full, the job the client library fetched with only its statistics. */
    private static Job lookUpAfterSubmitting(BigQuery client, JobId jobId) throws IOException {
        Job job;
        try {
            job = client.getJob(jobId);
        } catch (BigQueryException e) {
            throw new IOException(
                    "Failed to look up the BigQuery query job "
                            + jobId.getJob()
                            + " after submitting it.",
                    e);
        }
        if (job == null) {
            throw new IOException(
                    "The BigQuery query job "
                            + jobId.getJob()
                            + " disappeared after it was submitted.");
        }
        return job;
    }

    /**
     * Returns whether the job reports the submission's label value; a job submitted under no label
     * is the submission's by construction.
     */
    private static boolean isThisSubmissions(Job job, @Nullable String submission) {
        if (submission == null) {
            return true;
        }
        if (!(job.getConfiguration() instanceof QueryJobConfiguration)) {
            return true;
        }
        Map<String, String> labels = ((QueryJobConfiguration) job.getConfiguration()).getLabels();
        return labels != null && submission.equals(labels.get(SUBMISSION_LABEL));
    }

    /** Polls until the job is done, then reports a job that failed as a failure. */
    Job await(Job submitted, QuerySpec spec) throws IOException {
        Job job = submitted;
        int attempt = 1;
        while (!isDone(job)) {
            Retries.sleep(
                    POLL_SCHEDULE.backoffMs(attempt++),
                    "Interrupted while waiting for the BigQuery query job "
                            + job.getJobId().getJob());
            // Deliberately not Job#reload(): the same request, minus its
            // throw-if-the-job-carries-an-error behaviour, which is what routed an ordinary failure
            // past the message below on the sink side (ADR-0018). Do not simplify it back.
            Job reloaded = lookUp(job.getJobId(), spec.getProject());
            if (reloaded == null) {
                throw new IOException(
                        "The BigQuery query job "
                                + job.getJobId().getJob()
                                + " disappeared while it was being polled.");
            }
            job = reloaded;
        }
        JobStatus status = job.getStatus();
        if (status.getError() != null) {
            throw new IOException(
                    "The BigQuery query job "
                            + job.getJobId().getJob()
                            + " failed: "
                            + status.getError()
                            + ". The query was: "
                            + spec.getSql());
        }
        return job;
    }

    @Nullable
    Job lookUp(JobId jobId, String project) throws IOException {
        try {
            return client(project).getJob(jobId);
        } catch (BigQueryException e) {
            throw new IOException(
                    "Failed to look up the BigQuery query job "
                            + jobId.getJob()
                            + " while polling for its completion.",
                    e);
        }
    }

    /**
     * Sets the expiration on a result table this runner created.
     *
     * <p>A failure here is logged rather than thrown: the table exists and is readable, so failing
     * the job would turn a missing backstop into a missing read. What it costs is a table that
     * outlives the job in the user's own dataset, which is why it is a warning and not a debug
     * line.
     */
    private void expire(TableId table, String project) {
        try {
            Table live = client(project).getTable(table);
            if (live == null) {
                LOG.warn(
                        "The BigQuery query's result table {} was gone before an expiration could"
                                + " be set on it.",
                        table);
                return;
            }
            client(project)
                    .update(
                            live.toBuilder()
                                    .setExpirationTime(
                                            System.currentTimeMillis()
                                                    + RESULT_TABLE_EXPIRATION.toMillis())
                                    .build());
        } catch (IOException | RuntimeException e) {
            LOG.warn(
                    "Failed to set an expiration on the BigQuery query's result table {}; it will"
                            + " stay in the dataset until something removes it.",
                    table,
                    e);
        }
    }

    private static boolean isDone(Job job) {
        JobStatus status = job.getStatus();
        return status != null && status.getState() == JobStatus.State.DONE;
    }

    /**
     * The REST client, opened on first use.
     *
     * <p>The client is built by {@code BigQueryTableAdmin.restClient}, not a second copy: the
     * argument for requiring a project id there — {@code BigQueryOptions} refuses to build without
     * one it can determine, and an emulator offers no environment to determine it from — holds
     * identically here, and a second spelling of it is a second thing to keep true.
     *
     * <p>Guarded, though {@link #run} is called once per plan and from one thread: under the
     * default scheduler, a global failover builds a second enumerator over this same object, and
     * when no checkpoint has recorded the plan, its planning call runs on a different coordinator
     * worker thread. Without the guard that thread may not see the first one's write and would
     * build a second client — nothing this class can release, since the REST client holds no
     * resource on the paths this runner uses. The lock covers construction only.
     *
     * <p>The OpenTelemetry supplier is called here, under the same guard, rather than where the
     * source is built: the supplier is user code that travels with the job and has to run on the
     * JobManager, the process whose instance records the spans (ADR-0222). A supplier that fails,
     * or an instance that cannot record, therefore fails the planning call, and the next call tries
     * again, since no client was kept.
     *
     * @param project the project the job is submitted to, which is also what satisfies the
     *     emulator's builder
     */
    private synchronized BigQuery client(String project) throws IOException {
        if (client == null) {
            client =
                    BigQueryTableAdmin.restClient(
                            serviceAccountKeyFile,
                            endpoint,
                            project,
                            BigQueryTracing.TRACING.resolve(openTelemetrySupplier));
        }
        return client;
    }
}
