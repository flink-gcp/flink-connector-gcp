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

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryError;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.Clustering;
import com.google.cloud.bigquery.CopyJobConfiguration;
import com.google.cloud.bigquery.DatasetId;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FormatOptions;
import com.google.cloud.bigquery.JobId;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.JobStatus;
import com.google.cloud.bigquery.LoadJobConfiguration;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.RangePartitioning;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TestJobs;
import com.google.cloud.bigquery.TimePartitioning;
import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.bigquery.StubBigQuery;
import io.github.flink.gcp.connector.bigquery.StubBigQuery.JobAnswer;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.StagingFormat;
import io.github.flink.gcp.connector.bigquery.sink.tables.BigQueryTableAdmin;
import io.github.flink.gcp.connector.bigquery.sink.tables.TableLayout;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.groups.Tuple.tuple;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * Tests for {@link BigQueryLoadJobRunner} against a scripted {@link StubBigQuery}.
 *
 * <p>What is being pinned is the exactly-once mechanics the {@link LoadJobRunner} contract puts on
 * an implementation: a deterministic job id doubles as an idempotency key, so which id a restarted
 * attempt submits — and which existing job it attaches to instead of submitting — decides whether a
 * restart loads the same staged files twice, once, or not at all. Until this class existed the only
 * coverage was the gated real-GCP FILE_LOADS suites, which run weekly and only along the happy
 * path.
 */
class BigQueryLoadJobRunnerTest {

    @TempDir Path tempDir;

    private static final String JOB_ID = "bq-1";
    private static final String LOCATION = "asia-northeast1";
    private static final String JOB_PROJECT = "jobs-project";

    private static final TableDestination DESTINATION = TableDestination.of("p", "d", "t");
    private static final TableDestination TEMP = TableDestination.of("p", "d", "t_tmp");
    private static final DatasetId DATASET = DatasetId.of("p", "d");

    private static final Schema SCHEMA = Schema.of(Field.of("f1", StandardSQLTypeName.STRING));

    @Test
    void configuredCredentialsAreLoadedWhenTheLoadJobClientIsFirstUsed() {
        String missingPath = tempDir.resolve("missing-load-job-secret.json").toString();
        BigQueryLoadJobRunner runner = new BigQueryLoadJobRunner(LOCATION, FAST, missingPath);

        assertThatThrownBy(() -> runner.submitLoad(JOB_ID, loadSpec(List.of())))
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to load the configured BigQuery service-account key file.")
                .hasNoCause()
                .hasMessageNotContaining(missingPath);
    }

    /**
     * One millisecond is the fastest a {@link RetrySchedule} may be built (its initial backoff must
     * be positive), and no jitter keeps a polling test deterministic. The attempt cap is never read
     * by {@code awaitJob}, which polls without one on purpose.
     */
    private static final RetrySchedule FAST = new RetrySchedule(1, 1, Integer.MAX_VALUE, 0);

    /** A backoff no test may wait out, for a test that must look without one. */
    private static final RetrySchedule HOUR =
            new RetrySchedule(3_600_000, 3_600_000, Integer.MAX_VALUE, 0);

    private final StubBigQuery client = new StubBigQuery();

    private BigQueryLoadJobRunner runner() {
        return new BigQueryLoadJobRunner(client, LOCATION, FAST);
    }

    // ---------------------------------------------------------------------------------------
    // submitOrAttach: probing a previous attempt's deterministic ids
    // ---------------------------------------------------------------------------------------

    @Test
    void submitsTheBaseIdWhenNoPreviousJobExists() throws Exception {
        client.answering(JobAnswer.absent());

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        runner.awaitJob(JOB_ID);

        assertThat(client.getJobCalls).extracting(id -> id.getJob()).containsExactly(JOB_ID);
        assertThat(client.created)
                .extracting(info -> info.getJobId().getJob())
                .containsExactly(JOB_ID);
    }

    @Test
    void reAttachesToARunningJobFromAPreviousAttempt() throws Exception {
        client.answering(
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.RUNNING)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        runner.awaitJob(JOB_ID);

        assertThat(client.created).isEmpty();
        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(JOB_ID, JOB_ID);
    }

    @Test
    void reAttachesToACompletedJobWithoutResubmittingIt() throws Exception {
        client.answering(JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        runner.awaitJob(JOB_ID);

        assertThat(client.created).isEmpty();
        // One lookup and nothing else: no retry id probed, and no poll, because the job is done.
        assertThat(client.getJobCalls).hasSize(1);
    }

    @Test
    void reAttachesToAJobWhoseStatusTheResponseDidNotCarry() throws Exception {
        client.answering(
                JobAnswer.withoutStatus(),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        runner.awaitJob(JOB_ID);

        assertThat(client.created).isEmpty();
        assertThat(client.getJobCalls).hasSize(2);
    }

    @Test
    void probesTheNextIdWhenThePreviousAttemptFailed() throws Exception {
        client.answering(JobAnswer.withStatus(failed("r1")), JobAnswer.absent());

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        // The handle is filed under the base id, not under the id that was finally submitted.
        runner.awaitJob(JOB_ID);

        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(JOB_ID, JOB_ID + "-r1");
        assertThat(client.created)
                .extracting(info -> info.getJobId().getJob())
                .containsExactly(JOB_ID + "-r1");
    }

    @Test
    void probesPastEveryFailedIdWithoutACap() throws Exception {
        // More failed ids than the walk once allowed (five retry ids): every one is a job some
        // attempt created, so the first unused id ends the walk, however far along it is.
        client.answering(
                JobAnswer.withStatus(failed("base")),
                JobAnswer.withStatus(failed("r1")),
                JobAnswer.withStatus(failed("r2")),
                JobAnswer.withStatus(failed("r3")),
                JobAnswer.withStatus(failed("r4")),
                JobAnswer.withStatus(failed("r5")),
                JobAnswer.withStatus(failed("r6")),
                JobAnswer.absent());

        runner().submitLoad(JOB_ID, loadSpec(List.of()));

        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(
                        JOB_ID,
                        JOB_ID + "-r1",
                        JOB_ID + "-r2",
                        JOB_ID + "-r3",
                        JOB_ID + "-r4",
                        JOB_ID + "-r5",
                        JOB_ID + "-r6",
                        JOB_ID + "-r7");
        assertThat(client.created)
                .extracting(info -> info.getJobId().getJob())
                .containsExactly(JOB_ID + "-r7");
    }

    @Test
    void reAttachesToARetryIdWhenTheBaseIdFailed() throws Exception {
        client.answering(
                JobAnswer.withStatus(failed("r1")),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.RUNNING)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        // Filed under the base id even though the job that was found is the retry id's, and
        // polled by the id it actually has.
        runner.awaitJob(JOB_ID);

        assertThat(client.created).isEmpty();
        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(JOB_ID, JOB_ID + "-r1", JOB_ID + "-r1");
    }

    @ParameterizedTest
    @ValueSource(strings = {"PENDING", "RUNNING"})
    void doesNotProbePastAnUnfinishedJobThatReportsAnError(String state) throws Exception {
        // Only a job that has finished releases its id. One that has not, but already carries an
        // error, must be waited for rather than probed past: probing would submit a second load of
        // the same files while the first is still free to write them.
        client.answering(
                JobAnswer.withStatus(
                        TestJobs.status(
                                JobStatus.State.valueOf(state),
                                new BigQueryError("invalid", null, "row 7"),
                                null)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        runner.awaitJob(JOB_ID);

        assertThat(client.created).isEmpty();
        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(JOB_ID, JOB_ID);
    }

    // ---------------------------------------------------------------------------------------
    // create: the conflict race against a previous attempt's zombie
    // ---------------------------------------------------------------------------------------

    @Test
    void attachesToTheExistingJobWhenTheSubmitLosesAConflict() throws Exception {
        client.answering(
                JobAnswer.absent(), JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));
        client.createFailure = conflict();

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        // Reaching this without throwing is the assertion: the conflicting job is what was filed.
        runner.awaitJob(JOB_ID);

        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(JOB_ID, JOB_ID);
        // The conflicting attempt is the only submit: attaching must not create a second job,
        // which the real service would answer with another 409 (the stub's one-shot would not).
        assertThat(client.created)
                .extracting(info -> info.getJobId().getJob())
                .containsExactly(JOB_ID);
    }

    @Test
    void aConflictWithARunningJobBehindItIsAttachedToAndPolled() throws Exception {
        // The common real outcome of the race: the zombie is still loading. It is attached to and
        // awaited like any re-attached running job.
        client.answering(
                JobAnswer.absent(),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.RUNNING)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));
        client.createFailure = conflict();

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        runner.awaitJob(JOB_ID);

        assertThat(client.created)
                .extracting(info -> info.getJobId().getJob())
                .containsExactly(JOB_ID);
        // The probe, the conflict lookup, then the poll that saw the job finish.
        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(JOB_ID, JOB_ID, JOB_ID);
    }

    @Test
    void aConflictWithAFailedJobBehindItProbesTheNextIdInsteadOfAttaching() throws Exception {
        // The probe said absent, the create lost the race anyway, and the job it lost to had
        // already failed. Attaching would fail the commit with that stored failure; a fresh -rN
        // id can still load the data, which is the whole point of the probes.
        client.answering(
                JobAnswer.absent(),
                JobAnswer.withStatus(failed("zombie had failed")),
                JobAnswer.absent());
        client.createFailure = conflict();

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        runner.awaitJob(JOB_ID);

        // The base id's probe, the conflict lookup, then the retry id's probe.
        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(JOB_ID, JOB_ID, JOB_ID + "-r1");
        assertThat(client.created)
                .extracting(info -> info.getJobId().getJob())
                .containsExactly(JOB_ID, JOB_ID + "-r1");
    }

    @Test
    void aJobRefusedAsItIsSubmittedFailsTheAttemptAndTheRetryProbesPastIt() throws Exception {
        // What a CREATE_NEVER load into a table dropped since the reconciliation gets back from
        // jobs.insert (#2181): its own job, already done with an error. The same request under
        // the next retry id would be refused the same way, so probing on would submit refused
        // jobs for as long as the attempt lasted, while the retried commit's reconciliation
        // recreates the table and loads under the next id.
        client.answering(JobAnswer.absent());
        client.createdStatus = failed("Not found: Table p:d.t");

        assertThatThrownBy(() -> runner().submitLoad(JOB_ID, loadSpec(List.of())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining(JOB_ID + " was refused as it was submitted")
                .hasMessageContaining("Not found: Table p:d.t");
        assertThat(client.created)
                .extracting(info -> info.getJobId().getJob())
                .containsExactly(JOB_ID);

        // The retried attempt finds the refused job and loads under the next id.
        client.created.clear();
        client.createdStatus = TestJobs.status(JobStatus.State.DONE);
        client.answering(
                JobAnswer.withStatus(failed("Not found: Table p:d.t")), JobAnswer.absent());
        BigQueryLoadJobRunner retry = runner();
        retry.submitLoad(JOB_ID, loadSpec(List.of()));
        retry.awaitJob(JOB_ID);

        assertThat(client.created)
                .extracting(info -> info.getJobId().getJob())
                .containsExactly(JOB_ID + "-r1");
    }

    @Test
    void aCopyOrAQueryRefusedAsItIsSubmittedFailsTheAttemptToo() {
        // The refusal is the submission's, not the job kind's: a copy or a terminal query that
        // jobs.insert answers already failed spends one id per attempt as a load does.
        client.createdStatus = failed("Not found: Table p:d.t");
        client.answering(JobAnswer.absent(), JobAnswer.absent());
        BigQueryLoadJobRunner runner = runner();

        assertThatThrownBy(() -> runner.submitCopy(JOB_ID, copySpec()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining(JOB_ID + " was refused as it was submitted");
        assertThatThrownBy(
                        () ->
                                runner.submitQuery(
                                        "bq-query", new QueryJobSpec(TEMP, DESTINATION, List.of())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("bq-query was refused as it was submitted");
        assertThat(client.created)
                .extracting(info -> info.getJobId().getJob())
                .containsExactly(JOB_ID, "bq-query");
    }

    @Test
    void aStatuslessJobFromTheCreateIsAttachedToAndPolled() throws Exception {
        // What the SDK's own already-exists absorber hands back: it re-fetches the conflicting
        // job with fields that exclude the status (ADR-0018), so no failed-job verdict can be
        // read from it. It must be attached to — polling resolves what it is — never probed
        // past, or the absorber's every answer would burn a retry id.
        client.createdStatus = null;
        client.answering(
                JobAnswer.absent(), JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        runner.awaitJob(JOB_ID);

        assertThat(client.created)
                .extracting(info -> info.getJobId().getJob())
                .containsExactly(JOB_ID);
        // The probe, then the poll that resolved the missing status.
        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(JOB_ID, JOB_ID);
    }

    @Test
    void aConflictWithNoJobBehindItIsStillASubmitFailure() {
        client.answering(JobAnswer.absent(), JobAnswer.absent());
        BigQueryException conflict = conflict();
        client.createFailure = conflict;

        BigQueryLoadJobRunner runner = runner();

        assertThatThrownBy(() -> runner.submitLoad(JOB_ID, loadSpec(List.of())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to submit BigQuery job " + JOB_ID)
                .hasCause(conflict);
    }

    @Test
    void aSubmitFailureThatIsNotAConflictLooksForNoExistingJob() {
        client.answering(JobAnswer.absent());
        BigQueryException unavailable = unavailable();
        client.createFailure = unavailable;

        BigQueryLoadJobRunner runner = runner();

        assertThatThrownBy(() -> runner.submitLoad(JOB_ID, loadSpec(List.of())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to submit BigQuery job " + JOB_ID)
                .hasCause(unavailable);
        // Only the probe: a non-conflict failure must not look the job up a second time.
        assertThat(client.getJobCalls).hasSize(1);
    }

    // ---------------------------------------------------------------------------------------
    // lookups that fail: the client's unchecked type must not cross the SPI
    // ---------------------------------------------------------------------------------------

    @Test
    void aLookupThatFailsWhileProbingFailsTheSubmitAsAnIOException() {
        BigQueryException unavailable = unavailable();
        client.answering(JobAnswer.failing(unavailable));

        BigQueryLoadJobRunner runner = runner();

        assertThatThrownBy(() -> runner.submitLoad(JOB_ID, loadSpec(List.of())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to look up BigQuery job " + JOB_ID)
                .hasMessageContaining("previous attempt")
                .hasCause(unavailable);
    }

    @Test
    void aLookupThatFailsWhilePollingFailsTheAwaitAsAnIOException() throws Exception {
        BigQueryException unavailable = unavailable();
        client.createdStatus = TestJobs.status(JobStatus.State.RUNNING);
        client.answering(JobAnswer.absent(), JobAnswer.failing(unavailable));

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));

        assertThatThrownBy(() -> runner.awaitJob(JOB_ID))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to look up BigQuery job " + JOB_ID)
                .hasMessageContaining("polling")
                .hasCause(unavailable);
        assertThatThrownBy(() -> runner.awaitJob(JOB_ID))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("was never submitted");
    }

    @Test
    void aLookupThatFailsAfterAConflictKeepsTheConflict() {
        BigQueryException conflict = conflict();
        BigQueryException unavailable = unavailable();
        client.answering(JobAnswer.absent(), JobAnswer.failing(unavailable));
        client.createFailure = conflict;

        BigQueryLoadJobRunner runner = runner();

        // The lookup failure is what went wrong last, but the conflict is the one that says the id
        // is already taken — which is what a reader of this failure needs in order to act on it.
        assertThatThrownBy(() -> runner.submitLoad(JOB_ID, loadSpec(List.of())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to submit BigQuery job " + JOB_ID)
                .hasCause(unavailable)
                .cause()
                .satisfies(cause -> assertThat(cause.getSuppressed()).containsExactly(conflict));
    }

    // ---------------------------------------------------------------------------------------
    // awaitJob
    // ---------------------------------------------------------------------------------------

    @Test
    void awaitingAJobThatWasNeverSubmittedIsAProgrammingError() {
        BigQueryLoadJobRunner runner = runner();

        assertThatThrownBy(() -> runner.awaitJob(JOB_ID))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Job " + JOB_ID + " was never submitted");
    }

    @Test
    void aJobIsAwaitedOnceAndItsHandleIsThenReleased() throws Exception {
        client.answering(JobAnswer.absent());

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        runner.awaitJob(JOB_ID);

        assertThatThrownBy(() -> runner.awaitJob(JOB_ID))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("was never submitted");
    }

    @Test
    void anInterruptedAwaitKeepsTheHandleForSerialDrain() throws Exception {
        client.createdStatus = TestJobs.status(JobStatus.State.RUNNING);
        client.answering(
                JobAnswer.absent(), JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));
        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));

        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> runner.awaitJob(JOB_ID))
                    .isInstanceOf(IOException.class)
                    .hasMessage("Interrupted while waiting for BigQuery job " + JOB_ID);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            // The look-up an await makes before its first backoff honours the interrupt too.
            assertThat(client.getJobCalls).extracting(id -> id.getJob()).containsExactly(JOB_ID);
        } finally {
            Thread.interrupted();
        }

        runner.awaitJob(JOB_ID);

        assertThatThrownBy(() -> runner.awaitJob(JOB_ID))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("was never submitted");
    }

    @Test
    void anAwaitLooksBeforeItsFirstBackoff() throws Exception {
        // The handle is as of the submission, and the commit awaits a destination's jobs one after
        // another, so this job may have finished while an earlier one was awaited (#2441). An
        // hour-long backoff makes a sleep before the look-up fail the timeout instead of passing.
        client.createdStatus = TestJobs.status(JobStatus.State.RUNNING);
        client.answering(
                JobAnswer.absent(), JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));
        BigQueryLoadJobRunner runner = new BigQueryLoadJobRunner(client, LOCATION, HOUR);
        runner.submitLoad(JOB_ID, loadSpec(List.of()));

        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> runner.awaitJob(JOB_ID));

        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(JOB_ID, JOB_ID);
    }

    @Test
    void anAwaitBacksOffAfterItsFirstLookUp() throws Exception {
        // Only the first look-up skips the backoff; a job still running then is polled on the
        // schedule rather than in a tight loop.
        client.createdStatus = TestJobs.status(JobStatus.State.RUNNING);
        client.answering(
                JobAnswer.absent(),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.RUNNING)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));
        BigQueryLoadJobRunner runner =
                new BigQueryLoadJobRunner(
                        client, LOCATION, new RetrySchedule(200, 200, Integer.MAX_VALUE, 0));
        runner.submitLoad(JOB_ID, loadSpec(List.of()));

        long started = System.nanoTime();
        runner.awaitJob(JOB_ID);

        assertThat(Duration.ofNanos(System.nanoTime() - started))
                .isGreaterThanOrEqualTo(Duration.ofMillis(200));
        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(JOB_ID, JOB_ID, JOB_ID);
    }

    @Test
    void aPreviousAttemptsLaterJobIsLookedUpBeforeItsFirstBackoff() throws Exception {
        // The primary copy and its equivalent both run and are waited for in turn, so the
        // equivalent's handle is as old as the wait for the primary (#2441). An hour-long backoff
        // makes a sleep before either look-up fail the timeout instead of passing.
        client.answering(
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.RUNNING)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.RUNNING)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));
        BigQueryLoadJobRunner runner = new BigQueryLoadJobRunner(client, LOCATION, HOUR);
        CopyJobSpec spec = equivalentCopySpec("bq-equivalent");

        assertTimeoutPreemptively(
                Duration.ofSeconds(10),
                () -> assertThat(runner.copySucceeded(JOB_ID, spec)).isTrue());

        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(JOB_ID, "bq-equivalent", JOB_ID, "bq-equivalent", JOB_ID);
    }

    @Test
    void aDifferentCommitWorkerCanAwaitTheSubmittedJob() throws Exception {
        client.answering(JobAnswer.absent());
        BigQueryLoadJobRunner.SharedJobs sharedJobs = new BigQueryLoadJobRunner.SharedJobs();
        BigQueryLoadJobRunner submitter =
                new BigQueryLoadJobRunner(client, LOCATION, FAST, sharedJobs);
        BigQueryLoadJobRunner awaiter =
                new BigQueryLoadJobRunner(client, LOCATION, FAST, sharedJobs);

        submitter.submitLoad(JOB_ID, loadSpec(List.of()));
        awaiter.awaitJob(JOB_ID);

        assertThatThrownBy(() -> submitter.awaitJob(JOB_ID))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("was never submitted");
    }

    @Test
    void pollsUntilTheJobReportsDone() throws Exception {
        client.createdStatus = TestJobs.status(JobStatus.State.RUNNING);
        client.answering(
                JobAnswer.absent(),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.PENDING)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.RUNNING)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        runner.awaitJob(JOB_ID);

        // The probe, then one poll per state read, all of the same job: only DONE ends the wait,
        // and polling stops there rather than one fetch later.
        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(JOB_ID, JOB_ID, JOB_ID, JOB_ID);
        // The location travels with every poll: a lookup without it resolves to another region's
        // job namespace, where this job reads as gone.
        assertThat(client.getJobCalls)
                .allSatisfy(id -> assertThat(id.getLocation()).isEqualTo(LOCATION));
    }

    @Test
    void aJobThatDisappearsWhilePollingFailsTheCommit() throws Exception {
        client.createdStatus = TestJobs.status(JobStatus.State.RUNNING);
        client.answering(JobAnswer.absent(), JobAnswer.absent());

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));

        assertThatThrownBy(() -> runner.awaitJob(JOB_ID))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("BigQuery job " + JOB_ID + " disappeared while polling");
    }

    @Test
    void aJobThatFailsWhilePollingFailsTheCommitWithItsErrors() throws Exception {
        client.createdStatus = TestJobs.status(JobStatus.State.RUNNING);
        client.answering(
                JobAnswer.absent(),
                JobAnswer.withStatus(
                        TestJobs.status(
                                JobStatus.State.DONE,
                                new BigQueryError("invalid", null, "bad schema"),
                                List.of(new BigQueryError("invalid", null, "row 7")))));

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));

        assertThatThrownBy(() -> runner.awaitJob(JOB_ID))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("BigQuery job " + JOB_ID + " failed")
                .hasMessageContaining("bad schema")
                .hasMessageContaining("execution errors")
                .hasMessageContaining("row 7");
    }

    @Test
    void waitsForAnUnfinishedJobThatReportsAnErrorWhilePolling() throws Exception {
        // The same rule the submit side applies: an error only ends the wait once the job says it
        // has finished. BigQuery sets an error result together with DONE, so this is the
        // service's contract being relied on rather than a state anyone expects to meet.
        client.createdStatus = TestJobs.status(JobStatus.State.RUNNING);
        client.answering(
                JobAnswer.absent(),
                JobAnswer.withStatus(
                        TestJobs.status(
                                JobStatus.State.RUNNING,
                                new BigQueryError("invalid", null, "row 7"),
                                null)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        runner.awaitJob(JOB_ID);

        assertThat(client.getJobCalls).hasSize(3);
    }

    @Test
    void aFailureNamesTheJobIdThatRan() throws Exception {
        // The id that failed is the one the operator has to look up, and after a probe it is not
        // the id the caller passed.
        client.answering(
                JobAnswer.withStatus(failed("the previous attempt")),
                JobAnswer.absent(),
                JobAnswer.withStatus(
                        TestJobs.status(
                                JobStatus.State.DONE,
                                new BigQueryError("invalid", null, "bad schema"),
                                null)));
        client.createdStatus = TestJobs.status(JobStatus.State.RUNNING);

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));

        assertThatThrownBy(() -> runner.awaitJob(JOB_ID))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("BigQuery job " + JOB_ID + "-r1 failed");
    }

    @Test
    void aFailureThatReportsNoExecutionErrorsAppendsNone() throws Exception {
        client.createdStatus = TestJobs.status(JobStatus.State.RUNNING);
        client.answering(
                JobAnswer.absent(),
                JobAnswer.withStatus(
                        TestJobs.status(
                                JobStatus.State.DONE,
                                new BigQueryError("invalid", null, "bad schema"),
                                null)));

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));

        assertThatThrownBy(() -> runner.awaitJob(JOB_ID))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("BigQuery job " + JOB_ID + " failed")
                .hasMessageContaining("bad schema")
                // The service reported no execution errors, so none are appended.
                .hasMessageNotContaining("execution errors");
    }

    // ---------------------------------------------------------------------------------------
    // deleteTable
    // ---------------------------------------------------------------------------------------

    @Test
    void deletesTheTemporaryTable() {
        runner().deleteTable(TEMP);

        assertThat(client.deleted).containsExactly(TableId.of("p", "d", "t_tmp"));
    }

    @Test
    void aFailedTemporaryTableDeleteIsSwallowed() {
        client.deleteFailure = new BigQueryException(HttpURLConnection.HTTP_FORBIDDEN, "denied");

        BigQueryLoadJobRunner runner = runner();

        // Cleanup is best-effort: a commit that loaded its data must not fail on a leftover table.
        assertThatCode(() -> runner.deleteTable(TEMP)).doesNotThrowAnyException();
        assertThat(client.deleted).containsExactly(TableId.of("p", "d", "t_tmp"));
    }

    @Test
    void aTemporaryTableDeleteThatFailsOutsideTheClientIsSwallowedToo() {
        // Not every failure here is a BigQueryException: the delete is the first call to reach
        // the lazily built client, which answers a missing project with IllegalArgumentException,
        // and a closed or broken transport with IllegalStateException. Cleanup runs after every
        // load, copy, and terminal query has been awaited, so an escape fails a commit whose data
        // is already durable — which is why the catch is RuntimeException rather than the client's
        // own type.
        client.deleteFailure = new IllegalStateException("client is closed");

        BigQueryLoadJobRunner runner = runner();

        assertThatCode(() -> runner.deleteTable(TEMP)).doesNotThrowAnyException();
        assertThat(client.deleted).containsExactly(TableId.of("p", "d", "t_tmp"));
    }

    // ---------------------------------------------------------------------------------------
    // job ids and job configurations
    // ---------------------------------------------------------------------------------------

    @Test
    void theJobIdCarriesTheConfiguredLocation() throws Exception {
        client.answering(JobAnswer.absent());

        runner().submitLoad(JOB_ID, loadSpec(List.of()));

        assertThat(client.getJobCalls).singleElement().returns(LOCATION, id -> id.getLocation());
        assertThat(client.created)
                .singleElement()
                .returns(LOCATION, info -> info.getJobId().getLocation());
        // The configured location wins outright: no metadata round trip happens at all.
        assertThat(client.getDatasetCalls).isEmpty();
    }

    @Test
    void noConfiguredLocationDerivesTheJobLocationFromTheDestinationDataset() throws Exception {
        // A location-less id must not be built at all: a jobs.get naming no location resolves
        // against the US multi-region only, so on any other dataset the re-attach probe would
        // never find a previous attempt's job and the resubmission would collide (measured
        // 2026-08-10, #491).
        client.locatedDataset(DATASET, "europe-west1");
        client.answering(JobAnswer.absent());

        new BigQueryLoadJobRunner(client, null, FAST).submitLoad(JOB_ID, loadSpec(List.of()));

        assertThat(client.getDatasetCalls).containsExactly(DATASET);
        // Metadata only: the default view also returns the access controls, which fine-grained
        // dataset access control guards with bigquery.datasets.getIamPolicy.
        assertThat(client.getDatasetOptions)
                .containsExactly(
                        List.of(BigQuery.DatasetOption.datasetView(BigQuery.DatasetView.METADATA)));
        assertThat(client.getJobCalls)
                .singleElement()
                .returns("europe-west1", id -> id.getLocation());
        assertThat(client.created)
                .singleElement()
                .returns("europe-west1", info -> info.getJobId().getLocation());
    }

    @Test
    void theDatasetLocationIsDerivedOncePerDataset() throws Exception {
        client.locatedDataset(DATASET, "europe-west1");
        client.answering(JobAnswer.absent(), JobAnswer.absent());

        BigQueryLoadJobRunner runner = new BigQueryLoadJobRunner(client, null, FAST);
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        runner.submitLoad("bq-2", loadSpec(List.of()));

        assertThat(client.getDatasetCalls).containsExactly(DATASET);
        assertThat(client.created)
                .extracting(info -> info.getJobId().getLocation())
                .containsExactly("europe-west1", "europe-west1");
    }

    @Test
    void eachDestinationDatasetDerivesItsOwnJobLocation() throws Exception {
        // Dynamic destinations may route one committer's jobs to datasets in different regions;
        // each job runs where its own destination dataset lives, which no single configured
        // location could express.
        client.locatedDataset(DATASET, "europe-west1");
        client.locatedDataset(DatasetId.of("p", "d2"), "asia-northeast1");
        client.answering(JobAnswer.absent(), JobAnswer.absent());

        BigQueryLoadJobRunner runner = new BigQueryLoadJobRunner(client, null, FAST);
        runner.submitLoad(JOB_ID, loadSpecInto(DESTINATION));
        runner.submitLoad("bq-2", loadSpecInto(TableDestination.of("p", "d2", "t")));

        assertThat(client.created)
                .extracting(info -> info.getJobId().getLocation())
                .containsExactly("europe-west1", "asia-northeast1");
    }

    @Test
    void aCopyJobDerivesItsLocationFromItsDestinationDatasetNotItsSources() throws Exception {
        // The sources sit in a different dataset (as they do under FileLoadsOptions.tempDataset),
        // so a derivation that consulted a source dataset would be caught by both assertions.
        CopyJobSpec spec =
                new CopyJobSpec(
                        List.of(TableDestination.of("p", "d_tmp", "t_tmp")),
                        DESTINATION,
                        JobInfo.CreateDisposition.CREATE_NEVER,
                        JobInfo.WriteDisposition.WRITE_TRUNCATE);
        client.locatedDataset(DATASET, "europe-west1");
        client.answering(JobAnswer.absent());

        new BigQueryLoadJobRunner(client, null, FAST).submitCopy(JOB_ID, spec);

        assertThat(client.getDatasetCalls).containsExactly(DATASET);
        assertThat(client.created)
                .singleElement()
                .returns("europe-west1", info -> info.getJobId().getLocation());
    }

    // ---------------------------------------------------------------------------------------
    // job project (#2178)
    // ---------------------------------------------------------------------------------------

    @Test
    void everyLookupAndCreationOfALoadNamesTheJobProject() throws Exception {
        // A failed previous attempt makes the runner probe past it, so a look-up of the base id, a
        // look-up of the retry id and the creation under it are all covered: a creation and a
        // look-up that named different projects would never find each other.
        client.answering(JobAnswer.withStatus(failed("refused")), JobAnswer.absent());

        runner().submitLoad(JOB_ID, loadSpec(List.of()).withJobProject(JOB_PROJECT));

        assertThat(client.getJobCalls)
                .extracting(JobId::getProject)
                .containsExactly(JOB_PROJECT, JOB_PROJECT);
        assertThat(client.created)
                .singleElement()
                .returns(JOB_PROJECT, info -> info.getJobId().getProject())
                .returns(JOB_ID + "-r1", info -> info.getJobId().getJob());
    }

    @Test
    void aCopyLooksForItsEquivalentAndItselfInTheJobProject() throws Exception {
        client.answering(JobAnswer.absent(), JobAnswer.absent());

        runner().submitCopy(
                        JOB_ID, equivalentCopySpec("bq-equivalent").withJobProject(JOB_PROJECT));

        assertThat(client.getJobCalls)
                .extracting(JobId::getJob, JobId::getProject)
                .containsExactly(tuple("bq-equivalent", JOB_PROJECT), tuple(JOB_ID, JOB_PROJECT));
        assertThat(client.created)
                .singleElement()
                .returns(JOB_PROJECT, info -> info.getJobId().getProject());
    }

    @Test
    void aTerminalQueryRunsInTheJobProject() throws Exception {
        client.answering(JobAnswer.absent());

        runner().submitQuery(
                        JOB_ID,
                        new QueryJobSpec(TEMP, DESTINATION, List.of()).withJobProject(JOB_PROJECT));

        assertThat(client.getJobCalls).extracting(JobId::getProject).containsExactly(JOB_PROJECT);
        assertThat(client.created)
                .singleElement()
                .returns(JOB_PROJECT, info -> info.getJobId().getProject());
    }

    @Test
    void whetherACopySucceededIsAskedInTheJobProject() throws Exception {
        client.answering(JobAnswer.absent(), JobAnswer.absent());

        assertThat(
                        runner().copySucceeded(
                                        JOB_ID,
                                        equivalentCopySpec("bq-equivalent")
                                                .withJobProject(JOB_PROJECT)))
                .isFalse();

        assertThat(client.getJobCalls)
                .extracting(JobId::getJob, JobId::getProject)
                .containsExactly(tuple(JOB_ID, JOB_PROJECT), tuple("bq-equivalent", JOB_PROJECT));
    }

    @Test
    void aSpecWithoutAJobProjectLeavesEveryIdToTheClientsProject() throws Exception {
        // The SDK fills a project-less id from the client's options, which is how every job ran
        // before the option existed; naming one here would move jobs that no setting moved.
        client.answering(JobAnswer.absent(), JobAnswer.absent());
        BigQueryLoadJobRunner runner = runner();

        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        runner.submitQuery("bq-2", new QueryJobSpec(TEMP, DESTINATION, List.of()));

        assertThat(client.getJobCalls).extracting(JobId::getProject).containsOnlyNulls();
        assertThat(client.created)
                .extracting(info -> info.getJobId().getProject())
                .containsOnlyNulls();
    }

    @Test
    void aFailedDatasetLookupFailsTheSubmissionNamingTheDataset() {
        client.getDatasetFailure = unavailable();

        BigQueryLoadJobRunner runner = new BigQueryLoadJobRunner(client, null, FAST);

        assertThatThrownBy(() -> runner.submitLoad(JOB_ID, loadSpec(List.of())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to look up dataset p.d")
                .hasCauseInstanceOf(BigQueryException.class);
        assertThat(client.created).isEmpty();
    }

    @Test
    void aMissingDatasetFailsTheSubmissionNamingTheDatasetAndBothCauses() {
        // Nothing scripted: the client answers null on a 404 — which BigQuery gives for a dataset
        // that does not exist AND for one this principal may not see, so the message must offer
        // both readings rather than assert non-existence.
        BigQueryLoadJobRunner runner = new BigQueryLoadJobRunner(client, null, FAST);

        assertThatThrownBy(() -> runner.submitLoad(JOB_ID, loadSpec(List.of())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Dataset p.d was not found")
                .hasMessageContaining("bigquery.datasets.get");
        assertThat(client.created).isEmpty();
    }

    @Test
    void aLoadJobStagesAvroWithLogicalTypesAndBothDispositions() throws Exception {
        client.answering(JobAnswer.absent());

        runner().submitLoad(JOB_ID, loadSpec(List.of()));

        LoadJobConfiguration load = client.created.get(0).getConfiguration();
        assertThat(load.getFormat()).isEqualTo(FormatOptions.avro().getType());
        assertThat(load.getUseAvroLogicalTypes()).isTrue();
        assertThat(load.getSourceUris()).containsExactly("gs://bucket/a.avro");
        assertThat(load.getSchema()).isEqualTo(SCHEMA);
        assertThat(load.getDestinationTable()).isEqualTo(TableId.of("p", "d", "t"));
        assertThat(load.getCreateDisposition())
                .isEqualTo(JobInfo.CreateDisposition.CREATE_IF_NEEDED);
        assertThat(load.getWriteDisposition()).isEqualTo(JobInfo.WriteDisposition.WRITE_APPEND);
    }

    @Test
    void schemaUpdateOptionsAreSetOnlyWhenThereAreAny() throws Exception {
        client.answering(JobAnswer.absent(), JobAnswer.absent());

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()));
        runner.submitLoad(
                "bq-2", loadSpec(List.of(JobInfo.SchemaUpdateOption.ALLOW_FIELD_ADDITION)));

        assertThat(
                        client.created
                                .get(0)
                                .<LoadJobConfiguration>getConfiguration()
                                .getSchemaUpdateOptions())
                .isNull();
        assertThat(
                        client.created
                                .get(1)
                                .<LoadJobConfiguration>getConfiguration()
                                .getSchemaUpdateOptions())
                .containsExactly(JobInfo.SchemaUpdateOption.ALLOW_FIELD_ADDITION);
    }

    @Test
    void aCopyJobIsSubmittedWithCreateNeverAndTheGivenWriteDisposition() throws Exception {
        client.answering(JobAnswer.absent());

        runner().submitCopy(JOB_ID, copySpec());

        CopyJobConfiguration copy = client.created.get(0).getConfiguration();
        assertThat(copy.getSourceTables())
                .containsExactly(TableId.of("p", "d", "t_tmp"), TableId.of("p", "d", "t_tmp2"));
        assertThat(copy.getDestinationTable()).isEqualTo(TableId.of("p", "d", "t"));
        // The temporary tables are the only source of truth for the data, so a copy job must never
        // create the destination: it is reconciled before the load runs.
        assertThat(copy.getCreateDisposition()).isEqualTo(JobInfo.CreateDisposition.CREATE_NEVER);
        assertThat(copy.getWriteDisposition()).isEqualTo(JobInfo.WriteDisposition.WRITE_TRUNCATE);
    }

    @Test
    void aLoadOrCopyStatesItsKeyAsTheDestinationEncryptionAndOtherwiseNone() throws Exception {
        String key = "projects/p/locations/l/keyRings/r/cryptoKeys/k";
        client.answering(
                JobAnswer.absent(), JobAnswer.absent(), JobAnswer.absent(), JobAnswer.absent());

        BigQueryLoadJobRunner runner = runner();
        runner.submitLoad(JOB_ID, loadSpec(List.of()).withKmsKeyName(key));
        runner.submitCopy("bq-2", copySpec().withKmsKeyName(key));
        runner.submitLoad("bq-3", loadSpec(List.of()));
        runner.submitCopy("bq-4", copySpec());

        assertThat(
                        client.created
                                .get(0)
                                .<LoadJobConfiguration>getConfiguration()
                                .getDestinationEncryptionConfiguration())
                .isEqualTo(BigQueryTableAdmin.encryptionConfiguration(key));
        assertThat(
                        client.created
                                .get(1)
                                .<CopyJobConfiguration>getConfiguration()
                                .getDestinationEncryptionConfiguration())
                .isEqualTo(BigQueryTableAdmin.encryptionConfiguration(key));
        assertThat(
                        client.created
                                .get(2)
                                .<LoadJobConfiguration>getConfiguration()
                                .getDestinationEncryptionConfiguration())
                .isNull();
        assertThat(
                        client.created
                                .get(3)
                                .<CopyJobConfiguration>getConfiguration()
                                .getDestinationEncryptionConfiguration())
                .isNull();
    }

    @Test
    void anIntermediateCopyCanCreateAndTruncateItsDestination() throws Exception {
        client.answering(JobAnswer.absent());

        runner().submitCopy(
                        JOB_ID,
                        new CopyJobSpec(
                                List.of(TEMP),
                                TableDestination.of("p", "d", "t_intermediate"),
                                JobInfo.CreateDisposition.CREATE_IF_NEEDED,
                                JobInfo.WriteDisposition.WRITE_TRUNCATE));

        CopyJobConfiguration copy = client.created.get(0).getConfiguration();
        assertThat(copy.getCreateDisposition())
                .isEqualTo(JobInfo.CreateDisposition.CREATE_IF_NEEDED);
        assertThat(copy.getWriteDisposition()).isEqualTo(JobInfo.WriteDisposition.WRITE_TRUNCATE);
    }

    @Test
    void aTerminalQueryReplacesOnlyTheDestinationData() throws Exception {
        client.answering(JobAnswer.absent());
        QueryJobSpec spec =
                new QueryJobSpec(
                        TEMP,
                        DESTINATION,
                        List.of(JobInfo.SchemaUpdateOption.ALLOW_FIELD_ADDITION));

        runner().submitQuery(JOB_ID, spec);

        QueryJobConfiguration query = client.created.get(0).getConfiguration();
        assertThat(query.getQuery()).isEqualTo("SELECT * FROM `p.d.t_tmp`");
        assertThat(query.useLegacySql()).isFalse();
        assertThat(query.getPriority()).isEqualTo(QueryJobConfiguration.Priority.INTERACTIVE);
        assertThat(query.getDestinationTable()).isEqualTo(TableId.of("p", "d", "t"));
        assertThat(query.getCreateDisposition()).isEqualTo(JobInfo.CreateDisposition.CREATE_NEVER);
        assertThat(query.getWriteDisposition())
                .isEqualTo(JobInfo.WriteDisposition.WRITE_TRUNCATE_DATA);
        assertThat(query.getSchemaUpdateOptions())
                .containsExactly(JobInfo.SchemaUpdateOption.ALLOW_FIELD_ADDITION);
    }

    @Test
    void aTerminalQueryOmitsEmptySchemaUpdateOptionsAndEscapesItsSource() throws Exception {
        client.answering(JobAnswer.absent());
        QueryJobSpec spec =
                new QueryJobSpec(
                        TableDestination.of("p", "d", "table`with\\slashes"),
                        DESTINATION,
                        List.of());

        runner().submitQuery(JOB_ID, spec);

        QueryJobConfiguration query = client.created.get(0).getConfiguration();
        assertThat(query.getQuery()).isEqualTo("SELECT * FROM `p.d.table\\`with\\\\slashes`");
        assertThat(query.getSchemaUpdateOptions()).isNull();
    }

    @Test
    void avroLoadsCarryTheAvroFormatAndLogicalTypes() throws Exception {
        client.answering(JobAnswer.absent());

        runner().submitLoad(JOB_ID, loadSpec(List.of(), StagingFormat.AVRO));

        LoadJobConfiguration submitted = client.created.get(0).getConfiguration();
        assertThat(submitted.getFormat()).isEqualTo(FormatOptions.avro().getType());
        assertThat(submitted.getUseAvroLogicalTypes()).isTrue();
    }

    @Test
    void parquetLoadsEnableListInference() throws Exception {
        client.answering(JobAnswer.absent());

        runner().submitLoad(JOB_ID, loadSpec(List.of(), StagingFormat.PARQUET));

        LoadJobConfiguration submitted = client.created.get(0).getConfiguration();
        assertThat(submitted.getFormat()).isEqualTo(FormatOptions.parquet().getType());
        // Not a style preference. Without it a REPEATED column loads as an empty array and the job
        // reports success — measured against a provided schema naming the column STRING REPEATED,
        // which returned every row with zero elements. Nothing downstream would report it.
        assertThat(submitted.getParquetOptions()).isNotNull();
        assertThat(submitted.getParquetOptions().getEnableListInference()).isTrue();
        // useAvroLogicalTypes is meaningless here and must not travel with a Parquet load.
        assertThat(submitted.getUseAvroLogicalTypes()).isNull();
    }

    @Test
    void aTempTableLoadCreatesItsTableWithTheGivenLayout() throws Exception {
        client.answering(JobAnswer.absent(), JobAnswer.absent());
        TimePartitioning partitioning =
                TimePartitioning.newBuilder(TimePartitioning.Type.DAY).setField("ts").build();
        RangePartitioning range =
                RangePartitioning.newBuilder()
                        .setField("n")
                        .setRange(
                                RangePartitioning.Range.newBuilder()
                                        .setStart(0L)
                                        .setEnd(10L)
                                        .setInterval(1L)
                                        .build())
                        .build();
        Clustering clustering = Clustering.newBuilder().setFields(List.of("region")).build();
        BigQueryLoadJobRunner runner = runner();

        runner.submitLoad(JOB_ID, layoutSpec(TableLayout.of(partitioning, null, clustering)));
        runner.submitLoad("bq-2", layoutSpec(TableLayout.of(null, range, null)));

        LoadJobConfiguration timeAndClustering = client.created.get(0).getConfiguration();
        // An explicit expiration, so the table never inherits its dataset's default one: 10,000
        // years, pinned literally.
        assertThat(timeAndClustering.getTimePartitioning())
                .isEqualTo(partitioning.toBuilder().setExpirationMs(315_360_000_000_000L).build());
        assertThat(timeAndClustering.getRangePartitioning()).isNull();
        assertThat(timeAndClustering.getClustering()).isEqualTo(clustering);
        LoadJobConfiguration rangeOnly = client.created.get(1).getConfiguration();
        assertThat(rangeOnly.getTimePartitioning()).isNull();
        assertThat(rangeOnly.getRangePartitioning()).isEqualTo(range);
        assertThat(rangeOnly.getClustering()).isNull();
    }

    @Test
    void aLoadWithoutALayoutSetsNoPartitioningOrClustering() throws Exception {
        client.answering(JobAnswer.absent());

        runner().submitLoad(JOB_ID, loadSpec(List.of()));

        LoadJobConfiguration submitted = client.created.get(0).getConfiguration();
        assertThat(submitted.getTimePartitioning()).isNull();
        assertThat(submitted.getRangePartitioning()).isNull();
        assertThat(submitted.getClustering()).isNull();
    }

    @Test
    void aCopyReAttachesToASucceededEquivalentJobInsteadOfCopyingAgain() throws Exception {
        client.answering(JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));

        BigQueryLoadJobRunner runner = runner();
        runner.submitCopy(JOB_ID, equivalentCopySpec("bq-equivalent"));
        runner.awaitJob(JOB_ID);

        assertThat(client.created).isEmpty();
        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly("bq-equivalent");
        // Looked up where the copy runs; a location-less id is not found outside the default one.
        assertThat(client.getJobCalls)
                .allSatisfy(id -> assertThat(id.getLocation()).isEqualTo(LOCATION));
    }

    @Test
    void aCopyReAttachesToARunningEquivalentJob() throws Exception {
        client.answering(
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.RUNNING)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));

        BigQueryLoadJobRunner runner = runner();
        runner.submitCopy(JOB_ID, equivalentCopySpec("bq-equivalent"));
        runner.awaitJob(JOB_ID);

        assertThat(client.created).isEmpty();
        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly("bq-equivalent", "bq-equivalent");
    }

    @Test
    void aCopyPassesOverFailedEquivalentJobsAndSubmitsItsOwnId() throws Exception {
        client.answering(
                JobAnswer.withStatus(failed("refused")),
                JobAnswer.withStatus(failed("refused again")),
                JobAnswer.absent(),
                JobAnswer.absent());

        BigQueryLoadJobRunner runner = runner();
        runner.submitCopy(JOB_ID, equivalentCopySpec("bq-equivalent"));
        runner.awaitJob(JOB_ID);

        // An earlier version's refused copies do not stand for this one, and the first absent
        // retry id ends the search.
        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly("bq-equivalent", "bq-equivalent-r1", "bq-equivalent-r2", JOB_ID);
        assertThat(client.created)
                .extracting(info -> info.getJobId().getJob())
                .containsExactly(JOB_ID);
    }

    @Test
    void aCopyWalksItsEquivalentChainPastEveryFailedId() throws Exception {
        // Seven failed ids, more than the walk once allowed: the chain ends only at an unused id.
        client.answering(
                JobAnswer.withStatus(failed("refused")),
                JobAnswer.withStatus(failed("refused")),
                JobAnswer.withStatus(failed("refused")),
                JobAnswer.withStatus(failed("refused")),
                JobAnswer.withStatus(failed("refused")),
                JobAnswer.withStatus(failed("refused")),
                JobAnswer.withStatus(failed("refused")),
                JobAnswer.absent(),
                JobAnswer.absent());

        BigQueryLoadJobRunner runner = runner();
        runner.submitCopy(JOB_ID, equivalentCopySpec("bq-equivalent"));
        runner.awaitJob(JOB_ID);

        // An earlier version's restart loop left refused copies under the equivalent id and its
        // retry ids; none of them stands for this copy.
        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(
                        "bq-equivalent",
                        "bq-equivalent-r1",
                        "bq-equivalent-r2",
                        "bq-equivalent-r3",
                        "bq-equivalent-r4",
                        "bq-equivalent-r5",
                        "bq-equivalent-r6",
                        "bq-equivalent-r7",
                        JOB_ID);
        assertThat(client.created)
                .extracting(info -> info.getJobId().getJob())
                .containsExactly(JOB_ID);
    }

    @Test
    void aCopySucceededOnlyWhenItsOwnOrItsEquivalentChainHoldsADoneJob() throws Exception {
        BigQueryLoadJobRunner runner = runner();

        client.answering(
                JobAnswer.withStatus(failed("refused")),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));
        assertThat(runner.copySucceeded(JOB_ID, equivalentCopySpec("bq-equivalent"))).isTrue();

        client.answering(
                JobAnswer.absent(), JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));
        assertThat(runner.copySucceeded(JOB_ID, equivalentCopySpec("bq-equivalent"))).isTrue();

        // Its own copy still running, its equivalent done: the equivalent stands for it, and
        // nothing is waited for.
        client.answering(
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.RUNNING)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));
        assertThat(runner.copySucceeded(JOB_ID, equivalentCopySpec("bq-equivalent"))).isTrue();

        client.answering(
                JobAnswer.absent(), JobAnswer.withStatus(failed("refused")), JobAnswer.absent());
        assertThat(runner.copySucceeded(JOB_ID, equivalentCopySpec("bq-equivalent"))).isFalse();

        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(
                        JOB_ID,
                        JOB_ID + "-r1",
                        JOB_ID,
                        "bq-equivalent",
                        JOB_ID,
                        "bq-equivalent",
                        JOB_ID,
                        "bq-equivalent",
                        "bq-equivalent-r1");
        assertThat(client.created).isEmpty();
    }

    @Test
    void aCopyStillRunningIsWaitedForBeforeTheAnswer() throws Exception {
        // It may read a temporary table the caller is about to create anew after it expired, and
        // would then succeed with that table's rows missing; the caller prepares nothing until
        // it has finished.
        BigQueryLoadJobRunner runner = runner();

        client.answering(
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.RUNNING)),
                JobAnswer.absent(),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));
        assertThat(runner.copySucceeded(JOB_ID, equivalentCopySpec("bq-equivalent"))).isTrue();

        // One that fails while waited for is passed over, and the next retry id is looked up.
        client.answering(
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.PENDING)),
                JobAnswer.absent(),
                JobAnswer.withStatus(failed("Not found: Table")),
                JobAnswer.withStatus(failed("Not found: Table")),
                JobAnswer.absent(),
                JobAnswer.absent());
        assertThat(runner.copySucceeded(JOB_ID, equivalentCopySpec("bq-equivalent"))).isFalse();

        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(
                        JOB_ID,
                        "bq-equivalent",
                        JOB_ID,
                        JOB_ID,
                        JOB_ID,
                        "bq-equivalent",
                        JOB_ID,
                        JOB_ID,
                        JOB_ID + "-r1",
                        "bq-equivalent");
        assertThat(client.created).isEmpty();
    }

    @Test
    void anEquivalentCopyStillRunningIsWaitedForToo() throws Exception {
        // A destination that lost its only clustering asks about its unchanged final copy, whose
        // equivalent is the laid-out copy an earlier attempt may have left running.
        client.answering(
                JobAnswer.absent(),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.RUNNING)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)),
                JobAnswer.absent(),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));

        assertThat(runner().copySucceeded(JOB_ID, equivalentCopySpec("bq-equivalent"))).isTrue();

        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(JOB_ID, "bq-equivalent", "bq-equivalent", JOB_ID, "bq-equivalent");
    }

    @Test
    void aCopyThatDisappearsWhileWaitedForIsNoSuccess() throws Exception {
        client.answering(
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.RUNNING)),
                JobAnswer.absent(),
                JobAnswer.absent(),
                JobAnswer.absent(),
                JobAnswer.absent());

        assertThat(runner().copySucceeded(JOB_ID, equivalentCopySpec("bq-equivalent"))).isFalse();

        assertThat(client.getJobCalls)
                .extracting(id -> id.getJob())
                .containsExactly(JOB_ID, "bq-equivalent", JOB_ID, JOB_ID, "bq-equivalent");
    }

    @Test
    void anInterruptWhileWaitingForACopyFailsTheQuestionAndKeepsTheFlag() {
        client.answering(
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.RUNNING)), JobAnswer.absent());
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(
                            () ->
                                    runner().copySucceeded(
                                                    JOB_ID, equivalentCopySpec("bq-equivalent")))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Interrupted while waiting for BigQuery job " + JOB_ID);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void aQuerySucceededOnlyWhenItsChainHoldsADoneJobWithoutAnError() throws Exception {
        BigQueryLoadJobRunner runner = runner();
        QueryJobSpec spec =
                new QueryJobSpec(TEMP, DESTINATION, List.of()).withJobProject(JOB_PROJECT);

        // A query that failed, for example on an aggregate table that expired, stands for
        // nothing; the retry id after it succeeded.
        client.answering(
                JobAnswer.withStatus(failed("Not found: Table")),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));
        assertThat(runner.querySucceeded(JOB_ID, spec)).isTrue();

        // A query still running is waited for, for the reason a copy is.
        client.answering(
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.RUNNING)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)),
                JobAnswer.withStatus(TestJobs.status(JobStatus.State.DONE)));
        assertThat(runner.querySucceeded(JOB_ID, spec)).isTrue();

        client.answering(JobAnswer.withStatus(failed("Not found: Table")), JobAnswer.absent());
        assertThat(runner.querySucceeded(JOB_ID, spec)).isFalse();

        assertThat(client.getJobCalls)
                .extracting(JobId::getJob, JobId::getProject)
                .containsExactly(
                        tuple(JOB_ID, JOB_PROJECT),
                        tuple(JOB_ID + "-r1", JOB_PROJECT),
                        tuple(JOB_ID, JOB_PROJECT),
                        tuple(JOB_ID, JOB_PROJECT),
                        tuple(JOB_ID, JOB_PROJECT),
                        tuple(JOB_ID, JOB_PROJECT),
                        tuple(JOB_ID + "-r1", JOB_PROJECT));
        assertThat(client.created).isEmpty();
    }

    @Test
    void whetherAQuerySucceededIsAskedWhereTheQueryRuns() throws Exception {
        // A look-up naming no location resolves against the US multi-region only, so the question
        // must name the location the query was submitted in, the destination dataset's.
        client.locatedDataset(DATASET, "europe-west1");
        client.answering(JobAnswer.absent());

        assertThat(
                        new BigQueryLoadJobRunner(client, null, FAST)
                                .querySucceeded(
                                        JOB_ID, new QueryJobSpec(TEMP, DESTINATION, List.of())))
                .isFalse();

        assertThat(client.getJobCalls).singleElement().returns("europe-west1", JobId::getLocation);
    }

    private static CopyJobSpec equivalentCopySpec(String equivalentJobId) {
        return new CopyJobSpec(
                List.of(TEMP),
                DESTINATION,
                JobInfo.CreateDisposition.CREATE_NEVER,
                JobInfo.WriteDisposition.WRITE_APPEND,
                equivalentJobId);
    }

    private static LoadJobSpec layoutSpec(TableLayout layout) {
        return new LoadJobSpec(
                TEMP,
                List.of("gs://bucket/a.avro"),
                SCHEMA,
                JobInfo.CreateDisposition.CREATE_IF_NEEDED,
                JobInfo.WriteDisposition.WRITE_TRUNCATE,
                List.of(),
                StagingFormat.AVRO,
                layout);
    }

    private static LoadJobSpec loadSpec(List<JobInfo.SchemaUpdateOption> schemaUpdateOptions) {
        return loadSpec(schemaUpdateOptions, StagingFormat.AVRO);
    }

    private static LoadJobSpec loadSpec(
            List<JobInfo.SchemaUpdateOption> schemaUpdateOptions, StagingFormat format) {
        return new LoadJobSpec(
                DESTINATION,
                List.of("gs://bucket/a.avro"),
                SCHEMA,
                JobInfo.CreateDisposition.CREATE_IF_NEEDED,
                JobInfo.WriteDisposition.WRITE_APPEND,
                schemaUpdateOptions,
                format);
    }

    private static LoadJobSpec loadSpecInto(TableDestination destination) {
        return new LoadJobSpec(
                destination,
                List.of("gs://bucket/a.avro"),
                SCHEMA,
                JobInfo.CreateDisposition.CREATE_IF_NEEDED,
                JobInfo.WriteDisposition.WRITE_APPEND,
                List.of(),
                StagingFormat.AVRO);
    }

    private static CopyJobSpec copySpec() {
        return new CopyJobSpec(
                List.of(TEMP, TableDestination.of("p", "d", "t_tmp2")),
                DESTINATION,
                JobInfo.CreateDisposition.CREATE_NEVER,
                JobInfo.WriteDisposition.WRITE_TRUNCATE);
    }

    /** A {@code DONE} status carrying an error, as a failed previous attempt reports. */
    private static JobStatus failed(String message) {
        return TestJobs.status(
                JobStatus.State.DONE, new BigQueryError("invalid", null, message), null);
    }

    private static BigQueryException conflict() {
        return new BigQueryException(HttpURLConnection.HTTP_CONFLICT, "already exists");
    }

    /** What a lookup answers once the client's own retries are exhausted. */
    private static BigQueryException unavailable() {
        return new BigQueryException(HttpURLConnection.HTTP_UNAVAILABLE, "backend error");
    }
}
