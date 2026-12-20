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

package io.github.flink.gcp.connector.bigquery;

import com.google.api.gax.paging.Page;
import com.google.cloud.NoCredentials;
import com.google.cloud.Policy;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.Connection;
import com.google.cloud.bigquery.ConnectionSettings;
import com.google.cloud.bigquery.Dataset;
import com.google.cloud.bigquery.DatasetId;
import com.google.cloud.bigquery.DatasetInfo;
import com.google.cloud.bigquery.EncryptionConfiguration;
import com.google.cloud.bigquery.InsertAllRequest;
import com.google.cloud.bigquery.InsertAllResponse;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.JobConfiguration;
import com.google.cloud.bigquery.JobId;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.JobStatus;
import com.google.cloud.bigquery.Model;
import com.google.cloud.bigquery.ModelId;
import com.google.cloud.bigquery.ModelInfo;
import com.google.cloud.bigquery.Project;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.QueryResponse;
import com.google.cloud.bigquery.Routine;
import com.google.cloud.bigquery.RoutineId;
import com.google.cloud.bigquery.RoutineInfo;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableDataWriteChannel;
import com.google.cloud.bigquery.TableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.TableResult;
import com.google.cloud.bigquery.TestJobs;
import com.google.cloud.bigquery.WriteChannelConfiguration;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob.BigQueryLoadJobRunner;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The parts of {@link BigQuery} this module's REST callers read, with everything else unsupported —
 * so a new dependency on the client shows up as a failing test rather than as a silent null.
 *
 * <p>Nine methods are live ({@link #getJob}, {@link #create(JobInfo, JobOption...)}, {@link
 * #create(TableInfo, TableOption...)}, {@link #delete(TableId)}, {@link #getTable(TableId,
 * TableOption...)}, {@link #getDataset(DatasetId, DatasetOption...)}, {@link #listDatasets(String,
 * DatasetListOption...)}, {@link #listTables(DatasetId, TableListOption...)}, and {@link
 * #query(QueryJobConfiguration, JobId, JobOption...)}), plus {@link #getOptions()}, which no caller
 * invokes itself — {@link Job}'s constructor does, so a stub throwing there fails on the first
 * submitted job. The other methods throw.
 *
 * <p>It lives here, beside {@link RealTables}, rather than in one caller's package, because it has
 * two consumers: {@link BigQueryLoadJobRunner}'s tests, which it was written for, and {@code
 * BigQueryTableAdmin}'s, which need a failing {@code create(TableInfo)} to pin how a REST failure
 * is typed. The catalog's tests earned the two listing methods the same way.
 *
 * <p>{@code getJob} answers <em>positionally</em> — the first call takes the first scripted answer
 * — because the runner's calls are a sequence, not a lookup: a submit probes {@code base}, {@code
 * base-r1}, ... and an await polls the same id repeatedly. Running past the script is a failure
 * naming the call, which turns "polled once more than the test expected" into a named assertion
 * failure instead of an unscripted null. Each answered job is stamped with the id it was
 * <em>asked</em> for, as the service does.
 */
public final class StubBigQuery implements BigQuery {

    /** Every {@link JobId} {@code getJob} was called with, in order. */
    public final List<JobId> getJobCalls = new ArrayList<>();

    /** What {@code getJob} answers, one entry per call. */
    private final List<JobAnswer> getJobAnswers = new ArrayList<>();

    /** Every {@link JobInfo} {@code create} was called with, in order. */
    public final List<JobInfo> created = new ArrayList<>();

    /** Every {@link TableId} {@code delete} was called with, in order. */
    public final List<TableId> deleted = new ArrayList<>();

    /**
     * The status a created job reports; {@code null} for the statusless job the SDK's own
     * already-exists absorber hands back (it re-fetches with fields that exclude the status).
     */
    @Nullable public JobStatus createdStatus = TestJobs.status(JobStatus.State.DONE);

    /** Thrown by the next {@code create} call when set, and consumed by it: later calls succeed. */
    @Nullable public BigQueryException createFailure;

    /**
     * Whether the job {@link #createFailure} refuses was nonetheless created as submitted, consumed
     * with it — this submission's own insert, whose response was lost and whose retry met the job —
     * rather than by another submission, whose job the stub knows nothing about.
     */
    public boolean createFailureCreatesJob;

    /**
     * The labels a job reports in place of the labels it was submitted with, by job name; another
     * submission's job under that name is modelled this way, as is one carrying none.
     */
    public final Map<String, Map<String, String>> reportedLabels = new HashMap<>();

    /** Every {@link TableInfo} {@code create(TableInfo)} was called with, in order. */
    public final List<TableInfo> createdTables = new ArrayList<>();

    /** Thrown by the next {@code create(TableInfo)} call, and consumed by it. */
    @Nullable public BigQueryException createTableFailure;

    /**
     * When set, a successful {@code create(TableInfo)} answers a table created at this time instead
     * of refusing to answer; a temporary-table preparation reads the creation time.
     */
    @Nullable public Long createdTableCreationTime;

    /** When set, {@code update(TableInfo)} answers a table reporting this creation time. */
    @Nullable public Long updatedTableCreationTime;

    /** Thrown by {@code delete} when set. */
    @Nullable public RuntimeException deleteFailure;

    /** Every {@link TableInfo} {@code update(TableInfo)} was called with, in order. */
    public final List<TableInfo> updatedTables = new ArrayList<>();

    /** Thrown by the next {@code update(TableInfo)} call, and consumed by it. */
    @Nullable public BigQueryException updateTableFailure;

    /** Every {@link TableId} {@code getTable} was called with, in order. */
    public final List<TableId> getTableCalls = new ArrayList<>();

    /** What {@code getTable} answers, one entry per call; calls past the script answer absent. */
    private final List<TableAnswer> getTableAnswers = new ArrayList<>();

    /** Every {@link DatasetId} {@code getDataset} was called with, in order. */
    public final List<DatasetId> getDatasetCalls = new ArrayList<>();

    /** The {@link DatasetOption}s of every {@code getDataset} call, in the same order. */
    public final List<List<DatasetOption>> getDatasetOptions = new ArrayList<>();

    /**
     * What {@code getDataset} answers, by id; an unscripted id answers {@code null} (no dataset).
     */
    private final Map<DatasetId, String> datasetLocations = new HashMap<>();

    private final Set<DatasetId> unlocatedDatasets = new HashSet<>();

    /** Thrown by {@code getDataset} when set. */
    @Nullable public BigQueryException getDatasetFailure;

    /** Every project {@code listDatasets(String)} was called with, in order. */
    public final List<String> listDatasetsCalls = new ArrayList<>();

    /** What {@code listDatasets(String)} answers: the dataset ids of the project asked about. */
    public final List<String> listedDatasets = new ArrayList<>();

    /** Thrown by {@code listDatasets(String)} when set. */
    @Nullable public BigQueryException listDatasetsFailure;

    /**
     * What {@code listTables(DatasetId)} answers, by dataset; an unscripted dataset fails with the
     * 404 the service answers for a dataset that does not exist.
     */
    private final Map<DatasetId, List<String>> listedTables = new HashMap<>();

    /** Thrown by the query overload used by CDC provisioning when set. */
    @Nullable public BigQueryException queryFailure;

    /** The job ids the query overload used by CDC provisioning was called with, in order. */
    public final List<JobId> queryJobIds = new ArrayList<>();

    /**
     * The configuration a minted job reports, instead of the one it was submitted with.
     *
     * <p>This models the half of a query job only the service can do: a query submitted with no
     * destination table comes back reporting the anonymous table BigQuery chose for it. Left {@code
     * null}, a job reports what it was created with.
     */
    @Nullable public JobConfiguration completedConfiguration;

    /** The configuration each created job was submitted with, keyed by job name. */
    private final Map<String, JobConfiguration> submittedConfigurations = new HashMap<>();

    /**
     * The options {@link Job}'s constructor reads.
     *
     * <p>Both setters are load-bearing, for different reasons. Without the project id {@link
     * BigQueryOptions} refuses to build unless it can determine one — the reason already recorded
     * on {@code BigQueryTableAdmin.emulatorOptions}. Without the credentials the build runs an
     * application-default-credentials lookup; measured 2026-08-08 against google-cloud-core 2.72.0,
     * {@code ServiceOptions.defaultCredentials()} catches every exception and answers {@code null},
     * so that lookup would not fail the test — it would make it read the environment (a credentials
     * file, or a metadata-server probe with its timeout) for a value nothing here uses.
     */
    private final BigQueryOptions options;

    /** Creates a stub with inert local options. */
    public StubBigQuery() {
        this(
                BigQueryOptions.newBuilder()
                        .setProjectId("stub-project")
                        .setCredentials(NoCredentials.getInstance())
                        .build());
    }

    /** Creates a stub exposing the supplied options to code that owns its HTTP transport. */
    public StubBigQuery(BigQueryOptions options) {
        this.options = options;
    }

    /** What a scripted {@code getJob} call answers. */
    public static final class JobAnswer {

        @Nullable private final JobStatus status;
        private final boolean present;
        @Nullable private final BigQueryException failure;
        @Nullable private final Long creationTimeMillis;

        private JobAnswer(
                @Nullable JobStatus status, boolean present, @Nullable BigQueryException failure) {
            this(status, present, failure, null);
        }

        private JobAnswer(
                @Nullable JobStatus status,
                boolean present,
                @Nullable BigQueryException failure,
                @Nullable Long creationTimeMillis) {
            this.status = status;
            this.present = present;
            this.failure = failure;
            this.creationTimeMillis = creationTimeMillis;
        }

        /** Answers that no job exists under the id asked for. */
        public static JobAnswer absent() {
            return new JobAnswer(null, false, null);
        }

        /** Answers with a job in the given status. */
        public static JobAnswer withStatus(JobStatus status) {
            return new JobAnswer(status, true, null);
        }

        /** Answers with a job whose status the response did not carry. */
        public static JobAnswer withoutStatus() {
            return new JobAnswer(null, true, null);
        }

        /**
         * Answers with a job that also reports when it was created, which is what the query
         * runner's previous-window reuse reads. The plain {@link #withStatus} answer models a
         * response with no statistics, which that path treats as "do not reuse".
         */
        public static JobAnswer withStatusCreatedAt(JobStatus status, long creationTimeMillis) {
            return new JobAnswer(status, true, null, creationTimeMillis);
        }

        /** Fails the lookup, as the client does once its own retries are exhausted. */
        public static JobAnswer failing(BigQueryException failure) {
            return new JobAnswer(null, false, failure);
        }
    }

    /** Scripts the answers {@code getJob} gives, in call order. */
    public void answering(JobAnswer... answers) {
        getJobAnswers.addAll(List.of(answers));
    }

    /** What a scripted {@code getTable} call answers. */
    public static final class TableAnswer {

        private final boolean present;
        @Nullable private final BigQueryException failure;
        @Nullable private final String etag;
        @Nullable private final Map<String, String> labels;
        @Nullable private final TableDefinition definition;
        @Nullable private final List<String> primaryKeyColumns;
        @Nullable private String description;
        @Nullable private String kmsKeyName;

        private TableAnswer(
                boolean present,
                @Nullable BigQueryException failure,
                @Nullable String etag,
                @Nullable Map<String, String> labels) {
            this(present, failure, etag, labels, null, null);
        }

        private TableAnswer(
                boolean present,
                @Nullable BigQueryException failure,
                @Nullable String etag,
                @Nullable Map<String, String> labels,
                @Nullable TableDefinition definition,
                @Nullable List<String> primaryKeyColumns) {
            this.present = present;
            this.failure = failure;
            this.etag = etag;
            this.labels = labels;
            this.definition = definition;
            this.primaryKeyColumns = primaryKeyColumns;
        }

        /** Answers that no table exists under the id asked for. */
        public static TableAnswer absent() {
            return new TableAnswer(false, null, null, null);
        }

        /** Answers with a live table under the id asked for. */
        public static TableAnswer existing() {
            return new TableAnswer(true, null, null, null);
        }

        /** Answers with a live table carrying conditional-update metadata. */
        public static TableAnswer existing(String etag, Map<String, String> labels) {
            return new TableAnswer(true, null, etag, new HashMap<>(labels));
        }

        /**
         * Answers with a live table carrying a definition and, optionally, a primary key — the
         * shape the schema and CDC provisioning paths read back.
         */
        public static TableAnswer existing(
                TableDefinition definition,
                @Nullable String etag,
                @Nullable Map<String, String> labels,
                @Nullable List<String> primaryKeyColumns) {
            return new TableAnswer(
                    true,
                    null,
                    etag,
                    labels == null ? null : new HashMap<>(labels),
                    definition,
                    primaryKeyColumns == null ? null : new ArrayList<>(primaryKeyColumns));
        }

        /**
         * Answers with a live table carrying a definition, a description and, optionally, a primary
         * key — the shape the catalog resolves.
         */
        public static TableAnswer described(
                TableDefinition definition,
                @Nullable String description,
                @Nullable List<String> primaryKeyColumns) {
            TableAnswer answer = existing(definition, null, null, primaryKeyColumns);
            answer.description = description;
            return answer;
        }

        /**
         * Answers with a live table carrying a definition and encrypted with a Cloud KMS key — the
         * shape {@code FILE_LOADS} reads the destination's key from.
         */
        public static TableAnswer encrypted(TableDefinition definition, String kmsKeyName) {
            TableAnswer answer = existing(definition, null, null, null);
            answer.kmsKeyName = kmsKeyName;
            return answer;
        }

        /** Fails the lookup, as the client does once its own retries are exhausted. */
        public static TableAnswer failing(BigQueryException failure) {
            return new TableAnswer(false, failure, null, null);
        }
    }

    /**
     * Scripts the answers {@code getTable} gives, in call order.
     *
     * <p>Unlike {@code getJob}'s script, a call past the end answers absent instead of throwing:
     * "gone" was this stub's only answer before the script existed, and the callers written against
     * that — the expiration backstop's gone-before-expire branch, and {@code isView} asked about a
     * name that exists nowhere — assert on exactly that answer with nothing to script. A test that
     * <em>needed</em> a live table and forgot to script one still fails loudly, just less
     * precisely: the caller takes the table-is-gone branch it did not expect, and either its own
     * reattach assertions fail or the fallback overruns the {@code getJob} script.
     */
    public void tablesAnswering(TableAnswer... answers) {
        getTableAnswers.addAll(List.of(answers));
    }

    /** Scripts {@code listTables(DatasetId)} to answer the given table ids for the dataset. */
    public void tablesListed(DatasetId datasetId, String... tables) {
        listedTables.put(datasetId, List.of(tables));
    }

    /** Scripts {@code getDataset} to answer a dataset in the given location. */
    public void locatedDataset(DatasetId datasetId, String location) {
        datasetLocations.put(datasetId, location);
    }

    /** Scripts {@code getDataset} to answer a dataset that reports no location. */
    public void unlocatedDataset(DatasetId datasetId) {
        unlocatedDatasets.add(datasetId);
    }

    @Override
    public BigQueryOptions getOptions() {
        return options;
    }

    @Override
    @Nullable
    public Job getJob(JobId jobId, JobOption... options) {
        noOptions(options);
        getJobCalls.add(jobId);
        int call = getJobCalls.size() - 1;
        if (call >= getJobAnswers.size()) {
            throw new UnsupportedOperationException(
                    "getJob call "
                            + (call + 1)
                            + " (for "
                            + jobId.getJob()
                            + ") is past the end of the script.");
        }
        JobAnswer answer = getJobAnswers.get(call);
        if (answer.failure != null) {
            throw answer.failure;
        }
        return answer.present
                ? TestJobs.job(
                        this,
                        jobId,
                        answer.status,
                        configurationOf(jobId),
                        answer.creationTimeMillis)
                : null;
    }

    @Override
    public Job create(JobInfo jobInfo, JobOption... options) {
        noOptions(options);
        created.add(jobInfo);
        if (createFailure != null) {
            BigQueryException failure = createFailure;
            createFailure = null;
            if (createFailureCreatesJob) {
                createFailureCreatesJob = false;
                submittedConfigurations.put(
                        jobInfo.getJobId().getJob(), jobInfo.getConfiguration());
            }
            throw failure;
        }
        submittedConfigurations.put(jobInfo.getJobId().getJob(), jobInfo.getConfiguration());
        return TestJobs.job(
                this, jobInfo.getJobId(), createdStatus, configurationOf(jobInfo.getJobId()));
    }

    /**
     * What a job under this id reports as its configuration, or {@code null} for the placeholder a
     * caller that never reads one back gets — which is every caller but the query runner.
     *
     * <p>A query job keeps its labels through {@link #completedConfiguration}, as a job keeps its
     * labels when the service fills its destination in: the labels it was submitted with, or its
     * {@link #reportedLabels} entry in their place.
     */
    @Nullable
    private JobConfiguration configurationOf(JobId jobId) {
        JobConfiguration submitted = submittedConfigurations.get(jobId.getJob());
        JobConfiguration reported =
                completedConfiguration != null ? completedConfiguration : submitted;
        if (!(reported instanceof QueryJobConfiguration)) {
            return reported;
        }
        if (completedConfiguration instanceof QueryJobConfiguration
                && ((QueryJobConfiguration) completedConfiguration).getLabels() != null) {
            throw new IllegalStateException(
                    "completedConfiguration carries labels, which the stub would replace; script"
                            + " them through reportedLabels instead.");
        }
        Map<String, String> labels =
                reportedLabels.containsKey(jobId.getJob())
                        ? reportedLabels.get(jobId.getJob())
                        : submitted instanceof QueryJobConfiguration
                                ? ((QueryJobConfiguration) submitted).getLabels()
                                : null;
        return ((QueryJobConfiguration) reported).toBuilder().setLabels(labels).build();
    }

    @Override
    public boolean delete(TableId tableId) {
        deleted.add(tableId);
        if (deleteFailure != null) {
            throw deleteFailure;
        }
        return true;
    }

    /**
     * Rejects a request narrowed by {@link JobOption}s, which the runner passes none of.
     *
     * <p>Not fussiness: {@code JobField.REQUIRED_FIELDS} is the job reference and the configuration
     * alone, so a poll narrowed with {@code JobOption.fields(...)} would come back with no status —
     * and {@code awaitJob}, which has no attempt bound by design, would wait for a job it can never
     * see finish. Scripting an answer for such a call would hide that.
     */
    private static void noOptions(JobOption... options) {
        if (options.length > 0) {
            throw new UnsupportedOperationException(
                    "BigQueryLoadJobRunner passes no JobOptions; got " + List.of(options) + ".");
        }
    }

    private static UnsupportedOperationException unsupported(String call) {
        return new UnsupportedOperationException(
                "BigQueryLoadJobRunner has no reason to call " + call + ".");
    }

    @Override
    public Dataset create(DatasetInfo datasetInfo, DatasetOption... options) {
        throw unsupported("create(DatasetInfo)");
    }

    @Override
    public Table create(TableInfo tableInfo, TableOption... options) {
        createdTables.add(tableInfo);
        if (createTableFailure == null && createdTableCreationTime != null) {
            return TestJobs.tableCreatedAt(this, tableInfo.getTableId(), createdTableCreationTime);
        }
        if (createTableFailure == null) {
            // Deliberately not a return: a successful creation would have to hand back a Table,
            // which the SDK lets nobody construct (docs/adr/0067), and no caller reads the value.
            // Every test here scripts a failure, so reaching this is a test that forgot to.
            throw unsupported("a successful create(TableInfo)");
        }
        BigQueryException failure = createTableFailure;
        createTableFailure = null;
        throw failure;
    }

    @Override
    public Routine create(RoutineInfo routineInfo, RoutineOption... options) {
        throw unsupported("create(RoutineInfo)");
    }

    @Override
    public Connection createConnection(ConnectionSettings connectionSettings) {
        throw unsupported("createConnection(ConnectionSettings)");
    }

    @Override
    public Connection createConnection() {
        throw unsupported("createConnection()");
    }

    @Override
    public Dataset getDataset(String datasetId, DatasetOption... options) {
        throw unsupported("getDataset(String)");
    }

    @Override
    @Nullable
    public Dataset getDataset(DatasetId datasetId, DatasetOption... options) {
        getDatasetCalls.add(datasetId);
        getDatasetOptions.add(List.of(options));
        if (getDatasetFailure != null) {
            throw getDatasetFailure;
        }
        if (unlocatedDatasets.contains(datasetId)) {
            return TestJobs.dataset(this, datasetId, null);
        }
        String location = datasetLocations.get(datasetId);
        // An unscripted id answers null, as the service answers a dataset that does not exist.
        return location == null ? null : TestJobs.dataset(this, datasetId, location);
    }

    @Override
    public Page<Dataset> listDatasets(DatasetListOption... options) {
        throw unsupported("listDatasets()");
    }

    @Override
    public Page<Project> listProjects(ProjectListOption... options) {
        throw unsupported("listProjects()");
    }

    @Override
    public Page<Dataset> listDatasets(String projectId, DatasetListOption... options) {
        listDatasetsCalls.add(projectId);
        if (listDatasetsFailure != null) {
            throw listDatasetsFailure;
        }
        List<Dataset> datasets = new ArrayList<>();
        for (String dataset : listedDatasets) {
            datasets.add(TestJobs.dataset(this, DatasetId.of(projectId, dataset), "US"));
        }
        return new SinglePage<>(datasets);
    }

    @Override
    public boolean delete(String datasetId, DatasetDeleteOption... options) {
        throw unsupported("delete(String)");
    }

    @Override
    public boolean delete(DatasetId datasetId, DatasetDeleteOption... options) {
        throw unsupported("delete(DatasetId)");
    }

    @Override
    public boolean delete(String datasetId, String tableId) {
        throw unsupported("delete(String, String)");
    }

    @Override
    public boolean delete(ModelId modelId) {
        throw unsupported("delete(ModelId)");
    }

    @Override
    public boolean delete(RoutineId routineId) {
        throw unsupported("delete(RoutineId)");
    }

    @Override
    public boolean delete(JobId jobId) {
        throw unsupported("delete(JobId)");
    }

    @Override
    public Dataset update(DatasetInfo datasetInfo, DatasetOption... options) {
        throw unsupported("update(DatasetInfo)");
    }

    @Override
    public Table update(TableInfo tableInfo, TableOption... options) {
        updatedTables.add(tableInfo);
        if (updateTableFailure == null) {
            // Unlike create(TableInfo), a successful update completes normally: the query
            // runner's expiration backstop takes this path on every healthy run, and throwing
            // here would route the test through the backstop's own catch instead — hiding
            // whatever code sits after the call. The caller ignores the value; the mint is
            // TestJobs' (docs/adr/0067).
            return updatedTableCreationTime == null
                    ? TestJobs.table(this, tableInfo.getTableId())
                    : TestJobs.tableCreatedAt(
                            this, tableInfo.getTableId(), updatedTableCreationTime);
        }
        BigQueryException failure = updateTableFailure;
        updateTableFailure = null;
        throw failure;
    }

    @Override
    public Model update(ModelInfo modelInfo, ModelOption... options) {
        throw unsupported("update(ModelInfo)");
    }

    @Override
    public Routine update(RoutineInfo routineInfo, RoutineOption... options) {
        throw unsupported("update(RoutineInfo)");
    }

    @Override
    public Table getTable(String datasetId, String tableId, TableOption... options) {
        throw unsupported("getTable(String, String)");
    }

    @Override
    @Nullable
    public Table getTable(TableId tableId, TableOption... options) {
        getTableCalls.add(tableId);
        int call = getTableCalls.size() - 1;
        if (call >= getTableAnswers.size()) {
            return null;
        }
        TableAnswer answer = getTableAnswers.get(call);
        if (answer.failure != null) {
            throw answer.failure;
        }
        // The answered table is stamped with the id it was asked for, as the service does; the
        // mint reaches the vendor's package (docs/adr/0067), which is what lets this stub answer
        // "still there" at all. The expiration update against such a table is still unsupported —
        // that round trip is the gated real-GCP case's.
        if (!answer.present) {
            return null;
        }
        if (answer.definition != null) {
            Table table =
                    TestJobs.table(
                            this,
                            tableId,
                            answer.definition,
                            answer.etag,
                            answer.labels,
                            answer.primaryKeyColumns);
            if (answer.description != null) {
                table = table.toBuilder().setDescription(answer.description).build();
            }
            if (answer.kmsKeyName != null) {
                // Table.Builder does not override this setter, so it returns the TableInfo
                // builder; set it on the Table builder and build that.
                Table.Builder keyed = table.toBuilder();
                keyed.setEncryptionConfiguration(
                        EncryptionConfiguration.newBuilder()
                                .setKmsKeyName(answer.kmsKeyName)
                                .build());
                table = keyed.build();
            }
            return table;
        }
        return answer.etag == null
                ? TestJobs.table(this, tableId)
                : TestJobs.table(this, tableId, answer.etag, answer.labels);
    }

    @Override
    public Model getModel(String datasetId, String modelId, ModelOption... options) {
        throw unsupported("getModel(String, String)");
    }

    @Override
    public Model getModel(ModelId modelId, ModelOption... options) {
        throw unsupported("getModel(ModelId)");
    }

    @Override
    public Routine getRoutine(String datasetId, String routineId, RoutineOption... options) {
        throw unsupported("getRoutine(String, String)");
    }

    @Override
    public Routine getRoutine(RoutineId routineId, RoutineOption... options) {
        throw unsupported("getRoutine(RoutineId)");
    }

    @Override
    public Page<Routine> listRoutines(String datasetId, RoutineListOption... options) {
        throw unsupported("listRoutines(String)");
    }

    @Override
    public Page<Routine> listRoutines(DatasetId datasetId, RoutineListOption... options) {
        throw unsupported("listRoutines(DatasetId)");
    }

    @Override
    public Page<Table> listTables(String datasetId, TableListOption... options) {
        throw unsupported("listTables(String)");
    }

    @Override
    public Page<Table> listTables(DatasetId datasetId, TableListOption... options) {
        List<String> names = listedTables.get(datasetId);
        if (names == null) {
            throw new BigQueryException(404, "Not found: Dataset " + datasetId.getDataset());
        }
        List<Table> tables = new ArrayList<>();
        for (String name : names) {
            tables.add(
                    TestJobs.table(
                            this,
                            TableId.of(datasetId.getProject(), datasetId.getDataset(), name)));
        }
        return new SinglePage<>(tables);
    }

    /** A listing answered in one page, as a short listing is. */
    private static final class SinglePage<T> implements Page<T> {

        private final List<T> values;

        SinglePage(List<T> values) {
            this.values = values;
        }

        @Override
        public boolean hasNextPage() {
            return false;
        }

        @Override
        @Nullable
        public String getNextPageToken() {
            return null;
        }

        @Override
        @Nullable
        public Page<T> getNextPage() {
            return null;
        }

        @Override
        public Iterable<T> iterateAll() {
            return values;
        }

        @Override
        public Iterable<T> getValues() {
            return values;
        }
    }

    @Override
    public Page<Model> listModels(String datasetId, ModelListOption... options) {
        throw unsupported("listModels(String)");
    }

    @Override
    public Page<Model> listModels(DatasetId datasetId, ModelListOption... options) {
        throw unsupported("listModels(DatasetId)");
    }

    @Override
    public List<String> listPartitions(TableId tableId) {
        throw unsupported("listPartitions(TableId)");
    }

    @Override
    public InsertAllResponse insertAll(InsertAllRequest request) {
        throw unsupported("insertAll(InsertAllRequest)");
    }

    @Override
    public TableResult listTableData(
            String datasetId, String tableId, TableDataListOption... options) {
        throw unsupported("listTableData(String, String)");
    }

    @Override
    public TableResult listTableData(TableId tableId, TableDataListOption... options) {
        throw unsupported("listTableData(TableId)");
    }

    @Override
    public TableResult listTableData(
            String datasetId, String tableId, Schema schema, TableDataListOption... options) {
        throw unsupported("listTableData(String, String, Schema)");
    }

    @Override
    public TableResult listTableData(
            TableId tableId, Schema schema, TableDataListOption... options) {
        throw unsupported("listTableData(TableId, Schema)");
    }

    @Override
    public Job getJob(String jobId, JobOption... options) {
        throw unsupported("getJob(String)");
    }

    @Override
    public Page<Job> listJobs(JobListOption... options) {
        throw unsupported("listJobs()");
    }

    @Override
    public boolean cancel(String jobId) {
        throw unsupported("cancel(String)");
    }

    @Override
    public boolean cancel(JobId jobId) {
        throw unsupported("cancel(JobId)");
    }

    @Override
    public TableResult query(QueryJobConfiguration configuration, JobOption... options) {
        throw unsupported("query(QueryJobConfiguration)");
    }

    @Override
    public TableResult query(
            QueryJobConfiguration configuration, JobId jobId, JobOption... options) {
        queryJobIds.add(jobId);
        if (queryFailure != null) {
            throw queryFailure;
        }
        throw unsupported("query(QueryJobConfiguration, JobId)");
    }

    @Override
    public Object queryWithTimeout(
            QueryJobConfiguration configuration,
            JobId jobId,
            Long timeoutMs,
            JobOption... options) {
        throw unsupported("queryWithTimeout(QueryJobConfiguration, JobId, Long)");
    }

    @Override
    public QueryResponse getQueryResults(JobId jobId, QueryResultsOption... options) {
        throw unsupported("getQueryResults(JobId)");
    }

    @Override
    public TableDataWriteChannel writer(WriteChannelConfiguration writeChannelConfiguration) {
        throw unsupported("writer(WriteChannelConfiguration)");
    }

    @Override
    public TableDataWriteChannel writer(
            JobId jobId, WriteChannelConfiguration writeChannelConfiguration) {
        throw unsupported("writer(JobId, WriteChannelConfiguration)");
    }

    @Override
    public Policy getIamPolicy(TableId tableId, IAMOption... options) {
        throw unsupported("getIamPolicy(TableId)");
    }

    @Override
    public Policy setIamPolicy(TableId tableId, Policy policy, IAMOption... options) {
        throw unsupported("setIamPolicy(TableId, Policy)");
    }

    @Override
    public List<String> testIamPermissions(
            TableId table, List<String> permissions, IAMOption... options) {
        throw unsupported("testIamPermissions(TableId, List)");
    }
}
