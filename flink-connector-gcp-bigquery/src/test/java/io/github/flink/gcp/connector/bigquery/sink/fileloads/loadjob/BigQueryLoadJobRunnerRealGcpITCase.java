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
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.PrimaryKey;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableConstraints;
import io.github.flink.gcp.connector.base.lifecycle.Closers;
import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.bigquery.RealTables;
import io.github.flink.gcp.connector.bigquery.sink.TableCreateOptions;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.StagingFormat;
import io.github.flink.gcp.connector.bigquery.sink.tables.BigQuerySchemaConverter;
import io.github.flink.gcp.connector.bigquery.sink.tables.BigQueryTableAdmin;
import io.github.flink.gcp.connector.testutils.TestNames;
import io.github.flink.gcp.connector.testutils.bigquery.RealBigQuery;
import io.github.flink.gcp.connector.testutils.bigquery.RealGcs;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The re-attach path against BigQuery itself, on the suite's regional dataset, with {@code
 * location} unset — the configuration #491 measured as permanently stuck before the runner derived
 * each job's location from its destination dataset.
 *
 * <p>No other coverage reaches this: the FILE_LOADS suites run happy paths whose every id is fresh,
 * so their green against this same regional dataset says nothing about recovery, and the unit tests
 * script the metadata answer the derivation exists to fetch. What only the service can answer is
 * that the derived location is the one BigQuery inferred the first attempt's job into — that a
 * second attempt's {@code jobs.get} under it finds the finished job and attaches instead of
 * colliding.
 */
@Tag("gated")
@EnabledIfEnvironmentVariable(named = "BQ_IT_PROJECT", matches = ".+")
@EnabledIfEnvironmentVariable(named = "BQ_IT_DATASET", matches = ".+")
@EnabledIfEnvironmentVariable(named = "BQ_IT_GCS_BUCKET", matches = ".+")
@Timeout(value = 600, threadMode = ThreadMode.SEPARATE_THREAD)
class BigQueryLoadJobRunnerRealGcpITCase {

    private static final String TABLE = "load_reattach_" + TestNames.runId();
    private static final String JOB_PROJECT_TABLE = "load_job_project_" + TestNames.runId();
    private static final String QUERY_SOURCE = "truncate_data_source_" + TestNames.runId();
    private static final String QUERY_DESTINATION =
            "truncate_data_destination_" + TestNames.runId();
    private static final String COPY_SOURCE_A = "truncate_copy_source_a_" + TestNames.runId();
    private static final String COPY_SOURCE_B = "truncate_copy_source_b_" + TestNames.runId();
    private static final String COPY_DESTINATION = "truncate_copy_destination_" + TestNames.runId();

    /** Real polling backs off gently: a small load job usually finishes within a few seconds. */
    private static final RetrySchedule POLL = new RetrySchedule(500, 5_000, Integer.MAX_VALUE, 0);

    @AfterAll
    static void cleanUp() throws Exception {
        Closers.closeAll(
                () ->
                        RealBigQuery.deleteTables(
                                TABLE,
                                JOB_PROJECT_TABLE,
                                QUERY_SOURCE,
                                QUERY_DESTINATION,
                                COPY_SOURCE_A,
                                COPY_SOURCE_B,
                                COPY_DESTINATION),
                () -> RealGcs.deletePrefix(TABLE + "/"),
                () -> RealGcs.deletePrefix(JOB_PROJECT_TABLE + "/"));
    }

    @Test
    void reAttachesToAPreviousAttemptsLoadJobOnTheRegionalDataset() throws Exception {
        String path = TABLE + "/rows.avro";
        RealGcs.upload(path, oneRowAvroFile());
        LoadJobSpec spec =
                new LoadJobSpec(
                        RealTables.destination(TABLE),
                        List.of(RealGcs.uri(path)),
                        Schema.of(Field.of("f1", StandardSQLTypeName.STRING)),
                        JobInfo.CreateDisposition.CREATE_IF_NEEDED,
                        JobInfo.WriteDisposition.WRITE_APPEND,
                        List.of(),
                        StagingFormat.AVRO);
        // Deterministic across the two runners below — the property re-attach rests on — and
        // unique across test runs, so BigQuery's six-month id retention cannot collide.
        String jobId = "flink-bq-load-reattach-it-" + TABLE;

        // The location is deliberately not passed: this suite's dataset is regional, and a runner
        // that builds location-less ids is exactly the stuck configuration under test — the first
        // submission would succeed (the server infers the location) and the second would miss the
        // probe and collide. Do not "fix" these constructors by supplying one.
        BigQueryLoadJobRunner first =
                new BigQueryLoadJobRunner(
                        BigQueryOptions.getDefaultInstance().getService(), null, POLL);
        first.submitLoad(jobId, spec);
        first.awaitJob(jobId);

        // A fresh runner, as a failed-over or retrying committer would build one.
        BigQueryLoadJobRunner second =
                new BigQueryLoadJobRunner(
                        BigQueryOptions.getDefaultInstance().getService(), null, POLL);
        second.submitLoad(jobId, spec);
        second.awaitJob(jobId);

        // Re-attached, not re-run: a second WRITE_APPEND load of the same file would have
        // doubled the rows.
        assertThat(RealBigQuery.queryLongs("SELECT COUNT(*) FROM " + RealBigQuery.tablePath(TABLE)))
                .containsExactly(1L);
    }

    @Test
    void reAttachesInTheJobProjectWhateverTheClientsOwnProjectIs() throws Exception {
        // The clients' own project does not exist, so a creation or look-up that left its project
        // to the client would fail there; the load runs and re-attaches only because every job id
        // names the job project (#2178).
        String path = JOB_PROJECT_TABLE + "/rows.avro";
        RealGcs.upload(path, oneRowAvroFile());
        TableDestination destination = RealTables.destination(JOB_PROJECT_TABLE);
        LoadJobSpec spec =
                new LoadJobSpec(
                                destination,
                                List.of(RealGcs.uri(path)),
                                Schema.of(Field.of("f1", StandardSQLTypeName.STRING)),
                                JobInfo.CreateDisposition.CREATE_IF_NEEDED,
                                JobInfo.WriteDisposition.WRITE_APPEND,
                                List.of(),
                                StagingFormat.AVRO)
                        .withJobProject(destination.getProject());
        String jobId = "flink-bq-load-job-project-it-" + JOB_PROJECT_TABLE;

        BigQueryLoadJobRunner first =
                new BigQueryLoadJobRunner(clientOfAnAbsentProject(), null, POLL);
        first.submitLoad(jobId, spec);
        first.awaitJob(jobId);
        BigQueryLoadJobRunner second =
                new BigQueryLoadJobRunner(clientOfAnAbsentProject(), null, POLL);
        second.submitLoad(jobId, spec);
        second.awaitJob(jobId);

        assertThat(
                        RealBigQuery.queryLongs(
                                "SELECT COUNT(*) FROM "
                                        + RealBigQuery.tablePath(JOB_PROJECT_TABLE)))
                .containsExactly(1L);
    }

    /** A client on application-default credentials whose own project does not exist. */
    private static BigQuery clientOfAnAbsentProject() throws IOException {
        BigQuery client =
                BigQueryTableAdmin.restClient(
                        null, ClientEndpoint.serviceDefault(), "flink-gcp-absent-2178");
        // What makes the case discriminate: were the client on the environment's project, which is
        // the destination's here, it would pass without any job id naming one.
        assertThat(client.getOptions().getProjectId()).isEqualTo("flink-gcp-absent-2178");
        return client;
    }

    @Test
    void terminalQueryReplacesRowsAndPreservesDestinationMetadata() throws Exception {
        Field id =
                Field.newBuilder("id", StandardSQLTypeName.INT64)
                        .setDescription("stable id description")
                        .build();
        Schema schema = Schema.of(id);
        RealBigQuery.createTable(QUERY_SOURCE, schema);
        RealBigQuery.queryRows(
                "INSERT INTO " + RealBigQuery.tablePath(QUERY_SOURCE) + " VALUES (2), (3)");
        RealBigQuery.createTableWithMetadata(
                QUERY_DESTINATION,
                schema,
                "stable destination description",
                Map.of("owner", "terminal-query-it"),
                TableConstraints.newBuilder()
                        .setPrimaryKey(PrimaryKey.newBuilder().setColumns(List.of("id")).build())
                        .build());
        RealBigQuery.queryRows(
                "INSERT INTO " + RealBigQuery.tablePath(QUERY_DESTINATION) + " VALUES (1)");
        String jobId = "flink-bq-query-truncate-data-it-" + QUERY_DESTINATION;
        QueryJobSpec spec =
                new QueryJobSpec(
                        RealTables.destination(QUERY_SOURCE),
                        RealTables.destination(QUERY_DESTINATION),
                        List.of());

        BigQueryLoadJobRunner runner =
                new BigQueryLoadJobRunner(
                        BigQueryOptions.getDefaultInstance().getService(), null, POLL);
        runner.submitQuery(jobId, spec);
        runner.awaitJob(jobId);

        assertThat(
                        RealBigQuery.queryLongs(
                                "SELECT id FROM "
                                        + RealBigQuery.tablePath(QUERY_DESTINATION)
                                        + " ORDER BY id"))
                .containsExactly(2L, 3L);
        assertThat(RealBigQuery.tableDescription(QUERY_DESTINATION))
                .isEqualTo("stable destination description");
        assertThat(RealBigQuery.tableLabels(QUERY_DESTINATION))
                .containsEntry("owner", "terminal-query-it");
        assertThat(RealBigQuery.tableFields(QUERY_DESTINATION).get("id").getDescription())
                .isEqualTo("stable id description");
        assertThat(RealBigQuery.tableConstraints(QUERY_DESTINATION).getPrimaryKey().getColumns())
                .containsExactly("id");
        assertThat(RealBigQuery.queryBytesProcessed(jobId)).isPositive();
    }

    /**
     * The copy that finishes a {@code WRITE_TRUNCATE} commit too large for one load job (#1668): a
     * {@code CREATE_NEVER}/{@code WRITE_TRUNCATE} copy from the commit's temporary tables into the
     * final table the commit created with its {@code TableCreateOptions}. The created table keeps
     * its description and labels once the copy replaces its rows.
     *
     * <p>Unpartitioned and unclustered on purpose: a partitioned or clustered destination needs
     * temporary tables with its layout, which {@code BigQueryFileLoadsTempTableLayoutRealGcpITCase}
     * covers through the whole commit (ADR-0183).
     */
    @Test
    void truncatingFinalCopyKeepsTheCreatedTablesDescriptionAndLabels() throws Exception {
        Schema temporarySchema =
                Schema.of(
                        Field.of("id", StandardSQLTypeName.INT64),
                        Field.of("ts", StandardSQLTypeName.TIMESTAMP),
                        Field.of("region", StandardSQLTypeName.STRING));
        for (String source : List.of(COPY_SOURCE_A, COPY_SOURCE_B)) {
            RealBigQuery.createTable(source, temporarySchema);
        }
        RealBigQuery.queryRows(
                "INSERT INTO "
                        + RealBigQuery.tablePath(COPY_SOURCE_A)
                        + " VALUES (2, TIMESTAMP '2026-10-08 01:00:00', 'eu')");
        RealBigQuery.queryRows(
                "INSERT INTO "
                        + RealBigQuery.tablePath(COPY_SOURCE_B)
                        + " VALUES (3, TIMESTAMP '2026-10-09 01:00:00', 'us')");
        // Created the way the commit creates a missing final table: through the admin, from the
        // configured TableCreateOptions.
        new BigQueryTableAdmin()
                .create(
                        RealTables.destination(COPY_DESTINATION),
                        BigQuerySchemaConverter.toStorageSchema(temporarySchema),
                        TableCreateOptions.builder()
                                .description("created by the truncating copy it")
                                .labels(Map.of("owner", "truncating-copy-it"))
                                .build());
        RealBigQuery.queryRows(
                "INSERT INTO "
                        + RealBigQuery.tablePath(COPY_DESTINATION)
                        + " VALUES (1, TIMESTAMP '2026-10-07 01:00:00', 'ap')");
        String jobId = "flink-bq-copy-truncate-it-" + COPY_DESTINATION;
        CopyJobSpec spec =
                new CopyJobSpec(
                        List.of(
                                RealTables.destination(COPY_SOURCE_A),
                                RealTables.destination(COPY_SOURCE_B)),
                        RealTables.destination(COPY_DESTINATION),
                        JobInfo.CreateDisposition.CREATE_NEVER,
                        JobInfo.WriteDisposition.WRITE_TRUNCATE);

        BigQueryLoadJobRunner runner =
                new BigQueryLoadJobRunner(
                        BigQueryOptions.getDefaultInstance().getService(), null, POLL);
        runner.submitCopy(jobId, spec);
        runner.awaitJob(jobId);

        assertThat(
                        RealBigQuery.queryLongs(
                                "SELECT id FROM "
                                        + RealBigQuery.tablePath(COPY_DESTINATION)
                                        + " ORDER BY id"))
                .containsExactly(2L, 3L);
        assertThat(RealBigQuery.tableDescription(COPY_DESTINATION))
                .isEqualTo("created by the truncating copy it");
        assertThat(RealBigQuery.tableLabels(COPY_DESTINATION))
                .containsEntry("owner", "truncating-copy-it");
    }

    private static byte[] oneRowAvroFile() throws IOException {
        org.apache.avro.Schema schema =
                SchemaBuilder.record("Row").fields().requiredString("f1").endRecord();
        GenericRecord row = new GenericData.Record(schema);
        row.put("f1", "one");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (DataFileWriter<GenericRecord> writer =
                new DataFileWriter<>(new GenericDatumWriter<>(schema))) {
            writer.create(schema, out);
            writer.append(row);
        }
        return out.toByteArray();
    }
}
