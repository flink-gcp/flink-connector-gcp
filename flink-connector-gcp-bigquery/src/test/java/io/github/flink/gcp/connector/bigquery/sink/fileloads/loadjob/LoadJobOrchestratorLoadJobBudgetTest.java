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

import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Empty;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySink;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySinkConfig;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.WriteMethod;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.BigQueryFileLoadsSink;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsCommittable;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsOptions;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.StagingFormat;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.committer.FileLoadsCommitterMetrics;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.writer.InMemoryStagingStorage;
import io.github.flink.gcp.connector.bigquery.sink.serializer.BigQueryProtoSerializationSchema;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that a {@link LoadJobOrchestrator} commit is partitioned by the load-job byte budget its
 * committables record (#2429), never by the one the committing job configures: the partitions
 * decide every temporary table name and job id that a restored commit must find again.
 */
class LoadJobOrchestratorLoadJobBudgetTest {

    private static final String FLINK_JOB_ID = "0123456789abcdef0123456789abcdef";
    private static final TableDestination T1 = TableDestination.of("p", "d", "t1");
    private static final long GIB = 1L << 30;

    private static final TableSchema SCHEMA =
            TableSchema.newBuilder()
                    .addFields(
                            TableFieldSchema.newBuilder()
                                    .setName("f1")
                                    .setType(TableFieldSchema.Type.STRING)
                                    .setMode(TableFieldSchema.Mode.NULLABLE))
                    .build();

    /** A serializer only used for its schema. */
    private static final class SchemaOnlySerializer
            extends BigQueryProtoSerializationSchema<Object> {
        private static final long serialVersionUID = 1L;

        @Override
        public TableSchema getTableSchema(TableDestination destination) {
            return SCHEMA;
        }

        @Override
        public Descriptors.Descriptor getDescriptor(TableDestination destination) {
            return Empty.getDescriptor();
        }

        @Override
        public ByteString serialize(Object element) {
            return ByteString.EMPTY;
        }
    }

    @Test
    void aCommitIgnoresASmallerConfiguredBudget() throws IOException {
        // The committing job configures 1 GiB, but these files were staged under the default:
        // their commit must be partitioned as the attempt that may already have run it was.
        FakeLoadJobRunner runner = new FakeLoadJobRunner();
        FakeTableAdmin tableAdmin = new FakeTableAdmin();
        tableAdmin.tables.put(T1, SCHEMA);

        run(
                options(GIB),
                runner,
                tableAdmin,
                List.of(file("a", GIB), file("b", GIB), file("c", GIB)));

        assertThat(runner.loads.values())
                .extracting(LoadJobSpec::getDestination)
                .containsExactly(T1);
        assertThat(runner.copies).isEmpty();
    }

    @Test
    void aCommitSplitsByTheBudgetItsFilesRecord() throws IOException {
        // Files staged under 2 GiB split even where the committing job configures the default.
        FakeLoadJobRunner runner = new FakeLoadJobRunner();
        FakeTableAdmin tableAdmin = new FakeTableAdmin();
        tableAdmin.tables.put(T1, SCHEMA);

        run(
                options(FileLoadsOptions.DEFAULT_MAX_LOAD_JOB_BYTES),
                runner,
                tableAdmin,
                List.of(
                        file("a", GIB).withMaxLoadJobBytes(2 * GIB),
                        file("b", GIB).withMaxLoadJobBytes(2 * GIB),
                        file("c", GIB).withMaxLoadJobBytes(2 * GIB)));

        assertThat(runner.loads.values())
                .extracting(spec -> spec.getSourceUris().size())
                .containsExactly(2, 1);
        assertThat(runner.loads.values())
                .allSatisfy(
                        spec ->
                                assertThat(spec.getDestination().getTable())
                                        .startsWith("tmp_" + FLINK_JOB_ID + "_"));
        assertThat(runner.copies.values()).singleElement().returns(T1, CopyJobSpec::getDestination);
    }

    @Test
    void theConfiguredBudgetChangesNoJobIdOrTableName() throws IOException {
        // A restore re-commits the same committables under whatever the restored job configures;
        // it re-attaches only if every job id and temporary table name comes out the same.
        List<FileLoadsCommittable> files =
                List.of(
                        file("a", GIB).withMaxLoadJobBytes(2 * GIB),
                        file("b", GIB).withMaxLoadJobBytes(2 * GIB),
                        file("c", GIB).withMaxLoadJobBytes(2 * GIB));
        FakeLoadJobRunner smaller = new FakeLoadJobRunner();
        FakeLoadJobRunner larger = new FakeLoadJobRunner();
        FakeTableAdmin smallerAdmin = new FakeTableAdmin();
        FakeTableAdmin largerAdmin = new FakeTableAdmin();
        smallerAdmin.tables.put(T1, SCHEMA);
        largerAdmin.tables.put(T1, SCHEMA);

        run(options(GIB), smaller, smallerAdmin, files);
        // Restored in another order: the plan sorts by URI, so the partitions must not depend on
        // it.
        run(
                options(FileLoadsOptions.DEFAULT_MAX_LOAD_JOB_BYTES),
                larger,
                largerAdmin,
                List.of(files.get(2), files.get(1), files.get(0)));

        assertThat(smaller.loads).hasSize(2);
        assertThat(smaller.loads.keySet()).isEqualTo(larger.loads.keySet());
        assertThat(smaller.copies.keySet()).isEqualTo(larger.copies.keySet());
        assertThat(smallerAdmin.preparedTemporaryTables)
                .isEqualTo(largerAdmin.preparedTemporaryTables);
    }

    @Test
    void partitionHonoursASmallerByteBudget() {
        List<FileLoadsCommittable> files =
                List.of(file("a", GIB), file("b", GIB), file("c", GIB), file("d", 3 * GIB));

        // A file larger than the budget still gets a partition of its own.
        assertThat(CommitPlanner.partition(files, Limits.MAX_FILES_PER_JOB, 2 * GIB))
                .extracting(List::size)
                .containsExactly(2, 1, 1);
    }

    private static FileLoadsOptions options(long maxLoadJobBytes) {
        return FileLoadsOptions.builder()
                .stagingPath("gs://bucket/prefix")
                .maxLoadJobBytes(maxLoadJobBytes)
                .build();
    }

    private static FileLoadsCommittable file(String name, long bytes) {
        return new FileLoadsCommittable(
                FLINK_JOB_ID,
                T1,
                "gs://bucket/prefix/" + name + StagingFormat.AVRO.getExtension(),
                bytes,
                10,
                StagingFormat.AVRO,
                T1.getDataset());
    }

    private static void run(
            FileLoadsOptions options,
            FakeLoadJobRunner runner,
            FakeTableAdmin tableAdmin,
            List<FileLoadsCommittable> files)
            throws IOException {
        BigQuerySinkConfig<Object> config =
                ((BigQueryFileLoadsSink<Object>)
                                BigQuerySink.builder()
                                        .writeMethod(WriteMethod.FILE_LOADS)
                                        .table(T1)
                                        .serializer(new SchemaOnlySerializer())
                                        .fileLoadsOptions(options)
                                        .build())
                        .getConfig();
        try (DestinationCommitExecutor executor =
                new DestinationCommitExecutor(
                        1,
                        () -> new DestinationCommitExecutor.Worker(runner, tableAdmin),
                        FileLoadsCommitterMetrics.unregistered(new SimpleCounter()))) {
            new LoadJobOrchestrator(
                            config,
                            options,
                            StagedFileDeleter.serial(
                                    new InMemoryStagingStorage(),
                                    options.toStagingDeleteSchedule(),
                                    FileLoadsCommitterMetrics.unregistered(new SimpleCounter())),
                            FLINK_JOB_ID,
                            null,
                            null,
                            new SimpleCounter(),
                            executor)
                    .run(files);
        }
    }
}
