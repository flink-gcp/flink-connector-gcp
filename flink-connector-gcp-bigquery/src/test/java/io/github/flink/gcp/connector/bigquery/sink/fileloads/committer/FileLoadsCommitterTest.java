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

import org.apache.flink.api.connector.sink2.Committer.CommitRequest;

import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Empty;
import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigquery.BigQueryMetricNames;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySink;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySinkBuilder;
import io.github.flink.gcp.connector.bigquery.sink.BigQuerySinkConfig;
import io.github.flink.gcp.connector.bigquery.sink.TableCreateOptions;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.WriteDisposition;
import io.github.flink.gcp.connector.bigquery.sink.WriteMethod;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.BigQueryFileLoadsSink;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsCommittable;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsOptions;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.OlderVersionCommittables;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.StagingFormat;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob.BigQueryLoadJobRunner;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob.CopyJobSpec;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob.DestinationCommitExecutor;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob.FakeLoadJobRunner;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob.FakeTableAdmin;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob.LoadJobRunner;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob.LoadJobSpec;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob.QueryJobSpec;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.writer.InMemoryStagingStorage;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.writer.StagingStorage;
import io.github.flink.gcp.connector.bigquery.sink.serializer.BigQueryProtoSerializationSchema;
import io.github.flink.gcp.connector.bigquery.sink.tables.BigQueryTableAdmin;
import io.github.flink.gcp.connector.bigquery.sink.tables.RetryingTableAdmin;
import io.github.flink.gcp.connector.bigquery.sink.tables.TableAdmin;
import io.github.flink.gcp.connector.testutils.LogCapture;
import io.github.flink.gcp.connector.testutils.ServiceAccountKeyFiles;
import io.github.flink.gcp.connector.testutils.TestSinkCommitterMetricGroup;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FileLoadsCommitter} against recording fakes. */
class FileLoadsCommitterTest {

    @TempDir Path tempDir;

    private static final String FLINK_JOB_ID = "0123456789abcdef0123456789abcdef";
    private static final TableDestination T1 = TableDestination.of("p", "d", "t1");

    private static final TableSchema SCHEMA =
            TableSchema.newBuilder()
                    .addFields(
                            TableFieldSchema.newBuilder()
                                    .setName("f1")
                                    .setType(TableFieldSchema.Type.STRING)
                                    .setMode(TableFieldSchema.Mode.NULLABLE))
                    .build();

    /** A serializer only used for its schema. */
    private static class SchemaOnlySerializer extends BigQueryProtoSerializationSchema<Object> {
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

    private static final class TrackingSchemaSerializer extends SchemaOnlySerializer {
        private static final long serialVersionUID = 1L;

        private final CallbackConcurrency concurrency;

        private TrackingSchemaSerializer(CallbackConcurrency concurrency) {
            this.concurrency = concurrency;
        }

        @Override
        public TableSchema getTableSchema(TableDestination destination) {
            return concurrency.invoke(() -> SCHEMA);
        }
    }

    /** A minimal {@link CommitRequest}; signals are irrelevant to these tests. */
    private static final class TestCommitRequest implements CommitRequest<FileLoadsCommittable> {

        private final FileLoadsCommittable committable;

        TestCommitRequest(FileLoadsCommittable committable) {
            this.committable = committable;
        }

        @Override
        public FileLoadsCommittable getCommittable() {
            return committable;
        }

        @Override
        public int getNumberOfRetries() {
            return 0;
        }

        @Override
        public void signalFailedWithKnownReason(Throwable t) {}

        @Override
        public void signalFailedWithUnknownReason(Throwable t) {}

        @Override
        public void retryLater() {}

        @Override
        public void updateAndRetryLater(FileLoadsCommittable committable) {}

        @Override
        public void signalAlreadyCommitted() {}
    }

    /** Everything one committer test touches. */
    private static final class Harness {
        final FakeLoadJobRunner runner = new FakeLoadJobRunner();
        final FakeTableAdmin tableAdmin = new FakeTableAdmin();
        final InMemoryStagingStorage storage = new InMemoryStagingStorage();
        final TestSinkCommitterMetricGroup metrics = TestSinkCommitterMetricGroup.create();
        final FileLoadsCommitter committer;

        Harness() {
            this(FileLoadsOptions.builder().stagingPath("gs://bucket/prefix").build(), null);
        }

        Harness(FileLoadsOptions options, DestinationCommitExecutor.WorkerFactory workerFactory) {
            this(options, workerFactory, null);
        }

        static Harness withParentProject(String parentProject) {
            return new Harness(
                    FileLoadsOptions.builder().stagingPath("gs://bucket/prefix").build(),
                    null,
                    parentProject);
        }

        Harness(
                FileLoadsOptions options,
                DestinationCommitExecutor.WorkerFactory workerFactory,
                String parentProject) {
            BigQuerySinkBuilder<Object> builder =
                    BigQuerySink.builder()
                            .writeMethod(WriteMethod.FILE_LOADS)
                            .table(T1)
                            .serializer(new SchemaOnlySerializer())
                            .fileLoadsOptions(options);
            if (parentProject != null) {
                builder.parentProject(parentProject);
            }
            BigQuerySinkConfig<Object> config =
                    ((BigQueryFileLoadsSink<Object>) builder.build()).getConfig();
            this.committer =
                    workerFactory == null
                            ? new FileLoadsCommitter(
                                    config,
                                    options,
                                    storage,
                                    metrics,
                                    () -> runner,
                                    () -> tableAdmin)
                            : new FileLoadsCommitter(
                                    config, options, storage, metrics, workerFactory);
        }

        void commit(FileLoadsCommittable... committables) throws IOException {
            committer.commit(
                    Arrays.stream(committables)
                            .map(TestCommitRequest::new)
                            .collect(Collectors.toList()));
        }
    }

    @Test
    void closeClosesTheStagingStorageAndDestinationWorkers() throws Exception {
        // #820: this close() was an empty body while the committer held a staging storage of its
        // own. The committer sits behind addPreCommitTopology's global exchange, in a vertex of
        // its own, so the writer closing its copy of the sink's storage releases nothing here.
        FileLoadsOptions options =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket/prefix")
                        .maxConcurrentDestinations(2)
                        .writeDisposition(WriteDisposition.WRITE_TRUNCATE)
                        .build();
        Harness harness =
                new Harness(
                        options,
                        () ->
                                new DestinationCommitExecutor.Worker(
                                        new FakeLoadJobRunner(), new FakeTableAdmin()));
        Set<Thread> threadsBefore = commitThreads();
        Set<Thread> startedThreads = Set.of();
        boolean closed = false;

        try {
            harness.commit(file(T1, "a"), file(TableDestination.of("p", "d", "t2"), "b"));
            startedThreads = commitThreads();
            startedThreads.removeAll(threadsBefore);
            assertThat(startedThreads).isNotEmpty();

            harness.committer.close();
            closed = true;

            for (Thread thread : startedThreads) {
                thread.join(TimeUnit.SECONDS.toMillis(5));
            }
            assertThat(startedThreads).noneMatch(Thread::isAlive);
        } finally {
            if (!closed) {
                harness.committer.close();
            }
        }

        assertThat(harness.storage.getCloseCount()).isEqualTo(1);
    }

    @Test
    void aBackgroundDeletionOutlivesItsCommitAndCloseAwaitsItBeforeReleasingTheStorage()
            throws Exception {
        FileLoadsOptions options =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket/prefix")
                        .backgroundStagingDeleteEnabled(true)
                        .stagingDeleteInitialBackoff(Duration.ofSeconds(2))
                        .stagingDeleteMaxAttempts(4)
                        .build();
        BlockingDeleteStorage storage = new BlockingDeleteStorage();
        TestSinkCommitterMetricGroup metrics = TestSinkCommitterMetricGroup.create();
        FakeLoadJobRunner runner = new FakeLoadJobRunner();
        FileLoadsCommitter committer = committer(options, storage, metrics, runner);
        Set<Thread> threadsBefore = stagingDeleteThreads();
        Thread closer = new Thread(() -> closeQuietly(committer));

        try {
            committer.commit(
                    Arrays.asList(
                            new TestCommitRequest(file("a")), new TestCommitRequest(file("b"))));

            // The commit returned while its deletion is still held back.
            assertThat(runner.loads).hasSize(1);
            assertThat(storage.deleted).isEmpty();
            assertThat(metrics.<Long>gaugeValue(BigQueryMetricNames.PENDING_STAGING_FILE_DELETIONS))
                    .isEqualTo(2L);

            // close() waits for the outstanding deletion, and releases the storage only after it.
            closer.start();
            closer.join(200);
            assertThat(closer.isAlive()).isTrue();
            assertThat(storage.closedWithDeleted).isNull();
        } finally {
            storage.release.countDown();
            closer.join(TimeUnit.SECONDS.toMillis(15));
        }

        assertThat(closer.isAlive()).isFalse();
        assertThat(storage.closedWithDeleted).isEqualTo(2);
        assertThat(storage.deleted)
                .containsExactlyInAnyOrder(
                        "gs://bucket/prefix/a.avro", "gs://bucket/prefix/b.avro");
        // The deletion retries on the schedule the stagingDelete* options describe.
        assertThat(storage.retries.maxAttempts()).isEqualTo(4);
        assertThat(storage.retries.backoffMs(1)).isBetween(1500L, 2500L);
        assertThat(metrics.counterValue(BigQueryMetricNames.STAGING_FILES_DELETED)).isEqualTo(2);
        assertThat(metrics.<Long>gaugeValue(BigQueryMetricNames.PENDING_STAGING_FILE_DELETIONS))
                .isZero();
        Set<Thread> started = stagingDeleteThreads();
        started.removeAll(threadsBefore);
        for (Thread thread : started) {
            thread.join(TimeUnit.SECONDS.toMillis(5));
        }
        assertThat(started).noneMatch(Thread::isAlive);
    }

    @Test
    void theDeleteBatchesInFlightReachTheDeleter() throws Exception {
        // One batch in flight deletes on the committer thread; any other value would spread these
        // 300 files over the deleter's pool.
        FileLoadsOptions options =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket/prefix")
                        .maxConcurrentStagingDeleteBatches(1)
                        .build();
        BlockingDeleteStorage storage = new BlockingDeleteStorage();
        storage.release.countDown();
        FileLoadsCommitter committer =
                committer(
                        options,
                        storage,
                        TestSinkCommitterMetricGroup.create(),
                        new FakeLoadJobRunner());
        try {
            committer.commit(
                    IntStream.range(0, 300)
                            .mapToObj(i -> new TestCommitRequest(file("f" + i)))
                            .collect(Collectors.toList()));
        } finally {
            committer.close();
        }

        assertThat(storage.deleted).hasSize(300);
        assertThat(storage.threads).containsOnly(Thread.currentThread().getName());
    }

    private static FileLoadsCommitter committer(
            FileLoadsOptions options,
            StagingStorage storage,
            TestSinkCommitterMetricGroup metrics,
            FakeLoadJobRunner runner) {
        BigQuerySinkConfig<Object> config =
                ((BigQueryFileLoadsSink<Object>)
                                BigQuerySink.builder()
                                        .writeMethod(WriteMethod.FILE_LOADS)
                                        .table(T1)
                                        .serializer(new SchemaOnlySerializer())
                                        .fileLoadsOptions(options)
                                        .build())
                        .getConfig();
        FakeTableAdmin tableAdmin = new FakeTableAdmin();
        return new FileLoadsCommitter(
                config, options, storage, metrics, () -> runner, () -> tableAdmin);
    }

    private static void closeQuietly(FileLoadsCommitter committer) {
        try {
            committer.close();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void theDefaultAdminFactoryWrapsForTheCreationRetry() throws IOException {
        // Every case above injects its own factory, so a public constructor that stopped wrapping
        // would leave them all green — and the only thing to notice would be a commit failing a
        // creation race it could have waited out (#383). The reconcile budget and not a knob of
        // its own: it is already this write method's budget for contention on the same per-table
        // metadata quota, so the attempt count is what names which schedule was taken.
        FileLoadsOptions options =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket/prefix")
                        .schemaReconcileMaxAttempts(6)
                        .build();
        String keyFile = ServiceAccountKeyFiles.create(tempDir).toString();
        BigQuerySinkConfig<Object> config =
                ((BigQueryFileLoadsSink<Object>)
                                BigQuerySink.builder()
                                        .writeMethod(WriteMethod.FILE_LOADS)
                                        .table(T1)
                                        .serializer(new SchemaOnlySerializer())
                                        .serviceAccountKeyFile(keyFile)
                                        .fileLoadsOptions(options)
                                        .build())
                        .getConfig();
        FileLoadsCommitter committer =
                new FileLoadsCommitter(
                        config,
                        options,
                        new InMemoryStagingStorage(),
                        TestSinkCommitterMetricGroup.create());

        TableAdmin admin = committer.tableAdmin();

        assertThat(admin).isInstanceOf(RetryingTableAdmin.class);
        assertThat(((RetryingTableAdmin) admin).getSchedule().maxAttempts()).isEqualTo(6);
    }

    /**
     * The job client, the one every worker's runner and table admin share, goes to the configured
     * REST endpoint with the key file's credentials, with a parent project and without one: the
     * second branch used to take the library's default instance, which carries no host.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void theJobClientTakesTheConfiguredRestEndpoint(boolean withParentProject) throws Exception {
        String keyFile = ServiceAccountKeyFiles.create(tempDir).toString();
        FileLoadsOptions options =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket/prefix")
                        .stagingEndpoint("storage.us-central1.rep.googleapis.com")
                        .build();
        BigQuerySinkBuilder<Object> builder =
                BigQuerySink.builder()
                        .writeMethod(WriteMethod.FILE_LOADS)
                        .table(T1)
                        .serializer(new SchemaOnlySerializer())
                        .serviceAccountKeyFile(keyFile)
                        .restEndpoint("bigquery.us-central1.rep.googleapis.com")
                        .fileLoadsOptions(options);
        if (withParentProject) {
            builder.parentProject("jobs");
        }
        BigQuerySinkConfig<Object> config =
                ((BigQueryFileLoadsSink<Object>) builder.build()).getConfig();

        BigQuery client = FileLoadsCommitter.jobClient(config, null);

        assertThat(client.getOptions().getHost())
                .isEqualTo("https://bigquery.us-central1.rep.googleapis.com:443");
        assertThat(client.getOptions().getCredentials())
                .isInstanceOf(ServiceAccountCredentials.class);
    }

    @Test
    void eachCommitWorkerOwnsOneCredentialledClientAndSharesSubmittedJobs() throws Exception {
        String keyFile = ServiceAccountKeyFiles.create(tempDir).toString();
        FileLoadsOptions options =
                FileLoadsOptions.builder().stagingPath("gs://bucket/prefix").build();
        BigQuerySinkConfig<Object> config =
                ((BigQueryFileLoadsSink<Object>)
                                BigQuerySink.builder()
                                        .writeMethod(WriteMethod.FILE_LOADS)
                                        .table(T1)
                                        .serializer(new SchemaOnlySerializer())
                                        .serviceAccountKeyFile(keyFile)
                                        .fileLoadsOptions(options)
                                        .build())
                        .getConfig();
        DestinationCommitExecutor.WorkerFactory factory =
                FileLoadsCommitter.productionWorkerFactory(config, options);
        DestinationCommitExecutor.Worker first = factory.create();
        DestinationCommitExecutor.Worker second = factory.create();
        BigQueryLoadJobRunner firstRunner = (BigQueryLoadJobRunner) first.runner();
        BigQueryLoadJobRunner secondRunner = (BigQueryLoadJobRunner) second.runner();

        assertThat(firstRunner.getClient()).isNotNull();
        assertThat(first.tableAdmin())
                .isInstanceOf(RetryingTableAdmin.class)
                .asInstanceOf(
                        org.assertj.core.api.InstanceOfAssertFactories.type(
                                RetryingTableAdmin.class))
                .extracting(RetryingTableAdmin::getDelegate)
                .isInstanceOf(BigQueryTableAdmin.class)
                .asInstanceOf(
                        org.assertj.core.api.InstanceOfAssertFactories.type(
                                BigQueryTableAdmin.class))
                .extracting(BigQueryTableAdmin::getClient)
                .isSameAs(firstRunner.getClient());
        assertThat(secondRunner).isNotSameAs(firstRunner);
        assertThat(second.tableAdmin()).isNotSameAs(first.tableAdmin());
        assertThat(secondRunner.getClient()).isNotSameAs(firstRunner.getClient());
        Field sharedJobs = BigQueryLoadJobRunner.class.getDeclaredField("sharedJobs");
        assertThat(sharedJobs.trySetAccessible()).isTrue();
        assertThat(sharedJobs.get(secondRunner)).isSameAs(sharedJobs.get(firstRunner));
    }

    /**
     * The committer calls the supplier once, when its worker factory is built, and every worker's
     * client records into that one instance; the workers are created lazily on executor threads, so
     * a call per worker would run user code once per thread.
     */
    @Test
    void theCommitterCallsTheSupplierOnceAndEveryWorkersClientIsTraced() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        try (OpenTelemetrySdk sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(
                                SdkTracerProvider.builder()
                                        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                                        .build())
                        .build()) {
            BigQuerySinkConfig<Object> config =
                    tracedConfig(
                            () -> {
                                calls.incrementAndGet();
                                return sdk;
                            });

            DestinationCommitExecutor.WorkerFactory factory =
                    FileLoadsCommitter.productionWorkerFactory(config, fileLoadsOptions());
            assertThat(calls).hasValue(1);
            BigQuery first = ((BigQueryLoadJobRunner) factory.create().runner()).getClient();
            BigQuery second = ((BigQueryLoadJobRunner) factory.create().runner()).getClient();

            assertThat(calls).hasValue(1);
            for (BigQuery client : List.of(first, second)) {
                assertThat(client.getOptions().isOpenTelemetryTracingEnabled()).isTrue();
                client.getOptions().getOpenTelemetryTracer().spanBuilder("probe").startSpan().end();
            }
            // Read before the SDK closes: shutting the exporter down clears what it holds.
            assertThat(exporter.getFinishedSpanItems())
                    .extracting(SpanData::getName)
                    .containsExactly("probe", "probe");
        }
    }

    /** Refused when the committer is created, not at the first commit a checkpoint brings. */
    @Test
    void aCommitterWhoseInstanceCannotRecordFailsBeforeAnyWorkerExists() throws Exception {
        BigQuerySinkConfig<Object> config = tracedConfig(OpenTelemetry::noop);

        assertThatThrownBy(
                        () ->
                                FileLoadsCommitter.productionWorkerFactory(
                                        config, fileLoadsOptions()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider, so the BigQuery client");
    }

    private BigQuerySinkConfig<Object> tracedConfig(OpenTelemetrySupplier supplier)
            throws IOException {
        return ((BigQueryFileLoadsSink<Object>)
                        BigQuerySink.builder()
                                .writeMethod(WriteMethod.FILE_LOADS)
                                .table(T1)
                                .serializer(new SchemaOnlySerializer())
                                .serviceAccountKeyFile(
                                        ServiceAccountKeyFiles.create(tempDir).toString())
                                .fileLoadsOptions(fileLoadsOptions())
                                .enableOpenTelemetryTracing(supplier)
                                .build())
                .getConfig();
    }

    private static FileLoadsOptions fileLoadsOptions() {
        return FileLoadsOptions.builder().stagingPath("gs://bucket/prefix").build();
    }

    private static FileLoadsCommittable file(String name) {
        return file(T1, name);
    }

    private static Set<Thread> stagingDeleteThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(
                        thread ->
                                thread.getName().startsWith("bigquery-file-loads-staging-delete-"))
                .collect(Collectors.toCollection(HashSet::new));
    }

    /**
     * Holds every deletion until released, so a test can observe a commit returning first, and
     * records how many files were deleted when it was closed, so a test can observe the close
     * order. Its waits never assert: a deleter thread counts a thrown assertion as a failed batch.
     */
    private static final class BlockingDeleteStorage implements StagingStorage {
        private static final long serialVersionUID = 1L;

        private final transient CountDownLatch release = new CountDownLatch(1);
        private final List<String> deleted = new CopyOnWriteArrayList<>();
        private final Set<String> threads = ConcurrentHashMap.newKeySet();
        private volatile Integer closedWithDeleted;
        private volatile RetrySchedule retries;

        @Override
        public WritableByteChannel createObject(String gcsUri, int chunkBytes) {
            throw new UnsupportedOperationException();
        }

        @Override
        public DeletionResult deleteObjects(List<String> gcsUris, RetrySchedule retries) {
            threads.add(Thread.currentThread().getName());
            this.retries = retries;
            try {
                if (!release.await(10, TimeUnit.SECONDS)) {
                    return new DeletionResult(0, 0, gcsUris.size(), null);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return new DeletionResult(0, 0, gcsUris.size(), e);
            }
            deleted.addAll(gcsUris);
            return DeletionResult.allDeleted(gcsUris.size());
        }

        @Override
        public void close() {
            closedWithDeleted = deleted.size();
        }
    }

    private static Set<Thread> commitThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().startsWith("bigquery-file-loads-commit-"))
                .collect(Collectors.toCollection(HashSet::new));
    }

    private static FileLoadsCommittable file(TableDestination destination, String name) {
        return file(destination, name, StagingFormat.AVRO);
    }

    private static FileLoadsCommittable file(
            TableDestination destination, String name, StagingFormat format) {
        return new FileLoadsCommittable(
                FLINK_JOB_ID,
                destination,
                "gs://bucket/prefix/"
                        + name
                        + (format == StagingFormat.AVRO ? ".avro" : ".parquet"),
                10,
                5,
                format,
                destination.getDataset());
    }

    @Test
    void batchCommittablesLoadWithoutACheckpointSegment() throws IOException {
        Harness harness = new Harness();

        harness.commit(file("b"), file("a"));

        assertThat(harness.runner.loads.keySet())
                .singleElement()
                .satisfies(
                        id ->
                                assertThat(id)
                                        .matches(
                                                "flink-bq-load-" + FLINK_JOB_ID + "-[0-9a-f]{16}"));
        assertThat(harness.runner.loads.values().iterator().next().getSourceUris())
                .containsExactly("gs://bucket/prefix/a.avro", "gs://bucket/prefix/b.avro");
        assertThat(harness.storage.getDeleted())
                .containsExactlyInAnyOrder(
                        "gs://bucket/prefix/a.avro", "gs://bucket/prefix/b.avro");
    }

    @Test
    void stampedCommittablesLoadWithTheirCheckpointSegment() throws IOException {
        Harness harness = new Harness();

        harness.commit(file("a").withCheckpointId(7), file("b").withCheckpointId(7));

        assertThat(harness.runner.loads.keySet())
                .singleElement()
                .satisfies(id -> assertThat(id).contains("-c7-"));
        assertThat(harness.storage.getDeleted()).hasSize(2);
    }

    @Test
    void mixedCommitBatchesAreRejected() {
        // The framework commits one checkpoint at a time; a mixed batch would break the
        // per-checkpoint job-id attribution, so the invariant fails loudly.
        Harness harness = new Harness();

        assertThatThrownBy(
                        () ->
                                harness.commit(
                                        file("a").withCheckpointId(1),
                                        file("b").withCheckpointId(2)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("mixes");
        assertThat(harness.runner.loads).isEmpty();
    }

    @Test
    void commitBatchesMixingFilesStagedBeforeAndAfterTheRecordAreRejected() throws IOException {
        // Restored and new committables never share a checkpoint, so a batch carrying files an
        // older version staged beside files this version staged means the invariant broke;
        // planning one commit's tables two ways must not run. Presence is compared, not the value:
        // two destinations recording their own datasets is the normal case.
        Harness harness = new Harness();
        FileLoadsCommittable current = file("a").withCheckpointId(1);
        FileLoadsCommittable inOtherDataset =
                file(TableDestination.of("p", "e", "t2"), "c").withCheckpointId(1);
        FileLoadsCommittable restored = file("b").withCheckpointId(1);
        FileLoadsCommittable olderVersion = OlderVersionCommittables.of(restored);

        assertThatThrownBy(() -> harness.commit(current, olderVersion))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("#2289");
        assertThat(harness.runner.loads).isEmpty();

        Harness twoDatasets = new Harness();
        twoDatasets.commit(current, inOtherDataset);
        assertThat(twoDatasets.runner.loads).hasSize(2);
    }

    @Test
    void aCommitRunsItsJobsInTheProjectItsCommittablesCarry() throws IOException {
        // Restored state names the project its run used, and a previous attempt's jobs are only
        // found there, whatever the restored job configures now.
        Harness harness = Harness.withParentProject("configured-project");

        harness.commit(file("a").withJobProject("staged-project"));

        assertThat(harness.runner.loads.values())
                .singleElement()
                .returns("staged-project", LoadJobSpec::getJobProject);
    }

    @Test
    void committablesCarryingNoProjectRunWhereTheSinkIsConfigured() throws IOException {
        // State written before parentProject existed carries none; a job adopting the option with
        // the project its jobs already ran in finds them there.
        Harness configured = Harness.withParentProject("configured-project");
        configured.commit(file("a"));
        assertThat(configured.runner.loads.values())
                .singleElement()
                .returns("configured-project", LoadJobSpec::getJobProject);

        // And without the option, the client's own project, as before it existed.
        Harness unconfigured = new Harness();
        unconfigured.commit(file("a"));
        assertThat(unconfigured.runner.loads.values())
                .singleElement()
                .returns(null, LoadJobSpec::getJobProject);
    }

    @Test
    void aCommitBatchMixingJobProjectsIsRejected() {
        Harness harness = new Harness();

        assertThatThrownBy(() -> harness.commit(file("a").withJobProject("one"), file("b")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("job projects");
        assertThat(harness.runner.loads).isEmpty();
    }

    @Test
    void aCommitBatchMixingLoadJobBudgetsIsRejected() {
        // One run stages every file of a checkpoint under one budget, and the plan partitions the
        // whole batch with it; a mix would partition one commit two ways.
        Harness harness = new Harness();

        assertThatThrownBy(() -> harness.commit(file("a").withMaxLoadJobBytes(4L << 30), file("b")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("load-job budgets")
                // The rejected pair names the budget that differs, not only the field list.
                .hasMessageContaining("maxLoadJobBytes=4294967296");
        assertThat(harness.runner.loads).isEmpty();
    }

    @Test
    void eachWorkersClientTakesTheConfiguredProjectAndTheKeyFile() throws IOException {
        // The key file names test-project; the configured project wins over it, so the jobs never
        // depend on what the environment or the credentials name, while the credentials stay the
        // key file's own.
        String keyFile = ServiceAccountKeyFiles.create(tempDir).toString();

        BigQueryOptions configured = workerClientOptions(keyFile, "configured-project");
        assertThat(configured.getProjectId()).isEqualTo("configured-project");
        assertThat(configured.getCredentials())
                .asInstanceOf(
                        org.assertj.core.api.InstanceOfAssertFactories.type(
                                ServiceAccountCredentials.class))
                .extracting(ServiceAccountCredentials::getClientEmail)
                .isEqualTo(ServiceAccountKeyFiles.CLIENT_EMAIL);

        // Without the option, the key file's own project, as before the option existed.
        assertThat(workerClientOptions(keyFile, null).getProjectId()).isEqualTo("test-project");
    }

    private static BigQueryOptions workerClientOptions(String keyFile, String parentProject)
            throws IOException {
        BigQuerySinkConfig<Object> config = fileLoadsConfig(keyFile, parentProject);
        DestinationCommitExecutor.Worker worker =
                FileLoadsCommitter.productionWorkerFactory(
                                config,
                                FileLoadsOptions.builder()
                                        .stagingPath("gs://bucket/prefix")
                                        .build())
                        .create();
        return ((BigQueryLoadJobRunner) worker.runner()).getClient().getOptions();
    }

    private static BigQuerySinkConfig<Object> fileLoadsConfig(
            String serviceAccountKeyFile, String parentProject) {
        BigQuerySinkBuilder<Object> builder =
                BigQuerySink.builder()
                        .writeMethod(WriteMethod.FILE_LOADS)
                        .table(T1)
                        .serializer(new SchemaOnlySerializer())
                        .serviceAccountKeyFile(serviceAccountKeyFile)
                        .fileLoadsOptions(
                                FileLoadsOptions.builder()
                                        .stagingPath("gs://bucket/prefix")
                                        .build());
        if (parentProject != null) {
            builder.parentProject(parentProject);
        }
        return ((BigQueryFileLoadsSink<Object>) builder.build()).getConfig();
    }

    @Test
    void jobIdsFollowTheCommittablesOriginatingFlinkJobId() throws IOException {
        // Committer state restored under a NEW Flink job id must reproduce the ORIGINAL job's
        // deterministic BigQuery job ids so the runner re-attaches instead of double-loading;
        // the id therefore comes from the committable, not from the runtime.
        Harness harness = new Harness();
        String originalJobId = "fedcba9876543210fedcba9876543210";

        harness.commit(
                new FileLoadsCommittable(
                                originalJobId,
                                T1,
                                "gs://bucket/prefix/a.avro",
                                10,
                                5,
                                StagingFormat.AVRO,
                                T1.getDataset())
                        .withCheckpointId(3));

        assertThat(harness.runner.loads.keySet())
                .singleElement()
                .satisfies(
                        id -> assertThat(id).startsWith("flink-bq-load-" + originalJobId + "-c3-"));
    }

    @Test
    void loadFailurePropagatesAndLeavesFilesInPlace() {
        Harness harness = new Harness();
        harness.runner.failAllAwaits = true;

        assertThatThrownBy(() -> harness.commit(file("a").withCheckpointId(3)))
                .isInstanceOf(IOException.class);

        assertThat(harness.storage.getDeleted()).isEmpty();
    }

    @Test
    void eachCommitReconcilesTheDestinationAgain() throws IOException {
        // The committer builds an orchestrator and destination plan per commit. Reusing a
        // reconciled schema across those plans would silently skip the second commit's live-table
        // read, and every other test in this suite would stay green.
        Harness harness = new Harness();
        // Pre-populating the table makes each commit owe exactly one read, and checking after each
        // commit locates which commit skipped or repeated reconciliation.
        harness.tableAdmin.tables.put(T1, SCHEMA);

        harness.commit(file("a"));
        assertThat(harness.tableAdmin.schemaReads).isEqualTo(1);

        harness.commit(file("b").withCheckpointId(1));
        assertThat(harness.tableAdmin.schemaReads).isEqualTo(2);
    }

    @Test
    void countsEveryLoadJobSubmitted() throws IOException {
        Harness harness = new Harness();

        harness.commit(file("a"));
        harness.commit(file("b").withCheckpointId(1));

        assertThat(harness.runner.loads).hasSize(2);
        assertThat(harness.metrics.counterValue("loadJobsSubmitted")).isEqualTo(2);
    }

    @Test
    void failedProductionOrchestrationClearsLiveCommitMetrics() throws IOException {
        Harness harness = new Harness();
        harness.runner.failAllAwaits = true;
        harness.runner.awaitDelayMillis = 10;

        assertThatThrownBy(() -> harness.commit(file("a")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("failed (scripted)");

        assertThat(
                        harness.metrics.<Integer>gaugeValue(
                                BigQueryMetricNames.QUEUED_COMMIT_DESTINATIONS))
                .isZero();
        assertThat(
                        harness.metrics.<Integer>gaugeValue(
                                BigQueryMetricNames.ACTIVE_COMMIT_DESTINATIONS))
                .isZero();
        assertThat(
                        harness.metrics.<Long>gaugeValue(
                                BigQueryMetricNames.CURRENT_COMMIT_DURATION_MILLIS))
                .isZero();
    }

    @Test
    void productionOrchestrationCommitsFiftyDestinationsWithinTheConfiguredBound()
            throws Exception {
        int maximumConcurrency = 4;
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maximumActive = new AtomicInteger();
        AtomicInteger started = new AtomicInteger();
        AtomicInteger completed = new AtomicInteger();
        AtomicBoolean cleanupObservedDuringCommit = new AtomicBoolean();
        CallbackConcurrency schemaCallbacks = new CallbackConcurrency();
        CallbackConcurrency tableOptionsCallbacks = new CallbackConcurrency();
        CyclicBarrier workersReady = new CyclicBarrier(maximumConcurrency);
        CyclicBarrier schemaReadsReady = new CyclicBarrier(maximumConcurrency);
        CyclicBarrier firstWave = new CyclicBarrier(maximumConcurrency);
        FileLoadsOptions options =
                FileLoadsOptions.builder()
                        .stagingPath("gs://bucket/prefix")
                        .maxConcurrentDestinations(maximumConcurrency)
                        .writeDisposition(WriteDisposition.WRITE_TRUNCATE)
                        .build();
        BigQuerySinkConfig<Object> config =
                ((BigQueryFileLoadsSink<Object>)
                                BigQuerySink.builder()
                                        .writeMethod(WriteMethod.FILE_LOADS)
                                        .table(T1)
                                        .serializer(new TrackingSchemaSerializer(schemaCallbacks))
                                        .tableCreateOptionsProvider(
                                                destination ->
                                                        tableOptionsCallbacks.invoke(
                                                                TableCreateOptions::defaults))
                                        .fileLoadsOptions(options)
                                        .build())
                        .getConfig();
        InMemoryStagingStorage storage = new InMemoryStagingStorage();
        TestSinkCommitterMetricGroup metrics = TestSinkCommitterMetricGroup.create();
        FileLoadsCommitter committer =
                new FileLoadsCommitter(
                        config,
                        options,
                        storage,
                        metrics,
                        () -> {
                            try {
                                workersReady.await(5, TimeUnit.SECONDS);
                            } catch (Exception failure) {
                                throw new IOException(
                                        "Timed out waiting for committer workers", failure);
                            }
                            FakeTableAdmin tableAdmin = new FakeTableAdmin();
                            tableAdmin.firstSchemaReadBarrier = schemaReadsReady;
                            return new DestinationCommitExecutor.Worker(
                                    new TrackingRunner(
                                            maximumConcurrency,
                                            active,
                                            maximumActive,
                                            started,
                                            completed,
                                            firstWave,
                                            metrics,
                                            cleanupObservedDuringCommit),
                                    tableAdmin);
                        });
        FileLoadsCommittable[] files =
                IntStream.range(0, 50)
                        .boxed()
                        .flatMap(
                                index ->
                                        Stream.of(
                                                file(
                                                        TableDestination.of("p", "d", "t" + index),
                                                        "file-" + index + "-avro",
                                                        StagingFormat.AVRO),
                                                file(
                                                        TableDestination.of("p", "d", "t" + index),
                                                        "file-" + index + "-parquet",
                                                        StagingFormat.PARQUET)))
                        .toArray(FileLoadsCommittable[]::new);

        AtomicReference<Throwable> observed = new AtomicReference<>();
        Thread coordinator =
                new Thread(
                        () -> {
                            try {
                                committer.commit(
                                        Arrays.stream(files)
                                                .map(TestCommitRequest::new)
                                                .collect(Collectors.toList()));
                            } catch (Throwable failure) {
                                observed.set(failure);
                            }
                        });

        try {
            coordinator.start();
            awaitSerializedCallback(schemaCallbacks);
            schemaCallbacks.releaseFirst();
            awaitSerializedCallback(tableOptionsCallbacks);
            tableOptionsCallbacks.releaseFirst();
            coordinator.join(TimeUnit.SECONDS.toMillis(10));
        } finally {
            schemaCallbacks.releaseFirst();
            tableOptionsCallbacks.releaseFirst();
            coordinator.join(TimeUnit.SECONDS.toMillis(10));
            committer.close();
        }

        assertThat(coordinator.isAlive()).isFalse();
        assertThat(observed.get()).isNull();
        assertThat(completed).hasValue(150);
        assertThat(maximumActive).hasValue(maximumConcurrency);
        assertThat(storage.getDeleted()).hasSize(100);
        assertThat(metrics.counterValue("loadJobsSubmitted")).isEqualTo(100);
        assertThat(schemaCallbacks.maximumActive).hasValue(1);
        assertThat(tableOptionsCallbacks.maximumActive).hasValue(1);
        assertThat(cleanupObservedDuringCommit).isTrue();
    }

    @Test
    void streamingCommitsArrivingTooFastAreReported() throws IOException {
        // The runtime backstop for the graph-construction guard, which cannot see cluster-side
        // checkpoint configuration. Both commits have to carry a checkpoint id: the check runs
        // only for a streaming commit and stamps unconditionally, so a first commit without one
        // leaves the stamp at zero and the second finds nothing to compare against - which is why
        // countsEveryLoadJobSubmitted above has never reached this branch (#323).
        Harness harness = new Harness();

        harness.commit(file("a").withCheckpointId(1));

        try (LogCapture capture = LogCapture.of(FileLoadsCommitter.class)) {
            harness.commit(file("b").withCheckpointId(2));

            // Nothing else reports it: both commits succeed and both load jobs are counted.
            assertThat(capture.getMessages())
                    .singleElement()
                    .asString()
                    .contains("1,500 modifications")
                    .contains(
                            String.valueOf(
                                    FileLoadsOptions.DEFAULT_MIN_CHECKPOINT_INTERVAL.toMillis()));
        }

        assertThat(harness.metrics.counterValue("loadJobsSubmitted")).isEqualTo(2);
    }

    @Test
    void countsNoLoadJobForAnEmptyCommit() throws IOException {
        Harness harness = new Harness();

        harness.commit();

        assertThat(harness.metrics.counterValue("loadJobsSubmitted")).isZero();
    }

    @Test
    void streamingCommitsAppendWithTheConfiguredDispositions() throws IOException {
        Harness harness = new Harness();

        harness.commit(file("a").withCheckpointId(1));

        assertThat(harness.runner.loads.values())
                .singleElement()
                .satisfies(
                        spec -> {
                            assertThat(spec.getDestination()).isEqualTo(T1);
                            assertThat(spec.getWriteDisposition())
                                    .isEqualTo(JobInfo.WriteDisposition.WRITE_APPEND);
                        });
    }

    private static final class CallbackConcurrency {
        private final AtomicInteger active = new AtomicInteger();
        private final AtomicInteger maximumActive = new AtomicInteger();
        private final AtomicInteger calls = new AtomicInteger();
        private final CountDownLatch firstEntered = new CountDownLatch(1);
        private final CountDownLatch releaseFirst = new CountDownLatch(1);

        private <T> T invoke(Supplier<T> callback) {
            int now = active.incrementAndGet();
            maximumActive.accumulateAndGet(now, Math::max);
            try {
                if (calls.incrementAndGet() == 1) {
                    firstEntered.countDown();
                    if (!releaseFirst.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Timed out waiting to release the first callback");
                    }
                }
                return callback.get();
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Callback concurrency test was interrupted", failure);
            } finally {
                active.decrementAndGet();
            }
        }

        private void releaseFirst() {
            releaseFirst.countDown();
        }
    }

    private static void awaitSerializedCallback(CallbackConcurrency callbacks) throws Exception {
        assertThat(callbacks.firstEntered.await(5, TimeUnit.SECONDS)).isTrue();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        boolean blocked = false;
        while (callbacks.maximumActive.get() == 1 && !blocked && System.nanoTime() < deadline) {
            blocked =
                    Thread.getAllStackTraces().keySet().stream()
                            .anyMatch(
                                    thread ->
                                            thread.getName()
                                                            .startsWith(
                                                                    "bigquery-file-loads-commit-")
                                                    && thread.getState() == Thread.State.BLOCKED);
            Thread.onSpinWait();
        }
        assertThat(callbacks.maximumActive).hasValue(1);
        assertThat(blocked).isTrue();
    }

    private static final class TrackingRunner implements LoadJobRunner {
        private final int maximumConcurrency;
        private final AtomicInteger active;
        private final AtomicInteger maximumActive;
        private final AtomicInteger started;
        private final AtomicInteger completed;
        private final CyclicBarrier firstWave;
        private final TestSinkCommitterMetricGroup metrics;
        private final AtomicBoolean cleanupObservedDuringCommit;

        private TrackingRunner(
                int maximumConcurrency,
                AtomicInteger active,
                AtomicInteger maximumActive,
                AtomicInteger started,
                AtomicInteger completed,
                CyclicBarrier firstWave,
                TestSinkCommitterMetricGroup metrics,
                AtomicBoolean cleanupObservedDuringCommit) {
            this.maximumConcurrency = maximumConcurrency;
            this.active = active;
            this.maximumActive = maximumActive;
            this.started = started;
            this.completed = completed;
            this.firstWave = firstWave;
            this.metrics = metrics;
            this.cleanupObservedDuringCommit = cleanupObservedDuringCommit;
        }

        @Override
        public void submitLoad(String jobId, LoadJobSpec spec) {}

        @Override
        public void submitCopy(String jobId, CopyJobSpec spec) {}

        @Override
        public void submitQuery(String jobId, QueryJobSpec spec) {}

        @Override
        public void awaitJob(String jobId) throws IOException {
            int now = active.incrementAndGet();
            maximumActive.accumulateAndGet(now, Math::max);
            try {
                if (started.incrementAndGet() <= maximumConcurrency) {
                    firstWave.await(5, TimeUnit.SECONDS);
                }
                completed.incrementAndGet();
            } catch (Exception failure) {
                throw new IOException("Timed out waiting for committer test workers", failure);
            } finally {
                active.decrementAndGet();
            }
        }

        @Override
        public void deleteTable(TableDestination table) {
            if (metrics.<Integer>gaugeValue(BigQueryMetricNames.ACTIVE_COMMIT_DESTINATIONS) > 0
                    && metrics.<Long>gaugeValue(BigQueryMetricNames.CURRENT_COMMIT_DURATION_MILLIS)
                            > 0) {
                cleanupObservedDuringCommit.set(true);
            }
        }
    }
}
