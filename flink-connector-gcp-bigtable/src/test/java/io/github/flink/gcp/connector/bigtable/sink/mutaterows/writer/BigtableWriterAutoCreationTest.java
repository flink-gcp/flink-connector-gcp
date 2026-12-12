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

package io.github.flink.gcp.connector.bigtable.sink.mutaterows.writer;

import com.google.cloud.bigtable.data.v2.models.RowMutationEntry;
import io.github.flink.gcp.connector.base.failure.FailedElement;
import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.base.retry.RetrySchedule;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.sink.BigtableMutateRowsSink;
import io.github.flink.gcp.connector.bigtable.sink.BigtableSink;
import io.github.flink.gcp.connector.bigtable.sink.BigtableSinkBuilder;
import io.github.flink.gcp.connector.bigtable.sink.BigtableWriterOptions;
import io.github.flink.gcp.connector.bigtable.sink.ColumnFamilyType;
import io.github.flink.gcp.connector.bigtable.sink.CreateDisposition;
import io.github.flink.gcp.connector.bigtable.sink.DestinationResolver;
import io.github.flink.gcp.connector.bigtable.sink.FailedMutation;
import io.github.flink.gcp.connector.bigtable.sink.TableCreateOptions;
import io.github.flink.gcp.connector.bigtable.sink.serializer.BigtableSerializationSchema;
import io.github.flink.gcp.connector.bigtable.sink.tables.TableAdmin;
import io.github.flink.gcp.connector.testutils.FakeMailboxExecutor;
import io.github.flink.gcp.connector.testutils.TestContexts;
import io.github.flink.gcp.connector.testutils.TestSinkWriterMetricGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link BigtableWriter}'s table auto-creation repair, against the fakes whose
 * missing-table state the {@link FakeTableAdmin#onEnsure} hook clears — so convergence emerges from
 * the ensure the way it does against the service, rather than being scripted turn by turn.
 *
 * <p>Timed out as a class, like {@code BigtableWriterTest}: the fake mailbox blocks on an empty
 * queue exactly as the real one does, so a repair loop that waits for a completion that cannot
 * arrive hangs the test rather than failing it.
 */
@Timeout(30)
class BigtableWriterAutoCreationTest {

    /** The authorized view the writer is built with; none unless a test says otherwise. */
    private String authorizedViewId;

    private static final TableDestination TABLE = TableDestination.of("p", "i", "orders");
    private static final TableDestination OTHER_TABLE = TableDestination.of("p", "i", "events");

    /**
     * A stall-warning threshold no test here reaches: these classes drive the writer's own clock
     * only through eviction, so a production-sized one would put a warning in no log and a tiny one
     * would put a warning in every.
     */
    private static final long STALL_WARN_AFTER_NANOS = java.time.Duration.ofHours(1).toNanos();

    private static final TableCreateOptions CREATE_OPTIONS =
            TableCreateOptions.builder().columnFamily("cf").build();

    /** Backoffs of one millisecond, so the production schedule stays out of the wall clock. */
    private static final RetrySchedule FAST_SCHEDULE = new RetrySchedule(1, 1, 5, 0);

    private final FakeMutationBatcherFactory factory = new FakeMutationBatcherFactory();
    private final FakeMutationBatcher batcher = factory.batcherFor(TABLE);
    private final FakeTableAdmin admin = new FakeTableAdmin();
    private final FakeMailboxExecutor mailbox = new FakeMailboxExecutor();
    private final TestSinkWriterMetricGroup metricGroup = TestSinkWriterMetricGroup.create();

    @Test
    void aMissingTableIsRepairedByTheFlush() throws Exception {
        admin.onEnsure = () -> batcher.tableMissing = false;
        BigtableWriter<String> writer = writer(FailureHandler.failJob());
        batcher.tableMissing = true;

        writer.write("row-1", TestContexts.NO_OP);
        writer.write("row-2", TestContexts.NO_OP);
        writer.flush(false);

        assertThat(admin.ensured).containsExactly(TABLE);
        assertThat(admin.ensureOptions).containsExactly(CREATE_OPTIONS);
        // The failed batch and its re-application, nothing else — and the records are counted
        // once, not per application.
        assertThat(batcher.sentRowKeys())
                .containsExactly(List.of("row-1", "row-2"), List.of("row-1", "row-2"));
        assertThat(metricGroup.counterValue("numRecordsSend")).isEqualTo(2);
        assertThat(metricGroup.counterValue("tablesCreated")).isEqualTo(1);
        assertThat(metricGroup.counterValue("columnFamiliesAdded")).isZero();
        // Each entry's NOT_FOUND is a real per-entry give-up, counted like any other apply
        // failure; the repair leaves nothing behind.
        assertThat(metricGroup.counterValue("errorClass", "NOT_FOUND", "errors")).isEqualTo(2);
        assertThat(writer.getParkedEntries()).isZero();
        assertThat(writer.getInFlightEntries()).isZero();
    }

    @Test
    void oneRepairEnsuresEveryTableThatReportedItselfMissing() throws Exception {
        // Each ensure clears only the flag of the table it just ensured, so a repair that ensures
        // one table and calls the incident closed leaves the other missing and spends its whole
        // budget. That is what a single "have I ensured yet" flag would do: the tables of one
        // incident are ensured per table, not per repair.
        admin.onEnsure = () -> factory.batcherFor(lastEnsured()).tableMissing = false;
        BigtableWriter<String> writer = multiTableWriter(FailureHandler.failJob());
        factory.batcherFor(TABLE).tableMissing = true;
        factory.batcherFor(OTHER_TABLE).tableMissing = true;

        writer.write("orders/row-1", TestContexts.NO_OP);
        writer.write("events/row-2", TestContexts.NO_OP);
        writer.flush(false);

        assertThat(admin.ensured).containsExactly(TABLE, OTHER_TABLE);
        // One creation schema serves every table the sink creates.
        assertThat(admin.ensureOptions).containsExactly(CREATE_OPTIONS, CREATE_OPTIONS);
        assertThat(metricGroup.counterValue("tablesCreated")).isEqualTo(2);
        assertThat(factory.batcherFor(TABLE).sentRowKeys())
                .containsExactly(List.of("orders/row-1"), List.of("orders/row-1"));
        assertThat(factory.batcherFor(OTHER_TABLE).sentRowKeys())
                .containsExactly(List.of("events/row-2"), List.of("events/row-2"));
        assertThat(writer.getParkedEntries()).isZero();
    }

    @Test
    void anEnsureFailingPartWayThroughLeavesTheTablesItDidNotReachOwed() throws Exception {
        // Two attempts, so the tables the failed pass did not reach have exactly one attempt left:
        // a repair that dropped them would spend it re-applying against a table nothing created,
        // and fail. The budget is what makes the omission visible — it self-heals given enough
        // attempts, which is precisely why a looser one would not fail on the omission.
        admin.onEnsure = () -> factory.batcherFor(lastEnsured()).tableMissing = false;
        admin.ensureFailures.add(new IOException("the admin was unavailable"));
        BigtableWriter<String> writer =
                multiTableWriter(FailureHandler.failJob(), new RetrySchedule(1, 1, 2, 0));
        factory.batcherFor(TABLE).tableMissing = true;
        factory.batcherFor(OTHER_TABLE).tableMissing = true;

        writer.write("orders/row-1", TestContexts.NO_OP);
        writer.write("events/row-2", TestContexts.NO_OP);
        writer.flush(false);

        // The first attempt's ensure of the first table threw, so both tables were still owed; the
        // second attempt ensured both.
        assertThat(admin.ensured).containsExactly(TABLE, TABLE, OTHER_TABLE);
        assertThat(writer.getParkedEntries()).isZero();
    }

    @Test
    void theNextWriteRepairsAParkedIncident() throws Exception {
        admin.onEnsure = () -> batcher.tableMissing = false;
        // A cap of one makes write() yield, which is how a parked incident can exist between two
        // writes at all: the failure mails run inside awaitCapacity.
        BigtableWriter<String> writer =
                writer(
                        BigtableWriterOptions.builder().maxInFlightEntries(1).build(),
                        FailureHandler.failJob(),
                        CreateDisposition.CREATE_IF_NEEDED,
                        CREATE_OPTIONS);
        batcher.tableMissing = true;

        writer.write("row-1", TestContexts.NO_OP);
        // The SDK side of the fake: the batcher's own threshold or timer sends the batch without
        // the writer asking, which is how a NOT_FOUND surfaces between checkpoints.
        batcher.sendOutstanding();
        // This write runs the failure mail (parking row-1) while waiting for capacity; the park
        // did not exist when the write began, so the repair belongs to the next call.
        writer.write("row-2", TestContexts.NO_OP);
        assertThat(admin.ensured).isEmpty();
        assertThat(writer.getParkedEntries()).isEqualTo(1);

        writer.write("row-3", TestContexts.NO_OP);

        // The repair drained row-2 into the park too (still missing until the ensure), then
        // created the table and re-applied both.
        assertThat(admin.ensured).containsExactly(TABLE);
        assertThat(writer.getParkedEntries()).isZero();

        writer.flush(false);
        assertThat(batcher.sentRowKeys())
                .containsExactly(
                        List.of("row-1"),
                        List.of("row-2"),
                        List.of("row-1", "row-2"),
                        List.of("row-3"));
    }

    @Test
    void budgetExhaustionFailsWithTheCauseAndTheUndeclaredFamilyHint() throws Exception {
        // No onEnsure hook: the ensure "succeeds" but the service keeps answering NOT_FOUND —
        // which is exactly what a mutation naming an undeclared family produces forever.
        BigtableWriter<String> writer = writer(FailureHandler.failJob());
        batcher.tableMissing = true;

        writer.write("row-1", TestContexts.NO_OP);

        assertThatThrownBy(() -> writer.flush(false))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("5 attempt(s)")
                .hasMessageContaining("tableCreateOptions")
                .hasStackTraceContaining("scripted missing table");
        // Once per repair, however many attempts the budget allowed: a succeeded ensure is not
        // repeated.
        assertThat(admin.ensured).hasSize(1);
        // The initial park plus one per failed re-application: each is a fresh give-up, per the
        // per-attempt counting rule.
        assertThat(metricGroup.counterValue("errorClass", "NOT_FOUND", "errors")).isEqualTo(6);
    }

    @Test
    void anUndeclaredMissingFamilyFailsAfterTheFirstPostEnsureVerdict() throws Exception {
        RecordingHandler handler = new RecordingHandler();
        BigtableWriter<String> writer = writerForFamilies(handler, "undeclared");
        batcher.columnFamilyMissingThroughSends = Integer.MAX_VALUE;

        writer.write("row-1", TestContexts.NO_OP);

        assertThatThrownBy(() -> writer.flush(false))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Bigtable table p.i.orders")
                .hasMessageContaining("column families [undeclared]")
                .hasMessageContaining("tableCreateOptions")
                .hasStackTraceContaining(BigtableErrorClassifier.MISSING_COLUMN_FAMILY_PHRASE);
        // The initial verdict, one ensure and one re-application: the remaining four attempts and
        // their backoffs are skipped because creation cannot add an undeclared family.
        assertThat(admin.ensured).containsExactly(TABLE);
        assertThat(batcher.sentRowKeys()).containsExactly(List.of("row-1"), List.of("row-1"));
        assertThat(metricGroup.counterValue("errorClass", "NOT_FOUND", "errors")).isEqualTo(2);
        assertThat(handler.handled).isEmpty();
    }

    @Test
    void aDeclaredFamilyStillUsesTheRecoveryBudgetWhileMetadataPropagates() throws Exception {
        BigtableWriter<String> writer = writerForFamilies(FailureHandler.failJob(), "cf");
        batcher.columnFamilyMissingThroughSends = 2;

        writer.write("row-1", TestContexts.NO_OP);
        writer.flush(false);

        assertThat(admin.ensured).containsExactly(TABLE);
        assertThat(batcher.sentRowKeys())
                .containsExactly(List.of("row-1"), List.of("row-1"), List.of("row-1"));
        assertThat(writer.getParkedEntries()).isZero();
    }

    @Test
    void anExistingUndeclaredFamilyIsNotBlamedForADeclaredFamilyPropagating() throws Exception {
        admin.result = TableAdmin.EnsureResult.familiesAdded(1, Set.of("cf", "legacy"));
        BigtableWriter<String> writer = writerForFamilies(FailureHandler.failJob(), "cf", "legacy");
        batcher.columnFamilyMissingThroughSends = 2;

        writer.write("row-1", TestContexts.NO_OP);
        writer.flush(false);

        assertThat(admin.ensured).containsExactly(TABLE);
        assertThat(batcher.sentRowKeys())
                .containsExactly(List.of("row-1"), List.of("row-1"), List.of("row-1"));
        assertThat(writer.getParkedEntries()).isZero();
    }

    @Test
    void aMissingFamilyReportedForOneEntryRepairsOnlyThatEntry() throws Exception {
        // The service's answer on 2026-09-26 (#1534): the entry naming the missing family fails and
        // the rest of its request is applied. The repair re-applies what failed, not the request
        // it travelled in. The failing entry is written first, so the other entry's success is
        // handled after the failure has parked for repair, and must not settle that repair.
        TableCreateOptions createOptions =
                TableCreateOptions.builder().columnFamily("cf").columnFamily("added").build();
        admin.result = TableAdmin.EnsureResult.familiesAdded(1, Set.of("cf", "added"));
        admin.onEnsure = batcher.missingFamilies::clear;
        RecordingHandler handler = new RecordingHandler();
        BigtableWriter<String> writer =
                writerSplittingFamilies(
                        handler, CreateDisposition.CREATE_IF_NEEDED, createOptions, "added");
        batcher.missingFamilies.add("added");

        writer.write("bad", TestContexts.NO_OP);
        writer.write("good", TestContexts.NO_OP);
        writer.flush(false);

        assertThat(admin.ensured).containsExactly(TABLE);
        assertThat(admin.ensureOptions).containsExactly(createOptions);
        assertThat(batcher.sentRowKeys()).containsExactly(List.of("bad", "good"), List.of("bad"));
        assertThat(metricGroup.counterValue("numRecordsSend")).isEqualTo(2);
        assertThat(metricGroup.counterValue("errorClass", "NOT_FOUND", "errors")).isEqualTo(1);
        assertThat(metricGroup.counterValue("columnFamiliesAdded")).isEqualTo(1);
        assertThat(metricGroup.counterValue("tablesCreated")).isZero();
        assertThat(handler.handled).isEmpty();
        assertThat(writer.getParkedEntries()).isZero();
        assertThat(writer.getInFlightEntries()).isZero();
    }

    @Test
    void createNeverFailsOnAMissingFamilyReportedForOneEntry() throws Exception {
        RecordingHandler handler = new RecordingHandler();
        BigtableWriter<String> writer =
                writerSplittingFamilies(handler, CreateDisposition.CREATE_NEVER, null, "absent");
        batcher.missingFamilies.add("absent");

        writer.write("bad", TestContexts.NO_OP);
        writer.write("good", TestContexts.NO_OP);
        // The batcher's own threshold or timer sends the request, and the idle mailbox runs both
        // completions between records: the failure first, then the other entry's success. A drain
        // inside flush would stop at the failure, so this is the order in which a success can
        // follow a recorded failure, and it must not clear it.
        batcher.sendOutstanding();
        mailbox.drain();

        assertThatThrownBy(() -> writer.flush(false))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("createDisposition is CREATE_NEVER")
                .hasStackTraceContaining("Error while mutating the row 'bad'")
                .hasStackTraceContaining(BigtableErrorClassifier.MISSING_COLUMN_FAMILY_PHRASE);
        assertThat(admin.ensured).isEmpty();
        assertThat(batcher.sentRowKeys()).containsExactly(List.of("bad", "good"));
        assertThat(metricGroup.counterValue("errorClass", "NOT_FOUND", "errors")).isEqualTo(1);
        assertThat(handler.handled).isEmpty();
        assertThat(writer.getParkedEntries()).isZero();
    }

    @Test
    void anUndeclaredFamilyReportedForOneEntryFailsAfterReapplyingOnlyThatEntry() throws Exception {
        // No onEnsure hook, and the ensure finds the table with only the declared family: the
        // undeclared one stays missing. The other entry was applied at the first send, so only the
        // failing entry is re-applied, and its post-ensure verdict is what fails the flush.
        admin.result = TableAdmin.EnsureResult.familiesAdded(0, Set.of("cf"));
        RecordingHandler handler = new RecordingHandler();
        BigtableWriter<String> writer =
                writerSplittingFamilies(
                        handler, CreateDisposition.CREATE_IF_NEEDED, CREATE_OPTIONS, "undeclared");
        batcher.missingFamilies.add("undeclared");

        writer.write("good", TestContexts.NO_OP);
        writer.write("bad", TestContexts.NO_OP);

        assertThatThrownBy(() -> writer.flush(false))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("column families [undeclared]")
                .hasMessageContaining("tableCreateOptions")
                .hasStackTraceContaining("Error while mutating the row 'bad'");
        assertThat(admin.ensured).containsExactly(TABLE);
        assertThat(batcher.sentRowKeys()).containsExactly(List.of("good", "bad"), List.of("bad"));
        assertThat(metricGroup.counterValue("errorClass", "NOT_FOUND", "errors")).isEqualTo(2);
        assertThat(handler.handled).isEmpty();
    }

    @Test
    void aTransientlyFailingEnsureSpendsAnAttemptRatherThanTheJob() throws Exception {
        // The admin client retries neither of its RPCs, so the recovery schedule is the only
        // thing standing between one transient creation failure and a restart.
        admin.ensureFailures.add(new IOException("one transient admin failure"));
        admin.onEnsure = () -> batcher.tableMissing = false;
        BigtableWriter<String> writer = writer(FailureHandler.failJob());
        batcher.tableMissing = true;

        writer.write("row-1", TestContexts.NO_OP);
        writer.flush(false);

        assertThat(admin.ensured).hasSize(2);
        assertThat(metricGroup.counterValue("tablesCreated")).isEqualTo(1);
        assertThat(writer.getParkedEntries()).isZero();
    }

    @Test
    void aPersistentlyFailingEnsureExhaustsTheBudgetWithItsFailure() throws Exception {
        IOException failure = new IOException("admin boom");
        for (int i = 0; i < FAST_SCHEDULE.maxAttempts(); i++) {
            admin.ensureFailures.add(failure);
        }
        RecordingHandler handler = new RecordingHandler();
        BigtableWriter<String> writer = writer(handler);
        batcher.tableMissing = true;

        writer.write("row-1", TestContexts.NO_OP);

        assertThatThrownBy(() -> writer.flush(false)).isSameAs(failure);
        // One ensure per attempt, none repeated after success (none succeeded).
        assertThat(admin.ensured).hasSize(FAST_SCHEDULE.maxAttempts());
        // Abandoned rather than routed: the checkpoint did not complete, so the restart replays
        // the record. A handler that may drop must not see a failure creation could have fixed.
        assertThat(handler.handled).isEmpty();
        assertThat(writer.getParkedEntries()).isEqualTo(1);
        // The reporter-visible gauge covers the repair queue, not only the isolation park.
        assertThat(metricGroup.<Integer>gaugeValue("parkedEntries")).isEqualTo(1);
        assertThat(metricGroup.counterValue("tablesCreated")).isZero();
    }

    @Test
    void aLostRaceCountsFamiliesAddedRatherThanTablesCreated() throws Exception {
        admin.result = TableAdmin.EnsureResult.familiesAdded(2, Set.of("cf", "added-1", "added-2"));
        admin.onEnsure = () -> batcher.tableMissing = false;
        BigtableWriter<String> writer = writer(FailureHandler.failJob());
        batcher.tableMissing = true;

        writer.write("row-1", TestContexts.NO_OP);
        writer.flush(false);

        assertThat(metricGroup.counterValue("tablesCreated")).isZero();
        assertThat(metricGroup.counterValue("columnFamiliesAdded")).isEqualTo(2);
    }

    @Test
    void aRepairedBatchWithAGenuinelyInvalidEntryHandsItToTheIsolationPass() throws Exception {
        admin.onEnsure = () -> batcher.tableMissing = false;
        batcher.rejectedRowKeys.add("bad");
        RecordingHandler handler = new RecordingHandler();
        BigtableWriter<String> writer = writer(handler);
        batcher.tableMissing = true;

        writer.write("good", TestContexts.NO_OP);
        writer.write("bad", TestContexts.NO_OP);
        writer.flush(false);

        // One incident, two mechanisms in order: the repair creates the table and re-applies the
        // batch; the re-application's request-level INVALID_ARGUMENT parks both entries for
        // isolation, whose solos then split collateral damage from the true rejection.
        assertThat(admin.ensured).containsExactly(TABLE);
        assertThat(handler.handled)
                .extracting(failed -> failed.getRowKey().toStringUtf8())
                .containsExactly("bad");
        assertThat(batcher.sentRowKeys())
                .containsExactly(
                        List.of("good", "bad"),
                        List.of("good", "bad"),
                        List.of("good"),
                        List.of("bad"));
        assertThat(writer.getParkedEntries()).isZero();
    }

    @Test
    void aSoloNotFoundMigratesToTheRepairQueueWithoutTrippingTheIsolationInvariant()
            throws Exception {
        // The table vanishes mid-flush: the first request draws the request-level
        // INVALID_ARGUMENT, and every later one — the isolation pass's solos — meets NOT_FOUND.
        // The solos must migrate to the repair queue rather than re-park for isolation, or the
        // pass's invariant tripwire would fail a repairable incident.
        admin.onEnsure =
                () -> {
                    batcher.tableMissing = false;
                    batcher.tableMissingAfterSends = Integer.MAX_VALUE;
                };
        batcher.rejectedRowKeys.add("bad");
        batcher.tableMissingAfterSends = 1;
        RecordingHandler handler = new RecordingHandler();
        BigtableWriter<String> writer = writer(handler);

        writer.write("good", TestContexts.NO_OP);
        writer.write("bad", TestContexts.NO_OP);
        writer.flush(false);

        assertThat(admin.ensured).containsExactly(TABLE);
        assertThat(handler.handled)
                .extracting(failed -> failed.getRowKey().toStringUtf8())
                .containsExactly("bad");
        // Batch rejected; both solos meet NOT_FOUND and migrate; the repair re-applies both; the
        // re-application is rejected over "bad" again; the second pass's solos settle it.
        assertThat(batcher.sentRowKeys())
                .containsExactly(
                        List.of("good", "bad"),
                        List.of("good"),
                        List.of("bad"),
                        List.of("good", "bad"),
                        List.of("good"),
                        List.of("bad"));
        assertThat(writer.getParkedEntries()).isZero();
    }

    @Test
    void createNeverFailsWithTheDispositionHintAndCreatesNothing() throws Exception {
        RecordingHandler handler = new RecordingHandler();
        BigtableWriter<String> writer =
                writer(
                        BigtableWriterOptions.defaults(),
                        handler,
                        CreateDisposition.CREATE_NEVER,
                        null);
        batcher.tableMissing = true;

        writer.write("row-1", TestContexts.NO_OP);

        assertThatThrownBy(() -> writer.flush(false))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("createDisposition is CREATE_NEVER");
        assertThat(admin.ensured).isEmpty();
        assertThat(handler.handled).isEmpty();
        assertThat(writer.getParkedEntries()).isZero();
    }

    @Test
    void aMissingTargetThroughAViewFailsNamingTheViewAndRepairsNothing() throws Exception {
        authorizedViewId = "v";
        RecordingHandler handler = new RecordingHandler();
        BigtableWriter<String> writer =
                writer(
                        BigtableWriterOptions.defaults(),
                        handler,
                        CreateDisposition.CREATE_NEVER,
                        null);
        batcher.tableMissing = true;

        writer.write("row-1", TestContexts.NO_OP);

        assertThatThrownBy(() -> writer.flush(false))
                .isInstanceOf(IOException.class)
                .hasMessage(
                        "A mutation of Bigtable table "
                                + TABLE
                                + " through authorized view v failed because the table, the"
                                + " authorized view or one of its column families does not exist,"
                                + " and a sink writing through a view creates none of them.");
        assertThat(admin.ensured).isEmpty();
        assertThat(writer.getParkedEntries()).isZero();
    }

    @ParameterizedTest
    @EnumSource(CreateDisposition.class)
    void aMissingApplicationProfileFailsUnderEitherDispositionWithoutARepair(
            CreateDisposition disposition) throws Exception {
        // #2215: the service answers NOT_FOUND for a profile the instance lacks, as it does for a
        // missing table. Creating the table cannot supply the profile, so a repair would ensure a
        // table that exists, re-apply into the same NOT_FOUND, and fail only once the recovery
        // budget ran out, with a message blaming the table.
        RecordingHandler handler = new RecordingHandler();
        BigtableWriter<String> writer =
                writer(
                        BigtableWriterOptions.builder().build(),
                        handler,
                        disposition,
                        disposition == CreateDisposition.CREATE_IF_NEEDED ? CREATE_OPTIONS : null);
        batcher.missingAppProfile = "no-such-profile";

        writer.write("row-1", TestContexts.NO_OP);
        writer.write("row-2", TestContexts.NO_OP);

        assertThatThrownBy(() -> writer.flush(false))
                .isInstanceOf(IOException.class)
                .hasMessage(
                        "A mutation of Bigtable table "
                                + TABLE
                                + " failed because its instance has no application profile"
                                + " 'no-such-profile', and no createDisposition creates one.")
                .hasStackTraceContaining("Profile no-such-profile not found.");
        assertThat(admin.ensured).isEmpty();
        // One request and no re-application: nothing was parked for a repair to send again.
        assertThat(batcher.sentRowKeys()).containsExactly(List.of("row-1", "row-2"));
        assertThat(handler.handled).isEmpty();
        assertThat(writer.getParkedEntries()).isZero();
    }

    @Test
    void closeClearsTheRepairQueueAndClosesTheAdmin() throws Exception {
        IOException failure = new IOException("admin boom");
        for (int i = 0; i < FAST_SCHEDULE.maxAttempts(); i++) {
            admin.ensureFailures.add(failure);
        }
        BigtableWriter<String> writer = writer(FailureHandler.failJob());
        batcher.tableMissing = true;
        writer.write("row-1", TestContexts.NO_OP);
        assertThatThrownBy(() -> writer.flush(false)).isSameAs(failure);
        assertThat(writer.getParkedEntries()).isEqualTo(1);

        writer.close();

        assertThat(writer.getParkedEntries()).isZero();
        assertThat(admin.closeCalls).isEqualTo(1);
        assertThat(batcher.closeCalls).isEqualTo(1);
    }

    @Test
    void theAdminIsClosedEvenWhenTheBatcherCloseThrows() throws Exception {
        batcher.closeFailure = new IllegalStateException("batcher close boom");
        BigtableWriter<String> writer = writer(FailureHandler.failJob());
        // A batcher exists only for a table a record was routed to, so the failing close this test
        // is about needs one record first.
        writer.write("row-1", TestContexts.NO_OP);

        assertThatThrownBy(writer::close).isSameAs(batcher.closeFailure);

        assertThat(admin.closeCalls).isEqualTo(1);
    }

    @Test
    void typedDestinationsAreValidatedBeforeSubmissionOncePerActiveDestination() throws Exception {
        TableCreateOptions types =
                TableCreateOptions.builder()
                        .columnFamily("cf", ColumnFamilyType.INT64_SUM, null)
                        .build();
        RecordingHandler handler = new RecordingHandler();
        try (BigtableWriter<String> writer =
                writer(
                        BigtableWriterOptions.builder().build(),
                        handler,
                        CreateDisposition.CREATE_IF_NEEDED,
                        types,
                        (element, context) -> element.startsWith("events/") ? OTHER_TABLE : TABLE,
                        FAST_SCHEDULE)) {
            writer.write("orders/1", TestContexts.NO_OP);
            writer.write("orders/2", TestContexts.NO_OP);
            admin.validationFailure = new IllegalStateException("column family type mismatch");
            assertThatThrownBy(() -> writer.write("events/3", TestContexts.NO_OP))
                    .isSameAs(admin.validationFailure);
            assertThat(admin.validated).containsExactly(TABLE, OTHER_TABLE);
            assertThat(admin.expectedTypes).containsOnly(types.getColumnFamilyTypes());
            assertThat(admin.allowedMissing).containsOnly(true);
            assertThat(factory.batcherFor(OTHER_TABLE).sentRowKeys()).isEmpty();
            assertThat(writer.getInFlightEntries()).isEqualTo(2);
            assertThat(handler.handled).isEmpty();
            assertThat(admin.ensured).isEmpty();
            writer.flush(false);
            assertThat(batcher.sentRowKeys()).containsExactly(List.of("orders/1", "orders/2"));
        }
    }

    @Test
    void aggregateStartupCreatesBeforeAnyRecordAndCountsItsResult() throws Exception {
        TableCreateOptions types =
                TableCreateOptions.builder()
                        .columnFamily("cf", ColumnFamilyType.INT64_SUM, null)
                        .build();
        admin.result = TableAdmin.EnsureResult.familiesAdded(1, Set.of("cf"));
        try (BigtableWriter<String> writer =
                writer(
                        BigtableWriterOptions.builder().build(),
                        FailureHandler.failJob(),
                        CreateDisposition.CREATE_IF_NEEDED,
                        types)) {
            writer.prepareTable(TABLE, types);
            assertThat(admin.ensured).containsExactly(TABLE);
            assertThat(metricGroup.counterValue("columnFamiliesAdded")).isEqualTo(1);
            assertThat(metricGroup.counterValue("tablesCreated")).isZero();
            assertThat(writer.getInFlightEntries()).isZero();
            writer.write("r", TestContexts.NO_OP);
            writer.flush(false);
            assertThat(admin.validated).isEmpty();
            assertThat(batcher.sentRowKeys()).containsExactly(List.of("r"));
        }
    }

    @Test
    void aggregateStartupWithCreateNeverRequiresEveryFamilyWithoutCreating() throws Exception {
        TableCreateOptions types =
                TableCreateOptions.builder()
                        .columnFamily("cf", ColumnFamilyType.INT64_SUM, null)
                        .build();
        try (BigtableWriter<String> writer =
                writer(
                        BigtableWriterOptions.builder().build(),
                        FailureHandler.failJob(),
                        CreateDisposition.CREATE_NEVER,
                        null)) {
            admin.validationFailure = new IllegalStateException("missing cf");
            assertThatThrownBy(() -> writer.prepareTable(TABLE, types))
                    .isSameAs(admin.validationFailure);
            assertThat(admin.validated).containsExactly(TABLE);
            assertThat(admin.allowedMissing).containsExactly(false);
            assertThat(admin.ensured).isEmpty();
            assertThat(writer.getInFlightEntries()).isZero();
        }
    }

    @Test
    void ordinaryRawWritesDoNotReadSchemaBeforeSending() throws Exception {
        try (BigtableWriter<String> writer = writer(FailureHandler.failJob())) {
            writer.write("r", TestContexts.NO_OP);
            writer.flush(false);
            assertThat(admin.validated).isEmpty();
            assertThat(admin.ensured).isEmpty();
        }
    }

    private BigtableWriter<String> writer(FailureHandler<? super FailedMutation> handler) {
        return writer(
                BigtableWriterOptions.defaults(),
                handler,
                CreateDisposition.CREATE_IF_NEEDED,
                CREATE_OPTIONS);
    }

    private BigtableWriter<String> writer(
            BigtableWriterOptions options,
            FailureHandler<? super FailedMutation> handler,
            CreateDisposition disposition,
            TableCreateOptions createOptions) {
        return writer(
                options,
                handler,
                disposition,
                createOptions,
                (element, context) -> TABLE,
                FAST_SCHEDULE);
    }

    private BigtableWriter<String> writerForFamilies(
            FailureHandler<? super FailedMutation> handler, String... families) {
        return writer(
                BigtableWriterOptions.defaults(),
                handler,
                CreateDisposition.CREATE_IF_NEEDED,
                CREATE_OPTIONS,
                (element, context) -> TABLE,
                FAST_SCHEDULE,
                families);
    }

    /**
     * A writer whose record {@code good} sets a cell in {@code cf} and whose every other record
     * sets one in {@code otherFamily}, so one request can carry an entry naming a family the table
     * has beside one naming a family it lacks.
     */
    private BigtableWriter<String> writerSplittingFamilies(
            FailureHandler<? super FailedMutation> handler,
            CreateDisposition disposition,
            TableCreateOptions createOptions,
            String otherFamily) {
        return writer(
                BigtableWriterOptions.defaults(),
                handler,
                disposition,
                createOptions,
                (element, context) -> TABLE,
                FAST_SCHEDULE,
                (element, context) ->
                        RowMutationEntry.create(element)
                                .setCell(
                                        "good".equals(element) ? "cf" : otherFamily, "q", element));
    }

    /** The table the admin was last asked to ensure, for a hook clearing only that table's flag. */
    private TableDestination lastEnsured() {
        return admin.ensured.get(admin.ensured.size() - 1);
    }

    private BigtableWriter<String> multiTableWriter(
            FailureHandler<? super FailedMutation> handler) {
        return multiTableWriter(handler, FAST_SCHEDULE);
    }

    /**
     * A writer routing a row key prefixed {@code events/} to {@link #OTHER_TABLE}, everything else
     * to {@link #TABLE}.
     */
    private BigtableWriter<String> multiTableWriter(
            FailureHandler<? super FailedMutation> handler, RetrySchedule schedule) {
        return writer(
                BigtableWriterOptions.defaults(),
                handler,
                CreateDisposition.CREATE_IF_NEEDED,
                CREATE_OPTIONS,
                (element, context) -> element.startsWith("events/") ? OTHER_TABLE : TABLE,
                schedule);
    }

    private BigtableWriter<String> writer(
            BigtableWriterOptions options,
            FailureHandler<? super FailedMutation> handler,
            CreateDisposition disposition,
            TableCreateOptions createOptions,
            DestinationResolver<String> resolver,
            RetrySchedule schedule) {
        return writer(options, handler, disposition, createOptions, resolver, schedule, "cf");
    }

    private BigtableWriter<String> writer(
            BigtableWriterOptions options,
            FailureHandler<? super FailedMutation> handler,
            CreateDisposition disposition,
            TableCreateOptions createOptions,
            DestinationResolver<String> resolver,
            RetrySchedule schedule,
            String... families) {
        return writer(
                options,
                handler,
                disposition,
                createOptions,
                resolver,
                schedule,
                (element, context) -> {
                    RowMutationEntry entry = RowMutationEntry.create(element);
                    for (String family : families) {
                        entry.setCell(family, "q", element);
                    }
                    return entry;
                });
    }

    private BigtableWriter<String> writer(
            BigtableWriterOptions options,
            FailureHandler<? super FailedMutation> handler,
            CreateDisposition disposition,
            TableCreateOptions createOptions,
            DestinationResolver<String> resolver,
            RetrySchedule schedule,
            BigtableSerializationSchema<String> serializer) {
        BigtableSinkBuilder<String> builder =
                BigtableSink.<String>builder()
                        .destinationResolver(resolver)
                        .serializer(serializer)
                        .writerOptions(options)
                        .failedMutationHandler(handler)
                        .createDisposition(disposition);
        if (createOptions != null) {
            builder.tableCreateOptions(createOptions);
        }
        if (authorizedViewId != null) {
            builder.authorizedViewId(authorizedViewId);
        }
        BigtableMutateRowsSink<String> sink = (BigtableMutateRowsSink<String>) builder.build();
        return new BigtableWriter<>(
                sink.getConfig(),
                factory,
                admin,
                mailbox,
                metricGroup,
                schedule,
                System::nanoTime,
                STALL_WARN_AFTER_NANOS);
    }

    /** A handler that drops every mutation, recording what it saw. */
    private static final class RecordingHandler implements FailureHandler<FailedElement> {

        private final List<FailedMutation> handled = new ArrayList<>();

        @Override
        public void handle(FailedElement element) {
            handled.add((FailedMutation) element);
        }
    }
}
