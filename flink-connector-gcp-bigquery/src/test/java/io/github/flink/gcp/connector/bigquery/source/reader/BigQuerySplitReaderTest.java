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

package io.github.flink.gcp.connector.bigquery.source.reader;

import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsRemoval;
import org.apache.flink.connector.base.source.reader.splitreader.TestSplitsChanges;

import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import io.github.flink.gcp.connector.bigquery.source.TestRows;
import io.github.flink.gcp.connector.bigquery.source.split.ReadStreamSplit;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BigQuerySplitReaderTest {

    private static final String STREAM = "projects/p/locations/l/sessions/s/streams/one";

    private TestReaderMetrics metrics;

    @BeforeEach
    void setUp() {
        metrics = new TestReaderMetrics();
        ScriptedRowStreamOpener.reset(testId());
    }

    @Test
    void opensAtTheSplitsOffset() throws Exception {
        BigQuerySplitReader reader = reader(opener(10, 10), 100);
        reader.handleSplitsChanges(addition(split(4)));

        List<GenericRecord> rows = drain(reader);

        assertThat(ScriptedRowStreamOpener.offsets(testId())).containsExactly(4L);
        assertThat(names(rows))
                .containsExactly("row-4", "row-5", "row-6", "row-7", "row-8", "row-9");
    }

    @Test
    void capsEveryBatchEvenWhenOneBlockCarriesEverything() throws Exception {
        // The emulator answers a whole table in one block, so this is its shape as well as the
        // shape of a 128 MiB BigQuery block.
        BigQuerySplitReader reader = reader(opener(10, 10), 3);
        reader.handleSplitsChanges(addition(split(0)));

        List<Integer> batchSizes = new ArrayList<>();
        List<GenericRecord> rows = new ArrayList<>();
        drain(reader, rows, batchSizes);

        assertThat(batchSizes).startsWith(3, 3, 3, 1);
        assertThat(rows).hasSize(10);
    }

    @Test
    void capsAOneBlockResponseBySerializedBytesWithoutLosingTheDeferredRow() throws Exception {
        List<GenericRecord> sourceRows = TestRows.rows(4);
        long twoRows = serializedBytes(sourceRows.subList(0, 2));
        BigQuerySplitReader reader = reader(opener(4, 4), 100, twoRows);
        reader.handleSplitsChanges(addition(split(0)));

        List<Integer> batchSizes = new ArrayList<>();
        List<GenericRecord> rows = new ArrayList<>();
        drain(reader, rows, batchSizes);

        assertThat(batchSizes).startsWith(2, 2);
        assertThat(names(rows)).containsExactly("row-0", "row-1", "row-2", "row-3");
    }

    @Test
    void countsEachVariableWidthRowAtItsOwnSerializedSize() throws Exception {
        List<GenericRecord> sourceRows = TestRows.rows(3);
        sourceRows.get(0).put("name", "x");
        sourceRows.get(1).put("name", "x".repeat(64));
        sourceRows.get(2).put("name", "end");
        long firstRow = serializedBytes(sourceRows.subList(0, 1));
        long secondRow = serializedBytes(sourceRows.subList(1, 2));
        BigQuerySplitReader reader =
                reader(oneBlockOpener(TestRows.block(sourceRows)), 100, firstRow + secondRow - 1);
        reader.handleSplitsChanges(addition(split(0)));

        List<Integer> batchSizes = new ArrayList<>();
        List<GenericRecord> rows = new ArrayList<>();
        drain(reader, rows, batchSizes);

        assertThat(batchSizes).startsWith(1, 1, 1);
        assertThat(names(rows)).containsExactly("x", "x".repeat(64), "end");
    }

    @Test
    void countsTheByteBudgetAcrossResponseBlocks() throws Exception {
        List<GenericRecord> sourceRows = TestRows.rows(5);
        long threeRows = serializedBytes(sourceRows.subList(0, 3));
        BigQuerySplitReader reader = reader(opener(5, 2), 100, threeRows);
        reader.handleSplitsChanges(addition(split(0)));

        List<Integer> batchSizes = new ArrayList<>();
        List<GenericRecord> rows = new ArrayList<>();
        drain(reader, rows, batchSizes);

        assertThat(batchSizes).startsWith(3, 2);
        assertThat(names(rows)).containsExactly("row-0", "row-1", "row-2", "row-3", "row-4");
    }

    @Test
    void emitsARowLargerThanTheByteTargetByItself() throws Exception {
        BigQuerySplitReader reader = reader(opener(3, 3), 100, 1);
        reader.handleSplitsChanges(addition(split(0)));

        List<Integer> batchSizes = new ArrayList<>();
        List<GenericRecord> rows = new ArrayList<>();
        drain(reader, rows, batchSizes);

        assertThat(batchSizes).startsWith(1, 1, 1);
        assertThat(names(rows)).containsExactly("row-0", "row-1", "row-2");
    }

    @Test
    void reportsTheSplitFinishedInTheFetchThatReachesTheEnd() throws Exception {
        BigQuerySplitReader reader = reader(opener(2, 10), 100);
        reader.handleSplitsChanges(addition(split(0)));

        RecordsWithSplitIds<GenericRecord> records = reader.fetch();

        assertThat(count(records)).isEqualTo(2);
        assertThat(records.finishedSplits()).containsExactly(STREAM);
    }

    @Test
    void reportsTheSplitFinishedOnTheNextFetchWhenTheCapEndedTheBatch() throws Exception {
        // The cap stops the batch exactly at the last row, so this fetch cannot know the stream
        // ended; the next one asks and finds out.
        BigQuerySplitReader reader = reader(opener(2, 10), 2);
        reader.handleSplitsChanges(addition(split(0)));

        RecordsWithSplitIds<GenericRecord> first = reader.fetch();
        assertThat(count(first)).isEqualTo(2);
        assertThat(first.finishedSplits()).isEmpty();

        assertThat(reader.fetch().finishedSplits()).containsExactly(STREAM);
    }

    @Test
    void reportsASplitRestoredAtTheStreamsRowCountFinished() throws Exception {
        // The window a checkpoint can land in: every row emitted, the split not yet recorded as
        // finished. BigQuery answers such a read with an empty stream and no error (measured
        // 2026-08-09), and that is the whole of the handling — there is no flag to mark.
        BigQuerySplitReader reader = reader(opener(10, 10), 100);
        reader.handleSplitsChanges(addition(split(10)));

        RecordsWithSplitIds<GenericRecord> records = reader.fetch();

        assertThat(count(records)).isZero();
        assertThat(records.finishedSplits()).containsExactly(STREAM);
        assertThat(ScriptedRowStreamOpener.offsets(testId())).containsExactly(10L);
    }

    @Test
    void reopensPastTheRowsAlreadyHandedOverAfterAWakeUp() throws Exception {
        // The cap and the block size are deliberately unaligned — three rows taken out of a block
        // of four — so the reopen has to discard the row left in the cursor. Aligned, the discard
        // would be a no-op and removing it would go unnoticed until a job read a row twice.
        BigQuerySplitReader reader = reader(opener(10, 4), 3);
        reader.handleSplitsChanges(addition(split(0)));

        RecordsWithSplitIds<GenericRecord> first = reader.fetch();
        assertThat(count(first)).isEqualTo(3);

        reader.wakeUp();
        List<GenericRecord> rest = drain(reader);

        // Reopened at three, not at zero: the rows already handed over must not be read again, and
        // the fourth row of the first block must not be handed over from the stale cursor.
        assertThat(ScriptedRowStreamOpener.offsets(testId())).containsExactly(0L, 3L);
        assertThat(names(rest))
                .containsExactly("row-3", "row-4", "row-5", "row-6", "row-7", "row-8", "row-9");
    }

    @Test
    void discardsADeferredRowBeforeReopeningAtTheDeliveredOffset() throws Exception {
        long oneRow = serializedBytes(TestRows.rows(1));
        BigQuerySplitReader reader = reader(opener(4, 4), 100, oneRow + 1);
        reader.handleSplitsChanges(addition(split(0)));

        RecordsWithSplitIds<GenericRecord> first = reader.fetch();
        assertThat(names(collectInto(first))).containsExactly("row-0");

        reader.wakeUp();
        List<GenericRecord> rest = drain(reader);

        assertThat(ScriptedRowStreamOpener.offsets(testId())).containsExactly(0L, 1L);
        assertThat(names(rest)).containsExactly("row-1", "row-2", "row-3");
    }

    @Test
    void handsOverWhatItDecodedWhenAWakeUpCancelsACallInFlight() throws Exception {
        // The other half of wakeUp(): the call is already in flight when it lands, so next() throws
        // and the batch decoded so far still has to reach the task thread.
        WakingOpener opener = new WakingOpener();
        BigQuerySplitReader reader =
                new BigQuerySplitReader(opener, 100, Long.MAX_VALUE, null, metrics.metrics());
        opener.wakeOn(reader);
        reader.handleSplitsChanges(addition(split(0)));

        RecordsWithSplitIds<GenericRecord> records = reader.fetch();

        assertThat(names(collectInto(records))).containsExactly("row-0", "row-1");
        assertThat(records.finishedSplits()).isEmpty();
    }

    @Test
    void countsRowsAndBytesAsBlocksArrive() throws Exception {
        BigQuerySplitReader reader = reader(opener(6, 3), 100);
        reader.handleSplitsChanges(addition(split(0)));

        drain(reader);

        // Named by string literal, never by the constant: a constant is inlined into the test at
        // compile time, so comparing it against itself would pass for any value.
        assertThat(metrics.counter("rowsRead")).isEqualTo(6);
        assertThat(metrics.counter("bytesRead")).isPositive();
    }

    @Test
    void wrapsAReadFailureWithTheStreamAndOffset() {
        RowStreamOpener failing =
                new RowStreamOpener() {
                    private static final long serialVersionUID = 1L;

                    @Override
                    public RowStream open(String streamName, long offset) {
                        return new RowStream() {
                            @Override
                            public com.google.cloud.bigquery.storage.v1.ReadRowsResponse next() {
                                throw new IllegalStateException("boom");
                            }

                            @Override
                            public void cancel() {}

                            @Override
                            public void close() {}
                        };
                    }

                    @Override
                    public void close() {}
                };
        BigQuerySplitReader reader =
                new BigQuerySplitReader(failing, 10, Long.MAX_VALUE, null, metrics.metrics());
        reader.handleSplitsChanges(addition(split(7)));

        assertThatThrownBy(reader::fetch)
                .isInstanceOf(IOException.class)
                .hasMessageContaining(STREAM)
                .hasMessageContaining("offset 7");
    }

    @Test
    void dropsARemovedSplitWithoutReadingIt() throws Exception {
        BigQuerySplitReader reader = reader(opener(10, 10), 100);
        reader.handleSplitsChanges(addition(split(0)));
        reader.handleSplitsChanges(new SplitsRemoval<>(Collections.singletonList(split(0))));

        RecordsWithSplitIds<GenericRecord> records = reader.fetch();

        assertThat(count(records)).isZero();
        assertThat(records.finishedSplits()).isEmpty();
        assertThat(ScriptedRowStreamOpener.offsets(testId())).isEmpty();
    }

    @Test
    void cancelsAStreamOpenedIntoAWakeUpThatArrivedFirst() throws Exception {
        // The narrow window in reopen(): the wake-up lands after the cancelled flag is cleared and
        // before the call exists, so it finds no stream to cancel. Without the re-check that
        // follows the open, the fetch below would block on a call nothing will ever interrupt.
        WakeOnOpenOpener opener = new WakeOnOpenOpener();
        BigQuerySplitReader reader =
                new BigQuerySplitReader(opener, 100, Long.MAX_VALUE, null, metrics.metrics());
        opener.wakeOn(reader);
        reader.handleSplitsChanges(addition(split(0)));

        RecordsWithSplitIds<GenericRecord> records = reader.fetch();

        assertThat(count(records)).isZero();
        assertThat(records.finishedSplits()).isEmpty();
        assertThat(opener.cancelled()).isTrue();
    }

    @Test
    void namesTheStatusCodeAReadFailureCarries() {
        BigQuerySplitReader reader =
                new BigQuerySplitReader(
                        throwingOpener(() -> new StatusRuntimeException(Status.UNAVAILABLE)),
                        10,
                        Long.MAX_VALUE,
                        null,
                        metrics.metrics());
        reader.handleSplitsChanges(addition(split(7)));

        assertThatThrownBy(reader::fetch)
                .isInstanceOf(IOException.class)
                .hasMessageContaining("status UNAVAILABLE");
    }

    @Test
    void explainsAFailureAgainstASessionThatHasAlreadyExpired() {
        BigQuerySplitReader reader =
                new BigQuerySplitReader(
                        throwingOpener(() -> new IllegalStateException("boom")),
                        10,
                        Long.MAX_VALUE,
                        null,
                        metrics.metrics());
        reader.handleSplitsChanges(addition(split(7, Instant.now().minusSeconds(60))));

        assertThatThrownBy(reader::fetch)
                .isInstanceOf(IOException.class)
                .hasMessageContaining("The read session expired at")
                .hasMessageContaining("six hours");
    }

    @Test
    void saysNothingAboutExpiryWhileTheSessionIsStillAlive() {
        // The control arm of the case above: the sentence is there because the session is past its
        // expiry, not merely because the split carries one.
        BigQuerySplitReader reader =
                new BigQuerySplitReader(
                        throwingOpener(() -> new IllegalStateException("boom")),
                        10,
                        Long.MAX_VALUE,
                        null,
                        metrics.metrics());
        reader.handleSplitsChanges(addition(split(7, Instant.now().plusSeconds(3600))));

        assertThatThrownBy(reader::fetch)
                .isInstanceOf(IOException.class)
                .hasMessageContaining(STREAM)
                .hasMessageNotContaining("expired");
    }

    @Test
    void handsOverNothingFromAFetchThatFailedPartWayThrough() {
        // The rows decoded before the failure were already counted into the reader's own offset,
        // and they must not reach the element queue: the batch dies with the exception, and the
        // reader that restarts opens at the offset the last checkpoint holds. Were a partial batch
        // to escape here, those rows would be emitted once now and again after the restart.
        AtomicInteger blocks = new AtomicInteger();
        RowStreamOpener opener =
                simpleOpener(
                        () -> {
                            if (blocks.getAndIncrement() == 0) {
                                return TestRows.blocks(TestRows.rows(0, 3), 3).get(0);
                            }
                            throw new IllegalStateException("boom");
                        });
        BigQuerySplitReader reader =
                new BigQuerySplitReader(opener, 10, Long.MAX_VALUE, null, metrics.metrics());
        reader.handleSplitsChanges(addition(split(0)));

        // Throwing is what discards the batch — there is no partial batch to inspect, because a
        // fetch either returns one or does not return. The row count is the control arm: it says
        // the block did arrive and three rows were decoded out of it, so the failure landed
        // mid-batch rather than before the reader had anything to lose.
        assertThatThrownBy(reader::fetch).isInstanceOf(IOException.class);
        assertThat(metrics.counter("rowsRead")).isEqualTo(3);
    }

    @Test
    void dropsTheActiveStreamWhenItsSplitIsRemoved() throws Exception {
        BigQuerySplitReader reader = reader(opener(10, 10), 3);
        reader.handleSplitsChanges(addition(split(0)));
        RecordsWithSplitIds<GenericRecord> first = reader.fetch();
        assertThat(count(first)).isEqualTo(3);

        reader.handleSplitsChanges(new SplitsRemoval<>(Collections.singletonList(split(0))));
        RecordsWithSplitIds<GenericRecord> after = reader.fetch();

        // Removed mid-read: nothing more is handed over, and the split is not reported finished —
        // the enumerator took it away, so nothing downstream is waiting on it. The open stream is
        // released too; dropped without a close, the ReadRows call would leak on every removal.
        assertThat(count(after)).isZero();
        assertThat(after.finishedSplits()).isEmpty();
        assertThat(ScriptedRowStreamOpener.offsets(testId())).containsExactly(0L);
        assertThat(ScriptedRowStreamOpener.streamCloses(testId())).isEqualTo(1);
    }

    @Test
    void stopsAtTheStreamRowLimitInsideABlockAndReleasesTheStream() throws Exception {
        // Blocks of four and a limit of six: the second block is cut, the third is never asked for.
        BigQuerySplitReader reader = limitedReader(opener(100, 4), 100, Long.MAX_VALUE, 6);
        reader.handleSplitsChanges(addition(split(0)));

        RecordsWithSplitIds<GenericRecord> records = reader.fetch();

        assertThat(records.finishedSplits()).containsExactly(STREAM);
        assertThat(names(collectInto(records)))
                .containsExactly("row-0", "row-1", "row-2", "row-3", "row-4", "row-5");
        assertThat(metrics.counter("rowsRead")).isEqualTo(8);
        assertThat(ScriptedRowStreamOpener.streamCloses(testId())).isEqualTo(1);
        assertThat(count(reader.fetch())).isZero();
    }

    @Test
    void countsTheStreamRowLimitAcrossFetchesAndAWakeUp() throws Exception {
        BigQuerySplitReader reader = limitedReader(opener(100, 4), 3, Long.MAX_VALUE, 7);
        reader.handleSplitsChanges(addition(split(0)));

        List<GenericRecord> rows = new ArrayList<>(collectInto(reader.fetch()));
        reader.wakeUp();
        List<Integer> batchSizes = new ArrayList<>();
        drain(reader, rows, batchSizes);

        assertThat(batchSizes).containsExactly(3, 1);
        // The reopened block ends at the limit, and the one after it is not asked for.
        assertThat(metrics.counter("rowsRead")).isEqualTo(8);
        assertThat(names(rows))
                .containsExactly("row-0", "row-1", "row-2", "row-3", "row-4", "row-5", "row-6");
        assertThat(ScriptedRowStreamOpener.offsets(testId())).containsExactly(0L, 3L);
    }

    @Test
    void countsARowDeferredByTheByteTargetAgainstTheStreamRowLimit() throws Exception {
        long oneRow = serializedBytes(TestRows.rows(1));
        BigQuerySplitReader reader = limitedReader(opener(10, 10), 100, oneRow + 1, 2);
        reader.handleSplitsChanges(addition(split(0)));

        assertThat(names(drain(reader))).containsExactly("row-0", "row-1");
    }

    @Test
    void readsOnlyWhatARestoredStreamHasLeftOfItsLimit() throws Exception {
        BigQuerySplitReader reader = limitedReader(opener(100, 4), 100, Long.MAX_VALUE, 6);
        reader.handleSplitsChanges(addition(split(4)));

        assertThat(names(drain(reader))).containsExactly("row-4", "row-5");
        assertThat(ScriptedRowStreamOpener.offsets(testId())).containsExactly(4L);
    }

    @Test
    void finishesAStreamRestoredAtItsLimitWithoutOpeningIt() throws Exception {
        BigQuerySplitReader reader = limitedReader(opener(100, 4), 100, Long.MAX_VALUE, 6);
        reader.handleSplitsChanges(addition(split(6)));

        RecordsWithSplitIds<GenericRecord> records = reader.fetch();

        assertThat(count(records)).isZero();
        assertThat(records.finishedSplits()).containsExactly(STREAM);
        assertThat(ScriptedRowStreamOpener.offsets(testId())).isEmpty();
    }

    @Test
    void countsTheStreamRowLimitForEachStreamOnItsOwn() throws Exception {
        // One subtask reads several streams in turn under a large limit. The first is shorter than
        // the limit, so a count carried over from it would cut the second early.
        String other = "projects/p/locations/l/sessions/s/streams/two";
        BigQuerySplitReader reader =
                limitedReader(
                        new ScriptedRowStreamOpener(
                                testId(),
                                Map.of(STREAM, new int[] {0, 3}, other, new int[] {100, 50}),
                                4),
                        100,
                        Long.MAX_VALUE,
                        5);
        reader.handleSplitsChanges(addition(split(0)));
        reader.handleSplitsChanges(
                addition(new ReadStreamSplit(other, 0, TestRows.SCHEMA_JSON, null)));

        assertThat(names(collectInto(reader.fetch()))).containsExactly("row-0", "row-1", "row-2");
        assertThat(names(collectInto(reader.fetch())))
                .containsExactly("row-100", "row-101", "row-102", "row-103", "row-104");
        assertThat(ScriptedRowStreamOpener.opens(testId()))
                .containsExactly(STREAM + "@0", other + "@0");
    }

    @Test
    void rejectsASplitsChangeShapeItDoesNotKnow() {
        BigQuerySplitReader reader = reader(opener(2, 2), 10);

        // A shape silently ignored would drop or retain splits at random when Flink adds one.
        assertThatThrownBy(
                        () ->
                                reader.handleSplitsChanges(
                                        TestSplitsChanges.unknown(
                                                Collections.singletonList(split(0)))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported split change");
    }

    @Test
    void aWakeUpBeforeAnyStreamIsOpenIsANoOp() throws Exception {
        BigQuerySplitReader reader = reader(opener(2, 2), 10);

        // The fetcher framework wakes readers on its own schedule, including one that has nothing
        // open yet — before the first split arrives, or between two splits.
        reader.wakeUp();

        reader.handleSplitsChanges(addition(split(0)));
        assertThat(names(drain(reader))).containsExactly("row-0", "row-1");
    }

    /** An opener whose stream throws what the supplier answers, instead of a block. */
    private static RowStreamOpener throwingOpener(Supplier<RuntimeException> failure) {
        return simpleOpener(
                () -> {
                    throw failure.get();
                });
    }

    /** An opener over a single stream whose blocks the supplier answers. */
    private static RowStreamOpener simpleOpener(Supplier<ReadRowsResponse> blocks) {
        return new RowStreamOpener() {
            private static final long serialVersionUID = 1L;

            @Override
            public RowStream open(String streamName, long offset) {
                return new RowStream() {
                    @Override
                    public ReadRowsResponse next() {
                        return blocks.get();
                    }

                    @Override
                    public void cancel() {}

                    @Override
                    public void close() {}
                };
            }

            @Override
            public void close() {}
        };
    }

    private static ReadStreamSplit split(long offset) {
        return split(offset, null);
    }

    private static ReadStreamSplit split(long offset, @Nullable Instant expireTime) {
        return new ReadStreamSplit(STREAM, offset, TestRows.SCHEMA_JSON, expireTime);
    }

    private static List<GenericRecord> collectInto(RecordsWithSplitIds<GenericRecord> records) {
        List<GenericRecord> rows = new ArrayList<>();
        collect(records, rows);
        return rows;
    }

    /** An opener that wakes the reader up while it is opening the call. */
    private static final class WakeOnOpenOpener implements RowStreamOpener {

        private static final long serialVersionUID = 1L;

        private transient BigQuerySplitReader reader;
        private final AtomicBoolean cancelled = new AtomicBoolean();

        void wakeOn(BigQuerySplitReader reader) {
            this.reader = reader;
        }

        boolean cancelled() {
            return cancelled.get();
        }

        @Override
        public RowStream open(String streamName, long offset) {
            reader.wakeUp();
            return new RowStream() {
                @Override
                public com.google.cloud.bigquery.storage.v1.ReadRowsResponse next() {
                    if (cancelled.get()) {
                        throw new IllegalStateException("cancelled");
                    }
                    return TestRows.block(TestRows.rows(2));
                }

                @Override
                public void cancel() {
                    cancelled.set(true);
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public void close() {}
    }

    /** An opener whose second block arrives only after the reader has been woken. */
    private static final class WakingOpener implements RowStreamOpener {

        private static final long serialVersionUID = 1L;

        private transient BigQuerySplitReader reader;

        void wakeOn(BigQuerySplitReader reader) {
            this.reader = reader;
        }

        @Override
        public RowStream open(String streamName, long offset) {
            return new RowStream() {
                private int served;

                @Override
                public com.google.cloud.bigquery.storage.v1.ReadRowsResponse next() {
                    if (served++ == 0) {
                        return TestRows.block(TestRows.rows(2));
                    }
                    // What a cancelled gax stream does to a thread blocked in the iterator.
                    reader.wakeUp();
                    throw new IllegalStateException("cancelled");
                }

                @Override
                public void cancel() {}

                @Override
                public void close() {}
            };
        }

        @Override
        public void close() {}
    }

    private static SplitsAddition<ReadStreamSplit> addition(ReadStreamSplit split) {
        return new SplitsAddition<>(Collections.singletonList(split));
    }

    private BigQuerySplitReader reader(ScriptedRowStreamOpener opener, int maxRecordsPerFetch) {
        return reader(opener, maxRecordsPerFetch, Long.MAX_VALUE);
    }

    private BigQuerySplitReader reader(
            RowStreamOpener opener, int maxRecordsPerFetch, long maxBytesPerFetch) {
        return new BigQuerySplitReader(
                opener, maxRecordsPerFetch, maxBytesPerFetch, null, metrics.metrics());
    }

    private BigQuerySplitReader limitedReader(
            RowStreamOpener opener,
            int maxRecordsPerFetch,
            long maxBytesPerFetch,
            long streamRowLimit) {
        return new BigQuerySplitReader(
                opener,
                maxRecordsPerFetch,
                maxBytesPerFetch,
                streamRowLimit,
                null,
                metrics.metrics());
    }

    private static RowStreamOpener oneBlockOpener(ReadRowsResponse response) {
        return new RowStreamOpener() {
            private static final long serialVersionUID = 1L;

            @Override
            public RowStream open(String streamName, long offset) {
                return new RowStream() {
                    private boolean delivered;

                    @Override
                    public ReadRowsResponse next() {
                        if (delivered) {
                            return null;
                        }
                        delivered = true;
                        return response;
                    }

                    @Override
                    public void cancel() {}

                    @Override
                    public void close() {}
                };
            }

            @Override
            public void close() {}
        };
    }

    private static ScriptedRowStreamOpener opener(int rowCount, int blockSize) {
        return ScriptedRowStreamOpener.singleStream(testId(), STREAM, rowCount, blockSize);
    }

    private static String testId() {
        return BigQuerySplitReaderTest.class.getName();
    }

    private static List<GenericRecord> drain(BigQuerySplitReader reader) throws IOException {
        List<GenericRecord> rows = new ArrayList<>();
        drain(reader, rows, new ArrayList<>());
        return rows;
    }

    private static void drain(
            BigQuerySplitReader reader, List<GenericRecord> rows, List<Integer> batchSizes)
            throws IOException {
        for (int fetches = 0; fetches < 100; fetches++) {
            RecordsWithSplitIds<GenericRecord> records = reader.fetch();
            int size = collect(records, rows);
            if (size > 0) {
                batchSizes.add(size);
            }
            if (!records.finishedSplits().isEmpty()) {
                return;
            }
        }
        throw new AssertionError("The split never finished.");
    }

    private static int count(RecordsWithSplitIds<GenericRecord> records) {
        return collect(records, new ArrayList<>());
    }

    private static int collect(
            RecordsWithSplitIds<GenericRecord> records, List<GenericRecord> into) {
        int size = 0;
        while (records.nextSplit() != null) {
            GenericRecord row;
            while ((row = records.nextRecordFromSplit()) != null) {
                into.add(row);
                size++;
            }
        }
        return size;
    }

    private static List<String> names(List<GenericRecord> rows) {
        List<String> names = new ArrayList<>(rows.size());
        rows.forEach(row -> names.add(String.valueOf(row.get("name"))));
        return names;
    }

    private static long serializedBytes(List<GenericRecord> rows) {
        return TestRows.block(rows).getAvroRows().getSerializedBinaryRows().size();
    }
}
