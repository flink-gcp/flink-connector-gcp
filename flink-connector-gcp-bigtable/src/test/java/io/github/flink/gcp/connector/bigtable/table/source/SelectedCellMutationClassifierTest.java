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

package io.github.flink.gcp.connector.bigtable.table.source;

import com.google.cloud.bigtable.data.v2.models.ChangeStreamMutation;
import com.google.cloud.bigtable.data.v2.models.ChangeStreamRecord;
import com.google.cloud.bigtable.data.v2.models.ChangeStreamRecordAdapter.ChangeStreamRecordBuilder;
import com.google.cloud.bigtable.data.v2.models.DefaultChangeStreamRecordAdapter;
import com.google.cloud.bigtable.data.v2.models.Range;
import com.google.cloud.bigtable.data.v2.models.Value;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.source.changestream.reader.TestBigtableChangeStreamMutations;
import io.github.flink.gcp.connector.bigtable.table.SelectedCellGarbageCollection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SelectedCellMutationClassifierTest {

    private static final String FAMILY = "state";
    private static final ByteString QUALIFIER = ByteString.copyFromUtf8("current");

    private final SelectedCellMutationClassifier classifier =
            new SelectedCellMutationClassifier(
                    FAMILY, QUALIFIER, "cluster-1", SelectedCellGarbageCollection.DELETE);

    @Test
    void namesTheFieldItRefusesToConstructWithout() {
        // What the house null-check idiom buys is the message. A bare requireNonNull raises an NPE
        // naming nothing, which is what these checks did until they were converted, and nothing
        // else in the module would notice them going back.
        SelectedCellGarbageCollection policy = SelectedCellGarbageCollection.IGNORE;
        assertThatThrownBy(
                        () ->
                                new SelectedCellMutationClassifier(
                                        null, QUALIFIER, "cluster-1", policy))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("family must not be null");
        assertThatThrownBy(
                        () -> new SelectedCellMutationClassifier(FAMILY, null, "cluster-1", policy))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("qualifier must not be null");
        assertThatThrownBy(
                        () -> new SelectedCellMutationClassifier(FAMILY, QUALIFIER, null, policy))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("sourceClusterId must not be null");
        assertThatThrownBy(
                        () ->
                                new SelectedCellMutationClassifier(
                                        FAMILY, QUALIFIER, "cluster-1", null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("garbageCollection must not be null");
    }

    @Test
    void recognizesCanonicalColumnAndFamilyUpserts() throws Exception {
        BigtableChangeStreamMutation columnUpsert =
                mutation(
                        builder -> {
                            builder.deleteCells(
                                    FAMILY, QUALIFIER, Range.TimestampRange.unbounded());
                            set(builder, "one");
                        });
        BigtableChangeStreamMutation familyUpsert =
                mutation(
                        builder -> {
                            builder.deleteFamily(FAMILY);
                            set(builder, "two");
                        });

        assertThat(classifier.classify(columnUpsert).getKind())
                .isEqualTo(SelectedCellMutationClassifier.Kind.UPSERT);
        assertThat(classifier.classify(columnUpsert).getValue().toStringUtf8()).isEqualTo("one");
        assertThat(classifier.classify(familyUpsert).getValue().toStringUtf8()).isEqualTo("two");
    }

    @ParameterizedTest
    @MethodSource("fullColumnRanges")
    void recognizesFullColumnReplacementAndDeletion(Range.TimestampRange range) throws Exception {
        BigtableChangeStreamMutation replacement =
                mutation(
                        builder -> {
                            builder.deleteCells(FAMILY, QUALIFIER, range);
                            set(builder, "replacement");
                        });
        BigtableChangeStreamMutation deletion =
                mutation(builder -> builder.deleteCells(FAMILY, QUALIFIER, range));

        assertThat(classifier.classify(replacement).getKind())
                .isEqualTo(SelectedCellMutationClassifier.Kind.UPSERT);
        assertThat(classifier.classify(replacement).getValue().toStringUtf8())
                .isEqualTo("replacement");
        assertThat(classifier.classify(deletion).getKind())
                .isEqualTo(SelectedCellMutationClassifier.Kind.DELETE);
    }

    private static Stream<Range.TimestampRange> fullColumnRanges() {
        return Stream.of(
                Range.TimestampRange.unbounded(),
                Range.TimestampRange.create(0L, 0L),
                Range.TimestampRange.unbounded().startClosed(0L),
                Range.TimestampRange.unbounded().endOpen(0L));
    }

    @ParameterizedTest
    @MethodSource("partialOrInvalidColumnRanges")
    void rejectsPartialOrInvalidColumnRangesWithOrWithoutAReplacement(Range.TimestampRange range) {
        assertProtocolFailure(
                mutation(builder -> builder.deleteCells(FAMILY, QUALIFIER, range)),
                "timestamp-bounded delete");
        assertProtocolFailure(
                mutation(
                        builder -> {
                            builder.deleteCells(FAMILY, QUALIFIER, range);
                            set(builder, "replacement");
                        }),
                "timestamp-bounded delete");
    }

    private static Stream<Range.TimestampRange> partialOrInvalidColumnRanges() {
        return Stream.of(
                Range.TimestampRange.create(1L, 2L),
                Range.TimestampRange.create(1L, 0L),
                Range.TimestampRange.create(0L, 1L),
                Range.TimestampRange.create(-1L, 0L),
                Range.TimestampRange.unbounded().startClosed(1L),
                Range.TimestampRange.unbounded().endOpen(1L),
                Range.TimestampRange.unbounded().startOpen(0L),
                Range.TimestampRange.unbounded().endClosed(0L));
    }

    @Test
    void recognizesCanonicalDeletesAndIgnoresUnrelatedEntries() throws Exception {
        BigtableChangeStreamMutation columnDelete =
                mutation(
                        builder ->
                                builder.deleteCells(
                                        FAMILY, QUALIFIER, Range.TimestampRange.unbounded()));
        BigtableChangeStreamMutation familyDelete =
                mutation(builder -> builder.deleteFamily(FAMILY));
        BigtableChangeStreamMutation unrelated =
                mutation(
                        builder -> {
                            builder.deleteFamily("other");
                            builder.startCell(FAMILY, ByteString.copyFromUtf8("other"), 1L);
                            builder.cellValue(ByteString.copyFromUtf8("value"));
                            builder.finishCell();
                        });

        assertThat(classifier.classify(columnDelete).getKind())
                .isEqualTo(SelectedCellMutationClassifier.Kind.DELETE);
        assertThat(classifier.classify(familyDelete).getKind())
                .isEqualTo(SelectedCellMutationClassifier.Kind.DELETE);
        assertThat(classifier.classify(unrelated).getKind())
                .isEqualTo(SelectedCellMutationClassifier.Kind.UNRELATED);
    }

    @Test
    void rejectsStandaloneMultipleAndOutOfOrderSets() {
        assertProtocolFailure(mutation(builder -> set(builder, "one")), "must follow exactly one");
        assertProtocolFailure(
                mutation(
                        builder -> {
                            builder.deleteFamily(FAMILY);
                            set(builder, "one");
                            set(builder, "two");
                        }),
                "must follow exactly one");
        assertProtocolFailure(
                mutation(
                        builder -> {
                            builder.deleteFamily(FAMILY);
                            set(builder, "one");
                            builder.deleteFamily(FAMILY);
                        }),
                "after the cell is set");
    }

    @Test
    void rejectsPartialDeletesAggregatesAndWrongClusters() {
        assertProtocolFailure(
                mutation(
                        builder ->
                                builder.deleteCells(
                                        FAMILY, QUALIFIER, Range.TimestampRange.create(1L, 2L))),
                "timestamp-bounded delete");
        assertProtocolFailure(
                mutation(
                        builder ->
                                builder.addToCell(
                                        FAMILY,
                                        Value.rawValue(QUALIFIER),
                                        Value.rawTimestamp(1L),
                                        Value.intValue(1L))),
                "AddToCell");
        assertProtocolFailure(
                mutation(
                        builder ->
                                builder.mergeToCell(
                                        FAMILY,
                                        Value.rawValue(QUALIFIER),
                                        Value.rawTimestamp(1L),
                                        Value.rawValue(ByteString.copyFromUtf8("aggregate")))),
                "MergeToCell");

        SelectedCellMutationClassifier wrongCluster =
                new SelectedCellMutationClassifier(
                        FAMILY, QUALIFIER, "cluster-2", SelectedCellGarbageCollection.DELETE);
        assertThatThrownBy(
                        () ->
                                wrongCluster.classify(
                                        mutation(builder -> builder.deleteFamily(FAMILY))))
                .hasMessageContaining("not configured cluster 'cluster-2'");
    }

    @Test
    void judgesAnAggregateEntryByWhetherItsQualifierCouldBeTheSelectedOne() throws Exception {
        // Only a raw qualifier can be compared against the selected one. An aggregate naming a
        // different column is not this row's business and is ignored, while one whose qualifier is
        // computed cannot be ruled out and is reported rather than passed through. Neither arm had
        // a test before this: with the aggregate cases above all naming the selected qualifier,
        // making the raw comparison return a constant — either constant — changed nothing that the
        // suite observed.
        BigtableChangeStreamMutation anotherColumn =
                mutation(
                        builder ->
                                builder.addToCell(
                                        FAMILY,
                                        Value.rawValue(ByteString.copyFromUtf8("other")),
                                        Value.rawTimestamp(1L),
                                        Value.intValue(1L)));
        assertThat(classifier.classify(anotherColumn).getKind())
                .isEqualTo(SelectedCellMutationClassifier.Kind.UNRELATED);

        assertProtocolFailure(
                mutation(
                        builder ->
                                builder.addToCell(
                                        FAMILY,
                                        Value.rawTimestamp(1L),
                                        Value.rawTimestamp(1L),
                                        Value.intValue(1L))),
                "AddToCell");
        assertProtocolFailure(
                mutation(
                        builder ->
                                builder.mergeToCell(
                                        FAMILY,
                                        Value.intValue(1L),
                                        Value.rawTimestamp(1L),
                                        Value.rawValue(ByteString.copyFromUtf8("aggregate")))),
                "MergeToCell");
        assertProtocolFailure(
                mutation(
                        builder ->
                                builder.mergeToCell(
                                        FAMILY,
                                        Value.bytesValue(ByteString.copyFromUtf8("other")),
                                        Value.rawTimestamp(1L),
                                        Value.bytesValue(ByteString.copyFromUtf8("aggregate")))),
                "MergeToCell");
    }

    @Test
    void underDeleteReadsAGarbageCollectionOfTheSelectedCellAsADeleteWhateverItsRange()
            throws Exception {
        // The classifier is configured for a cluster no mutation names: a collection has no
        // source cluster, so the configured one is not compared.
        SelectedCellMutationClassifier otherCluster =
                new SelectedCellMutationClassifier(
                        FAMILY, QUALIFIER, "cluster-2", SelectedCellGarbageCollection.DELETE);
        for (Consumer<ChangeStreamRecordBuilder<ChangeStreamRecord>> entries :
                selectedCellCollections()) {
            assertThat(otherCluster.classify(garbageCollection(entries)).getKind())
                    .isEqualTo(SelectedCellMutationClassifier.Kind.DELETE);
        }
    }

    @Test
    void underIgnoreAGarbageCollectionOfTheSelectedCellIsUnrelated() throws Exception {
        SelectedCellMutationClassifier ignoring =
                new SelectedCellMutationClassifier(
                        FAMILY, QUALIFIER, "cluster-2", SelectedCellGarbageCollection.IGNORE);
        for (Consumer<ChangeStreamRecordBuilder<ChangeStreamRecord>> entries :
                selectedCellCollections()) {
            assertThat(ignoring.classify(garbageCollection(entries)).getKind())
                    .isEqualTo(SelectedCellMutationClassifier.Kind.UNRELATED);
        }
    }

    /**
     * Collections of the selected cell. The second is the shape a measured collection took (#2557):
     * one closed-open range from zero to just past the newest collected version, the same whether
     * that version was the column's only one or an older one below a version that stayed.
     */
    private static List<Consumer<ChangeStreamRecordBuilder<ChangeStreamRecord>>>
            selectedCellCollections() {
        return Arrays.<Consumer<ChangeStreamRecordBuilder<ChangeStreamRecord>>>asList(
                builder -> builder.deleteCells(FAMILY, QUALIFIER, Range.TimestampRange.unbounded()),
                builder ->
                        builder.deleteCells(FAMILY, QUALIFIER, Range.TimestampRange.create(0L, 2L)),
                builder -> builder.deleteFamily(FAMILY),
                builder -> {
                    builder.deleteCells(FAMILY, QUALIFIER, Range.TimestampRange.create(1L, 2L));
                    builder.deleteCells(FAMILY, QUALIFIER, Range.TimestampRange.create(3L, 4L));
                });
    }

    @Test
    void ignoresAGarbageCollectionOfOtherCells() throws Exception {
        assertThat(
                        classifier
                                .classify(
                                        garbageCollection(
                                                builder -> {
                                                    builder.deleteCells(
                                                            FAMILY,
                                                            ByteString.copyFromUtf8("other"),
                                                            Range.TimestampRange.unbounded());
                                                    builder.deleteFamily("other");
                                                }))
                                .getKind())
                .isEqualTo(SelectedCellMutationClassifier.Kind.UNRELATED);
    }

    @Test
    void stillRefusesAGarbageCollectionThatWritesTheSelectedCell() {
        BigtableChangeStreamMutation.RawValue selected =
                new BigtableChangeStreamMutation.RawValue(QUALIFIER);
        for (BigtableChangeStreamMutation.Entry entry :
                Arrays.asList(
                        new BigtableChangeStreamMutation.SetCellEntry(
                                FAMILY, QUALIFIER, 1L, ByteString.copyFromUtf8("v")),
                        new BigtableChangeStreamMutation.AddToCellEntry(
                                FAMILY,
                                selected,
                                new BigtableChangeStreamMutation.RawTimestamp(1L),
                                new BigtableChangeStreamMutation.Int64Value(1L)),
                        new BigtableChangeStreamMutation.MergeToCellEntry(
                                FAMILY,
                                selected,
                                new BigtableChangeStreamMutation.RawTimestamp(1L),
                                new BigtableChangeStreamMutation.BytesValue(
                                        ByteString.copyFromUtf8("aggregate"))))) {
            BigtableChangeStreamMutation write =
                    new BigtableChangeStreamMutation(
                            ByteString.copyFromUtf8("row-1"),
                            BigtableChangeStreamMutation.MutationType.GARBAGE_COLLECTION,
                            "",
                            Instant.parse("2026-08-13T00:00:00Z"),
                            0,
                            "token",
                            Instant.parse("2026-08-12T23:59:00Z"),
                            Collections.singletonList(entry));

            assertProtocolFailure(write, "a garbage-collection mutation writes the selected cell");
        }
        // A delete of the selected cell earlier in the same collection does not excuse the write.
        assertProtocolFailure(
                new BigtableChangeStreamMutation(
                        ByteString.copyFromUtf8("row-1"),
                        BigtableChangeStreamMutation.MutationType.GARBAGE_COLLECTION,
                        "",
                        Instant.parse("2026-08-13T00:00:00Z"),
                        0,
                        "token",
                        Instant.parse("2026-08-12T23:59:00Z"),
                        Arrays.asList(
                                new BigtableChangeStreamMutation.DeleteFamilyEntry(FAMILY),
                                new BigtableChangeStreamMutation.SetCellEntry(
                                        FAMILY, QUALIFIER, 3L, ByteString.copyFromUtf8("v")))),
                "a garbage-collection mutation writes the selected cell");
    }

    private static BigtableChangeStreamMutation garbageCollection(
            Consumer<ChangeStreamRecordBuilder<ChangeStreamRecord>> entries) {
        ChangeStreamRecordBuilder<ChangeStreamRecord> builder =
                new DefaultChangeStreamRecordAdapter().createChangeStreamRecordBuilder();
        builder.startGcMutation(
                ByteString.copyFromUtf8("row-1"), Instant.parse("2026-08-13T00:00:00Z"), 0);
        entries.accept(builder);
        return TestBigtableChangeStreamMutations.convert(
                (ChangeStreamMutation)
                        builder.finishChangeStreamMutation(
                                "token", Instant.parse("2026-08-12T23:59:00Z")));
    }

    /** Asserts the refusal under both garbage-collection policies, which must not affect it. */
    private static void assertProtocolFailure(
            BigtableChangeStreamMutation mutation, String detail) {
        for (SelectedCellGarbageCollection policy : SelectedCellGarbageCollection.values()) {
            SelectedCellMutationClassifier classifier =
                    new SelectedCellMutationClassifier(FAMILY, QUALIFIER, "cluster-1", policy);
            assertThatThrownBy(() -> classifier.classify(mutation))
                    .as("under %s", policy)
                    .hasMessageContaining("Invalid Bigtable selected-cell producer protocol")
                    .hasMessageContaining(detail);
        }
    }

    private static BigtableChangeStreamMutation mutation(
            Consumer<ChangeStreamRecordBuilder<ChangeStreamRecord>> entries) {
        ChangeStreamRecordBuilder<ChangeStreamRecord> builder =
                new DefaultChangeStreamRecordAdapter().createChangeStreamRecordBuilder();
        builder.startUserMutation(
                ByteString.copyFromUtf8("row-1"),
                "cluster-1",
                Instant.parse("2026-08-13T00:00:00Z"),
                0);
        entries.accept(builder);
        return TestBigtableChangeStreamMutations.convert(
                (ChangeStreamMutation)
                        builder.finishChangeStreamMutation(
                                "token", Instant.parse("2026-08-12T23:59:00Z")));
    }

    private static void set(ChangeStreamRecordBuilder<ChangeStreamRecord> builder, String value) {
        builder.startCell(FAMILY, QUALIFIER, 1L);
        builder.cellValue(ByteString.copyFromUtf8(value));
        builder.finishCell();
    }
}
