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

package io.github.flink.gcp.connector.pubsub.table.source;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.format.DecodingFormat;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;

import io.github.flink.gcp.connector.pubsub.sink.TopicDestination;
import io.github.flink.gcp.connector.pubsub.source.DeserializationFailurePolicy;
import io.github.flink.gcp.connector.pubsub.source.OrderingMode;
import io.github.flink.gcp.connector.pubsub.source.PubSubSourceConfig;
import io.github.flink.gcp.connector.pubsub.source.PubSubStartPosition;
import io.github.flink.gcp.connector.pubsub.source.PubSubSubscriberOptions;
import io.github.flink.gcp.connector.pubsub.source.SubscriptionCreateOptions;
import io.github.flink.gcp.connector.pubsub.source.SubscriptionDestination;
import io.github.flink.gcp.connector.pubsub.source.streamingpull.PubSubStreamingPullSource;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/**
 * Tests for {@link PubSubDynamicSource}.
 *
 * <p>Built directly rather than through the factory, with formats that compare by value: a format
 * is part of the source's identity and the built-in ones compare by reference, so two independently
 * discovered instances would make every equality assertion pass or fail for the wrong reason.
 */
class PubSubDynamicSourceTest {

    /** A decoding format that can be given metadata keys of its own, and compares by value. */
    private static final class TestDecodingFormat
            implements DecodingFormat<DeserializationSchema<RowData>> {

        private final String name;
        private final Map<String, DataType> declaredMetadata;
        private final ChangelogMode changelogMode;
        private final List<String> appliedMetadata = new ArrayList<>();

        private TestDecodingFormat(
                String name, Map<String, DataType> declaredMetadata, ChangelogMode changelogMode) {
            this.name = name;
            this.declaredMetadata = declaredMetadata;
            this.changelogMode = changelogMode;
        }

        static TestDecodingFormat plain() {
            return new TestDecodingFormat(
                    "plain", Collections.emptyMap(), ChangelogMode.insertOnly());
        }

        @Override
        public DeserializationSchema<RowData> createRuntimeDecoder(
                DynamicTableSource.Context context, DataType physicalDataType) {
            throw new UnsupportedOperationException("not needed by these tests");
        }

        @Override
        public Map<String, DataType> listReadableMetadata() {
            return declaredMetadata;
        }

        @Override
        public void applyReadableMetadata(List<String> metadataKeys) {
            if (declaredMetadata.isEmpty()) {
                // What every format that declares no metadata does: DecodingFormat's default
                // implementation of this method throws.
                throw new UnsupportedOperationException(
                        "A decoding format must override this method to apply metadata keys.");
            }
            appliedMetadata.clear();
            appliedMetadata.addAll(metadataKeys);
        }

        @Override
        public ChangelogMode getChangelogMode() {
            return changelogMode;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof TestDecodingFormat && name.equals(((TestDecodingFormat) o).name);
        }

        @Override
        public int hashCode() {
            return name.hashCode();
        }
    }

    private static final DataType PHYSICAL_DATA_TYPE =
            DataTypes.ROW(DataTypes.FIELD("id", DataTypes.STRING()));

    private static final DataType PRODUCED_DATA_TYPE =
            DataTypes.ROW(
                    DataTypes.FIELD("id", DataTypes.STRING()),
                    DataTypes.FIELD("m", DataTypes.STRING()));

    private static final List<SubscriptionDestination> SUBSCRIPTIONS =
            Collections.singletonList(SubscriptionDestination.of("my-project", "my-sub"));

    private static final SubscriptionCreateOptions CREATE_OPTION =
            SubscriptionCreateOptions.builder()
                    .topic(TopicDestination.of("my-project", "my-topic"))
                    .build();

    private static final Map<SubscriptionDestination, SubscriptionCreateOptions> CREATE_OPTIONS =
            Collections.singletonMap(SUBSCRIPTIONS.get(0), CREATE_OPTION);

    private static PubSubDynamicSource source() {
        return source(TestDecodingFormat.plain());
    }

    private static PubSubDynamicSource source(DecodingFormat<DeserializationSchema<RowData>> fmt) {
        return new PubSubDynamicSource(
                "catalog.db.source",
                PHYSICAL_DATA_TYPE,
                fmt,
                SUBSCRIPTIONS,
                Collections.emptyMap(),
                null,
                null,
                null,
                PubSubSubscriberOptions.defaults(),
                false,
                null,
                null,
                null,
                null,
                null,
                false,
                null);
    }

    @Test
    void logicalTableNameIsPartOfTheIdentity() {
        PubSubDynamicSource other =
                new PubSubDynamicSource(
                        "catalog.db.other",
                        PHYSICAL_DATA_TYPE,
                        TestDecodingFormat.plain(),
                        SUBSCRIPTIONS,
                        Collections.emptyMap(),
                        null,
                        null,
                        null,
                        PubSubSubscriberOptions.builder().build(),
                        false,
                        null,
                        null,
                        null,
                        null,
                        null,
                        false,
                        null);
        assertThat(source()).isNotEqualTo(other);
        assertThat(other.copy()).isEqualTo(other).hasSameHashCodeAs(other);
    }

    @Test
    void listsTheFormatsMetadataFirstAndItsOwnSecond() {
        Map<String, DataType> formatMetadata = new LinkedHashMap<>();
        formatMetadata.put("ingestion-timestamp", DataTypes.BIGINT());
        PubSubDynamicSource source =
                source(
                        new TestDecodingFormat(
                                "with-metadata", formatMetadata, ChangelogMode.insertOnly()));

        assertThat(source.listReadableMetadata().keySet())
                .containsExactly(
                        "ingestion-timestamp",
                        "message-id",
                        "publish-time",
                        "attributes",
                        "ordering-key",
                        "subscription");
    }

    @Test
    void rejectsAFormatDeclaringOneOfTheConnectorsKeys() {
        Map<String, DataType> colliding =
                Collections.singletonMap("message-id", DataTypes.STRING());
        PubSubDynamicSource source =
                source(new TestDecodingFormat("colliding", colliding, ChangelogMode.insertOnly()));

        assertThatThrownBy(source::listReadableMetadata)
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("'message-id'");
    }

    @Test
    void splitsTheSelectedKeysBetweenTheFormatAndItself() {
        Map<String, DataType> formatMetadata =
                Collections.singletonMap("ingestion-timestamp", DataTypes.BIGINT());
        TestDecodingFormat format =
                new TestDecodingFormat("with-metadata", formatMetadata, ChangelogMode.insertOnly());
        PubSubDynamicSource source = source(format);

        source.applyReadableMetadata(
                Arrays.asList("ingestion-timestamp", "message-id"), PRODUCED_DATA_TYPE);

        assertThat(format.appliedMetadata).containsExactly("ingestion-timestamp");
        // The connector's half shows up as a difference in identity, which is all that is exposed.
        assertThat(source).isNotEqualTo(source(format));
    }

    @Test
    void doesNotCallAFormatThatDeclaredNoMetadata() {
        // DecodingFormat.applyReadableMetadata throws by default and no built-in format overrides
        // it, so calling it unconditionally breaks every table with a metadata column — which is
        // exactly what the acceptance IT caught before this guard existed.
        PubSubDynamicSource source = source();

        source.applyReadableMetadata(Collections.singletonList("message-id"), PRODUCED_DATA_TYPE);

        assertThat(source).isNotEqualTo(source());
    }

    @Test
    void takesItsChangelogModeFromTheFormat() {
        ChangelogMode all = ChangelogMode.all();

        assertThat(
                        source(new TestDecodingFormat("changelog", Collections.emptyMap(), all))
                                .getChangelogMode())
                .isEqualTo(all);
        assertThat(source().getChangelogMode()).isEqualTo(ChangelogMode.insertOnly());
    }

    @Test
    void describesItself() {
        assertThat(source().asSummaryString()).isEqualTo("Pub/Sub table source");
    }

    @Test
    void copiesCarryTheAppliedMetadataAndTheProducedType() {
        PubSubDynamicSource original = source();
        original.applyReadableMetadata(Collections.singletonList("message-id"), PRODUCED_DATA_TYPE);

        DynamicTableSource copy = original.copy();

        assertThat(copy).isEqualTo(original).hasSameHashCodeAs(original);
        assertThat(copy).isNotEqualTo(source());
    }

    @Test
    void aCopyKeepsTheEndpoint() {
        PubSubDynamicSource source =
                new PubSubDynamicSource(
                        "catalog.db.source",
                        PHYSICAL_DATA_TYPE,
                        TestDecodingFormat.plain(),
                        SUBSCRIPTIONS,
                        Collections.emptyMap(),
                        null,
                        null,
                        null,
                        PubSubSubscriberOptions.builder().build(),
                        false,
                        null,
                        null,
                        null,
                        "pubsub.us-central1.rep.googleapis.com",
                        null,
                        false,
                        null);

        assertThat(source.copy()).isEqualTo(source).isNotEqualTo(source());
    }

    @Test
    void everyFieldOfTheSourceIsPartOfItsIdentity() {
        PubSubSubscriberOptions defaults = PubSubSubscriberOptions.defaults();

        assertThat(source())
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                DataTypes.ROW(DataTypes.FIELD("other", DataTypes.INT())),
                                TestDecodingFormat.plain(),
                                SUBSCRIPTIONS,
                                Collections.emptyMap(),
                                null,
                                null,
                                null,
                                defaults,
                                false,
                                null,
                                null,
                                null,
                                null,
                                null,
                                false,
                                null))
                .isNotEqualTo(
                        source(
                                new TestDecodingFormat(
                                        "other",
                                        Collections.emptyMap(),
                                        ChangelogMode.insertOnly())))
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                PHYSICAL_DATA_TYPE,
                                TestDecodingFormat.plain(),
                                Collections.singletonList(
                                        SubscriptionDestination.of("my-project", "other-sub")),
                                Collections.emptyMap(),
                                null,
                                null,
                                null,
                                defaults,
                                false,
                                null,
                                null,
                                null,
                                null,
                                null,
                                false,
                                null))
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                PHYSICAL_DATA_TYPE,
                                TestDecodingFormat.plain(),
                                SUBSCRIPTIONS,
                                CREATE_OPTIONS,
                                null,
                                null,
                                null,
                                defaults,
                                false,
                                null,
                                null,
                                null,
                                null,
                                null,
                                false,
                                null))
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                PHYSICAL_DATA_TYPE,
                                TestDecodingFormat.plain(),
                                SUBSCRIPTIONS,
                                Collections.emptyMap(),
                                PubSubStartPosition.latest(),
                                null,
                                null,
                                defaults,
                                false,
                                null,
                                null,
                                null,
                                null,
                                null,
                                false,
                                null))
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                PHYSICAL_DATA_TYPE,
                                TestDecodingFormat.plain(),
                                SUBSCRIPTIONS,
                                Collections.emptyMap(),
                                null,
                                OrderingMode.PER_KEY,
                                null,
                                defaults,
                                false,
                                null,
                                null,
                                null,
                                null,
                                null,
                                false,
                                null))
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                PHYSICAL_DATA_TYPE,
                                TestDecodingFormat.plain(),
                                SUBSCRIPTIONS,
                                Collections.emptyMap(),
                                null,
                                null,
                                DeserializationFailurePolicy.DROP,
                                defaults,
                                false,
                                null,
                                null,
                                null,
                                null,
                                null,
                                false,
                                null))
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                PHYSICAL_DATA_TYPE,
                                TestDecodingFormat.plain(),
                                SUBSCRIPTIONS,
                                Collections.emptyMap(),
                                null,
                                null,
                                null,
                                PubSubSubscriberOptions.builder().parallelPullCount(3).build(),
                                false,
                                null,
                                null,
                                null,
                                null,
                                null,
                                false,
                                null))
                // The field this test left null on both sides until #786: a mutant dropping it from
                // equals passed the whole module suite. A field outside a table source's identity
                // is one the planner may reuse a plan across.
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                PHYSICAL_DATA_TYPE,
                                TestDecodingFormat.plain(),
                                SUBSCRIPTIONS,
                                Collections.emptyMap(),
                                null,
                                null,
                                null,
                                defaults,
                                false,
                                null,
                                null,
                                "/keys/sa.json",
                                null,
                                null,
                                false,
                                null))
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                PHYSICAL_DATA_TYPE,
                                TestDecodingFormat.plain(),
                                SUBSCRIPTIONS,
                                Collections.emptyMap(),
                                null,
                                null,
                                null,
                                defaults,
                                false,
                                null,
                                null,
                                null,
                                "pubsub.us-central1.rep.googleapis.com",
                                null,
                                false,
                                null))
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                PHYSICAL_DATA_TYPE,
                                TestDecodingFormat.plain(),
                                SUBSCRIPTIONS,
                                Collections.emptyMap(),
                                null,
                                null,
                                null,
                                defaults,
                                false,
                                null,
                                null,
                                null,
                                null,
                                "localhost:8085",
                                false,
                                null))
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                PHYSICAL_DATA_TYPE,
                                TestDecodingFormat.plain(),
                                SUBSCRIPTIONS,
                                Collections.emptyMap(),
                                null,
                                null,
                                null,
                                defaults,
                                false,
                                null,
                                null,
                                null,
                                null,
                                null,
                                true,
                                null))
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                PHYSICAL_DATA_TYPE,
                                TestDecodingFormat.plain(),
                                SUBSCRIPTIONS,
                                Collections.emptyMap(),
                                null,
                                null,
                                null,
                                defaults,
                                false,
                                null,
                                null,
                                null,
                                null,
                                null,
                                false,
                                4))
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                PHYSICAL_DATA_TYPE,
                                TestDecodingFormat.plain(),
                                SUBSCRIPTIONS,
                                Collections.emptyMap(),
                                null,
                                null,
                                null,
                                defaults,
                                false,
                                null,
                                4,
                                null,
                                null,
                                null,
                                false,
                                null))
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                PHYSICAL_DATA_TYPE,
                                TestDecodingFormat.plain(),
                                SUBSCRIPTIONS,
                                Collections.emptyMap(),
                                null,
                                null,
                                null,
                                defaults,
                                true,
                                null,
                                null,
                                null,
                                null,
                                null,
                                false,
                                null))
                .isNotEqualTo(
                        new PubSubDynamicSource(
                                "catalog.db.source",
                                PHYSICAL_DATA_TYPE,
                                TestDecodingFormat.plain(),
                                SUBSCRIPTIONS,
                                Collections.emptyMap(),
                                null,
                                null,
                                null,
                                defaults,
                                false,
                                Duration.ofMinutes(3),
                                null,
                                null,
                                null,
                                null,
                                false,
                                null));
    }

    @Test
    void twoStartPositionsOfTheSameModeButDifferentInstantsDiffer() {
        // Its identity is (mode, timestamp), and only this pair reaches the timestamp half: every
        // other assertion above varies the mode.
        assertThat(sourceStartingAt(PubSubStartPosition.fromTimestamp(Instant.ofEpochMilli(1_000))))
                .isNotEqualTo(
                        sourceStartingAt(
                                PubSubStartPosition.fromTimestamp(Instant.ofEpochMilli(2_000))))
                .isEqualTo(
                        sourceStartingAt(
                                PubSubStartPosition.fromTimestamp(Instant.ofEpochMilli(1_000))));
    }

    private static PubSubDynamicSource sourceStartingAt(PubSubStartPosition startPosition) {
        return new PubSubDynamicSource(
                "catalog.db.source",
                PHYSICAL_DATA_TYPE,
                TestDecodingFormat.plain(),
                SUBSCRIPTIONS,
                Collections.emptyMap(),
                startPosition,
                null,
                null,
                PubSubSubscriberOptions.defaults(),
                false,
                null,
                null,
                null,
                null,
                null,
                false,
                null);
    }

    @Test
    void rejectsCreationSettingsThatDoNotCoverEverySubscription() {
        SubscriptionDestination first = SubscriptionDestination.of("my-project", "a");
        SubscriptionDestination second = SubscriptionDestination.of("my-project", "b");
        Map<SubscriptionDestination, SubscriptionCreateOptions> incompleteCreateOptions =
                Collections.singletonMap(first, CREATE_OPTION);

        assertThatThrownBy(
                        () ->
                                new PubSubDynamicSource(
                                        "catalog.db.source",
                                        PHYSICAL_DATA_TYPE,
                                        TestDecodingFormat.plain(),
                                        Arrays.asList(first, second),
                                        incompleteCreateOptions,
                                        null,
                                        null,
                                        null,
                                        PubSubSubscriberOptions.defaults(),
                                        false,
                                        null,
                                        null,
                                        null,
                                        null,
                                        null,
                                        false,
                                        null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("keyed by every subscription");
    }

    @Test
    void sourcesBuiltFromTheSameValuesAreEqual() {
        assertThat(source()).isEqualTo(source()).hasSameHashCodeAs(source());
    }

    @Test
    void aSourceIsNotEqualToNullOrToAnotherType() {
        assertThat(source()).isNotEqualTo(null).isNotEqualTo("Pub/Sub table source");
    }

    @Test
    void buildsASourceProviderCarryingTheParallelismAndTheAppliedMetadata() {
        PubSubDynamicSource source =
                new PubSubDynamicSource(
                        "catalog.db.source",
                        PHYSICAL_DATA_TYPE,
                        new DecodingTestFormat(),
                        SUBSCRIPTIONS,
                        Collections.emptyMap(),
                        null,
                        OrderingMode.PER_KEY,
                        DeserializationFailurePolicy.DROP,
                        PubSubSubscriberOptions.defaults(),
                        false,
                        null,
                        null,
                        null,
                        null,
                        "localhost:8085",
                        false,
                        4);
        source.applyReadableMetadata(Collections.singletonList("subscription"), PRODUCED_DATA_TYPE);

        ScanTableSource.ScanRuntimeProvider provider =
                source.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);

        assertThat(provider).isInstanceOf(SourceProvider.class);
        assertThat(((SourceProvider) provider).getParallelism()).contains(4);

        // The source reports the *produced* type, physical columns plus the metadata that was
        // applied — not the physical type. The planner supplies its own type info on this path, so
        // nothing else here would notice the difference; the DataStream path reads exactly this.
        Source<RowData, ?, ?> built = ((SourceProvider) provider).createSource();
        assertThat(((ResultTypeQueryable<?>) built).getProducedType())
                .isEqualTo(
                        ScanRuntimeProviderContext.INSTANCE.createTypeInformation(
                                PRODUCED_DATA_TYPE));
    }

    @Test
    void carriesTheCreationSettingsAndTheStartPositionIntoTheBuiltSource() {
        // Read back off the built source rather than asserted as "it builds": neither value is
        // visible anywhere else, so without this a source that dropped them both would look
        // healthy to every unit test and fail only in an emulator IT, by timing out.
        PubSubDynamicSource source =
                new PubSubDynamicSource(
                        "catalog.db.source",
                        PHYSICAL_DATA_TYPE,
                        new DecodingTestFormat(),
                        SUBSCRIPTIONS,
                        CREATE_OPTIONS,
                        PubSubStartPosition.earliestRetained(),
                        null,
                        null,
                        PubSubSubscriberOptions.defaults(),
                        false,
                        null,
                        null,
                        null,
                        null,
                        null,
                        false,
                        null);

        Source<RowData, ?, ?> built =
                ((SourceProvider)
                                source.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE))
                        .createSource();

        PubSubSourceConfig<?> config = ((PubSubStreamingPullSource<?>) built).getConfig();
        assertThat(config.getStartPosition()).isEqualTo(PubSubStartPosition.earliestRetained());
        assertThat(config.getCreateOptions())
                .containsExactly(entry(SUBSCRIPTIONS.get(0), CREATE_OPTION));
    }

    @Test
    void carriesDistinctCreationSettingsForEverySubscriptionIntoTheBuiltSource() {
        SubscriptionDestination orders = SubscriptionDestination.of("my-project", "orders");
        SubscriptionDestination returns = SubscriptionDestination.of("my-project", "returns");
        SubscriptionCreateOptions ordersOptions =
                SubscriptionCreateOptions.builder()
                        .topic(TopicDestination.of("my-project", "orders-topic"))
                        .build();
        SubscriptionCreateOptions returnsOptions =
                SubscriptionCreateOptions.builder()
                        .topic(TopicDestination.of("my-project", "returns-topic"))
                        .build();
        Map<SubscriptionDestination, SubscriptionCreateOptions> options = new LinkedHashMap<>();
        options.put(orders, ordersOptions);
        options.put(returns, returnsOptions);

        PubSubDynamicSource source =
                new PubSubDynamicSource(
                        "catalog.db.source",
                        PHYSICAL_DATA_TYPE,
                        new DecodingTestFormat(),
                        Arrays.asList(orders, returns),
                        options,
                        null,
                        null,
                        null,
                        PubSubSubscriberOptions.defaults(),
                        false,
                        null,
                        null,
                        null,
                        null,
                        null,
                        false,
                        null);

        Source<RowData, ?, ?> built =
                ((SourceProvider)
                                source.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE))
                        .createSource();

        PubSubSourceConfig<?> config = ((PubSubStreamingPullSource<?>) built).getConfig();
        assertThat(config.getSubscriptions()).containsExactly(orders, returns);
        assertThat(config.getCreateOptions())
                .containsExactly(entry(orders, ordersOptions), entry(returns, returnsOptions));
    }

    @Test
    void leavesBothUnsetWhenNeitherWasGiven() {
        Source<RowData, ?, ?> built =
                ((SourceProvider)
                                new PubSubDynamicSource(
                                                "catalog.db.source",
                                                PHYSICAL_DATA_TYPE,
                                                new DecodingTestFormat(),
                                                SUBSCRIPTIONS,
                                                Collections.emptyMap(),
                                                null,
                                                null,
                                                null,
                                                PubSubSubscriberOptions.defaults(),
                                                false,
                                                null,
                                                null,
                                                null,
                                                null,
                                                null,
                                                false,
                                                null)
                                        .getScanRuntimeProvider(
                                                ScanRuntimeProviderContext.INSTANCE))
                        .createSource();

        PubSubSourceConfig<?> config = ((PubSubStreamingPullSource<?>) built).getConfig();
        // The builder's own default, not one restated here.
        assertThat(config.getStartPosition())
                .isEqualTo(PubSubStartPosition.continueFromSubscription());
        assertThat(config.getCreateOptions()).isEmpty();
        assertThat(config.getSubscriptions()).isEqualTo(SUBSCRIPTIONS);
    }

    @Test
    void theCreationSettingsReachTheBuildersOwnCrossCheck() {
        // The builder refuses to create a subscription it would then refuse to consume. Reaching
        // that message is what proves the settings were passed through the two-argument
        // subscription(...) form rather than dropped: with subscriptions(...) there would be no
        // creation settings for it to check, and the source would build cleanly.
        PubSubDynamicSource source =
                new PubSubDynamicSource(
                        "catalog.db.source",
                        PHYSICAL_DATA_TYPE,
                        new DecodingTestFormat(),
                        SUBSCRIPTIONS,
                        CREATE_OPTIONS,
                        null,
                        OrderingMode.PER_KEY,
                        null,
                        PubSubSubscriberOptions.defaults(),
                        false,
                        null,
                        null,
                        null,
                        null,
                        null,
                        false,
                        null);

        assertThatThrownBy(() -> source.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("enableMessageOrdering(true)");
    }

    @Test
    void leavesTheSourceParallelismUnsetWhenItWasNotGiven() {
        PubSubDynamicSource source =
                new PubSubDynamicSource(
                        "catalog.db.source",
                        PHYSICAL_DATA_TYPE,
                        new DecodingTestFormat(),
                        SUBSCRIPTIONS,
                        Collections.emptyMap(),
                        null,
                        null,
                        null,
                        PubSubSubscriberOptions.defaults(),
                        false,
                        null,
                        null,
                        null,
                        null,
                        null,
                        false,
                        null);

        ScanTableSource.ScanRuntimeProvider provider =
                source.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);

        assertThat(((SourceProvider) provider).getParallelism()).isEmpty();
    }

    @Test
    void theSelectedConnectorKeysArePartOfTheIdentityOnTheirOwn() {
        // Every other assertion here that reaches the applied keys does so through inequality
        // after applyReadableMetadata -- which producedDataType alone already satisfies, so a
        // source storing the wrong keys, or none, would look identical. Same produced type on both
        // sides isolates the keys.
        PubSubDynamicSource withMessageId = source();
        withMessageId.applyReadableMetadata(
                Collections.singletonList("message-id"), PRODUCED_DATA_TYPE);
        PubSubDynamicSource withPublishTime = source();
        withPublishTime.applyReadableMetadata(
                Collections.singletonList("publish-time"), PRODUCED_DATA_TYPE);
        PubSubDynamicSource alsoMessageId = source();
        alsoMessageId.applyReadableMetadata(
                Collections.singletonList("message-id"), PRODUCED_DATA_TYPE);

        assertThat(withMessageId).isNotEqualTo(withPublishTime).isEqualTo(alsoMessageId);
    }

    @Test
    void theProducedTypeIsPartOfTheIdentityOnItsOwn() {
        PubSubDynamicSource one = source();
        one.applyReadableMetadata(Collections.singletonList("message-id"), PRODUCED_DATA_TYPE);
        PubSubDynamicSource other = source();
        other.applyReadableMetadata(
                Collections.singletonList("message-id"),
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.STRING()),
                        DataTypes.FIELD("m", DataTypes.BIGINT())));

        assertThat(one).isNotEqualTo(other);
    }

    @Test
    void anUnknownMetadataKeyIsRejected() {
        PubSubDynamicSource source = source();
        source.applyReadableMetadata(Collections.singletonList("no-such-key"), PRODUCED_DATA_TYPE);

        // 'no-such-key' is not one of the connector's, so it was routed to the format; asking the
        // connector for it is a programming error rather than a user one.
        assertThatThrownBy(() -> ReadableMetadata.of("no-such-key"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("no-such-key");
    }

    @Test
    void listedMetadataIsUnchangedByApplying() {
        PubSubDynamicSource source = source();
        Map<String, DataType> before = source.listReadableMetadata();

        source.applyReadableMetadata(Collections.singletonList("message-id"), PRODUCED_DATA_TYPE);

        assertThat(source.listReadableMetadata()).isEqualTo(before);
    }

    /** A format whose decoder actually exists, so a runtime provider can be built from it. */
    private static final class DecodingTestFormat
            implements DecodingFormat<DeserializationSchema<RowData>> {

        @Override
        public DeserializationSchema<RowData> createRuntimeDecoder(
                DynamicTableSource.Context context, DataType physicalDataType) {
            return new DeserializationSchema<RowData>() {

                private static final long serialVersionUID = 1L;

                @Override
                public RowData deserialize(byte[] message) {
                    return null;
                }

                @Override
                public boolean isEndOfStream(RowData nextElement) {
                    return false;
                }

                @Override
                public TypeInformation<RowData> getProducedType() {
                    return InternalTypeInfo.of(RowType.of(new VarCharType(VarCharType.MAX_LENGTH)));
                }
            };
        }

        @Override
        public ChangelogMode getChangelogMode() {
            return ChangelogMode.insertOnly();
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof DecodingTestFormat;
        }

        @Override
        public int hashCode() {
            return DecodingTestFormat.class.hashCode();
        }
    }
}
