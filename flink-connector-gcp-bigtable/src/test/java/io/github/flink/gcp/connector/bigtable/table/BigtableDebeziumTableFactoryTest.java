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

package io.github.flink.gcp.connector.bigtable.table;

import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.utils.FactoryMocks;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;
import org.apache.flink.table.types.DataType;

import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.bigtable.source.BigtableChangeStreamSource;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.bigtable.table.source.BigtableChangeStreamDynamicSource;
import io.github.flink.gcp.connector.bigtable.table.source.BigtableChangeStreamEnvelopeSchema;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The factory's half of {@code scan.change-stream.changelog-mode = 'debezium'}: which options each
 * input takes and refuses, and which declared rows it accepts. Every refusal is asserted by a
 * sentence naming the option or column it refuses, never by a key alone, which Flink's dump of the
 * {@code WITH} clause would satisfy for any failure.
 */
class BigtableDebeziumTableFactoryTest {

    private static final String DEBEZIUM =
            "'scan.change-stream.changelog-mode' = 'debezium' with"
                    + " 'scan.change-stream.debezium.input-mode' = ";

    private static final DataType ENVELOPE_IMAGE = BigtableChangeStreamEnvelopeSchema.DATA_TYPE;

    private static final DataType PROFILE =
            DataTypes.ROW(
                    DataTypes.FIELD("profile_id", DataTypes.STRING()),
                    DataTypes.FIELD("name", DataTypes.STRING()),
                    DataTypes.FIELD("tier", DataTypes.STRING()));

    private static final DataType SOURCE =
            DataTypes.ROW(
                    DataTypes.FIELD("connector", DataTypes.STRING()),
                    DataTypes.FIELD("ts_ns", DataTypes.BIGINT().notNull()),
                    DataTypes.FIELD("tie_breaker", DataTypes.INT()),
                    DataTypes.FIELD("source_cluster_id", DataTypes.STRING()));

    private static Map<String, String> envelopeOptions() {
        Map<String, String> options = new HashMap<>();
        options.put("connector", BigtableDynamicTableFactory.IDENTIFIER);
        options.put("project", "my-project");
        options.put("instance", "my-instance");
        options.put("table", "my-table");
        options.put("scan.mode", "change-stream");
        options.put("scan.app-profile-id", "single-cluster-profile");
        options.put("scan.change-stream.changelog-mode", "debezium");
        options.put("scan.change-stream.debezium.input-mode", "envelope");
        return options;
    }

    private static Map<String, String> selectedCellOptions() {
        Map<String, String> options = envelopeOptions();
        options.put("scan.change-stream.debezium.input-mode", "selected-cell");
        options.put("scan.change-stream.selected-cell.family", "state");
        options.put("scan.change-stream.selected-cell.qualifier-base64", "Y3VycmVudA==");
        options.put("scan.change-stream.selected-cell.source-cluster-id", "cluster-a");
        options.put("value.format", "json");
        return options;
    }

    private static ResolvedSchema schema(Column... columns) {
        return ResolvedSchema.of(columns);
    }

    private static ResolvedSchema envelopeSchema() {
        return schema(
                Column.physical("before", ENVELOPE_IMAGE),
                Column.physical("after", ENVELOPE_IMAGE),
                Column.physical("op", DataTypes.STRING()),
                Column.physical("source", SOURCE),
                Column.physical("ts_ms", DataTypes.BIGINT()));
    }

    private static ResolvedSchema selectedCellSchema() {
        return schema(
                Column.physical("key_profile_id", DataTypes.STRING()),
                Column.physical("before", PROFILE),
                Column.physical("after", PROFILE),
                Column.physical("op", DataTypes.STRING()),
                Column.physical("source", SOURCE));
    }

    private static DynamicTableSource source(ResolvedSchema schema, Map<String, String> options) {
        return FactoryMocks.createTableSource(schema, options);
    }

    @Test
    void anEnvelopeTableIsAnInsertOnlySourceOfTheDeclaredRow() {
        DynamicTableSource source = source(envelopeSchema(), envelopeOptions());

        assertThat(source).isInstanceOf(BigtableChangeStreamDynamicSource.class);
        assertThat(((ScanTableSource) source).getChangelogMode())
                .isEqualTo(ChangelogMode.insertOnly());
        assertThat(source.copy()).isEqualTo(source);
        assertThat(built(source)).isNotNull();
    }

    @Test
    void aSelectedCellTableIsAnInsertOnlySourceAndBuildsItsValueFormat() {
        DynamicTableSource source = source(selectedCellSchema(), selectedCellOptions());

        assertThat(((ScanTableSource) source).getChangelogMode())
                .isEqualTo(ChangelogMode.insertOnly());
        assertThat(source.copy()).isEqualTo(source);
        assertThat(built(source)).isNotNull();
    }

    @Test
    void theSelectedCellInputDecodesTheCellThroughTheDeclaredFormat() throws Exception {
        // The format decodes the payload type the planner derives from the declared image. One
        // that kept the key field would shift every payload value by one position.
        @SuppressWarnings("unchecked")
        BigtableChangeStreamDeserializationSchema<RowData> deserializer =
                (BigtableChangeStreamDeserializationSchema<RowData>)
                        built(source(selectedCellSchema(), selectedCellOptions()))
                                .getConfig()
                                .getDeserializer();
        deserializer.open(null);
        List<RowData> records = new ArrayList<>();

        deserializer.deserialize(
                new BigtableChangeStreamMutation(
                        ByteString.copyFromUtf8("row-1"),
                        BigtableChangeStreamMutation.MutationType.USER,
                        "cluster-a",
                        Instant.parse("2026-12-20T00:00:00Z"),
                        0,
                        "token",
                        Instant.parse("2026-12-20T00:00:00Z"),
                        Arrays.asList(
                                new BigtableChangeStreamMutation.DeleteFamilyEntry("state"),
                                new BigtableChangeStreamMutation.SetCellEntry(
                                        "state",
                                        ByteString.copyFromUtf8("current"),
                                        1L,
                                        ByteString.copyFromUtf8(
                                                "{\"name\":\"Ada\",\"tier\":\"gold\"}")))),
                new ListCollector<>(records));

        assertThat(records).hasSize(1);
        RowData record = records.get(0);
        assertThat(record.getString(0).toString()).as("key_profile_id").isEqualTo("row-1");
        assertThat(record.getString(3).toString()).as("op").isEqualTo("u");
        RowData after = record.getRow(2, 3);
        assertThat(after.getString(0).toString()).isEqualTo("row-1");
        assertThat(after.getString(1).toString()).isEqualTo("Ada");
        assertThat(after.getString(2).toString()).isEqualTo("gold");
    }

    @Test
    void theSelectedCellInputIgnoresAGarbageCollectionUnlessTheOptionSaysDelete() throws Exception {
        BigtableChangeStreamMutation collection =
                new BigtableChangeStreamMutation(
                        ByteString.copyFromUtf8("row-1"),
                        BigtableChangeStreamMutation.MutationType.GARBAGE_COLLECTION,
                        "",
                        Instant.parse("2026-12-20T00:00:00Z"),
                        0,
                        "token",
                        Instant.parse("2026-12-20T00:00:00Z"),
                        Collections.singletonList(
                                new BigtableChangeStreamMutation.DeleteFamilyEntry("state")));
        assertThat(deserialize(selectedCellOptions(), collection)).isEmpty();

        Map<String, String> deleting = selectedCellOptions();
        deleting.put("scan.change-stream.selected-cell.garbage-collection", "delete");
        List<RowData> records = deserialize(deleting, collection);
        assertThat(records).hasSize(1);
        assertThat(records.get(0).getString(3).toString()).as("op").isEqualTo("d");
        DynamicTableSource source = source(selectedCellSchema(), deleting);
        assertThat(source.copy()).isEqualTo(source);
    }

    private static List<RowData> deserialize(
            Map<String, String> options, BigtableChangeStreamMutation mutation) throws Exception {
        return deserialize(selectedCellSchema(), options, mutation);
    }

    private static List<RowData> deserialize(
            ResolvedSchema schema,
            Map<String, String> options,
            BigtableChangeStreamMutation mutation)
            throws Exception {
        @SuppressWarnings("unchecked")
        BigtableChangeStreamDeserializationSchema<RowData> deserializer =
                (BigtableChangeStreamDeserializationSchema<RowData>)
                        built(source(schema, options)).getConfig().getDeserializer();
        deserializer.open(null);
        List<RowData> records = new ArrayList<>();
        deserializer.deserialize(mutation, new ListCollector<>(records));
        return records;
    }

    @Test
    void aRowKeyTheKeyFieldCannotDecodeNamesTheTrailingBytesOption() throws Exception {
        DataType image =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.INT()),
                        DataTypes.FIELD("name", DataTypes.STRING()));
        Map<String, String> options = selectedCellOptions();
        options.put("decode.trailing-bytes", "reject");
        @SuppressWarnings("unchecked")
        BigtableChangeStreamDeserializationSchema<RowData> deserializer =
                (BigtableChangeStreamDeserializationSchema<RowData>)
                        built(
                                        source(
                                                schema(
                                                        Column.physical("key_id", DataTypes.INT()),
                                                        Column.physical("before", image),
                                                        Column.physical("after", image),
                                                        Column.physical("op", DataTypes.STRING())),
                                                options))
                                .getConfig()
                                .getDeserializer();
        deserializer.open(null);

        // The five-byte row key "row-1" is longer than an INT's four bytes.
        assertThatThrownBy(
                        () ->
                                deserializer.deserialize(
                                        new BigtableChangeStreamMutation(
                                                ByteString.copyFromUtf8("row-1"),
                                                BigtableChangeStreamMutation.MutationType.USER,
                                                "cluster-a",
                                                Instant.parse("2026-12-20T00:00:00Z"),
                                                0,
                                                "token",
                                                Instant.parse("2026-12-20T00:00:00Z"),
                                                Collections.singletonList(
                                                        new BigtableChangeStreamMutation
                                                                .DeleteFamilyEntry("state"))),
                                        new ListCollector<>(new ArrayList<>())))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("holds 5 byte(s)")
                .hasMessageContaining(
                        "row-key field type cannot decode under"
                                + " 'decode.trailing-bytes' = 'reject'.");
    }

    @Test
    void requiresTheInputModeUnderDebezium() {
        Map<String, String> options = envelopeOptions();
        options.remove("scan.change-stream.debezium.input-mode");

        assertThatThrownBy(() -> source(envelopeSchema(), options))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.debezium.input-mode' is required when"
                                + " 'scan.change-stream.changelog-mode' = 'debezium'");
    }

    @Test
    void refusesTheInputModeUnderTheOtherChangelogModes() {
        Map<String, String> envelope = envelopeOptions();
        envelope.put("scan.change-stream.changelog-mode", "envelope");
        assertThatThrownBy(
                        () ->
                                source(
                                        schema(
                                                Column.physical("row_key", DataTypes.BYTES()),
                                                Column.physical(
                                                        "entries",
                                                        ENVELOPE_IMAGE.getChildren().get(1))),
                                        envelope))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.debezium.input-mode' is valid only when"
                                + " 'scan.change-stream.changelog-mode' = 'debezium'");

        Map<String, String> selectedCell = selectedCellOptions();
        selectedCell.put("scan.change-stream.changelog-mode", "selected-cell");
        assertThatThrownBy(
                        () ->
                                source(
                                        new ResolvedSchema(
                                                Arrays.asList(
                                                        Column.physical(
                                                                "id", DataTypes.STRING().notNull()),
                                                        Column.physical(
                                                                "name", DataTypes.STRING())),
                                                Collections.emptyList(),
                                                UniqueConstraint.primaryKey(
                                                        "pk", Collections.singletonList("id"))),
                                        selectedCell))
                .hasStackTraceContaining(
                        "Option 'scan.change-stream.debezium.input-mode' is valid only when"
                                + " 'scan.change-stream.changelog-mode' = 'debezium'");
    }

    @Test
    void refusesAPrimaryKey() {
        ResolvedSchema keyed =
                new ResolvedSchema(
                        selectedCellSchema().getColumns(),
                        Collections.emptyList(),
                        UniqueConstraint.primaryKey(
                                "pk", Collections.singletonList("key_profile_id")));

        assertThatThrownBy(() -> source(keyed, selectedCellOptions()))
                .hasStackTraceContaining(
                        "with 'scan.change-stream.changelog-mode' = 'debezium' is an insert-only"
                                + " log of Debezium records and must not declare a primary key");
    }

    @Test
    void theEnvelopeInputRefusesEveryOptionThatDecodesACell() {
        for (Map.Entry<String, String> refused :
                Arrays.asList(
                        Map.entry("scan.change-stream.selected-cell.family", "state"),
                        Map.entry("scan.change-stream.selected-cell.qualifier-base64", "cQ=="),
                        Map.entry(
                                "scan.change-stream.selected-cell.source-cluster-id", "cluster-1"),
                        Map.entry("scan.change-stream.selected-cell.garbage-collection", "delete"),
                        Map.entry("value.format", "json"),
                        Map.entry("decode.trailing-bytes", "reject"))) {
            Map<String, String> options = envelopeOptions();
            options.put(refused.getKey(), refused.getValue());
            assertThatThrownBy(() -> source(envelopeSchema(), options))
                    .as("with option '%s'", refused.getKey())
                    .hasStackTraceContaining(
                            "Options '"
                                    + refused.getKey()
                                    + "' are not valid when"
                                    + " 'scan.change-stream.debezium.input-mode' = 'envelope'");
        }
    }

    @Test
    void bothInputsRefuseTheCoordinateColumns() {
        for (Map<String, String> base : Arrays.asList(envelopeOptions(), selectedCellOptions())) {
            ResolvedSchema schema =
                    base.get("scan.change-stream.debezium.input-mode").equals("envelope")
                            ? envelopeSchema()
                            : selectedCellSchema();
            for (String refused :
                    Arrays.asList(
                            "scan.change-stream.commit-timestamp-column",
                            "scan.change-stream.tie-breaker-column")) {
                Map<String, String> options = new HashMap<>(base);
                options.put(refused, "commit");
                assertThatThrownBy(() -> source(schema, options))
                        .as("with option '%s' under %s", refused, base)
                        .hasStackTraceContaining(
                                "Options '"
                                        + refused
                                        + "' are not valid when"
                                        + " 'scan.change-stream.changelog-mode' = 'debezium'")
                        .hasStackTraceContaining(
                                "declare 'ts_ns' and 'tie_breaker' in the 'source' column");
            }
        }
    }

    @Test
    void theSelectedCellInputRequiresItsProtocolOptionsAndAnInsertOnlyFormat() {
        for (String required :
                Arrays.asList(
                        "scan.change-stream.selected-cell.family",
                        "scan.change-stream.selected-cell.qualifier-base64",
                        "scan.change-stream.selected-cell.source-cluster-id")) {
            Map<String, String> options = selectedCellOptions();
            options.remove(required);
            assertThatThrownBy(() -> source(selectedCellSchema(), options))
                    .as("without option '%s'", required)
                    .hasStackTraceContaining(
                            "Option '"
                                    + required
                                    + "' is required when "
                                    + DEBEZIUM
                                    + "'selected-cell'.");
        }

        // Both refusals name the configuration the DDL chose, not the keyed selected-cell mode.
        Map<String, String> changelogFormat = selectedCellOptions();
        changelogFormat.put("value.format", "debezium-json");
        assertThatThrownBy(() -> source(selectedCellSchema(), changelogFormat))
                .hasStackTraceContaining(
                        "Format 'debezium-json' must be insert-only when "
                                + DEBEZIUM
                                + "'selected-cell'; the connector derives the 'u' and 'd'"
                                + " records");
    }

    @Test
    void refusesARowThatIsNotALayout() {
        assertRefused(
                envelopeOptions(),
                schema(
                        Column.physical("before", ENVELOPE_IMAGE),
                        Column.physical("after", ENVELOPE_IMAGE)),
                "'envelope': the required column 'op' STRING is missing");
        assertRefused(
                envelopeOptions(),
                schema(
                        Column.physical("before", DataTypes.STRING()),
                        Column.physical("after", ENVELOPE_IMAGE),
                        Column.physical("op", DataTypes.STRING())),
                "'envelope': the column 'before' must be a ROW");
        assertRefused(
                selectedCellOptions(),
                schema(
                        Column.physical("key_profile_id", DataTypes.STRING()),
                        Column.physical("before", PROFILE),
                        Column.physical(
                                "after",
                                DataTypes.ROW(DataTypes.FIELD("profile_id", DataTypes.STRING()))),
                        Column.physical("op", DataTypes.STRING())),
                "'selected-cell': 'before' and 'after' must be identical nullable ROW types");
        assertRefused(
                envelopeOptions(),
                schema(
                        Column.physical("before", ENVELOPE_IMAGE),
                        Column.physical("after", ENVELOPE_IMAGE),
                        Column.physical("op", DataTypes.INT())),
                "'envelope': the column 'op' must be STRING");
        assertRefused(
                envelopeOptions(),
                schema(
                        Column.physical("before", ENVELOPE_IMAGE),
                        Column.physical("after", ENVELOPE_IMAGE),
                        Column.physical("op", DataTypes.STRING()),
                        Column.physical("ts_us", DataTypes.INT())),
                "'envelope': the column 'ts_us' must be BIGINT");
        assertRefused(
                envelopeOptions(),
                schema(
                        Column.physical("before", ENVELOPE_IMAGE),
                        Column.physical("after", ENVELOPE_IMAGE),
                        Column.physical("op", DataTypes.STRING()),
                        Column.physical("extra", DataTypes.STRING())),
                "'envelope': unexpected column 'extra'");
    }

    @Test
    void refusesANotNullBeforeOrAfter() {
        String detail = "'before' and 'after' must be identical nullable ROW types";
        assertRefused(
                selectedCellOptions(),
                schema(
                        Column.physical("key_profile_id", DataTypes.STRING()),
                        Column.physical("before", PROFILE.notNull()),
                        Column.physical("after", PROFILE.notNull()),
                        Column.physical("op", DataTypes.STRING())),
                "'selected-cell': " + detail);
        assertRefused(
                selectedCellOptions(),
                schema(
                        Column.physical("key_profile_id", DataTypes.STRING()),
                        Column.physical("before", PROFILE),
                        Column.physical("after", PROFILE.notNull()),
                        Column.physical("op", DataTypes.STRING())),
                "'selected-cell': " + detail);
        assertRefused(
                envelopeOptions(),
                schema(
                        Column.physical("before", ENVELOPE_IMAGE.notNull()),
                        Column.physical("after", ENVELOPE_IMAGE.notNull()),
                        Column.physical("op", DataTypes.STRING())),
                "'envelope': " + detail);
    }

    @Test
    void theEnvelopeInputTakesExactlyTheEnvelopeImageAndNoKeyCopy() {
        DataType rowKeyOnly = DataTypes.ROW(DataTypes.FIELD("row_key", DataTypes.BYTES()));
        assertRefused(
                envelopeOptions(),
                schema(
                        Column.physical("before", rowKeyOnly),
                        Column.physical("after", rowKeyOnly),
                        Column.physical("op", DataTypes.STRING())),
                "'envelope': 'before' and 'after' must each be exactly the envelope image");
        assertRefused(
                envelopeOptions(),
                schema(
                        Column.physical("key_row_key", DataTypes.BYTES()),
                        Column.physical("before", ENVELOPE_IMAGE),
                        Column.physical("after", ENVELOPE_IMAGE),
                        Column.physical("op", DataTypes.STRING())),
                "'envelope': unexpected column 'key_row_key'");
    }

    @Test
    void theSelectedCellInputTakesExactlyOneMatchingKeyCopy() {
        assertRefused(
                selectedCellOptions(),
                schema(
                        Column.physical("before", PROFILE),
                        Column.physical("after", PROFILE),
                        Column.physical("op", DataTypes.STRING())),
                "'selected-cell': declare exactly one key_<field> column naming the image field"
                        + " that receives the row key, but 0 were declared");
        assertRefused(
                selectedCellOptions(),
                schema(
                        Column.physical("key_profile_id", DataTypes.STRING()),
                        Column.physical("key_name", DataTypes.STRING()),
                        Column.physical("before", PROFILE),
                        Column.physical("after", PROFILE),
                        Column.physical("op", DataTypes.STRING())),
                "but 2 were declared");
        assertRefused(
                selectedCellOptions(),
                schema(
                        Column.physical("key_profile_id", DataTypes.STRING().notNull()),
                        Column.physical("before", PROFILE),
                        Column.physical("after", PROFILE),
                        Column.physical("op", DataTypes.STRING())),
                "'key_profile_id' must copy the image field 'profile_id' with the same type and"
                        + " nullability");
        assertRefused(
                selectedCellOptions(),
                schema(
                        Column.physical("key_missing", DataTypes.STRING()),
                        Column.physical("before", PROFILE),
                        Column.physical("after", PROFILE),
                        Column.physical("op", DataTypes.STRING())),
                "'key_missing' must copy the image field 'missing'");
        DataType arrayKey =
                DataTypes.ROW(
                        DataTypes.FIELD("ids", DataTypes.ARRAY(DataTypes.INT())),
                        DataTypes.FIELD("name", DataTypes.STRING()));
        assertRefused(
                selectedCellOptions(),
                schema(
                        Column.physical("key_ids", DataTypes.ARRAY(DataTypes.INT())),
                        Column.physical("before", arrayKey),
                        Column.physical("after", arrayKey),
                        Column.physical("op", DataTypes.STRING())),
                "'selected-cell': the row-key field 'ids' cannot be decoded");
    }

    private static Map<String, String> keyPrefix(String prefix) {
        Map<String, String> options = selectedCellOptions();
        options.put("scan.change-stream.debezium.key-prefix", prefix);
        return options;
    }

    /** The profile layout without timestamps, with the given columns in front of the images. */
    private static ResolvedSchema profiles(Column... extra) {
        List<Column> columns = new ArrayList<>(Arrays.asList(extra));
        columns.add(Column.physical("before", PROFILE));
        columns.add(Column.physical("after", PROFILE));
        columns.add(Column.physical("op", DataTypes.STRING()));
        return ResolvedSchema.of(columns);
    }

    @Test
    void aConfiguredKeyPrefixChangesOnlyTheNameOfTheKeyCopy() throws Exception {
        ResolvedSchema renamed = profiles(Column.physical("pk_profile_id", DataTypes.STRING()));
        ResolvedSchema released = profiles(Column.physical("key_profile_id", DataTypes.STRING()));
        BigtableChangeStreamMutation.DeleteFamilyEntry delete =
                new BigtableChangeStreamMutation.DeleteFamilyEntry("state");
        BigtableChangeStreamMutation.SetCellEntry set =
                new BigtableChangeStreamMutation.SetCellEntry(
                        "state",
                        ByteString.copyFromUtf8("current"),
                        1L,
                        ByteString.copyFromUtf8("{\"name\":\"Ada\",\"tier\":\"gold\"}"));
        Map<String, List<BigtableChangeStreamMutation.Entry>> mutations = new HashMap<>();
        mutations.put("u", Arrays.asList(delete, set));
        mutations.put("d", Collections.singletonList(delete));
        for (Map.Entry<String, List<BigtableChangeStreamMutation.Entry>> change :
                mutations.entrySet()) {
            BigtableChangeStreamMutation mutation =
                    new BigtableChangeStreamMutation(
                            ByteString.copyFromUtf8("row-1"),
                            BigtableChangeStreamMutation.MutationType.USER,
                            "cluster-a",
                            Instant.parse("2026-12-20T00:00:00Z"),
                            0,
                            "token",
                            Instant.parse("2026-12-20T00:00:00Z"),
                            change.getValue());
            List<RowData> rows = deserialize(renamed, keyPrefix("pk_"), mutation);
            assertThat(rows).hasSize(1);
            assertThat(rows.get(0).getString(0).toString()).isEqualTo("row-1");
            assertThat(rows.get(0).getString(3).toString()).isEqualTo(change.getKey());
            assertThat(rows).isEqualTo(deserialize(released, selectedCellOptions(), mutation));
        }
        DynamicTableSource source = source(renamed, keyPrefix("pk_"));
        assertThat(source.copy()).isEqualTo(source).hasSameHashCodeAs(source);
    }

    @Test
    void refusesALayoutThatDoesNotFollowTheConfiguredKeyPrefix() {
        assertRefused(
                keyPrefix("pk_"),
                profiles(Column.physical("key_profile_id", DataTypes.STRING())),
                "unexpected column 'key_profile_id'. Allowed columns are before, after, op, source,"
                        + " ts_ms, ts_us, ts_ns and one pk_<field>, whose prefix"
                        + " 'scan.change-stream.debezium.key-prefix' sets");
        assertRefused(
                selectedCellOptions(),
                profiles(Column.physical("pk_profile_id", DataTypes.STRING())),
                "unexpected column 'pk_profile_id'");
        assertRefused(
                keyPrefix("pk_"),
                profiles(),
                "declare exactly one pk_<field> column naming the image field");
        assertRefused(
                keyPrefix("pk_"),
                profiles(
                        Column.physical("pk_profile_id", DataTypes.STRING()),
                        Column.physical("pk_name", DataTypes.STRING())),
                "but 2 were declared");
        for (DataType mistyped : Arrays.asList(DataTypes.INT(), DataTypes.STRING().notNull())) {
            assertRefused(
                    keyPrefix("pk_"),
                    profiles(Column.physical("pk_profile_id", mistyped)),
                    "'pk_profile_id' must copy the image field 'profile_id' with the same type and"
                            + " nullability");
        }
        for (String blank : Arrays.asList("", " ")) {
            assertThatThrownBy(() -> source(selectedCellSchema(), keyPrefix(blank)))
                    .hasStackTraceContaining(
                            "Option 'scan.change-stream.debezium.key-prefix' must not be blank");
        }
    }

    @Test
    void refusesAKeyPrefixThatGivesAnEnvelopeColumnASecondMeaning() {
        DataType image =
                DataTypes.ROW(
                        DataTypes.FIELD("ms", DataTypes.BIGINT()),
                        DataTypes.FIELD("id", DataTypes.BIGINT()));
        for (DataType declared : Arrays.asList(DataTypes.BIGINT(), DataTypes.STRING())) {
            assertRefused(
                    keyPrefix("ts_"),
                    schema(
                            Column.physical("ts_id", DataTypes.BIGINT()),
                            Column.physical("before", image),
                            Column.physical("after", image),
                            Column.physical("op", DataTypes.STRING()),
                            Column.physical("ts_ms", declared)),
                    "'scan.change-stream.debezium.key-prefix' = 'ts_' makes the column 'ts_ms' both"
                            + " the envelope column and the copy of the image field 'ms'");
        }
        // The required op column is no exception.
        DataType shortName =
                DataTypes.ROW(
                        DataTypes.FIELD("p", DataTypes.STRING()),
                        DataTypes.FIELD("id", DataTypes.STRING()));
        assertRefused(
                keyPrefix("o"),
                schema(
                        Column.physical("oid", DataTypes.STRING()),
                        Column.physical("before", shortName),
                        Column.physical("after", shortName),
                        Column.physical("op", DataTypes.STRING())),
                "makes the column 'op' both the envelope column");
        assertThat(
                        source(
                                profiles(
                                        Column.physical("ts_ms", DataTypes.BIGINT()),
                                        Column.physical("ts_profile_id", DataTypes.STRING())),
                                keyPrefix("ts_")))
                .isInstanceOf(BigtableChangeStreamDynamicSource.class);
    }

    @Test
    void refusesAKeyPrefixWhereNoKeyCopyExists() {
        // The released name is refused too: the option is refused for being set.
        for (String prefix : Arrays.asList("pk_", "key_")) {
            Map<String, String> envelopeInput = envelopeOptions();
            envelopeInput.put("scan.change-stream.debezium.key-prefix", prefix);
            assertThatThrownBy(() -> source(envelopeSchema(), envelopeInput))
                    .hasStackTraceContaining(
                            "Option 'scan.change-stream.debezium.key-prefix' is not valid when"
                                    + " 'scan.change-stream.debezium.input-mode' = 'envelope'");
            for (String mode : Arrays.asList("envelope", "selected-cell")) {
                Map<String, String> options = keyPrefix(prefix);
                options.remove("scan.change-stream.debezium.input-mode");
                options.put("scan.change-stream.changelog-mode", mode);
                assertThatThrownBy(() -> source(selectedCellSchema(), options))
                        .hasStackTraceContaining(
                                "Option 'scan.change-stream.debezium.key-prefix' is valid only when"
                                        + " 'scan.change-stream.changelog-mode' = 'debezium'");
            }
        }
    }

    @Test
    void refusesANotNullNonKeyImageFieldAndAcceptsANotNullKey() {
        DataType notNullName =
                DataTypes.ROW(
                        DataTypes.FIELD("profile_id", DataTypes.STRING().notNull()),
                        DataTypes.FIELD("name", DataTypes.STRING().notNull()));
        assertRefused(
                selectedCellOptions(),
                schema(
                        Column.physical("key_profile_id", DataTypes.STRING().notNull()),
                        Column.physical("before", notNullName),
                        Column.physical("after", notNullName),
                        Column.physical("op", DataTypes.STRING())),
                "'selected-cell': the image field 'name' is declared NOT NULL, but a non-key"
                        + " image field is null whenever the record does not carry it");

        DataType notNullKey =
                DataTypes.ROW(
                        DataTypes.FIELD("profile_id", DataTypes.STRING().notNull()),
                        DataTypes.FIELD("name", DataTypes.STRING()));
        assertThat(
                        source(
                                schema(
                                        Column.physical(
                                                "key_profile_id", DataTypes.STRING().notNull()),
                                        Column.physical("before", notNullKey),
                                        Column.physical("after", notNullKey),
                                        Column.physical("op", DataTypes.STRING().notNull())),
                                selectedCellOptions()))
                .isInstanceOf(BigtableChangeStreamDynamicSource.class);
    }

    @Test
    void checksTheSourceFieldsAgainstTheClosedCatalogue() {
        assertRefused(
                envelopeOptions(),
                withSource(DataTypes.ROW(DataTypes.FIELD("db", DataTypes.STRING()))),
                "'envelope': unknown source field 'db'. Allowed source fields are connector,"
                        + " ts_ms, ts_us, ts_ns, snapshot, project_id, instance_id, table,"
                        + " app_profile_id, mutation_type, source_cluster_id, tie_breaker,"
                        + " selected_cell_family, selected_cell_qualifier");
        assertRefused(
                envelopeOptions(),
                withSource(DataTypes.ROW(DataTypes.FIELD("tie_breaker", DataTypes.BIGINT()))),
                "'envelope': the field 'source.tie_breaker' must be INT");
        assertRefused(
                envelopeOptions(),
                withSource(
                        DataTypes.ROW(
                                DataTypes.FIELD(
                                        "source_cluster_id", DataTypes.STRING().notNull()))),
                "'envelope': the field 'source.source_cluster_id' is null for a"
                        + " garbage-collection mutation and must be declared nullable");
        assertRefused(
                envelopeOptions(),
                withSource(
                        DataTypes.ROW(
                                DataTypes.FIELD(
                                        "selected_cell_family", DataTypes.STRING().notNull()))),
                "'envelope': the field 'source.selected_cell_family' is null under the envelope"
                        + " input and must be declared nullable");
        assertRefused(
                envelopeOptions(),
                withSource(
                        DataTypes.ROW(
                                DataTypes.FIELD("selected_cell_qualifier", DataTypes.STRING()))),
                "'envelope': the field 'source.selected_cell_qualifier' must be BYTES");

        List<DataTypes.Field> everyField = new ArrayList<>();
        for (String name :
                Arrays.asList(
                        "app_profile_id",
                        "connector",
                        "instance_id",
                        "mutation_type",
                        "project_id",
                        "snapshot",
                        "source_cluster_id",
                        "table")) {
            everyField.add(DataTypes.FIELD(name, DataTypes.STRING()));
        }
        everyField.add(DataTypes.FIELD("tie_breaker", DataTypes.INT().notNull()));
        everyField.add(DataTypes.FIELD("ts_ns", DataTypes.BIGINT()));
        everyField.add(DataTypes.FIELD("ts_us", DataTypes.BIGINT().notNull()));
        everyField.add(DataTypes.FIELD("ts_ms", DataTypes.BIGINT()));
        everyField.add(DataTypes.FIELD("selected_cell_family", DataTypes.STRING()));
        everyField.add(DataTypes.FIELD("selected_cell_qualifier", DataTypes.BYTES()));
        assertThat(
                        source(
                                withSource(
                                        DataTypes.ROW(everyField.toArray(new DataTypes.Field[0]))),
                                envelopeOptions()))
                .isInstanceOf(BigtableChangeStreamDynamicSource.class);
    }

    @Test
    void theSelectedCellInputFillsTheSelectedCellSourceFieldsOnEveryRecord() {
        DataType source =
                DataTypes.ROW(
                        DataTypes.FIELD("selected_cell_qualifier", DataTypes.BYTES().notNull()),
                        DataTypes.FIELD("selected_cell_family", DataTypes.STRING().notNull()));
        assertThat(
                        source(
                                schema(
                                        Column.physical("key_profile_id", DataTypes.STRING()),
                                        Column.physical("before", PROFILE),
                                        Column.physical("after", PROFILE),
                                        Column.physical("op", DataTypes.STRING()),
                                        Column.physical("source", source)),
                                selectedCellOptions()))
                .isInstanceOf(BigtableChangeStreamDynamicSource.class);
    }

    @Test
    void theSelectedCellInputRefusesAnImageOfTheRowKeyAlone() {
        DataType keyOnly = DataTypes.ROW(DataTypes.FIELD("profile_id", DataTypes.STRING()));
        assertRefused(
                selectedCellOptions(),
                schema(
                        Column.physical("key_profile_id", DataTypes.STRING()),
                        Column.physical("before", keyOnly),
                        Column.physical("after", keyOnly),
                        Column.physical("op", DataTypes.STRING())),
                "'selected-cell': 'before' and 'after' declare only the row-key field"
                        + " 'profile_id'. Declare at least one other image field for"
                        + " 'value.format' to decode.");
    }

    private static ResolvedSchema withSource(DataType source) {
        return schema(
                Column.physical("op", DataTypes.STRING()),
                Column.physical("source", source),
                Column.physical("after", ENVELOPE_IMAGE),
                Column.physical("before", ENVELOPE_IMAGE));
    }

    private static void assertRefused(
            Map<String, String> options, ResolvedSchema schema, String detail) {
        assertThatThrownBy(() -> source(schema, options))
                .hasStackTraceContaining(DEBEZIUM)
                .hasStackTraceContaining(detail);
    }

    private static BigtableChangeStreamSource<?> built(DynamicTableSource source) {
        SourceProvider provider =
                (SourceProvider)
                        ((ScanTableSource) source)
                                .getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        return (BigtableChangeStreamSource<?>) provider.createSource();
    }
}
