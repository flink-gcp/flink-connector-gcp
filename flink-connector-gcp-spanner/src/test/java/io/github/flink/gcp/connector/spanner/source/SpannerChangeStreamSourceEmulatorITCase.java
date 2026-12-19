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

package io.github.flink.gcp.connector.spanner.source;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.CloseableIterator;

import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Mutation;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.github.flink.gcp.connector.base.source.StartPosition;
import io.github.flink.gcp.connector.spanner.AbstractSpannerEmulatorITCase;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.TestDirectedReads;
import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;
import io.github.flink.gcp.connector.spanner.source.changestream.ValueCaptureType;
import io.github.flink.gcp.connector.spanner.source.changestream.debezium.DebeziumEnvelopeFunction;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerChangeStreamDeserializationSchema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Runs the complete Change Streams source against both dialects of the Spanner emulator. */
class SpannerChangeStreamSourceEmulatorITCase extends AbstractSpannerEmulatorITCase {

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void readsAcrossSchemaAndValueCaptureChanges(Dialect dialect) throws Exception {
        DatabaseDestination database =
                createDatabase(
                        dialect, singersDdl(dialect), "CREATE CHANGE STREAM changes FOR singers");
        Timestamp first =
                client(database)
                        .write(
                                Collections.singletonList(
                                        Mutation.newInsertBuilder("singers")
                                                .set("id")
                                                .to(1L)
                                                .set("name")
                                                .to("Ada")
                                                .build()));

        updateDdl(database, addAgeDdl(dialect), valueCaptureDdl(dialect));
        Timestamp second =
                client(database)
                        .write(
                                Collections.singletonList(
                                        Mutation.newUpdateBuilder("singers")
                                                .set("id")
                                                .to(1L)
                                                .set("name")
                                                .to("Ada Lovelace")
                                                .set("age")
                                                .to(36L)
                                                .build()));

        List<DataChangeRecord> records = run(database, instant(first), instant(second));

        assertThat(records)
                .extracting(DataChangeRecord::getCommitTimestamp)
                .containsExactly(instant(first), instant(second));
        assertThat(records)
                .extracting(DataChangeRecord::getValueCaptureType)
                .containsExactly(ValueCaptureType.OLD_AND_NEW_VALUES, ValueCaptureType.NEW_ROW);
        assertThat(records.get(0).getColumnTypes())
                .extracting(DataChangeRecord.ColumnType::getName)
                .containsExactly("id", "name");
        assertThat(records.get(1).getColumnTypes())
                .extracting(DataChangeRecord.ColumnType::getName)
                .containsExactly("id", "name", "age");
        assertThat(records)
                .flatExtracting(DataChangeRecord::getMods)
                .allSatisfy(mod -> assertThat(mod.getKeysJson()).contains("1"));
        assertThat(records.get(0).getMods().get(0).getNewValuesJson())
                .hasValueSatisfying(json -> assertThat(json).contains("Ada"));
        assertThat(records.get(1).getMods().get(0).getNewValuesJson())
                .hasValueSatisfying(
                        json -> assertThat(json).contains("Ada Lovelace").contains("36"));
    }

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void projectsColumnsBeforeDeserialization(Dialect dialect) throws Exception {
        DatabaseDestination database =
                createDatabase(
                        dialect,
                        singersWithSecretDdl(dialect),
                        "CREATE CHANGE STREAM changes FOR singers");
        Timestamp commit =
                client(database)
                        .write(
                                Collections.singletonList(
                                        Mutation.newInsertBuilder("singers")
                                                .set("id")
                                                .to(1L)
                                                .set("name")
                                                .to("Ada")
                                                .set("secret")
                                                .to("hidden")
                                                .build()));
        Timestamp end =
                client(database)
                        .write(
                                Collections.singletonList(
                                        Mutation.newUpdateBuilder("singers")
                                                .set("id")
                                                .to(1L)
                                                .set("name")
                                                .to("Ada Lovelace")
                                                .set("secret")
                                                .to("still hidden")
                                                .build()));

        List<DataChangeRecord> records =
                run(
                        database,
                        instant(commit),
                        instant(end),
                        builder ->
                                builder.columnIncludeList(
                                        Collections.singletonList("singers\\.name")));

        assertThat(records).hasSize(2);
        assertThat(records)
                .allSatisfy(
                        record -> {
                            assertThat(record.getColumnTypes())
                                    .extracting(DataChangeRecord.ColumnType::getName)
                                    .containsExactly("id", "name");
                            JsonObject keys =
                                    JsonParser.parseString(record.getMods().get(0).getKeysJson())
                                            .getAsJsonObject();
                            assertThat(keys.keySet()).containsExactly("id");
                            assertThat(keys.get("id").getAsString()).isEqualTo("1");
                            assertThat(record.getMods().get(0).getNewValuesJson())
                                    .hasValueSatisfying(
                                            json ->
                                                    assertThat(json)
                                                            .contains("Ada")
                                                            .doesNotContain("hidden"));
                        });
    }

    @ParameterizedTest
    @EnumSource(Dialect.class)
    void readsWithDirectedReadOptions(Dialect dialect) throws Exception {
        // The emulator has no replicas to route to: this holds that the coordinator's metadata
        // queries and the partition queries carry the options without being refused. Whether the
        // service routes them is the real-GCP measurement's.
        DatabaseDestination database =
                createDatabase(
                        dialect, singersDdl(dialect), "CREATE CHANGE STREAM changes FOR singers");
        Timestamp commit =
                client(database)
                        .write(
                                Collections.singletonList(
                                        Mutation.newInsertBuilder("singers")
                                                .set("id")
                                                .to(1L)
                                                .set("name")
                                                .to("Ada")
                                                .build()));

        List<DataChangeRecord> records =
                run(
                        database,
                        instant(commit),
                        instant(commit),
                        builder ->
                                builder.directedReadOptions(TestDirectedReads.US_EAST1_READ_ONLY));

        assertThat(records).hasSize(1);
    }

    @Test
    void splitsOneRawReadAcrossTwoTableAdapters() throws Exception {
        DatabaseDestination database =
                createDatabase(
                        Dialect.GOOGLE_STANDARD_SQL,
                        singersDdl(Dialect.GOOGLE_STANDARD_SQL),
                        "CREATE TABLE albums (album_id INT64 NOT NULL) PRIMARY KEY (album_id)",
                        "CREATE CHANGE STREAM changes FOR singers, albums",
                        "ALTER CHANGE STREAM changes SET OPTIONS (value_capture_type = 'NEW_ROW_AND_OLD_VALUES')");
        Instant commit =
                instant(
                        client(database)
                                .write(
                                        List.of(
                                                Mutation.newInsertBuilder("singers")
                                                        .set("id")
                                                        .to(1L)
                                                        .set("name")
                                                        .to("Ada")
                                                        .build(),
                                                Mutation.newInsertBuilder("albums")
                                                        .set("album_id")
                                                        .to(42L)
                                                        .build())));
        DataStream<DataChangeRecord> raw = rawStream(database, commit, commit, ignored -> {});
        DebeziumEnvelopeFunction.Builder builder =
                DebeziumEnvelopeFunction.builder().database(database).changeStreamName("changes");
        DebeziumEnvelopeFunction singers =
                builder.table("singers")
                        .primaryKey("id")
                        .imageType(
                                (RowType)
                                        DataTypes.ROW(
                                                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                                                        DataTypes.FIELD("name", DataTypes.STRING()))
                                                .getLogicalType())
                        .build();
        DebeziumEnvelopeFunction albums =
                builder.table("albums")
                        .primaryKey("album_id")
                        .imageType(
                                (RowType)
                                        DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "album_id", DataTypes.BIGINT()))
                                                .getLogicalType())
                        .build();

        DataStream<String> names =
                raw.flatMap(singers)
                        .rebalance()
                        .map(row -> row.getRow(1, 2).getString(1).toString());
        DataStream<String> ids =
                raw.flatMap(albums)
                        .rebalance()
                        .map(row -> Long.toString(row.getRow(1, 1).getLong(0)));
        try (CloseableIterator<String> results = names.union(ids).executeAndCollect()) {
            List<String> values = new ArrayList<>();
            results.forEachRemaining(values::add);
            assertThat(values).containsExactlyInAnyOrder("Ada", "42");
        }
    }

    private static List<DataChangeRecord> run(
            DatabaseDestination database, Instant start, Instant end) throws Exception {
        return run(database, start, end, ignored -> {});
    }

    private static List<DataChangeRecord> run(
            DatabaseDestination database,
            Instant start,
            Instant end,
            Consumer<SpannerChangeStreamSourceBuilder<DataChangeRecord>> configure)
            throws Exception {
        List<DataChangeRecord> records = new ArrayList<>();
        try (CloseableIterator<DataChangeRecord> collected =
                rawStream(database, start, end, configure).executeAndCollect()) {
            collected.forEachRemaining(records::add);
        }
        return records.stream()
                .sorted(java.util.Comparator.comparing(DataChangeRecord::getCommitTimestamp))
                .collect(Collectors.toList());
    }

    private static DataStream<DataChangeRecord> rawStream(
            DatabaseDestination database,
            Instant start,
            Instant end,
            Consumer<SpannerChangeStreamSourceBuilder<DataChangeRecord>> configure) {
        Configuration configuration = new Configuration();
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setParallelism(2);

        SpannerChangeStreamSourceBuilder<DataChangeRecord> builder =
                SpannerChangeStreamSource.<DataChangeRecord>builder()
                        .database(database)
                        .changeStreamName("changes")
                        .deserializer(SpannerChangeStreamDeserializationSchema.identity())
                        .startPosition(StartPosition.at(start))
                        .heartbeatInterval(Duration.ofSeconds(1))
                        .maxConcurrentQueriesPerSubtask(2)
                        // No checkpointing here, and nothing reads order across partitions: an
                        // emulator split inside the range would otherwise wait for
                        // firstCheckpointTimeout (#2193).
                        .partitionHandoff(PartitionHandoff.IMMEDIATE)
                        .emulatorEndpoint(emulatorEndpoint())
                        .boundedTimestamp(end);
        configure.accept(builder);
        SpannerChangeStreamSource<DataChangeRecord> source = builder.build();

        return env.fromSource(source, WatermarkStrategy.noWatermarks(), "spanner-change-stream");
    }

    private static String singersDdl(Dialect dialect) {
        return dialect == Dialect.POSTGRESQL
                ? "CREATE TABLE singers (id bigint NOT NULL PRIMARY KEY, name varchar(64))"
                : "CREATE TABLE singers (id INT64 NOT NULL, name STRING(64)) PRIMARY KEY (id)";
    }

    private static String addAgeDdl(Dialect dialect) {
        return dialect == Dialect.POSTGRESQL
                ? "ALTER TABLE singers ADD COLUMN age bigint"
                : "ALTER TABLE singers ADD COLUMN age INT64";
    }

    private static String singersWithSecretDdl(Dialect dialect) {
        return dialect == Dialect.POSTGRESQL
                ? "CREATE TABLE singers (id bigint NOT NULL PRIMARY KEY, name varchar(64), secret varchar(64))"
                : "CREATE TABLE singers (id INT64 NOT NULL, name STRING(64), secret STRING(64)) PRIMARY KEY (id)";
    }

    private static String valueCaptureDdl(Dialect dialect) {
        return dialect == Dialect.POSTGRESQL
                ? "ALTER CHANGE STREAM changes SET (value_capture_type = 'NEW_ROW')"
                : "ALTER CHANGE STREAM changes SET OPTIONS (value_capture_type = 'NEW_ROW')";
    }

    private static Instant instant(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }
}
