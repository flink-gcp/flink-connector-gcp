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

package io.github.flink.gcp.connector.bigquery.table;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import io.github.flink.gcp.connector.testutils.TestNames;
import io.github.flink.gcp.connector.testutils.bigquery.RealBigQuery;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code sink.*.missing-value-interpretation*} options against real BigQuery (#2011): what a
 * column with a {@code DEFAULT} expression receives when the row has no value for it, on both
 * Storage Write API write methods and under CDC.
 *
 * <p>Real GCP because every assertion is the service's answer: how it fills a column absent from
 * the row schema, which spellings of a column name the per-column map matches, whether a nullable
 * row field fills a {@code REQUIRED} column with its default, and what an {@code UPSERT} does to a
 * column it carries no value for.
 *
 * <p>Requires application-default credentials plus {@code BQ_IT_PROJECT} and {@code BQ_IT_DATASET};
 * skipped when they are absent.
 */
@Tag("gated")
@EnabledIfEnvironmentVariable(named = "BQ_IT_PROJECT", matches = ".+")
@EnabledIfEnvironmentVariable(named = "BQ_IT_DATASET", matches = ".+")
@Timeout(value = 900, threadMode = ThreadMode.SEPARATE_THREAD)
class BigQueryMissingValueInterpretationRealGcpITCase {

    private static final String RUN_ID = TestNames.runId();
    private static final String DEFAULTS = "missing_value_it_defaults_" + RUN_ID;
    private static final String REQUIRED = "missing_value_it_required_" + RUN_ID;
    private static final String CDC = "missing_value_it_cdc_" + RUN_ID;
    private static final String SHAPES = "missing_value_it_shapes_" + RUN_ID;

    /** The Flink columns written to {@link #SHAPES}, every one of them in the table. */
    private static final String SHAPES_COLUMNS =
            "id BIGINT, tags ARRAY<STRING NOT NULL>, plain_list ARRAY<STRING NOT NULL>, rec ROW<x STRING>,"
                    + " `ev-time` STRING";

    /** A {@link #SHAPES} row with every column but {@code id} left without a value. */
    private static final String SHAPES_NULLS =
            "CAST(NULL AS ARRAY<STRING NOT NULL>), CAST(NULL AS ARRAY<STRING NOT NULL>),"
                    + " CAST(NULL AS ROW<x STRING>),"
                    + " CAST(NULL AS STRING)";

    /**
     * The Flink columns written to {@link #DEFAULTS}. The table's {@code absent} column is left
     * out, so it is absent from the row schema, and {@code MixedCase} is spelled as the table
     * spells it.
     */
    private static final String DEFAULTS_COLUMNS =
            "id BIGINT, present STRING, plain STRING, MixedCase STRING";

    @BeforeAll
    static void createTables() throws Exception {
        RealBigQuery.queryRows(
                "CREATE TABLE "
                        + RealBigQuery.tablePath(DEFAULTS)
                        + " (id INT64, absent STRING DEFAULT 'absent-default',"
                        + " present STRING DEFAULT 'present-default', plain STRING,"
                        + " MixedCase STRING DEFAULT 'mixed-default')");
        RealBigQuery.queryRows(
                "CREATE TABLE "
                        + RealBigQuery.tablePath(REQUIRED)
                        + " (id INT64, req STRING DEFAULT 'required-default' NOT NULL)");
        RealBigQuery.queryRows(
                "CREATE TABLE "
                        + RealBigQuery.tablePath(SHAPES)
                        + " (id INT64, tags ARRAY<STRING> DEFAULT ['tag-default'],"
                        + " plain_list ARRAY<STRING>,"
                        + " rec STRUCT<x STRING> DEFAULT STRUCT('rec-default' AS x),"
                        + " `ev-time` STRING DEFAULT 'hyphen-default')");
        RealBigQuery.queryRows(
                "CREATE TABLE "
                        + RealBigQuery.tablePath(CDC)
                        + " (id STRING NOT NULL, amount INT64,"
                        + " created STRING DEFAULT 'created-default',"
                        + " PRIMARY KEY (id) NOT ENFORCED)");
    }

    @AfterAll
    static void dropTables() {
        RealBigQuery.deleteTables(DEFAULTS, REQUIRED, CDC, SHAPES);
    }

    @Test
    void anUnconfiguredSinkWritesNullAndAColumnAbsentFromTheRowSchemaTakesItsDefault()
            throws Exception {
        writeDefaults("(1, CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING))");

        assertDefaultsRow(1, "absent-default", null, null, null);
    }

    @Test
    void defaultValueFillsEveryDefaultedColumnAndKeepsASuppliedValue() throws Exception {
        writeDefaults(
                "(2, CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING)),"
                        + " (3, 'supplied', 'supplied', 'supplied')",
                "sink.default-stream.missing-value-interpretation",
                "default-value");

        assertDefaultsRow(2, "absent-default", "present-default", null, "mixed-default");
        assertDefaultsRow(3, "absent-default", "supplied", "supplied", "supplied");
    }

    @Test
    void aColumnOverrideAppliesToItsColumnOnly() throws Exception {
        writeDefaults(
                "(4, CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING))",
                "sink.default-stream.missing-value-interpretation",
                "null-value",
                "sink.default-stream.missing-value-interpretations",
                "present:default-value");
        writeDefaults(
                "(5, CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING))",
                "sink.default-stream.missing-value-interpretation",
                "default-value",
                "sink.default-stream.missing-value-interpretations",
                "present:null-value");

        assertDefaultsRow(4, "absent-default", "present-default", null, null);
        assertDefaultsRow(5, "absent-default", null, null, "mixed-default");
    }

    @Test
    void aColumnOverrideMatchesItsColumnIgnoringCase() throws Exception {
        // The row schema carries the column lower-cased, as every derived descriptor does.
        writeDefaults(
                "(6, CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING))",
                "sink.default-stream.missing-value-interpretations",
                "MixedCase:default-value");

        assertDefaultsRow(6, "absent-default", null, null, "mixed-default");
    }

    @Test
    void theExactlyOnceWriteMethodFillsDefaultsToo() throws Exception {
        writeDefaults(
                "(9, CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING))",
                "sink.write-method",
                "storage-api-exactly-once",
                "sink.buffered-stream.missing-value-interpretation",
                "default-value",
                "sink.buffered-stream.missing-value-interpretations",
                "present:null-value");

        assertDefaultsRow(9, "absent-default", null, null, "mixed-default");
    }

    @Test
    void aNullableRowFieldFillsARequiredColumnWithItsDefault() throws Exception {
        // The control: without the option, BigQuery refuses the row rather than filling the column.
        StreamTableEnvironment unconfigured = streaming();
        unconfigured.executeSql(
                "CREATE TABLE t (id BIGINT, req STRING) "
                        + TableDdl.withOptions(
                                RealBigQuery.project(),
                                RealBigQuery.dataset(),
                                REQUIRED,
                                "sink.create-disposition",
                                "create-never"));
        assertThatThrownBy(
                        () ->
                                unconfigured
                                        .executeSql(
                                                "INSERT INTO t VALUES (0, CAST(NULL AS STRING))")
                                        .await())
                // BigQuery's row-level rejection, not any failure of the control write.
                .hasStackTraceContaining("Errors found while processing rows");

        StreamTableEnvironment tEnv = streaming();
        tEnv.executeSql(
                "CREATE TABLE t (id BIGINT, req STRING) "
                        + TableDdl.withOptions(
                                RealBigQuery.project(),
                                RealBigQuery.dataset(),
                                REQUIRED,
                                "sink.create-disposition",
                                "create-never",
                                "sink.default-stream.missing-value-interpretation",
                                "default-value"));
        tEnv.executeSql("INSERT INTO t VALUES (1, CAST(NULL AS STRING))").await();

        List<FieldValueList> rows =
                RealBigQuery.queryRows("SELECT req FROM " + RealBigQuery.tablePath(REQUIRED));
        assertThat(rows).hasSize(1);
        assertThat(string(rows.get(0).get("req"))).isEqualTo("required-default");
    }

    @Test
    void repeatedStructAndFlexiblyNamedColumnsTakeTheirDefaults() throws Exception {
        writeShapes(
                "(1, " + SHAPES_NULLS + ")",
                "sink.default-stream.missing-value-interpretation",
                "default-value");
        writeShapes(
                "(2, " + SHAPES_NULLS + ")",
                "sink.default-stream.missing-value-interpretations",
                "EV-TIME:default-value");

        assertShapesRow(1, "tag-default", 0L, "rec-default", "hyphen-default");
        assertShapesRow(2, "", 0L, null, "hyphen-default");
    }

    @Test
    void anUpsertWithoutAValueReplacesTheColumnAndAKeyOnlyDeleteRemovesTheRow() throws Exception {
        writeChanges(
                Arrays.asList(
                        Row.ofKind(RowKind.UPDATE_AFTER, "kept", 1L, "supplied", "1"),
                        Row.ofKind(RowKind.UPDATE_AFTER, "deleted", 1L, "supplied", "1")),
                "null-value");
        writeChanges(
                Arrays.asList(
                        Row.ofKind(RowKind.UPDATE_AFTER, "kept", 2L, null, "2"),
                        Row.ofKind(RowKind.DELETE, "deleted", null, null, "2")),
                "default-value");

        List<FieldValueList> rows =
                RealBigQuery.queryRows(
                        "SELECT id, amount, created FROM "
                                + RealBigQuery.tablePath(CDC)
                                + " ORDER BY id");
        assertThat(rows).hasSize(1);
        assertThat(string(rows.get(0).get("id"))).isEqualTo("kept");
        assertThat(rows.get(0).get("amount").getLongValue()).isEqualTo(2L);
        assertThat(string(rows.get(0).get("created"))).isEqualTo("created-default");

        writeChanges(
                Arrays.asList(Row.ofKind(RowKind.UPDATE_AFTER, "kept", 3L, null, "3")),
                "null-value");

        rows = RealBigQuery.queryRows("SELECT amount, created FROM " + RealBigQuery.tablePath(CDC));
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).get("amount").getLongValue()).isEqualTo(3L);
        assertThat(string(rows.get(0).get("created"))).isNull();
    }

    private static StreamExecutionEnvironment environment() {
        Configuration configuration = new Configuration();
        configuration.set(CheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofSeconds(1));
        // A refused write must fail the job rather than restart it until the timeout.
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setParallelism(1);
        return env;
    }

    private static StreamTableEnvironment streaming() {
        return StreamTableEnvironment.create(environment());
    }

    /** Writes the given {@code VALUES} rows into {@link #DEFAULTS} under the given options. */
    private static void writeDefaults(String values, String... options) throws Exception {
        StreamTableEnvironment tEnv = streaming();
        tEnv.executeSql(
                "CREATE TABLE t ("
                        + DEFAULTS_COLUMNS
                        + ") "
                        + TableDdl.withOptions(
                                RealBigQuery.project(),
                                RealBigQuery.dataset(),
                                DEFAULTS,
                                TableDdl.concat(
                                        new String[] {"sink.create-disposition", "create-never"},
                                        options)));
        tEnv.executeSql("INSERT INTO t VALUES " + values).await();
    }

    /** Writes the given {@code VALUES} rows into {@link #SHAPES} under the given options. */
    private static void writeShapes(String values, String... options) throws Exception {
        StreamTableEnvironment tEnv = streaming();
        tEnv.executeSql(
                "CREATE TABLE t ("
                        + SHAPES_COLUMNS
                        + ") "
                        + TableDdl.withOptions(
                                RealBigQuery.project(),
                                RealBigQuery.dataset(),
                                SHAPES,
                                TableDdl.concat(
                                        new String[] {"sink.create-disposition", "create-never"},
                                        options)));
        tEnv.executeSql("INSERT INTO t VALUES " + values).await();
    }

    private static void assertShapesRow(
            long id,
            String tags,
            long plainListLength,
            @Nullable String recX,
            @Nullable String evTime)
            throws Exception {
        List<FieldValueList> rows =
                RealBigQuery.queryRows(
                        "SELECT ARRAY_TO_STRING(tags, ',') AS tags,"
                                + " ARRAY_LENGTH(plain_list) AS plain_list_length, rec.x AS rec_x,"
                                + " `ev-time` AS ev_time FROM "
                                + RealBigQuery.tablePath(SHAPES)
                                + " WHERE id = "
                                + id);
        assertThat(rows).as("rows with id %s", id).hasSize(1);
        FieldValueList row = rows.get(0);
        assertThat(
                        Arrays.asList(
                                string(row.get("tags")),
                                row.get("plain_list_length").getLongValue(),
                                string(row.get("rec_x")),
                                string(row.get("ev_time"))))
                .as("tags, plain_list length, rec.x, ev-time of id %s", id)
                .containsExactly(tags, plainListLength, recX, evTime);
    }

    /** Writes the given changes into {@link #CDC} under the given table-wide interpretation. */
    private static void writeChanges(List<Row> rows, String interpretation) throws Exception {
        StreamExecutionEnvironment env = environment();
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        DataStream<Row> changes =
                env.fromData(
                        rows,
                        Types.ROW_NAMED(
                                new String[] {"id", "amount", "created", "sequence"},
                                Types.STRING,
                                Types.LONG,
                                Types.STRING,
                                Types.STRING));
        tEnv.createTemporaryView(
                "changes",
                tEnv.fromChangelogStream(
                        changes,
                        Schema.newBuilder()
                                .column("id", DataTypes.STRING().notNull())
                                .column("amount", DataTypes.BIGINT())
                                .column("created", DataTypes.STRING())
                                .column("sequence", DataTypes.STRING())
                                .primaryKey("id")
                                .build(),
                        ChangelogMode.upsert()));
        tEnv.executeSql(
                "CREATE TABLE current_rows ("
                        + "id STRING NOT NULL, amount BIGINT, created STRING, "
                        + "sequence STRING METADATA FROM 'change-sequence-number', "
                        + "PRIMARY KEY (id) NOT ENFORCED) "
                        + TableDdl.withOptions(
                                RealBigQuery.project(),
                                RealBigQuery.dataset(),
                                CDC,
                                "sink.cdc.enabled",
                                "true",
                                "sink.create-disposition",
                                "create-never",
                                "sink.default-stream.missing-value-interpretation",
                                interpretation));
        tEnv.executeSql(
                        "INSERT INTO current_rows SELECT id, amount, created, sequence FROM"
                                + " changes")
                .await();
    }

    private static void assertDefaultsRow(
            long id,
            @Nullable String absent,
            @Nullable String present,
            @Nullable String plain,
            @Nullable String mixedCase)
            throws Exception {
        List<FieldValueList> rows =
                RealBigQuery.queryRows(
                        "SELECT absent, present, plain, MixedCase FROM "
                                + RealBigQuery.tablePath(DEFAULTS)
                                + " WHERE id = "
                                + id);
        assertThat(rows).as("rows with id %s", id).hasSize(1);
        FieldValueList row = rows.get(0);
        assertThat(
                        Arrays.asList(
                                string(row.get("absent")),
                                string(row.get("present")),
                                string(row.get("plain")),
                                string(row.get("MixedCase"))))
                .as("absent, present, plain, MixedCase of id %s", id)
                .containsExactly(absent, present, plain, mixedCase);
    }

    @Nullable
    private static String string(FieldValue value) {
        return value.isNull() ? null : value.getStringValue();
    }
}
