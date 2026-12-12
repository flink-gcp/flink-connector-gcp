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

package io.github.flink.gcp.connector.bigquery.table.source;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinition;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.runtime.functions.SqlFunctionUtils;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;

import com.google.cloud.bigquery.storage.v1.CreateReadSessionRequest;
import com.google.cloud.bigquery.storage.v1.DataFormat;
import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import com.google.cloud.bigquery.storage.v1.ReadSession;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.bigquery.RealTables;
import io.github.flink.gcp.connector.bigquery.source.BigQuerySourceBuilder;
import io.github.flink.gcp.connector.bigquery.source.enumerator.ReadClientSessionCreator;
import io.github.flink.gcp.connector.bigquery.source.enumerator.ReadSessionCreator;
import io.github.flink.gcp.connector.bigquery.source.reader.ReadClientRowStreamOpener;
import io.github.flink.gcp.connector.bigquery.source.reader.RowStream;
import io.github.flink.gcp.connector.bigquery.source.reader.RowStreamOpener;
import io.github.flink.gcp.connector.testutils.TestNames;
import io.github.flink.gcp.connector.testutils.bigquery.RealBigQuery;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/** Bounded measurement of generated filter pushdown against the real Storage Read API. */
@Tag("gated")
@EnabledIfEnvironmentVariable(named = "BQ_IT_PROJECT", matches = ".+")
@EnabledIfEnvironmentVariable(named = "BQ_IT_DATASET", matches = ".+")
@Timeout(value = 300, threadMode = ThreadMode.SEPARATE_THREAD)
class BigQueryFilterPushDownRealGcpITCase {

    private static final String TABLE = "filter_pushdown_" + TestNames.runId();
    private static final BuiltInFunctionDefinition[] SCALAR_OPERATORS = {
        BuiltInFunctionDefinitions.EQUALS,
        BuiltInFunctionDefinitions.NOT_EQUALS,
        BuiltInFunctionDefinitions.LESS_THAN,
        BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL,
        BuiltInFunctionDefinitions.GREATER_THAN,
        BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
        BuiltInFunctionDefinitions.IS_NULL,
        BuiltInFunctionDefinitions.IS_NOT_NULL
    };

    @BeforeAll
    static void seed() throws Exception {
        try {
            RealBigQuery.queryRows(
                    "CREATE TABLE "
                            + RealBigQuery.tablePath(TABLE)
                            + " AS SELECT id, REPEAT(CONCAT('payload-', CAST(id AS STRING)), 128) "
                            + "AS payload, IF(id = 64, NULL, 'present') AS alias, "
                            + "CONCAT('name-', CAST(id AS STRING)) AS label, "
                            + "CAST(id AS BIGNUMERIC) + BIGNUMERIC '0.0000000004' AS amount, "
                            + "CAST(id AS NUMERIC) + NUMERIC '0.000000001' AS numeric_amount, "
                            + "CAST(id AS FLOAT64) + 0.25 AS double_value, "
                            + "CAST(id AS FLOAT64) + 0.0000001 AS single_value, "
                            + "DATETIME_ADD(DATETIME '2026-08-29 12:00:00', "
                            + "INTERVAL id MICROSECOND) AS civil_time, "
                            + "TIMESTAMP_ADD(TIMESTAMP '2026-08-29 03:00:00+00', "
                            + "INTERVAL id MICROSECOND) AS event_time, "
                            + "IF(id = 64, NULL, TIME_ADD(TIME '23:59:59', INTERVAL delta MICROSECOND)) AS clock_time, "
                            + "IF(id = 64, NULL, DATETIME_ADD(DATETIME '1969-12-31 23:59:59', INTERVAL delta MICROSECOND)) AS civil_truncated, "
                            + "IF(id = 64, NULL, TIMESTAMP_ADD(TIMESTAMP '1969-12-31 23:59:59+00', INTERVAL delta MICROSECOND)) AS event_truncated, "
                            + "CASE MOD(id, 14) WHEN 0 THEN NULL WHEN 1 THEN FROM_HEX('') "
                            + "WHEN 2 THEN FROM_HEX('00') WHEN 3 THEN FROM_HEX('0000') "
                            + "WHEN 4 THEN FROM_HEX('007f') WHEN 5 THEN FROM_HEX('0080') "
                            + "WHEN 6 THEN FROM_HEX('7f') WHEN 7 THEN FROM_HEX('80') "
                            + "WHEN 8 THEN FROM_HEX('ff') WHEN 9 THEN FROM_HEX('27225c') "
                            + "WHEN 10 THEN FROM_HEX('c328') WHEN 11 THEN FROM_HEX('ffff') "
                            + "WHEN 12 THEN FROM_HEX('00000000') ELSE FROM_HEX('0000000000') END AS binary_value "
                            + "FROM (SELECT id, [-1, 0, 1, 9, 10, 99, 100, 999, 1000, "
                            + "9999, 10000, 99999, 100000, 999999, 1000000, 1000001]"
                            + "[OFFSET(MOD(id, 16))] AS delta FROM UNNEST(GENERATE_ARRAY(1, 64)) AS id)");
        } catch (Exception e) {
            RealBigQuery.deleteTables(TABLE);
            throw e;
        }
    }

    @AfterAll
    static void cleanUp() {
        RealBigQuery.deleteTables(TABLE);
    }

    @Test
    void generatedRestrictionReducesReturnedRowsAndSerializedAvroBytes() throws Exception {
        DataType physical =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                        DataTypes.FIELD("payload", DataTypes.STRING()));
        BigQueryFilterPushDown.State translated =
                BigQueryFilterPushDown.translate(
                        (RowType) physical.getLogicalType(),
                        Collections.singletonList(
                                CallExpression.permanent(
                                        BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL,
                                        Arrays.asList(
                                                new FieldReferenceExpression(
                                                        "id", DataTypes.BIGINT(), 0, 0),
                                                new ValueLiteralExpression(BigDecimal.valueOf(4))),
                                        DataTypes.BOOLEAN())),
                        null);
        assertThat(translated.rowRestriction()).isEqualTo("((`id` <= 4))");

        ReadMeasurement unrestricted = read(null);
        ReadMeasurement filtered = read(translated.rowRestriction());

        assertThat(unrestricted.rows).isEqualTo(64);
        assertThat(filtered.rows).isEqualTo(4);
        assertThat(filtered.serializedAvroBytes).isLessThan(unrestricted.serializedAvroBytes);
    }

    @Test
    void generatedNullRestrictionSelectsTheNullRow() throws Exception {
        DataType physical =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                        DataTypes.FIELD("payload", DataTypes.STRING()),
                        DataTypes.FIELD("alias", DataTypes.STRING()));
        BigQueryFilterPushDown.State translated =
                BigQueryFilterPushDown.translate(
                        (RowType) physical.getLogicalType(),
                        Collections.singletonList(
                                CallExpression.permanent(
                                        BuiltInFunctionDefinitions.IS_NULL,
                                        Collections.singletonList(
                                                new FieldReferenceExpression(
                                                        "alias", DataTypes.STRING(), 0, 2)),
                                        DataTypes.BOOLEAN())),
                        null);

        assertThat(translated.rowRestriction()).isEqualTo("((`alias` IS NULL))");
        assertThat(read(translated.rowRestriction()).rows).isEqualTo(1);
    }

    @Test
    void generatedScalarRestrictionsAreAcceptedByTheRealStorageReadApi() throws Exception {
        DataType physical =
                DataTypes.ROW(
                        DataTypes.FIELD("label", DataTypes.STRING()),
                        DataTypes.FIELD("amount", DataTypes.DECIMAL(38, 9)),
                        DataTypes.FIELD("double_value", DataTypes.DOUBLE()),
                        DataTypes.FIELD("single_value", DataTypes.FLOAT()),
                        DataTypes.FIELD("civil_time", DataTypes.TIMESTAMP(6)),
                        DataTypes.FIELD("event_time", DataTypes.TIMESTAMP_LTZ(6)),
                        DataTypes.FIELD("numeric_amount", DataTypes.DECIMAL(38, 9)));

        assertRows(
                physical,
                "label",
                DataTypes.STRING(),
                0,
                BuiltInFunctionDefinitions.EQUALS,
                new ValueLiteralExpression("name-7"),
                1);
        assertRows(
                physical,
                "amount",
                DataTypes.DECIMAL(38, 9),
                1,
                BuiltInFunctionDefinitions.EQUALS,
                new ValueLiteralExpression(new BigDecimal("7.000000000")),
                1);
        assertRows(
                physical,
                "double_value",
                DataTypes.DOUBLE(),
                2,
                BuiltInFunctionDefinitions.GREATER_THAN,
                new ValueLiteralExpression(62.25d),
                2);
        assertRows(
                physical,
                "single_value",
                DataTypes.FLOAT(),
                3,
                BuiltInFunctionDefinitions.EQUALS,
                new ValueLiteralExpression(7.0f),
                1);
        assertRows(
                physical,
                "civil_time",
                DataTypes.TIMESTAMP(6),
                4,
                BuiltInFunctionDefinitions.EQUALS,
                new ValueLiteralExpression(LocalDateTime.parse("2026-08-29T12:00:00.000007")),
                1);
        assertRows(
                physical,
                "event_time",
                DataTypes.TIMESTAMP_LTZ(6),
                5,
                BuiltInFunctionDefinitions.EQUALS,
                new ValueLiteralExpression(
                        Instant.parse("2026-08-29T03:00:00.000007Z"),
                        DataTypes.TIMESTAMP_LTZ(6).notNull()),
                1);
        assertRows(
                physical,
                "numeric_amount",
                DataTypes.DECIMAL(38, 9),
                6,
                BuiltInFunctionDefinitions.EQUALS,
                new ValueLiteralExpression(new BigDecimal("7.000000001")),
                1);
    }

    @Test
    void bytesRestrictionsPreserveFlinkEqualityAndUnsignedLexicographicOrdering() throws Exception {
        List<GenericRecord> baseline = readRecords("binary_value", null);
        assertThat(baseline).hasSize(64);
        for (byte[] literal :
                Arrays.asList(
                        new byte[0],
                        new byte[] {0},
                        new byte[] {0, (byte) 0x80},
                        new byte[] {0x7f},
                        new byte[] {(byte) 0x80},
                        new byte[] {(byte) 0xff},
                        new byte[] {'\'', '"', '\\'},
                        new byte[] {(byte) 0xc3, 0x28})) {
            assertScalarRestrictions(
                    baseline, "binary_value", DataTypes.BYTES(), literal, literal.length == 0);
        }
    }

    @Test
    void fixedBinaryRestrictionsKeepEveryRowAcceptedByFlinkSql() throws Exception {
        List<GenericRecord> baseline = readRecords("binary_value", null);
        assertThat(baseline).hasSize(64);
        Map<String, List<GenericRecord>> reads = new LinkedHashMap<>();
        String[] operators = {"=", "<>", "<", "<=", ">", ">="};
        for (int length : new int[] {1, 2, 4}) {
            DataType type = DataTypes.BINARY(length);
            RowType physical =
                    (RowType)
                            DataTypes.ROW(
                                            DataTypes.FIELD("id", DataTypes.BIGINT()),
                                            DataTypes.FIELD("binary_value", type))
                                    .getLogicalType();
            FieldReferenceExpression field =
                    new FieldReferenceExpression("binary_value", type, 0, 1);
            Map<String, String> restrictions = new LinkedHashMap<>();
            for (byte[] value :
                    Arrays.asList(
                            new byte[0],
                            new byte[] {0},
                            new byte[] {0, 0},
                            new byte[4],
                            new byte[] {0, (byte) 0x80},
                            new byte[] {(byte) 0x80},
                            new byte[] {(byte) 0xff},
                            new byte[] {(byte) 0xc3, 0x28})) {
                ValueLiteralExpression literal = new ValueLiteralExpression(value);
                for (int op = 0; op < 6; op++) {
                    // SQL equality with incompatible fixed lengths retains a field-side cast.
                    // Planner tests pin that residual-only boundary; no cast is erased here.
                    if (op < 2 && value.length != length) {
                        continue;
                    }
                    for (boolean reverse : new boolean[] {false, true}) {
                        ResolvedExpression filter =
                                CallExpression.permanent(
                                        SCALAR_OPERATORS[op],
                                        reverse
                                                ? Arrays.asList(literal, field)
                                                : Arrays.asList(field, literal),
                                        DataTypes.BOOLEAN());
                        String sql =
                                reverse
                                        ? literal.asSerializableString()
                                                + " "
                                                + operators[op]
                                                + " binary_value"
                                        : "binary_value "
                                                + operators[op]
                                                + " "
                                                + literal.asSerializableString();
                        restrictions.put(sql, acceptedRestriction(physical, filter));
                    }
                }
            }
            for (int op = 6; op < 8; op++) {
                ResolvedExpression filter =
                        CallExpression.permanent(
                                SCALAR_OPERATORS[op],
                                Collections.singletonList(field),
                                DataTypes.BOOLEAN());
                restrictions.put(
                        "binary_value IS " + (op == 6 ? "NULL" : "NOT NULL"),
                        acceptedRestriction(physical, filter));
            }
            List<List<GenericRecord>> batches = new ArrayList<>();
            batches.add(baseline);
            Map<String, Integer> batchIndex = new LinkedHashMap<>();
            for (String restriction : restrictions.values()) {
                if (!batchIndex.containsKey(restriction)) {
                    List<GenericRecord> rows = reads.get(restriction);
                    if (rows == null) {
                        rows = readRecords("binary_value", restriction);
                        reads.put(restriction, rows);
                    }
                    batchIndex.put(restriction, batches.size());
                    batches.add(rows);
                }
            }
            List<Map<String, Set<Long>>> evaluated =
                    BinaryFilterOracle.evaluate(
                            batches, type, new ArrayList<>(restrictions.keySet()));
            for (Map.Entry<String, String> entry : restrictions.entrySet()) {
                int batch = batchIndex.get(entry.getValue());
                Set<Long> expected = evaluated.get(0).get(entry.getKey());
                Set<Long> returned = new TreeSet<>();
                batches.get(batch).forEach(row -> returned.add((Long) row.get("id")));
                assertThat(returned)
                        .as("%s: %s -> %s", type, entry.getKey(), entry.getValue())
                        .containsAll(expected);
                assertThat(evaluated.get(batch).get(entry.getKey()))
                        .as("residual result for %s: %s", type, entry.getKey())
                        .isEqualTo(expected);
                if (entry.getKey().contains(" = ") || entry.getKey().contains(" IS ")) {
                    assertThat(expected).as("nonempty control: %s", entry.getKey()).isNotEmpty();
                }
            }
        }
    }

    private static String acceptedRestriction(RowType physical, ResolvedExpression filter) {
        BigQueryFilterPushDown.State state =
                BigQueryFilterPushDown.translate(physical, Collections.singletonList(filter), null);
        assertThat(state.result().getAcceptedFilters()).containsExactly(filter);
        assertThat(state.result().getRemainingFilters()).containsExactly(filter);
        assertThat(state.rowRestriction()).isNotNull();
        return state.rowRestriction();
    }

    @Test
    void timeRestrictionsKeepEveryRowThatMatchesAfterTruncation() throws Exception {
        List<GenericRecord> baseline = readRecords("clock_time", null);
        assertThat(baseline).hasSize(64);
        for (int p = 0; p <= 3; p++) {
            assertScalarRestrictions(
                    baseline, "clock_time", DataTypes.TIME(p), LocalTime.of(23, 59, 59), p == 0);
        }
    }

    @Test
    void datetimeRestrictionsKeepEveryRowThatMatchesAfterTruncation() throws Exception {
        List<GenericRecord> baseline = readRecords("civil_truncated", null);
        assertThat(baseline).hasSize(64);
        for (int p = 0; p < 6; p++) {
            assertScalarRestrictions(
                    baseline,
                    "civil_truncated",
                    DataTypes.TIMESTAMP(p),
                    LocalDateTime.of(1969, 12, 31, 23, 59, 59),
                    p == 0);
        }
    }

    @Test
    void timestampRestrictionsKeepEveryRowThatMatchesAfterTruncation() throws Exception {
        List<GenericRecord> baseline = readRecords("event_truncated", null);
        assertThat(baseline).hasSize(64);
        for (int p = 0; p < 6; p++) {
            assertScalarRestrictions(
                    baseline,
                    "event_truncated",
                    DataTypes.TIMESTAMP_LTZ(p),
                    Instant.parse("1969-12-31T23:59:59Z"),
                    p == 0);
        }
    }

    private static void assertScalarRestrictions(
            List<GenericRecord> baseline,
            String column,
            DataType type,
            Object literal,
            boolean includeNullChecks)
            throws Exception {
        RowType physical =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                                        DataTypes.FIELD(column, type))
                                .getLogicalType();
        GenericRecordToRowDataConverter converter =
                new GenericRecordToRowDataConverter(physical, new int[][] {{0}, {1}});
        // NULL restrictions do not depend on the comparison literal or temporal precision.
        int operatorCount = includeNullChecks ? SCALAR_OPERATORS.length : 6;
        for (int op = 0; op < operatorCount; op++) {
            FieldReferenceExpression field = new FieldReferenceExpression(column, type, 0, 1);
            List<ResolvedExpression> children = new ArrayList<>();
            children.add(field);
            if (op < 6) {
                children.add(new ValueLiteralExpression(literal, type.notNull()));
            }
            ResolvedExpression filter =
                    CallExpression.permanent(SCALAR_OPERATORS[op], children, DataTypes.BOOLEAN());
            BigQueryFilterPushDown.State translated =
                    BigQueryFilterPushDown.translate(
                            physical, Collections.singletonList(filter), null);
            assertThat(translated.result().getAcceptedFilters()).containsExactly(filter);
            assertThat(translated.result().getRemainingFilters()).containsExactly(filter);
            assertThat(translated.rowRestriction()).isNotNull();
            int operator = op;
            Predicate<RowData> residual = row -> matches(row, type, literal, operator);
            Set<Long> expected = ids(baseline, converter, residual);
            List<GenericRecord> returned = readRecords(column, translated.rowRestriction());
            assertThat(ids(returned, converter, row -> true))
                    .as("%s, literal %s: %s", type, literal, translated.rowRestriction())
                    .containsAll(expected);
            assertThat(ids(returned, converter, residual)).isEqualTo(expected);
            // Equality must exercise a retained value, not pass vacuously on an empty oracle.
            if (op == 0) {
                assertThat(expected).isNotEmpty();
            }
        }
    }

    private static Set<Long> ids(
            List<GenericRecord> records,
            GenericRecordToRowDataConverter converter,
            Predicate<RowData> predicate) {
        Set<Long> ids = new TreeSet<>();
        for (GenericRecord record : records) {
            RowData row = converter.convert(record);
            if (predicate.test(row)) {
                ids.add(row.getLong(0));
            }
        }
        return ids;
    }

    private static boolean matches(RowData row, DataType type, Object literal, int operator) {
        if (operator == 6) {
            return row.isNullAt(1);
        }
        if (operator == 7) {
            return !row.isNullAt(1);
        }
        if (row.isNullAt(1)) {
            return false;
        }
        int compared;
        switch (type.getLogicalType().getTypeRoot()) {
            case VARBINARY:
                // This is the comparison used by Flink's generated scalar predicates.
                compared = SqlFunctionUtils.byteArrayCompare(row.getBinary(1), (byte[]) literal);
                break;
            case TIME_WITHOUT_TIME_ZONE:
                compared =
                        Long.compare(
                                row.getInt(1), ((LocalTime) literal).toNanoOfDay() / 1_000_000);
                break;
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                compared =
                        row.getTimestamp(1, 6).toLocalDateTime().compareTo((LocalDateTime) literal);
                break;
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                compared = row.getTimestamp(1, 6).toInstant().compareTo((Instant) literal);
                break;
            default:
                throw new AssertionError(type);
        }
        switch (operator) {
            case 0:
                return compared == 0;
            case 1:
                return compared != 0;
            case 2:
                return compared < 0;
            case 3:
                return compared <= 0;
            case 4:
                return compared > 0;
            case 5:
                return compared >= 0;
            default:
                throw new AssertionError(operator);
        }
    }

    private static List<GenericRecord> readRecords(String column, String restriction)
            throws Exception {
        ReadSession.TableReadOptions.Builder options =
                ReadSession.TableReadOptions.newBuilder()
                        .addSelectedFields("id")
                        .addSelectedFields(column);
        if (restriction != null) {
            options.setRowRestriction(restriction);
        }
        ReadSession session;
        try (ReadSessionCreator creator =
                new ReadClientSessionCreator(ClientEndpoint.serviceDefault())) {
            session =
                    creator.create(
                            CreateReadSessionRequest.newBuilder()
                                    .setParent("projects/" + RealBigQuery.project())
                                    .setMaxStreamCount(1)
                                    .setReadSession(
                                            ReadSession.newBuilder()
                                                    .setTable(
                                                            RealTables.destination(TABLE)
                                                                    .toTablePath())
                                                    .setDataFormat(DataFormat.AVRO)
                                                    .setReadOptions(options))
                                    .build());
        }
        Schema schema = new Schema.Parser().parse(session.getAvroSchema().getSchema());
        GenericDatumReader<GenericRecord> decoder = new GenericDatumReader<>(schema);
        List<GenericRecord> records = new ArrayList<>();
        try (RowStreamOpener opener =
                new ReadClientRowStreamOpener(
                        ClientEndpoint.serviceDefault(),
                        BigQuerySourceBuilder.DEFAULT_RETRY_MAX_ATTEMPTS)) {
            for (com.google.cloud.bigquery.storage.v1.ReadStream readStream :
                    session.getStreamsList()) {
                try (RowStream stream = opener.open(readStream.getName(), 0)) {
                    ReadRowsResponse response;
                    while ((response = stream.next()) != null) {
                        BinaryDecoder input =
                                DecoderFactory.get()
                                        .binaryDecoder(
                                                response.getAvroRows()
                                                        .getSerializedBinaryRows()
                                                        .toByteArray(),
                                                null);
                        for (long i = 0; i < response.getRowCount(); i++) {
                            records.add(decoder.read(null, input));
                        }
                    }
                }
            }
        }
        return records;
    }

    private static void assertRows(
            DataType physical,
            String fieldName,
            DataType fieldType,
            int fieldIndex,
            BuiltInFunctionDefinition function,
            ValueLiteralExpression literal,
            long expectedRows)
            throws Exception {
        BigQueryFilterPushDown.State translated =
                BigQueryFilterPushDown.translate(
                        (RowType) physical.getLogicalType(),
                        Collections.singletonList(
                                CallExpression.permanent(
                                        function,
                                        Arrays.asList(
                                                new FieldReferenceExpression(
                                                        fieldName, fieldType, 0, fieldIndex),
                                                literal),
                                        DataTypes.BOOLEAN())),
                        null);

        assertThat(translated.rowRestriction()).isNotNull();
        assertThat(read(translated.rowRestriction()).rows).isEqualTo(expectedRows);
    }

    private static ReadMeasurement read(String rowRestriction) throws Exception {
        ReadSession.TableReadOptions.Builder options =
                ReadSession.TableReadOptions.newBuilder()
                        .addSelectedFields("id")
                        .addSelectedFields("payload");
        if (rowRestriction != null) {
            options.setRowRestriction(rowRestriction);
        }
        ReadSession session;
        try (ReadSessionCreator creator =
                new ReadClientSessionCreator(ClientEndpoint.serviceDefault())) {
            session =
                    creator.create(
                            CreateReadSessionRequest.newBuilder()
                                    .setParent("projects/" + RealBigQuery.project())
                                    .setMaxStreamCount(1)
                                    .setReadSession(
                                            ReadSession.newBuilder()
                                                    .setTable(
                                                            RealTables.destination(TABLE)
                                                                    .toTablePath())
                                                    .setDataFormat(DataFormat.AVRO)
                                                    .setReadOptions(options))
                                    .build());
        }
        assertThat(session.getStreamsList()).isNotEmpty();
        long rows = 0;
        long bytes = 0;
        try (RowStreamOpener opener =
                        new ReadClientRowStreamOpener(
                                ClientEndpoint.serviceDefault(),
                                BigQuerySourceBuilder.DEFAULT_RETRY_MAX_ATTEMPTS);
                RowStream stream = opener.open(session.getStreams(0).getName(), 0)) {
            ReadRowsResponse response;
            while ((response = stream.next()) != null) {
                rows += response.getRowCount();
                bytes += response.getAvroRows().getSerializedBinaryRows().size();
            }
        }
        return new ReadMeasurement(rows, bytes);
    }

    private static final class ReadMeasurement {
        private final long rows;
        private final long serializedAvroBytes;

        private ReadMeasurement(long rows, long serializedAvroBytes) {
            this.rows = rows;
            this.serializedAvroBytes = serializedAvroBytes;
        }
    }
}
