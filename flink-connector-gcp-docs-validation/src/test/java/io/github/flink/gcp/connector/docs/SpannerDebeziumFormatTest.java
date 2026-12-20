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

package io.github.flink.gcp.connector.docs;

import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.formats.avro.AvroRowDataDeserializationSchema;
import org.apache.flink.formats.avro.AvroToRowDataConverters;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.formats.avro.registry.confluent.debezium.DebeziumAvroDeserializationSchema;
import org.apache.flink.formats.avro.typeutils.AvroSchemaConverter;
import org.apache.flink.formats.common.TimestampFormat;
import org.apache.flink.formats.json.JsonRowDataDeserializationSchema;
import org.apache.flink.formats.json.debezium.DebeziumJsonDeserializationSchema;
import org.apache.flink.formats.json.debezium.DebeziumJsonFormatFactory;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.MapData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.flink.gcp.connector.bigquery.sink.cdc.DebeziumSpannerCdcSequenceNumberProvider;
import io.github.flink.gcp.connector.bigquery.sink.cdc.SpannerCdcSequenceNumber;
import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;
import io.github.flink.gcp.connector.spanner.source.changestream.Mod;
import io.github.flink.gcp.connector.spanner.source.changestream.ModType;
import io.github.flink.gcp.connector.spanner.source.changestream.ValueCaptureType;
import io.github.flink.gcp.connector.spanner.source.changestream.debezium.DebeziumEnvelopeFunction;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;

class SpannerDebeziumFormatTest {
    private static final Instant OLD_TIMESTAMP = Instant.parse("2026-10-28T01:02:03.123456789Z");
    private static final Instant NEW_TIMESTAMP = Instant.parse("2026-10-29T04:05:06.987654321Z");

    private static DebeziumEnvelopeFunction adapter(RowType image) {
        return DebeziumEnvelopeFunction.builder()
                .database(DatabaseDestination.of("project", "instance", "database"))
                .changeStreamName("changes")
                .table("people")
                .imageType(image)
                .primaryKey("id")
                .build();
    }

    private final Map<String, byte[]> schemas = new ConcurrentHashMap<>();
    private HttpServer registry;

    @AfterEach
    void stopRegistry() {
        if (registry != null) {
            registry.stop(0);
        }
    }

    @Test
    void jsonPreservesTheSourceCoordinatesForBigQuery() throws Exception {
        DataType image =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                        DataTypes.FIELD("name", DataTypes.STRING()),
                        DataTypes.FIELD("changed_at", DataTypes.TIMESTAMP_LTZ(9)));
        var table = adapter((RowType) image.getLogicalType());
        var format =
                new DebeziumJsonFormatFactory().createDecodingFormat(null, new Configuration());
        format.applyReadableMetadata(List.of("source.properties"));
        var reader = format.createRuntimeDecoder(ScanRuntimeProviderContext.INSTANCE, image);
        assertThat(reader).isInstanceOf(DebeziumJsonDeserializationSchema.class);
        RowType key = table.getKeyType();
        roundTrip(
                table,
                SpannerDebeziumKafka.json(table.getValueType()),
                reader,
                SpannerDebeziumKafka.json(key),
                new JsonRowDataDeserializationSchema(
                        key, InternalTypeInfo.of(key), true, false, TimestampFormat.SQL),
                null);
    }

    @Test
    void jsonDecodesPartialImagesWithNullForTheValuesARecordDidNotSend() throws Exception {
        DataType image =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                        DataTypes.FIELD("name", DataTypes.STRING()),
                        DataTypes.FIELD("changed_at", DataTypes.TIMESTAMP_LTZ(9)));
        var table = adapter((RowType) image.getLogicalType());
        var values = SpannerDebeziumKafka.json(table.getValueType());
        values.open(null);
        var reader =
                new DebeziumJsonFormatFactory()
                        .createDecodingFormat(null, new Configuration())
                        .createRuntimeDecoder(ScanRuntimeProviderContext.INSTANCE, image);
        reader.open(null);
        // As measured on Spanner, a NEW_VALUES update lists only the key and the changed column.
        DataChangeRecord update =
                change(ModType.UPDATE).toBuilder()
                        .valueCaptureType(ValueCaptureType.NEW_VALUES)
                        .columnTypes(change(ModType.UPDATE).getColumnTypes().subList(0, 2))
                        .mods(List.of(new Mod("{\"id\":\"7\"}", "{\"name\":\"Grace\"}", "{}")))
                        .build();
        DataChangeRecord delete =
                change(ModType.DELETE).toBuilder()
                        .valueCaptureType(ValueCaptureType.NEW_ROW)
                        .mods(List.of(new Mod("{\"id\":\"7\"}", null, "{}")))
                        .build();
        List<RowData> rows = new ArrayList<>();
        for (DataChangeRecord change : List.of(update, delete)) {
            List<RowData> envelopes = new ArrayList<>();
            table.flatMap(change, new ListCollector<>(envelopes));
            for (RowData envelope : envelopes) {
                reader.deserialize(values.serialize(envelope), new ListCollector<>(rows));
            }
        }
        assertThat(rows)
                .extracting(RowData::getRowKind)
                .containsExactly(RowKind.UPDATE_BEFORE, RowKind.UPDATE_AFTER, RowKind.DELETE);
        for (RowData row : rows) {
            assertThat(row.getLong(0)).isEqualTo(7L);
            assertThat(row.isNullAt(2)).isTrue();
        }
        assertThat(rows.get(0).isNullAt(1)).isTrue();
        assertThat(rows.get(1).getString(1).toString()).isEqualTo("Grace");
        assertThat(rows.get(2).isNullAt(1)).isTrue();
    }

    @Test
    void registryFramedAvroPreservesImagesKeysAndSourceCoordinates() throws Exception {
        RowType image =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                                        DataTypes.FIELD("name", DataTypes.STRING()))
                                .getLogicalType();
        var table = adapter(image);
        registry = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        registry.createContext("/", this::serveRegistry);
        registry.start();
        String url = "http://127.0.0.1:" + registry.getAddress().getPort();
        RowType key = table.getKeyType();
        roundTrip(
                table,
                SpannerDebeziumKafka.avro(table.getValueType(), "people-value", url),
                new DebeziumAvroDeserializationSchema(
                        image, InternalTypeInfo.of(image), url, null, Map.of()),
                SpannerDebeziumKafka.avro(key, "people-key", url),
                new AvroRowDataDeserializationSchema(
                        ConfluentRegistryAvroDeserializationSchema.forGeneric(
                                AvroSchemaConverter.convertToSchema(key), url),
                        AvroToRowDataConverters.createRowConverter(key),
                        InternalTypeInfo.of(key)),
                ConfluentRegistryAvroDeserializationSchema.forGeneric(
                        AvroSchemaConverter.convertToSchema(table.getValueType()), url));
        assertThat(schemas).hasSize(2);
    }

    private void serveRegistry(HttpExchange exchange) throws IOException {
        try (exchange) {
            String path = exchange.getRequestURI().getPath();
            byte[] response;
            if ("POST".equals(exchange.getRequestMethod())
                    && path.matches("/subjects/people-(key|value)/versions")) {
                int id = schemas.size() + 1;
                // For these Avro subjects the registration JSON is also the lookup response.
                schemas.put("/schemas/ids/" + id, exchange.getRequestBody().readAllBytes());
                response = ("{\"id\":" + id + "}").getBytes(StandardCharsets.UTF_8);
            } else if ("GET".equals(exchange.getRequestMethod()) && schemas.containsKey(path)) {
                response = schemas.get(path);
            } else {
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
        }
    }

    private static void roundTrip(
            DebeziumEnvelopeFunction table,
            SerializationSchema<RowData> values,
            DeserializationSchema<RowData> reader,
            SerializationSchema<RowData> keys,
            DeserializationSchema<RowData> keyReader,
            @Nullable DeserializationSchema<GenericRecord> avroEnvelopeReader)
            throws Exception {
        var keyWriter = table.keySerializationSchema(keys);
        keyWriter.open(null);
        keyReader.open(null);
        values.open(null);
        reader.open(null);
        if (avroEnvelopeReader != null) {
            avroEnvelopeReader.open(null);
        }
        for (ModType operation : ModType.values()) {
            DataChangeRecord change = change(operation);
            List<RowData> envelopes = new ArrayList<>();
            table.flatMap(change, new ListCollector<>(envelopes));
            assertThat(envelopes).hasSize(2);
            for (int mod = 0; mod < envelopes.size(); mod++) {
                RowData envelope = envelopes.get(mod);
                RowData key = keyReader.deserialize(keyWriter.serialize(envelope));
                assertThat(key.getLong(0)).isEqualTo(7L + mod);
                byte[] value = values.serialize(envelope);
                // The Debezium Avro reader projects away source. Read the same frame in full.
                if (avroEnvelopeReader != null) {
                    GenericRecord record = avroEnvelopeReader.deserialize(value);
                    GenericRecord source = (GenericRecord) record.get("source");
                    Map<String, String> properties =
                            BigQueryExamplesDebeziumSpannerCdc.sourceProperties(source);
                    assertThat(properties)
                            .containsOnlyKeys("connector", "ts_ns", "sequence", "mod_number");
                    assertSequenceNumber(properties, change, mod);
                }
                List<RowData> rows = new ArrayList<>();
                reader.deserialize(value, new ListCollector<>(rows));
                List<RowKind> kinds =
                        switch (operation) {
                            case INSERT -> List.of(RowKind.INSERT);
                            case UPDATE -> List.of(RowKind.UPDATE_BEFORE, RowKind.UPDATE_AFTER);
                            case DELETE -> List.of(RowKind.DELETE);
                        };
                assertThat(rows).extracting(RowData::getRowKind).containsExactlyElementsOf(kinds);
                for (RowData row : rows) {
                    assertThat(row.getLong(0)).isEqualTo(7L + mod);
                    boolean old =
                            row.getRowKind() == RowKind.UPDATE_BEFORE
                                    || row.getRowKind() == RowKind.DELETE;
                    assertThat(row.getString(1).toString()).isEqualTo(old ? "Ada" : "Grace");
                    if (reader instanceof DebeziumJsonDeserializationSchema) {
                        assertThat(row.getTimestamp(2, 9).toInstant())
                                .isEqualTo(old ? OLD_TIMESTAMP : NEW_TIMESTAMP);
                        MapData metadata = row.getMap(3);
                        Map<String, String> source = new HashMap<>();
                        for (int i = 0; i < metadata.size(); i++) {
                            source.put(
                                    metadata.keyArray().getString(i).toString(),
                                    metadata.valueArray().getString(i).toString());
                        }
                        assertSequenceNumber(source, change, mod);
                    } else {
                        assertThat(row.getArity()).isEqualTo(2);
                    }
                }
            }
        }
    }

    private static void assertSequenceNumber(
            Map<String, String> source, DataChangeRecord change, int mod) {
        assertThat(new DebeziumSpannerCdcSequenceNumberProvider().getSequenceNumber(source))
                .isEqualTo(
                        SpannerCdcSequenceNumber.of(
                                change.getCommitTimestamp(), change.getRecordSequence(), mod));
    }

    private static DataChangeRecord change(ModType operation) {
        String after =
                operation == ModType.DELETE
                        ? null
                        : "{\"name\":\"Grace\",\"changed_at\":\"" + NEW_TIMESTAMP + "\"}";
        String before =
                operation == ModType.INSERT
                        ? null
                        : "{\"name\":\"Ada\",\"changed_at\":\"" + OLD_TIMESTAMP + "\"}";
        return DataChangeRecord.builder()
                .tableName("people")
                .commitTimestamp(Instant.parse("2026-10-29T11:12:13.123456789Z"))
                .serverTransactionId("tx")
                .recordSequence("000012")
                .transactionTag("")
                .systemTransaction(false)
                .lastRecordInTransactionInPartition(true)
                .numberOfRecordsInTransaction(1)
                .numberOfPartitionsInTransaction(1)
                .columnTypes(
                        List.of(
                                new DataChangeRecord.ColumnType(
                                        "id", "{\"code\":\"INT64\"}", true, 1),
                                new DataChangeRecord.ColumnType(
                                        "name", "{\"code\":\"STRING\"}", false, 2),
                                new DataChangeRecord.ColumnType(
                                        "changed_at", "{\"code\":\"TIMESTAMP\"}", false, 3)))
                .valueCaptureType(ValueCaptureType.NEW_ROW_AND_OLD_VALUES)
                .modType(operation)
                .mods(
                        List.of(
                                new Mod("{\"id\":\"7\"}", after, before),
                                new Mod("{\"id\":\"8\"}", after, before)))
                .build();
    }
}
