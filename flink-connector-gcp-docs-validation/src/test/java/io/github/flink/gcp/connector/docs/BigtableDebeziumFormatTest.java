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
import org.apache.flink.table.types.utils.TypeConversions;
import org.apache.flink.types.RowKind;

import com.google.protobuf.ByteString;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.flink.gcp.connector.bigquery.sink.cdc.BigtableCdcSequenceNumberEncoder;
import io.github.flink.gcp.connector.bigquery.sink.cdc.DebeziumBigtableCdcSequenceNumberProvider;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation.MutationType;
import io.github.flink.gcp.connector.bigtable.source.changestream.debezium.DebeziumMutationDeserializationSchema;
import io.github.flink.gcp.connector.bigtable.source.changestream.debezium.DebeziumSelectedCellDeserializationSchema;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamSourceDescription;
import io.github.flink.gcp.connector.bigtable.table.SelectedCellGarbageCollection;
import io.github.flink.gcp.connector.bigtable.table.source.BigtableChangeStreamEnvelopeSchema;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Feeds both Debezium-compatible Bigtable outputs through Flink's own {@code debezium-json} and
 * {@code debezium-avro-confluent} readers, and their source coordinates through BigQuery's sequence
 * provider. Kafka itself is not needed: the readers decode the same bytes a topic would carry, and
 * a local fake Schema Registry serves the Avro subjects.
 */
class BigtableDebeziumFormatTest {

    private static final TableDestination TABLE =
            TableDestination.of("my-project", "my-instance", "profiles");
    private static final ByteString QUALIFIER = ByteString.copyFromUtf8("current");
    private static final Instant COMMIT = Instant.parse("2026-12-20T01:02:03.123456789Z");

    private static final DataType ENVELOPE_IMAGE = BigtableChangeStreamEnvelopeSchema.DATA_TYPE;

    private static final RowType PAYLOAD =
            (RowType)
                    DataTypes.ROW(
                                    DataTypes.FIELD("name", DataTypes.STRING()),
                                    DataTypes.FIELD("tier", DataTypes.STRING()))
                            .getLogicalType();

    private final Map<String, byte[]> schemas = new ConcurrentHashMap<>();
    private HttpServer registry;

    @AfterEach
    void stopRegistry() {
        if (registry != null) {
            registry.stop(0);
        }
    }

    @Test
    void jsonReadsEveryMutationBackAsAnInsertOfItsEnvelope() throws Exception {
        DebeziumMutationDeserializationSchema mutations = mutations();
        var format =
                new DebeziumJsonFormatFactory().createDecodingFormat(null, new Configuration());
        format.applyReadableMetadata(List.of("source.properties"));
        DeserializationSchema<RowData> reader =
                format.createRuntimeDecoder(ScanRuntimeProviderContext.INSTANCE, ENVELOPE_IMAGE);
        assertThat(reader).isInstanceOf(DebeziumJsonDeserializationSchema.class);

        roundTripMutations(
                mutations, BigtableDebeziumKafka.json(mutations.getValueType()), reader, null);
    }

    @Test
    void registryFramedAvroReadsEveryMutationBackAsAnInsertOfItsEnvelope() throws Exception {
        DebeziumMutationDeserializationSchema mutations = mutations();
        String url = startRegistry();
        RowType image = (RowType) ENVELOPE_IMAGE.getLogicalType();

        roundTripMutations(
                mutations,
                BigtableDebeziumKafka.avro(mutations.getValueType(), "mutations-value", url),
                new DebeziumAvroDeserializationSchema(
                        image, InternalTypeInfo.of(image), url, null, Map.of()),
                ConfluentRegistryAvroDeserializationSchema.forGeneric(
                        AvroSchemaConverter.convertToSchema(mutations.getValueType()), url));
        assertThat(schemas).hasSize(1);
    }

    @Test
    void jsonReadsSelectedCellRecordsBackAsUpdatesAndDeletes() throws Exception {
        DebeziumSelectedCellDeserializationSchema profiles = profiles();
        var format =
                new DebeziumJsonFormatFactory().createDecodingFormat(null, new Configuration());
        format.applyReadableMetadata(List.of("source.properties"));
        DeserializationSchema<RowData> reader =
                format.createRuntimeDecoder(
                        ScanRuntimeProviderContext.INSTANCE,
                        TypeConversions.fromLogicalToDataType(profiles.getImageType()));
        RowType key = profiles.getKeyType();

        roundTripSelectedCell(
                profiles,
                BigtableDebeziumKafka.json(profiles.getValueType()),
                reader,
                BigtableDebeziumKafka.json(key),
                new JsonRowDataDeserializationSchema(
                        key, InternalTypeInfo.of(key), true, false, TimestampFormat.SQL),
                null);
    }

    @Test
    void registryFramedAvroReadsSelectedCellRecordsBackWithTheirKeys() throws Exception {
        DebeziumSelectedCellDeserializationSchema profiles = profiles();
        String url = startRegistry();
        RowType image = profiles.getImageType();
        RowType key = profiles.getKeyType();

        roundTripSelectedCell(
                profiles,
                BigtableDebeziumKafka.avro(profiles.getValueType(), "profiles-value", url),
                new DebeziumAvroDeserializationSchema(
                        image, InternalTypeInfo.of(image), url, null, Map.of()),
                BigtableDebeziumKafka.avro(key, "profiles-key", url),
                new AvroRowDataDeserializationSchema(
                        ConfluentRegistryAvroDeserializationSchema.forGeneric(
                                AvroSchemaConverter.convertToSchema(key), url),
                        AvroToRowDataConverters.createRowConverter(key),
                        InternalTypeInfo.of(key)),
                ConfluentRegistryAvroDeserializationSchema.forGeneric(
                        AvroSchemaConverter.convertToSchema(profiles.getValueType()), url));
        assertThat(schemas).hasSize(2);
    }

    private static void roundTripMutations(
            DebeziumMutationDeserializationSchema mutations,
            SerializationSchema<RowData> values,
            DeserializationSchema<RowData> reader,
            @Nullable DeserializationSchema<GenericRecord> avroEnvelopeReader)
            throws Exception {
        mutations.open(null);
        values.open(null);
        reader.open(null);
        if (avroEnvelopeReader != null) {
            avroEnvelopeReader.open(null);
        }
        List<BigtableChangeStreamMutation> inputs =
                Arrays.asList(
                        mutation(
                                MutationType.USER,
                                "cluster-a",
                                7,
                                new BigtableChangeStreamMutation.SetCellEntry(
                                        "state",
                                        ByteString.copyFrom(new byte[] {0, (byte) 0xff, 0x7f}),
                                        123_456L,
                                        ByteString.copyFrom(new byte[] {(byte) 0x80, 0})),
                                new BigtableChangeStreamMutation.SetCellEntry(
                                        "state", ByteString.EMPTY, 1L, ByteString.EMPTY),
                                new BigtableChangeStreamMutation.DeleteCellsEntry(
                                        "state",
                                        QUALIFIER,
                                        new BigtableChangeStreamMutation.TimestampRange(
                                                BigtableChangeStreamMutation.TimestampBound.closed(
                                                        0L),
                                                BigtableChangeStreamMutation.TimestampBound.open(
                                                        0L))),
                                new BigtableChangeStreamMutation.DeleteFamilyEntry("state"),
                                new BigtableChangeStreamMutation.AddToCellEntry(
                                        "counters",
                                        new BigtableChangeStreamMutation.RawValue(
                                                ByteString.copyFromUtf8("q")),
                                        new BigtableChangeStreamMutation.RawTimestamp(5L),
                                        new BigtableChangeStreamMutation.Int64Value(-3L)),
                                new BigtableChangeStreamMutation.MergeToCellEntry(
                                        "counters",
                                        new BigtableChangeStreamMutation.RawValue(
                                                ByteString.copyFromUtf8("q")),
                                        new BigtableChangeStreamMutation.RawTimestamp(6L),
                                        new BigtableChangeStreamMutation.BytesValue(
                                                ByteString.copyFromUtf8("sum")))),
                        mutation(
                                MutationType.GARBAGE_COLLECTION,
                                "",
                                Integer.MIN_VALUE,
                                new BigtableChangeStreamMutation.DeleteCellsEntry(
                                        "state",
                                        QUALIFIER,
                                        new BigtableChangeStreamMutation.TimestampRange(
                                                BigtableChangeStreamMutation.TimestampBound
                                                        .unbounded(),
                                                BigtableChangeStreamMutation.TimestampBound.open(
                                                        99L)))));
        for (BigtableChangeStreamMutation mutation : inputs) {
            List<RowData> records = new ArrayList<>();
            mutations.deserialize(mutation, new ListCollector<>(records));
            assertThat(records).hasSize(1);
            RowData record = records.get(0);
            RowData envelope = record.getRow(1, 2);
            byte[] value = values.serialize(record);
            if (avroEnvelopeReader != null) {
                GenericRecord full = avroEnvelopeReader.deserialize(value);
                GenericRecord source = (GenericRecord) full.get("source");
                assertSequenceNumber(sourceProperties(source), mutation);
                assertThat(source.get("selected_cell_family")).isNull();
                assertThat(source.get("selected_cell_qualifier")).isNull();
            }
            List<RowData> rows = new ArrayList<>();
            reader.deserialize(value, new ListCollector<>(rows));
            assertThat(rows).extracting(RowData::getRowKind).containsExactly(RowKind.INSERT);
            RowData row = rows.get(0);
            assertThat(row.getBinary(0)).isEqualTo(envelope.getBinary(0));
            assertThat(row.getArray(1)).isEqualTo(envelope.getArray(1));
            if (reader instanceof DebeziumJsonDeserializationSchema) {
                Map<String, String> source = properties(row.getMap(2));
                assertSequenceNumber(source, mutation);
                assertThat(source.get("selected_cell_family")).isNull();
                assertThat(source.get("selected_cell_qualifier")).isNull();
            } else {
                assertThat(row.getArity()).isEqualTo(2);
            }
        }
    }

    private static void roundTripSelectedCell(
            DebeziumSelectedCellDeserializationSchema profiles,
            SerializationSchema<RowData> values,
            DeserializationSchema<RowData> reader,
            SerializationSchema<RowData> keys,
            DeserializationSchema<RowData> keyReader,
            @Nullable DeserializationSchema<GenericRecord> avroEnvelopeReader)
            throws Exception {
        SerializationSchema<RowData> keyWriter = profiles.keySerializationSchema(keys);
        profiles.open(null);
        keyWriter.open(null);
        keyReader.open(null);
        values.open(null);
        reader.open(null);
        if (avroEnvelopeReader != null) {
            avroEnvelopeReader.open(null);
        }
        BigtableChangeStreamMutation update =
                mutation(
                        MutationType.USER,
                        "cluster-a",
                        Integer.MAX_VALUE,
                        new BigtableChangeStreamMutation.DeleteFamilyEntry("state"),
                        new BigtableChangeStreamMutation.SetCellEntry(
                                "state",
                                QUALIFIER,
                                1L,
                                ByteString.copyFromUtf8("{\"name\":\"Ada\",\"tier\":\"gold\"}")));
        BigtableChangeStreamMutation delete =
                mutation(
                        MutationType.USER,
                        "cluster-a",
                        0,
                        new BigtableChangeStreamMutation.DeleteCellsEntry(
                                "state",
                                QUALIFIER,
                                new BigtableChangeStreamMutation.TimestampRange(
                                        BigtableChangeStreamMutation.TimestampBound.closed(0L),
                                        BigtableChangeStreamMutation.TimestampBound.open(0L))));
        BigtableChangeStreamMutation collected =
                mutation(
                        MutationType.GARBAGE_COLLECTION,
                        "",
                        Integer.MIN_VALUE,
                        new BigtableChangeStreamMutation.DeleteFamilyEntry("state"));
        Map<BigtableChangeStreamMutation, List<RowKind>> expected = new HashMap<>();
        expected.put(update, List.of(RowKind.UPDATE_BEFORE, RowKind.UPDATE_AFTER));
        expected.put(delete, List.of(RowKind.DELETE));
        expected.put(collected, List.of(RowKind.DELETE));
        for (BigtableChangeStreamMutation mutation : Arrays.asList(update, delete, collected)) {
            List<RowData> records = new ArrayList<>();
            profiles.deserialize(mutation, new ListCollector<>(records));
            assertThat(records).hasSize(1);
            RowData record = records.get(0);
            RowData key = keyReader.deserialize(keyWriter.serialize(record));
            assertThat(key.getString(0).toString()).isEqualTo("row-1");
            byte[] value = values.serialize(record);
            if (avroEnvelopeReader != null) {
                GenericRecord full = avroEnvelopeReader.deserialize(value);
                GenericRecord source = (GenericRecord) full.get("source");
                assertSequenceNumber(sourceProperties(source), mutation);
                assertThat(String.valueOf(source.get("selected_cell_family"))).isEqualTo("state");
                ByteBuffer qualifier = (ByteBuffer) source.get("selected_cell_qualifier");
                byte[] qualifierBytes = new byte[qualifier.remaining()];
                qualifier.get(qualifierBytes);
                assertThat(qualifierBytes).isEqualTo(QUALIFIER.toByteArray());
            }
            List<RowData> rows = new ArrayList<>();
            reader.deserialize(value, new ListCollector<>(rows));
            assertThat(rows)
                    .extracting(RowData::getRowKind)
                    .containsExactlyElementsOf(expected.get(mutation));
            for (RowData row : rows) {
                assertThat(row.getString(0).toString()).isEqualTo("row-1");
                if (row.getRowKind() == RowKind.UPDATE_AFTER) {
                    assertThat(row.getString(1).toString()).isEqualTo("Ada");
                    assertThat(row.getString(2).toString()).isEqualTo("gold");
                } else {
                    // A key-only before: the readers return the key and nulls.
                    assertThat(row.isNullAt(1)).isTrue();
                    assertThat(row.isNullAt(2)).isTrue();
                }
                if (reader instanceof DebeziumJsonDeserializationSchema) {
                    Map<String, String> source = properties(row.getMap(3));
                    assertSequenceNumber(source, mutation);
                    // A JSON writer encodes BYTES as Base64, which the map reads as text.
                    assertThat(source)
                            .containsEntry("selected_cell_family", "state")
                            .containsEntry(
                                    "selected_cell_qualifier",
                                    Base64.getEncoder().encodeToString(QUALIFIER.toByteArray()));
                } else {
                    assertThat(row.getArity()).isEqualTo(3);
                }
            }
        }
    }

    private static void assertSequenceNumber(
            Map<String, String> source, BigtableChangeStreamMutation mutation) {
        assertThat(source).containsEntry("connector", "bigtable");
        assertThat(new DebeziumBigtableCdcSequenceNumberProvider().getSequenceNumber(source))
                .isEqualTo(
                        BigtableCdcSequenceNumberEncoder.sequenceNumber(
                                mutation.getCommitTime().getEpochSecond() * 1_000_000_000L
                                        + mutation.getCommitTime().getNano(),
                                mutation.getTieBreaker()));
    }

    private static Map<String, String> properties(MapData metadata) {
        Map<String, String> source = new HashMap<>();
        for (int i = 0; i < metadata.size(); i++) {
            source.put(
                    metadata.keyArray().getString(i).toString(),
                    metadata.valueArray().isNullAt(i)
                            ? null
                            : metadata.valueArray().getString(i).toString());
        }
        return source;
    }

    /** Copies the three ordering properties out of an Avro {@code source} record. */
    private static Map<String, String> sourceProperties(GenericRecord source) {
        Map<String, String> properties = new HashMap<>();
        for (String name : Arrays.asList("connector", "ts_ns", "tie_breaker")) {
            properties.put(name, String.valueOf(source.get(name)));
        }
        return properties;
    }

    // The source builder binds the table and profile; the tests drive the schemas directly.
    private static DebeziumMutationDeserializationSchema mutations() {
        return new DebeziumMutationDeserializationSchema()
                .forSource(
                        new BigtableChangeStreamSourceDescription(
                                TABLE, "single-cluster-profile", false));
    }

    private static DebeziumSelectedCellDeserializationSchema profiles() {
        return DebeziumSelectedCellDeserializationSchema.builder()
                .imageType(
                        (RowType)
                                DataTypes.ROW(
                                                DataTypes.FIELD("profile_id", DataTypes.STRING()),
                                                DataTypes.FIELD("name", DataTypes.STRING()),
                                                DataTypes.FIELD("tier", DataTypes.STRING()))
                                        .getLogicalType())
                .rowKeyField("profile_id")
                .family("state")
                .qualifier(QUALIFIER)
                .sourceClusterId("cluster-a")
                // The collected mutation below is read as a delete only under this setting.
                .garbageCollection(SelectedCellGarbageCollection.DELETE)
                .valueDeserializer(
                        new JsonRowDataDeserializationSchema(
                                PAYLOAD,
                                InternalTypeInfo.of(PAYLOAD),
                                false,
                                false,
                                TimestampFormat.SQL))
                .build()
                .forSource(
                        new BigtableChangeStreamSourceDescription(
                                TABLE, "single-cluster-profile", false));
    }

    private static BigtableChangeStreamMutation mutation(
            MutationType type,
            String cluster,
            int tieBreaker,
            BigtableChangeStreamMutation.Entry... entries) {
        return new BigtableChangeStreamMutation(
                ByteString.copyFromUtf8("row-1"),
                type,
                cluster,
                COMMIT,
                tieBreaker,
                "token",
                COMMIT,
                Arrays.asList(entries));
    }

    private String startRegistry() throws IOException {
        registry = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        registry.createContext("/", this::serveRegistry);
        registry.start();
        return "http://127.0.0.1:" + registry.getAddress().getPort();
    }

    private void serveRegistry(HttpExchange exchange) throws IOException {
        try (exchange) {
            String path = exchange.getRequestURI().getPath();
            byte[] response;
            if ("POST".equals(exchange.getRequestMethod())
                    && path.matches("/subjects/(profiles-(key|value)|mutations-value)/versions")) {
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
}
