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
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.runtime.connector.sink.SinkRuntimeProviderContext;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;
import org.apache.flink.table.types.DataType;

import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.lineage.internal.TableLineageSource;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;
import io.github.flink.gcp.connector.spanner.source.changestream.Mod;
import io.github.flink.gcp.connector.spanner.source.changestream.ModType;
import io.github.flink.gcp.connector.spanner.source.changestream.ValueCaptureType;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerChangeStreamDeserializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Serializes the key and value of Debezium records with the sink Flink's own Kafka factory builds,
 * for the released key-copy prefix and a configured one. Both must reach a topic as the same bytes,
 * because Kafka's {@code key.fields-prefix} removes whichever prefix the tables share. No broker is
 * involved.
 */
class DebeziumKeyPrefixKafkaTest {

    private static final String KEY_PREFIX = "scan.change-stream.debezium.key-prefix";
    private static final Instant COMMIT = Instant.parse("2026-12-20T00:00:00Z");

    private static final KafkaRecordSerializationSchema.KafkaSinkContext ONE_PARTITION =
            new KafkaRecordSerializationSchema.KafkaSinkContext() {
                @Override
                public int getParallelInstanceId() {
                    return 0;
                }

                @Override
                public int getNumberOfParallelInstances() {
                    return 1;
                }

                @Override
                public int[] getPartitionsForTopic(String topic) {
                    return new int[] {0};
                }
            };

    @ParameterizedTest
    @ValueSource(strings = {"key_", "pk_"})
    void spannerRecordsKeepTheirKeyAndValueBytes(String prefix) throws Exception {
        DataType image =
                DataTypes.ROW(
                        DataTypes.FIELD("order_id", DataTypes.BIGINT()),
                        DataTypes.FIELD("status", DataTypes.STRING()));
        ResolvedSchema schema = schema(prefix + "order_id", DataTypes.BIGINT(), image);
        Map<String, String> options = new HashMap<>();
        options.put("connector", "spanner");
        options.put("project", "my-project");
        options.put("instance", "my-instance");
        options.put("database", "orders-db");
        options.put("table", "orders");
        options.put("scan.mode", "change-stream");
        options.put("scan.change-stream.name", "sales_changes");
        options.put("scan.change-stream.changelog-mode", "debezium");
        configure(options, prefix);
        @SuppressWarnings("unchecked")
        var reader =
                (SpannerChangeStreamDeserializationSchema<RowData>) deserializer(schema, options);

        assertThat(
                        messages(
                                schema,
                                prefix,
                                "order_id",
                                out -> {
                                    reader.deserialize(order(ModType.UPDATE), out);
                                    reader.deserialize(order(ModType.DELETE), out);
                                }))
                .containsExactly(
                        "{\"order_id\":42} {\"before\":{\"order_id\":42,\"status\":\"new\"},"
                                + "\"after\":{\"order_id\":42,\"status\":\"paid\"},\"op\":\"u\"}",
                        "{\"order_id\":42} {\"before\":{\"order_id\":42,\"status\":\"new\"},"
                                + "\"after\":null,\"op\":\"d\"}");
    }

    @ParameterizedTest
    @ValueSource(strings = {"key_", "pk_"})
    void bigtableSelectedCellRecordsKeepTheirKeyAndValueBytes(String prefix) throws Exception {
        DataType image =
                DataTypes.ROW(
                        DataTypes.FIELD("profile_id", DataTypes.STRING()),
                        DataTypes.FIELD("name", DataTypes.STRING()));
        ResolvedSchema schema = schema(prefix + "profile_id", DataTypes.STRING(), image);
        Map<String, String> options = new HashMap<>();
        options.put("connector", "bigtable");
        options.put("project", "my-project");
        options.put("instance", "my-instance");
        options.put("table", "profiles");
        options.put("scan.mode", "change-stream");
        options.put("scan.app-profile-id", "single-cluster-profile");
        options.put("scan.change-stream.changelog-mode", "debezium");
        options.put("scan.change-stream.debezium.input-mode", "selected-cell");
        options.put("scan.change-stream.selected-cell.family", "state");
        options.put("scan.change-stream.selected-cell.qualifier-base64", "Y3VycmVudA==");
        options.put("scan.change-stream.selected-cell.source-cluster-id", "cluster-a");
        options.put("value.format", "json");
        configure(options, prefix);
        @SuppressWarnings("unchecked")
        var reader =
                (BigtableChangeStreamDeserializationSchema<RowData>) deserializer(schema, options);
        reader.open(null);
        var delete = new BigtableChangeStreamMutation.DeleteFamilyEntry("state");
        var set =
                new BigtableChangeStreamMutation.SetCellEntry(
                        "state",
                        ByteString.copyFromUtf8("current"),
                        1L,
                        ByteString.copyFromUtf8("{\"name\":\"Ada\"}"));

        assertThat(
                        messages(
                                schema,
                                prefix,
                                "profile_id",
                                out -> {
                                    reader.deserialize(profile(List.of(delete, set)), out);
                                    reader.deserialize(profile(List.of(delete)), out);
                                }))
                .containsExactly(
                        "{\"profile_id\":\"row-1\"} {\"before\":{\"profile_id\":\"row-1\","
                                + "\"name\":null},\"after\":{\"profile_id\":\"row-1\","
                                + "\"name\":\"Ada\"},\"op\":\"u\"}",
                        "{\"profile_id\":\"row-1\"} {\"before\":{\"profile_id\":\"row-1\","
                                + "\"name\":null},\"after\":null,\"op\":\"d\"}");
    }

    /** Leaves the option out for the released prefix, so that case holds the default. */
    private static void configure(Map<String, String> options, String prefix) {
        if (!"key_".equals(prefix)) {
            options.put(KEY_PREFIX, prefix);
        }
    }

    private static ResolvedSchema schema(String keyColumn, DataType keyType, DataType image) {
        return ResolvedSchema.of(
                Column.physical(keyColumn, keyType),
                Column.physical("before", image),
                Column.physical("after", image),
                Column.physical("op", DataTypes.STRING()));
    }

    private static ResolvedCatalogTable table(ResolvedSchema schema, Map<String, String> options) {
        return new ResolvedCatalogTable(
                CatalogTable.newBuilder()
                        .schema(Schema.newBuilder().fromResolvedSchema(schema).build())
                        .options(options)
                        .build(),
                schema);
    }

    private static Object deserializer(ResolvedSchema schema, Map<String, String> options)
            throws Exception {
        var table =
                (ScanTableSource)
                        FactoryUtil.createDynamicTableSource(
                                null,
                                ObjectIdentifier.of("c", "d", "records"),
                                table(schema, options),
                                Map.of(),
                                new Configuration(),
                                DebeziumKeyPrefixKafkaTest.class.getClassLoader(),
                                false);
        Source<RowData, ?, ?> source =
                ((SourceProvider) table.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE))
                        .createSource();
        Object runtime =
                source instanceof TableLineageSource<?, ?, ?> wrapper ? wrapper.delegate() : source;
        // Reflective because the Spanner source's getConfig() is package-private.
        Object config = invoke(runtime, "getConfig");
        return invoke(config, "getDeserializer");
    }

    private static Object invoke(Object target, String getter) throws Exception {
        Method method = target.getClass().getDeclaredMethod(getter);
        method.setAccessible(true);
        return method.invoke(target);
    }

    /** Each record as the text of its message key and message value. */
    private static List<String> messages(
            ResolvedSchema schema, String prefix, String keyField, Records records)
            throws Exception {
        List<RowData> rows = new ArrayList<>();
        records.emit(new ListCollector<>(rows));
        var serializer = kafkaSerializer(schema, prefix, keyField);
        serializer.open(null, ONE_PARTITION);
        List<String> messages = new ArrayList<>();
        for (RowData row : rows) {
            ProducerRecord<byte[], byte[]> message = serializer.serialize(row, ONE_PARTITION, null);
            messages.add(
                    new String(message.key(), StandardCharsets.UTF_8)
                            + " "
                            + new String(message.value(), StandardCharsets.UTF_8));
        }
        return messages;
    }

    @SuppressWarnings("unchecked")
    private static KafkaRecordSerializationSchema<RowData> kafkaSerializer(
            ResolvedSchema schema, String prefix, String keyField) throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("connector", "kafka");
        options.put("topic", "records");
        options.put("properties.bootstrap.servers", "localhost:1");
        options.put("key.format", "json");
        options.put("key.fields", prefix + keyField);
        options.put("key.fields-prefix", prefix);
        options.put("value.format", "json");
        options.put("value.fields-include", "EXCEPT_KEY");
        Sink<RowData> sink =
                ((SinkV2Provider)
                                FactoryUtil.createDynamicTableSink(
                                                null,
                                                ObjectIdentifier.of("c", "d", "topic"),
                                                table(schema, options),
                                                Map.of(),
                                                new Configuration(),
                                                DebeziumKeyPrefixKafkaTest.class.getClassLoader(),
                                                false)
                                        .getSinkRuntimeProvider(
                                                new SinkRuntimeProviderContext(false)))
                        .createSink();
        Field serializer = sink.getClass().getDeclaredField("recordSerializer");
        serializer.setAccessible(true);
        return (KafkaRecordSerializationSchema<RowData>) serializer.get(sink);
    }

    @FunctionalInterface
    private interface Records {
        void emit(ListCollector<RowData> out) throws Exception;
    }

    private static DataChangeRecord order(ModType operation) {
        return DataChangeRecord.builder()
                .tableName("orders")
                .commitTimestamp(COMMIT)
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
                                        "order_id", "{\"code\":\"INT64\"}", true, 1),
                                new DataChangeRecord.ColumnType(
                                        "status", "{\"code\":\"STRING\"}", false, 2)))
                .valueCaptureType(ValueCaptureType.NEW_ROW_AND_OLD_VALUES)
                .modType(operation)
                .mods(
                        List.of(
                                new Mod(
                                        "{\"order_id\":\"42\"}",
                                        operation == ModType.DELETE
                                                ? null
                                                : "{\"status\":\"paid\"}",
                                        "{\"status\":\"new\"}")))
                .build();
    }

    private static BigtableChangeStreamMutation profile(
            List<BigtableChangeStreamMutation.Entry> entries) {
        return new BigtableChangeStreamMutation(
                ByteString.copyFromUtf8("row-1"),
                BigtableChangeStreamMutation.MutationType.USER,
                "cluster-a",
                COMMIT,
                0,
                "token",
                COMMIT,
                entries);
    }
}
