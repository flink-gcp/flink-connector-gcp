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

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.formats.avro.AvroRowDataSerializationSchema;
import org.apache.flink.formats.avro.RowDataToAvroConverters;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import org.apache.flink.formats.avro.typeutils.AvroSchemaConverter;
import org.apache.flink.formats.common.TimestampFormat;
import org.apache.flink.formats.json.JsonFormatOptions;
import org.apache.flink.formats.json.JsonRowDataSerializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;

import io.github.flink.gcp.connector.spanner.DatabaseDestination;
import io.github.flink.gcp.connector.spanner.source.SpannerChangeStreamSource;
import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;
import io.github.flink.gcp.connector.spanner.source.changestream.debezium.DebeziumEnvelopeFunction;
import io.github.flink.gcp.connector.spanner.source.serializer.SpannerChangeStreamDeserializationSchema;

final class SpannerDebeziumKafka {
    private SpannerDebeziumKafka() {}

    static void build(StreamExecutionEnvironment env) {
        // tag::split-stream[]
        env.enableCheckpointing(60_000);
        DatabaseDestination database =
                DatabaseDestination.of("my-project", "my-instance", "orders-db");
        SpannerChangeStreamSource<DataChangeRecord> source =
                SpannerChangeStreamSource.<DataChangeRecord>builder()
                        .database(database)
                        .changeStreamName("sales_changes")
                        .deserializer(SpannerChangeStreamDeserializationSchema.identity())
                        .build();
        DataStream<DataChangeRecord> changes =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "Sales changes");

        DebeziumEnvelopeFunction orders =
                DebeziumEnvelopeFunction.builder()
                        .database(database)
                        .changeStreamName("sales_changes")
                        .table("orders")
                        .imageType(
                                (RowType)
                                        DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "order_id", DataTypes.BIGINT()),
                                                        DataTypes.FIELD(
                                                                "status", DataTypes.STRING()))
                                                .getLogicalType())
                        .primaryKey("order_id")
                        .build();
        DebeziumEnvelopeFunction items =
                DebeziumEnvelopeFunction.builder()
                        .database(database)
                        .changeStreamName("sales_changes")
                        .table("items")
                        .imageType(
                                (RowType)
                                        DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "order_id", DataTypes.BIGINT()),
                                                        DataTypes.FIELD(
                                                                "item_id", DataTypes.BIGINT()),
                                                        DataTypes.FIELD(
                                                                "quantity", DataTypes.BIGINT()))
                                                .getLogicalType())
                        .primaryKey("order_id", "item_id")
                        .build();

        changes.flatMap(orders).sinkTo(kafka("orders-v2", orders));
        changes.flatMap(items).sinkTo(kafka("items-v2", items));
        // end::split-stream[]
    }

    // tag::json-sink[]
    static KafkaSink<RowData> kafka(String topic, DebeziumEnvelopeFunction table) {
        return KafkaSink.<RowData>builder()
                .setBootstrapServers("kafka:9092")
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(topic)
                                .setKeySerializationSchema(
                                        table.keySerializationSchema(json(table.getKeyType())))
                                .setValueSerializationSchema(json(table.getValueType()))
                                .build())
                .build();
    }

    static JsonRowDataSerializationSchema json(RowType type) {
        return new JsonRowDataSerializationSchema(
                type,
                TimestampFormat.SQL,
                JsonFormatOptions.MapNullKeyMode.FAIL,
                "null",
                true,
                false);
    }

    // end::json-sink[]

    // tag::avro-sink[]
    static AvroRowDataSerializationSchema avro(RowType type, String subject, String registryUrl) {
        return new AvroRowDataSerializationSchema(
                type,
                ConfluentRegistryAvroSerializationSchema.forGeneric(
                        subject, AvroSchemaConverter.convertToSchema(type), registryUrl),
                RowDataToAvroConverters.createConverter(type));
    }
    // end::avro-sink[]
}
