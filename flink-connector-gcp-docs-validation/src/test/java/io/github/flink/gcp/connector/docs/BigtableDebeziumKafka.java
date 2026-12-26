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
import org.apache.flink.formats.json.JsonRowDataDeserializationSchema;
import org.apache.flink.formats.json.JsonRowDataSerializationSchema;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;

import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.BigtableChangeStreamSource;
import io.github.flink.gcp.connector.bigtable.source.changestream.debezium.DebeziumMutationDeserializationSchema;
import io.github.flink.gcp.connector.bigtable.source.changestream.debezium.DebeziumSelectedCellDeserializationSchema;

final class BigtableDebeziumKafka {
    private BigtableDebeziumKafka() {}

    static void selectedCell(StreamExecutionEnvironment env) {
        // tag::selected-cell-kafka[]
        env.enableCheckpointing(60_000);
        TableDestination table = TableDestination.of("my-project", "my-instance", "profiles");
        DebeziumSelectedCellDeserializationSchema.Builder profilesBuilder =
                DebeziumSelectedCellDeserializationSchema.builder()
                        .imageType(
                                (RowType)
                                        DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "profile_id", DataTypes.STRING()),
                                                        DataTypes.FIELD("name", DataTypes.STRING()),
                                                        DataTypes.FIELD("tier", DataTypes.STRING()))
                                                .getLogicalType())
                        .rowKeyField("profile_id")
                        .family("state")
                        .qualifier(ByteString.copyFromUtf8("current"))
                        .sourceClusterId("cluster-a");
        // The value deserializer decodes the selected cell into the image fields other than the
        // key: ROW<name STRING, tier STRING>.
        RowType payload = profilesBuilder.getPayloadType();
        DebeziumSelectedCellDeserializationSchema profiles =
                profilesBuilder
                        .valueDeserializer(
                                new JsonRowDataDeserializationSchema(
                                        payload,
                                        InternalTypeInfo.of(payload),
                                        false,
                                        false,
                                        TimestampFormat.SQL))
                        .build();
        // build() binds the table and profile the source reads into the schema's source row.
        BigtableChangeStreamSource<RowData> source =
                BigtableChangeStreamSource.<RowData>builder()
                        .table(table)
                        .appProfileId("single-cluster-profile")
                        .deserializer(profiles)
                        .build();

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Profile changes")
                .sinkTo(
                        KafkaSink.<RowData>builder()
                                .setBootstrapServers("kafka:9092")
                                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                                .setRecordSerializer(
                                        KafkaRecordSerializationSchema.builder()
                                                .setTopic("profiles")
                                                .setKeySerializationSchema(
                                                        profiles.keySerializationSchema(
                                                                json(profiles.getKeyType())))
                                                .setValueSerializationSchema(
                                                        json(profiles.getValueType()))
                                                .build())
                                .build());
        // end::selected-cell-kafka[]
    }

    static void mutations(StreamExecutionEnvironment env) {
        // tag::mutation-kafka[]
        env.enableCheckpointing(60_000);
        TableDestination table = TableDestination.of("my-project", "my-instance", "profiles");
        DebeziumMutationDeserializationSchema mutations =
                new DebeziumMutationDeserializationSchema();
        BigtableChangeStreamSource<RowData> source =
                BigtableChangeStreamSource.<RowData>builder()
                        .table(table)
                        .appProfileId("single-cluster-profile")
                        .deserializer(mutations)
                        .build();

        // No message key: a row-key key would let compaction discard earlier mutations.
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Profile mutations")
                .sinkTo(
                        KafkaSink.<RowData>builder()
                                .setBootstrapServers("kafka:9092")
                                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                                .setRecordSerializer(
                                        KafkaRecordSerializationSchema.builder()
                                                .setTopic("profile-mutations")
                                                .setValueSerializationSchema(
                                                        json(mutations.getValueType()))
                                                .build())
                                .build());
        // end::mutation-kafka[]
    }

    // tag::json-sink[]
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

    static AvroRowDataSerializationSchema avro(RowType type, String subject, String registryUrl) {
        return new AvroRowDataSerializationSchema(
                type,
                ConfluentRegistryAvroSerializationSchema.forGeneric(
                        subject, AvroSchemaConverter.convertToSchema(type), registryUrl),
                RowDataToAvroConverters.createConverter(type));
    }
}
