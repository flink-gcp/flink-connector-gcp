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

package io.github.flink.gcp.connector.bigquery.sink.serializer.proto;

import org.apache.flink.annotation.Public;
import org.apache.flink.util.Preconditions;

import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.serializer.BigQueryProtoSerializationSchema;
import io.github.flink.gcp.connector.bigquery.sink.serializer.LazyDerivedState;
import io.github.flink.gcp.connector.bigquery.sink.serializer.ProtoRowMessageProvider;
import io.github.flink.gcp.connector.bigquery.sink.serializer.RowDescriptors;

import java.io.IOException;

/**
 * A {@link BigQueryProtoSerializationSchema} for records that already are protobuf messages.
 *
 * <p>The BigQuery table schema is derived from the message's descriptor (see {@link
 * ProtoToTableSchemaConverter} for the type mapping), and each record is rewritten into a
 * BigQuery-storage compatible row: well-known types are recognised (by default {@code Timestamp}
 * becomes {@code TIMESTAMP} in microseconds and a {@code *Value} wrapper the scalar it wraps, and
 * {@code Struct}/{@code Value}/{@code ListValue} always become a {@code JSON} column) and enums
 * become their value names.
 *
 * <p>{@link ProtoSchemaOptions} adjusts six things about the derived schema: which fields become
 * {@code JSON} columns, which become {@code GEOGRAPHY} columns, whether column modes come from
 * field presence instead of every non-repeated column being {@code NULLABLE} (see {@link
 * ProtoSchemaOptions.Builder#deriveRequiredColumns()}), which well-known types are expanded as
 * ordinary messages instead of one flat column (see {@link
 * ProtoSchemaOptions.Builder#wellKnownTypesAsMessages(ProtoSchemaOptions.WellKnownType...)}),
 * whether a column is named by its field's name or its JSON name (see {@link
 * ProtoSchemaOptions.Builder#columnNaming(ProtoSchemaOptions.ColumnNaming)}), and whether a
 * recursive field is left out rather than rejected (see {@link
 * ProtoSchemaOptions.Builder#dropRecursiveFields()}). It also decides one thing about the written
 * values alone: whether a uint32 or fixed32 is written by its bits rather than as its unsigned
 * value (see {@link ProtoSchemaOptions.Builder#unsignedIntegersAsSigned()}).
 *
 * <p>All destinations share the schema of {@code T}; the message class (not its non-serializable
 * descriptor) is stored, so instances survive Flink's job-graph serialization and rebuild their
 * conversion state lazily.
 *
 * @param <T> the protobuf message type of the records
 */
@Public
public final class ProtoMessageSerializationSchema<T extends Message>
        extends BigQueryProtoSerializationSchema<T> implements ProtoRowMessageProvider<T> {

    private static final long serialVersionUID = 1L;

    private final Class<T> messageClass;
    private final ProtoSchemaOptions options;

    private final LazyDerivedState<ConversionState> conversionState = new LazyDerivedState<>();

    private ProtoMessageSerializationSchema(Class<T> messageClass, ProtoSchemaOptions options) {
        this.messageClass =
                Preconditions.checkNotNull(messageClass, "messageClass must not be null");
        this.options = Preconditions.checkNotNull(options, "options must not be null");
        // Derived here so an unmappable descriptor or a bad marker configuration fails while the
        // job graph is built, as it already did on the Avro side. Left to the lazy path it would
        // first be derived from serialize(), whose exceptions the writers route to the
        // FailureHandler: one misconfiguration would look like a poison record, and a log-and-drop
        // or DLQ policy would swallow it once per record for the life of the job, leaving the table
        // empty and the job green. The state is transient, so a task manager rebuilds it after
        // deserialization regardless — but by then the same configuration has already been proven
        // to derive.
        state();
    }

    /**
     * Creates a serializer for the given generated protobuf message class.
     *
     * @param messageClass the generated message class
     * @param <T> the message type
     * @return the serializer
     */
    public static <T extends Message> ProtoMessageSerializationSchema<T> of(Class<T> messageClass) {
        return of(messageClass, ProtoSchemaOptions.defaults());
    }

    /**
     * Creates a serializer for the given generated protobuf message class with schema mapping
     * options.
     *
     * @param messageClass the generated message class
     * @param options the schema mapping options
     * @param <T> the message type
     * @return the serializer
     */
    public static <T extends Message> ProtoMessageSerializationSchema<T> of(
            Class<T> messageClass, ProtoSchemaOptions options) {
        return new ProtoMessageSerializationSchema<>(messageClass, options);
    }

    @Override
    public TableSchema getTableSchema(TableDestination destination) {
        return state().tableSchema;
    }

    @Override
    public Descriptors.Descriptor getDescriptor(TableDestination destination) {
        return state().rowDescriptor;
    }

    @Override
    public ByteString serialize(T element) throws IOException {
        return serializeToMessage(element).toByteString();
    }

    /**
     * Converts a record into its protobuf row message, the row {@link #serialize} encodes.
     *
     * <p>The sink calls this to hand the row to a write method that walks the message rather than
     * its bytes. A serializer that delegates to this one forwards it to take the same path.
     *
     * @param element the record
     * @return the row message
     * @throws IOException if the record cannot be converted
     */
    @Override
    public Message serializeToMessage(T element) throws IOException {
        return state().rowConverter.convert(element);
    }

    private ConversionState state() {
        return conversionState.get(this, ProtoMessageSerializationSchema::deriveConversionState);
    }

    private ConversionState deriveConversionState() {
        Descriptors.Descriptor sourceDescriptor = sourceDescriptor();
        TableSchema tableSchema = ProtoToTableSchemaConverter.convert(sourceDescriptor, options);
        Descriptors.Descriptor rowDescriptor =
                RowDescriptors.derive(tableSchema, messageClass.getName());
        return new ConversionState(
                tableSchema,
                rowDescriptor,
                new ProtoRowConverter(sourceDescriptor, rowDescriptor, options));
    }

    private Descriptors.Descriptor sourceDescriptor() {
        try {
            return (Descriptors.Descriptor) messageClass.getMethod("getDescriptor").invoke(null);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(
                    "Failed to obtain the protobuf descriptor from "
                            + messageClass.getName()
                            + "; a generated message class is required",
                    e);
        }
    }

    /** The immutable triple {@link LazyDerivedState} holds for this serializer. */
    private static final class ConversionState {
        private final TableSchema tableSchema;
        private final Descriptors.Descriptor rowDescriptor;
        private final ProtoRowConverter rowConverter;

        ConversionState(
                TableSchema tableSchema,
                Descriptors.Descriptor rowDescriptor,
                ProtoRowConverter rowConverter) {
            this.tableSchema = tableSchema;
            this.rowDescriptor = rowDescriptor;
            this.rowConverter = rowConverter;
        }
    }
}
