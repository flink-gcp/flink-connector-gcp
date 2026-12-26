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

package io.github.flink.gcp.connector.bigtable.source.changestream.debezium;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;
import org.apache.flink.util.Preconditions;

import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.bigtable.source.BigtableChangeStreamSourceBuilder;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamSourceDescription;
import io.github.flink.gcp.connector.bigtable.table.SelectedCellGarbageCollection;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;
import io.github.flink.gcp.connector.bigtable.table.source.DebeziumRowDataDeserializationSchema;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Collections;

/**
 * Emits Debezium-compatible update and delete records from one selected cell.
 *
 * <p>The schema reads the selected-cell producer protocol the Table API's {@code selected-cell}
 * mode reads. A full delete of the selected column or family followed by one selected {@code
 * SetCell} is an update ({@code op} {@code u}); that delete alone is a delete ({@code op} {@code
 * d}). A garbage-collection mutation that deletes the selected column or family emits nothing, or a
 * delete under {@link Builder#garbageCollection(SelectedCellGarbageCollection)}. Both records carry
 * a key-only {@code before}: the row key decoded into {@link Builder#rowKeyField(String)}, every
 * other field null. An update's {@code after} is the row key plus the fields the value deserializer
 * decodes; a delete's is null. Mutations of other cells emit nothing. Every record's {@code source}
 * row reports the configured family in {@code selected_cell_family} and the qualifier bytes in
 * {@code selected_cell_qualifier}.
 *
 * <p>A null non-key image field means the record does not carry that value, not that it is null in
 * the table, so the builder makes every non-key image field nullable. A key-only {@code before}
 * cannot retract non-key values downstream: an aggregation over a non-key field keeps counting the
 * value an update replaced.
 *
 * <p>The source must not filter entries by family or qualifier: a family delete passes a qualifier
 * filter that removes the selected {@code SetCell} after it, which would turn an update into a
 * delete. {@link #forSource(BigtableChangeStreamSourceDescription)}, which {@link
 * BigtableChangeStreamSourceBuilder#build()} calls, refuses a source that filters entries and
 * returns a copy whose {@code source} row reports the table and application profile the source
 * reads. A deserializer that wraps this schema must forward that call; a schema that never receives
 * it fails when it is opened.
 */
@PublicEvolving
public final class DebeziumSelectedCellDeserializationSchema
        implements BigtableChangeStreamDeserializationSchema<RowData> {

    private static final long serialVersionUID = 1L;

    private final RowType imageType;
    private final int keyIndex;
    private final RowType keyType;
    private final DebeziumRowDataDeserializationSchema delegate;

    private DebeziumSelectedCellDeserializationSchema(Builder builder) {
        delegate =
                DebeziumRowDataDeserializationSchema.selectedCellDataStream(
                        builder.imageType,
                        builder.rowKeyField,
                        builder.valueDeserializer,
                        builder.family,
                        builder.qualifier,
                        builder.sourceClusterId,
                        builder.garbageCollection,
                        builder.trailingBytes);
        imageType = delegate.getImageType();
        keyIndex = imageType.getFieldIndex(builder.rowKeyField);
        LogicalType keyFieldType = imageType.getTypeAt(keyIndex);
        keyType =
                new RowType(
                        Collections.singletonList(
                                new RowType.RowField(builder.rowKeyField, keyFieldType)));
        checkValueDeserializerType(builder.valueDeserializer, delegate.getPayloadType());
    }

    private DebeziumSelectedCellDeserializationSchema(
            DebeziumSelectedCellDeserializationSchema unbound,
            DebeziumRowDataDeserializationSchema delegate) {
        this.imageType = unbound.imageType;
        this.keyIndex = unbound.keyIndex;
        this.keyType = unbound.keyType;
        this.delegate = delegate;
    }

    /**
     * Refuses a value deserializer whose declared row type is not the payload type. Only an {@link
     * InternalTypeInfo} over a row says which row a deserializer produces; any other type
     * information is accepted here, and a row of another arity fails when it is read.
     */
    private static void checkValueDeserializerType(
            DeserializationSchema<RowData> valueDeserializer, RowType payloadType) {
        TypeInformation<RowData> produced = valueDeserializer.getProducedType();
        if (!(produced instanceof InternalTypeInfo)) {
            return;
        }
        LogicalType producedType = ((InternalTypeInfo<RowData>) produced).toLogicalType();
        if (producedType instanceof RowType && !producedType.copy(true).equals(payloadType)) {
            throw new IllegalArgumentException(
                    "valueDeserializer(...) produces "
                            + producedType.asSummaryString()
                            + ", but the payload type, the image fields other than rowKeyField(...)"
                            + " in image order and each nullable, is "
                            + payloadType.asSummaryString()
                            + ". Build the value deserializer over Builder#getPayloadType().");
        }
    }

    /**
     * Starts the configuration of a schema.
     *
     * @return a builder with nothing set
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Returns the value fields in order: {@code before}, {@code after}, {@code op}, {@code source},
     * {@code ts_ms}, {@code ts_us} and {@code ts_ns}.
     *
     * @return the value row type
     */
    public RowType getValueType() {
        return delegate.getValueType();
    }

    /**
     * Returns the image type of {@code before} and {@code after}: the configured image with every
     * non-key field nullable.
     *
     * @return the image row type
     */
    public RowType getImageType() {
        return imageType;
    }

    /**
     * Returns the one-field key type: the row-key field under its image name.
     *
     * @return the key row type
     */
    public RowType getKeyType() {
        return keyType;
    }

    /**
     * Returns the row type the value deserializer produces: the image fields other than the row-key
     * field, in image order, each nullable. {@link Builder#getPayloadType()} returns the same type
     * before the schema is built.
     *
     * @return the payload row type
     */
    public RowType getPayloadType() {
        return delegate.getPayloadType();
    }

    /**
     * Returns a copy whose {@code source} row reports the described table and application profile.
     *
     * @param source what the source reads
     * @return the copy
     * @throws IllegalStateException if the source filters entries by family or qualifier
     */
    @Override
    public DebeziumSelectedCellDeserializationSchema forSource(
            BigtableChangeStreamSourceDescription source) {
        // A family delete passes a qualifier filter (BigtableChangeStreamMutationConverter), so a
        // filter that removed the selected SetCell after it would turn an update into a delete.
        Preconditions.checkState(
                !source.filtersEntries(),
                "DebeziumSelectedCellDeserializationSchema must see every entry of a mutation:"
                        + " remove familyIncludeList(...), familyExcludeList(...),"
                        + " qualifierIncludeList(...) and qualifierExcludeList(...). A family"
                        + " delete passes a qualifier filter that removes the selected"
                        + " SetCell after it, which would turn an update into a delete.");
        return new DebeziumSelectedCellDeserializationSchema(
                this, delegate.bindSource(source.getTable(), source.getAppProfileId()));
    }

    /**
     * Serializes the row-key field of a record this schema produced, as a message key. The delegate
     * must serialize {@link #getKeyType()} and return non-null bytes; a null result fails the write
     * rather than sending an unkeyed record.
     *
     * @param delegate the Flink serializer for {@link #getKeyType()}
     * @return the key serializer
     */
    public DebeziumSelectedCellKeySerializationSchema keySerializationSchema(
            SerializationSchema<RowData> delegate) {
        return new DebeziumSelectedCellKeySerializationSchema(imageType, keyIndex, delegate);
    }

    /**
     * Opens the schema and its value deserializer.
     *
     * @param context the initialization context
     * @throws IllegalStateException if no source described the table and application profile, as
     *     when a wrapping deserializer did not forward {@link
     *     #forSource(BigtableChangeStreamSourceDescription)}
     */
    @Override
    public void open(DeserializationSchema.InitializationContext context) throws Exception {
        if (!delegate.isSourceBound()) {
            throw new IllegalStateException(
                    "DebeziumSelectedCellDeserializationSchema reports no table or application"
                            + " profile: pass it to BigtableChangeStreamSourceBuilder#deserializer,"
                            + " and have a wrapping deserializer forward forSource(...) to it.");
        }
        delegate.open(context);
    }

    @Override
    public void deserialize(BigtableChangeStreamMutation mutation, Collector<RowData> out)
            throws IOException {
        delegate.deserialize(mutation, out);
    }

    @Override
    public TypeInformation<RowData> getProducedType() {
        return delegate.getProducedType();
    }

    /** Configures a {@link DebeziumSelectedCellDeserializationSchema}. */
    public static final class Builder {

        @Nullable private RowType imageType;
        @Nullable private String rowKeyField;
        @Nullable private String family;
        @Nullable private ByteString qualifier;
        @Nullable private String sourceClusterId;
        @Nullable private DeserializationSchema<RowData> valueDeserializer;
        private TrailingBytes trailingBytes = TrailingBytes.REJECT;
        private SelectedCellGarbageCollection garbageCollection =
                SelectedCellGarbageCollection.IGNORE;

        private Builder() {}

        /**
         * Sets the image fields of {@code before} and {@code after}. Required, and must declare at
         * least one field besides {@link #rowKeyField(String)} for the value deserializer to
         * decode. Every field except the row-key field is made nullable.
         *
         * @param imageType the image row type
         * @return this builder
         */
        public Builder imageType(RowType imageType) {
            this.imageType = Preconditions.checkNotNull(imageType, "imageType must not be null");
            return this;
        }

        /**
         * Names the image field that receives the row key, decoded with the cell encoding the Table
         * API uses for a row key. Required.
         *
         * @param rowKeyField the image field name
         * @return this builder
         */
        public Builder rowKeyField(String rowKeyField) {
            this.rowKeyField =
                    Preconditions.checkNotNull(rowKeyField, "rowKeyField must not be null");
            return this;
        }

        /**
         * Sets the family holding the selected cell. Required.
         *
         * @param family the column family
         * @return this builder
         */
        public Builder family(String family) {
            Preconditions.checkNotNull(family, "family must not be null");
            Preconditions.checkArgument(!family.isBlank(), "family must not be blank");
            this.family = family;
            return this;
        }

        /**
         * Sets the selected cell's qualifier. Required; an empty qualifier is valid.
         *
         * @param qualifier the qualifier bytes
         * @return this builder
         */
        public Builder qualifier(ByteString qualifier) {
            this.qualifier = Preconditions.checkNotNull(qualifier, "qualifier must not be null");
            return this;
        }

        /**
         * Sets the only cluster whose user writes may change the selected cell. Required; a user
         * mutation of the selected cell from another cluster fails the job. A garbage-collection
         * mutation has no source cluster and is not compared.
         *
         * @param sourceClusterId the cluster id
         * @return this builder
         */
        public Builder sourceClusterId(String sourceClusterId) {
            Preconditions.checkNotNull(sourceClusterId, "sourceClusterId must not be null");
            Preconditions.checkArgument(
                    !sourceClusterId.isBlank(), "sourceClusterId must not be blank");
            this.sourceClusterId = sourceClusterId;
            return this;
        }

        /**
         * Sets the deserializer of the selected cell's value. Required. It must emit exactly one
         * insert row per value of {@link #getPayloadType()}, the image fields other than the
         * row-key field in image order; it is opened when the schema is. When its type information
         * is an {@link InternalTypeInfo} over a row, {@link #build()} refuses any row type other
         * than {@link #getPayloadType()}; otherwise an emitted row whose arity differs from that
         * type's field count fails the job when it is read.
         *
         * @param valueDeserializer the value deserializer
         * @return this builder
         */
        public Builder valueDeserializer(DeserializationSchema<RowData> valueDeserializer) {
            this.valueDeserializer =
                    Preconditions.checkNotNull(
                            valueDeserializer, "valueDeserializer must not be null");
            return this;
        }

        /**
         * Sets what the row-key decode does with bytes past a fixed-width field's layout. Optional;
         * the default {@link TrailingBytes#REJECT} fails the job (the task fails and restarts) on a
         * row key longer than the layout. {@link TrailingBytes#IGNORE}, the Table API's default,
         * decodes the declared width and discards the rest, so two distinct row keys can decode to
         * one key field and an update or delete then names the wrong row downstream.
         *
         * @param trailingBytes the decode policy
         * @return this builder
         */
        public Builder trailingBytes(TrailingBytes trailingBytes) {
            this.trailingBytes =
                    Preconditions.checkNotNull(trailingBytes, "trailingBytes must not be null");
            return this;
        }

        /**
         * Sets what a garbage-collection mutation that deletes the selected column or family emits.
         * Optional; the default {@link SelectedCellGarbageCollection#IGNORE} emits nothing, so a
         * row whose selected cell garbage collection removed stays downstream. {@link
         * SelectedCellGarbageCollection#DELETE} emits a delete for every such collection, including
         * one that removes an older version below a version that stays.
         *
         * @param garbageCollection the garbage-collection policy
         * @return this builder
         */
        public Builder garbageCollection(SelectedCellGarbageCollection garbageCollection) {
            this.garbageCollection =
                    Preconditions.checkNotNull(
                            garbageCollection, "garbageCollection must not be null");
            return this;
        }

        /**
         * Returns the row type the value deserializer must produce for the configured image: the
         * image fields other than the row-key field, in image order, each nullable. Build the value
         * deserializer over it.
         *
         * @return the payload row type
         * @throws IllegalStateException if {@link #imageType(RowType)} or {@link
         *     #rowKeyField(String)} is not set
         * @throws IllegalArgumentException if the image does not declare the row-key field
         */
        public RowType getPayloadType() {
            Preconditions.checkState(
                    imageType != null, "An image type is required: set imageType(...).");
            Preconditions.checkState(
                    rowKeyField != null, "A row-key field is required: set rowKeyField(...).");
            return DebeziumRowDataDeserializationSchema.selectedCellPayloadType(
                    imageType, rowKeyField);
        }

        /**
         * Builds the schema, independent of later changes to this builder.
         *
         * @return the schema
         * @throws IllegalStateException if a required setting is missing
         * @throws IllegalArgumentException if the row-key field is not an image field the row key
         *     can decode into, the image holds no other field, or the value deserializer declares a
         *     row type other than {@link #getPayloadType()}
         */
        public DebeziumSelectedCellDeserializationSchema build() {
            Preconditions.checkState(
                    imageType != null, "An image type is required: set imageType(...).");
            Preconditions.checkState(
                    rowKeyField != null, "A row-key field is required: set rowKeyField(...).");
            Preconditions.checkState(family != null, "A family is required: set family(...).");
            Preconditions.checkState(
                    qualifier != null, "A qualifier is required: set qualifier(...).");
            Preconditions.checkState(
                    sourceClusterId != null,
                    "A source cluster is required: set sourceClusterId(...).");
            Preconditions.checkState(
                    valueDeserializer != null,
                    "A value deserializer is required: set valueDeserializer(...).");
            return new DebeziumSelectedCellDeserializationSchema(this);
        }
    }
}
