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

package io.github.flink.gcp.connector.bigtable.table.source;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;
import org.apache.flink.util.Preconditions;

import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.bigtable.table.SelectedCellGarbageCollection;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Turns a mutation into Debezium-compatible value rows of a {@link DebeziumRowLayout}.
 *
 * <p>The envelope input emits a create record for every mutation. The selected-cell input reads the
 * selected-cell producer protocol: a replacement is an update with a key-only before image, a
 * delete is a delete with a key-only before image, and an unrelated mutation emits nothing.
 *
 * <p>The table source builds an instance over its declared row. The DataStream schemas build theirs
 * through {@link #envelopeDataStream()} and {@link #selectedCellDataStream}, which produce the
 * fixed value row of {@link #getValueType()} without a table or application profile; {@link
 * #bindSource} supplies them, and an unbound instance refuses to open.
 */
@Internal
public final class DebeziumRowDataDeserializationSchema
        implements BigtableChangeStreamDeserializationSchema<RowData> {

    private static final long serialVersionUID = 1L;

    private static final ChangeStreamReadableMetadata[] NO_METADATA =
            new ChangeStreamReadableMetadata[0];

    private final DebeziumRowLayout layout;
    private final BigtableChangeStreamMutationToRowDataConverter converter =
            new BigtableChangeStreamMutationToRowDataConverter();
    @Nullable private final SelectedCellMutationClassifier classifier;
    @Nullable private final SelectedCellDecoder decoder;
    private final RowData.FieldGetter[] payloadGetters;
    private final ChangeStreamReadableMetadata[] metadata;
    private final TypeInformation<RowData> producedType;
    private final Clock clock;

    DebeziumRowDataDeserializationSchema(
            DebeziumRowLayout layout,
            @Nullable SelectedCellMutationClassifier classifier,
            @Nullable SelectedCellDecoder decoder,
            ChangeStreamReadableMetadata[] metadata,
            TypeInformation<RowData> producedType) {
        this(layout, classifier, decoder, metadata, producedType, Clock.systemUTC());
    }

    @VisibleForTesting
    DebeziumRowDataDeserializationSchema(
            DebeziumRowLayout layout,
            @Nullable SelectedCellMutationClassifier classifier,
            @Nullable SelectedCellDecoder decoder,
            ChangeStreamReadableMetadata[] metadata,
            TypeInformation<RowData> producedType,
            Clock clock) {
        this.layout = Preconditions.checkNotNull(layout, "layout must not be null");
        Preconditions.checkArgument(
                (classifier == null) == (decoder == null),
                "classifier and decoder belong together");
        this.classifier = classifier;
        this.decoder = decoder;
        if (decoder == null) {
            this.payloadGetters = new RowData.FieldGetter[0];
        } else {
            RowType payload = layout.payloadType();
            this.payloadGetters = new RowData.FieldGetter[payload.getFieldCount()];
            for (int i = 0; i < payloadGetters.length; i++) {
                payloadGetters[i] = RowData.createFieldGetter(payload.getTypeAt(i), i);
            }
        }
        this.metadata = Preconditions.checkNotNull(metadata, "metadata must not be null").clone();
        this.producedType =
                Preconditions.checkNotNull(producedType, "producedType must not be null");
        this.clock = Preconditions.checkNotNull(clock, "clock must not be null");
    }

    /**
     * Builds the DataStream envelope output: one create record per mutation, over the fixed value
     * row of {@link #getValueType()}. The result reports no table or application profile until
     * {@link #bindSource} supplies them.
     *
     * @return the unbound deserializer
     */
    public static DebeziumRowDataDeserializationSchema envelopeDataStream() {
        DebeziumRowLayout layout = DebeziumRowLayout.envelopeDataStream();
        return layout.envelopeDeserializer(NO_METADATA, InternalTypeInfo.of(layout.getValueType()));
    }

    /**
     * Builds the DataStream selected-cell output over the fixed value row of {@link
     * #getValueType()}. The result reports no table or application profile until {@link
     * #bindSource} supplies them.
     *
     * @param image the image as configured; every field but the row-key field is made nullable
     * @param rowKeyField the image field that receives the row key
     * @param valueDeserializer decodes the selected cell into {@link #getPayloadType()}
     * @param family the family holding the selected cell
     * @param qualifier the selected cell's qualifier
     * @param sourceClusterId the only cluster whose user writes are accepted
     * @param garbageCollection what a garbage collection of the selected cell emits
     * @param trailingBytes what the row-key decode does with bytes past the declared layout
     * @return the unbound deserializer
     * @throws IllegalArgumentException naming the builder setters when the image does not declare
     *     the row-key field, declares nothing else, or declares a row-key field the row key cannot
     *     be decoded into
     */
    public static DebeziumRowDataDeserializationSchema selectedCellDataStream(
            RowType image,
            String rowKeyField,
            DeserializationSchema<RowData> valueDeserializer,
            String family,
            ByteString qualifier,
            String sourceClusterId,
            SelectedCellGarbageCollection garbageCollection,
            TrailingBytes trailingBytes) {
        DebeziumRowLayout layout = DebeziumRowLayout.selectedCellDataStream(image, rowKeyField);
        return layout.selectedCellDeserializer(
                valueDeserializer,
                family,
                qualifier,
                sourceClusterId,
                garbageCollection,
                trailingBytes,
                NO_METADATA,
                InternalTypeInfo.of(layout.getValueType()));
    }

    /**
     * Returns the row type a DataStream selected-cell value deserializer must produce for an image:
     * the image fields other than the row-key field, in image order, each nullable.
     *
     * @param image the image as configured
     * @param rowKeyField the image field that receives the row key
     * @return the payload row type
     * @throws IllegalArgumentException naming the builder setters when the image does not declare
     *     the row-key field
     */
    public static RowType selectedCellPayloadType(RowType image, String rowKeyField) {
        RowType nullable = DebeziumRowLayout.selectedCellImage(image, rowKeyField);
        List<RowType.RowField> payload = new ArrayList<>(nullable.getFields());
        payload.remove(nullable.getFieldIndex(rowKeyField));
        return new RowType(payload);
    }

    /**
     * Returns the value row this deserializer fills, without metadata columns.
     *
     * @return the value row type
     */
    public RowType getValueType() {
        return layout.getValueType();
    }

    /**
     * Returns the image type of {@code before} and {@code after}.
     *
     * @return the image row type
     */
    public RowType getImageType() {
        return layout.getImageType();
    }

    /**
     * Returns the image fields the value deserializer decodes, in image order: every field but the
     * row-key field.
     *
     * @return the payload row type
     * @throws IllegalStateException for the envelope input, which decodes no payload
     */
    public RowType getPayloadType() {
        return layout.payloadType();
    }

    /**
     * Returns a copy that reports the given table and application profile in its {@code source}
     * row.
     *
     * @param table the table the source reads
     * @param appProfileId the application profile the source reads through
     * @return the bound copy
     */
    public DebeziumRowDataDeserializationSchema bindSource(
            TableDestination table, String appProfileId) {
        return new DebeziumRowDataDeserializationSchema(
                layout.bindSource(table, appProfileId),
                classifier,
                decoder,
                metadata,
                producedType,
                clock);
    }

    /**
     * Returns whether the table and application profile the {@code source} row reports are bound.
     *
     * @return whether {@link #bindSource} supplied them, or the table source built this instance
     */
    public boolean isSourceBound() {
        return layout.isSourceBound();
    }

    @Override
    public void open(DeserializationSchema.InitializationContext context) throws Exception {
        Preconditions.checkState(
                layout.isSourceBound(),
                "The Debezium deserializer reports no table or application profile.");
        if (decoder != null) {
            decoder.open(context);
        }
    }

    @Override
    public void deserialize(BigtableChangeStreamMutation mutation, Collector<RowData> out)
            throws IOException {
        if (classifier == null) {
            out.collect(
                    ChangeStreamReadableMetadata.appendTo(
                            layout.project(
                                    mutation,
                                    clock.instant(),
                                    DebeziumRowLayout.OP_CREATE,
                                    null,
                                    converter.convert(mutation),
                                    null,
                                    null),
                            metadata,
                            mutation));
            return;
        }
        SelectedCellMutationClassifier.Result result = classifier.classify(mutation);
        if (result.getKind() == SelectedCellMutationClassifier.Kind.UNRELATED) {
            return;
        }
        Object key = decoder.decodeKey(mutation.getRowKey());
        int keyIndex = layout.getKeyIndex();
        GenericRowData before = new GenericRowData(layout.imageArity());
        before.setField(keyIndex, key);
        GenericRowData after = null;
        StringData op = DebeziumRowLayout.OP_DELETE;
        if (result.getKind() == SelectedCellMutationClassifier.Kind.UPSERT) {
            RowData payload =
                    decoder.decodePayload(
                            Preconditions.checkNotNull(
                                    result.getValue(),
                                    "an upsert must carry a selected-cell value"));
            after = new GenericRowData(layout.imageArity());
            after.setField(keyIndex, key);
            for (int i = 0; i < payloadGetters.length; i++) {
                after.setField(i < keyIndex ? i : i + 1, payloadGetters[i].getFieldOrNull(payload));
            }
            op = DebeziumRowLayout.OP_UPDATE;
        }
        Instant processingTime = clock.instant();
        out.collect(
                ChangeStreamReadableMetadata.appendTo(
                        layout.project(
                                mutation, processingTime, op, before, after, key, classifier),
                        metadata,
                        mutation));
    }

    @Override
    public TypeInformation<RowData> getProducedType() {
        return producedType;
    }
}
