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
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;
import org.apache.flink.util.Preconditions;

import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.bigtable.table.SelectedCellTableSchema;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;

import java.io.IOException;

/** Decodes one selected cell into a keyed table upsert or key-only delete. */
@Internal
final class SelectedCellRowDataDeserializationSchema
        implements BigtableChangeStreamDeserializationSchema<RowData> {

    private static final long serialVersionUID = 1L;

    private final SelectedCellDecoder decoder;
    private final SelectedCellMutationClassifier classifier;
    private final int primaryKeyIndex;
    private final int physicalFieldCount;
    private final int[] payloadPhysicalIndexes;
    private final int commitTimestampIndex;
    private final int tieBreakerIndex;
    private final RowData.FieldGetter[] payloadGetters;
    private final ChangeStreamReadableMetadata[] metadata;
    private final TypeInformation<RowData> producedType;

    SelectedCellRowDataDeserializationSchema(
            DeserializationSchema<RowData> payloadDeserializer,
            SelectedCellMutationClassifier classifier,
            SelectedCellTableSchema schema,
            TrailingBytes trailingBytes,
            ChangeStreamReadableMetadata[] metadata,
            TypeInformation<RowData> producedType) {
        RowType payloadType = (RowType) schema.getPayloadDataType().getLogicalType();
        this.decoder =
                new SelectedCellDecoder(
                        payloadDeserializer,
                        schema.getPrimaryKeyType(),
                        trailingBytes,
                        "primary-key column",
                        "'decode.trailing-bytes' = '" + trailingBytes + "'",
                        payloadType.getFieldCount(),
                        "'value.format' must decode exactly those fields.");
        this.classifier = Preconditions.checkNotNull(classifier, "classifier must not be null");
        this.primaryKeyIndex = schema.getPrimaryKeyIndex();
        this.physicalFieldCount =
                ((RowType) schema.getPhysicalDataType().getLogicalType()).getFieldCount();
        this.payloadPhysicalIndexes = schema.getPayloadPhysicalIndexes();
        this.commitTimestampIndex = schema.getCommitTimestampIndex();
        this.tieBreakerIndex = schema.getTieBreakerIndex();
        this.payloadGetters = new RowData.FieldGetter[payloadType.getFieldCount()];
        for (int index = 0; index < payloadGetters.length; index++) {
            payloadGetters[index] = RowData.createFieldGetter(payloadType.getTypeAt(index), index);
        }
        this.metadata = Preconditions.checkNotNull(metadata, "metadata must not be null").clone();
        this.producedType =
                Preconditions.checkNotNull(producedType, "producedType must not be null");
    }

    @Override
    public void open(DeserializationSchema.InitializationContext context) throws Exception {
        decoder.open(context);
    }

    @Override
    public void deserialize(BigtableChangeStreamMutation mutation, Collector<RowData> out)
            throws IOException {
        SelectedCellMutationClassifier.Result result = classifier.classify(mutation);
        if (result.getKind() == SelectedCellMutationClassifier.Kind.UNRELATED) {
            return;
        }

        RowKind rowKind =
                result.getKind() == SelectedCellMutationClassifier.Kind.UPSERT
                        ? RowKind.UPDATE_AFTER
                        : RowKind.DELETE;
        GenericRowData physical = new GenericRowData(rowKind, physicalFieldCount);
        physical.setField(primaryKeyIndex, decoder.decodeKey(mutation.getRowKey()));
        if (result.getKind() == SelectedCellMutationClassifier.Kind.UPSERT) {
            RowData payload =
                    decoder.decodePayload(
                            Preconditions.checkNotNull(
                                    result.getValue(),
                                    "an upsert must carry a selected-cell value"));
            for (int payloadIndex = 0; payloadIndex < payloadGetters.length; payloadIndex++) {
                physical.setField(
                        payloadPhysicalIndexes[payloadIndex],
                        payloadGetters[payloadIndex].getFieldOrNull(payload));
            }
        }
        // Filled on a delete as on an upsert: these are the delete's own coordinates, which is
        // what lets a downstream sink order it against the change it deletes (#1960).
        // The metadata columns' own readers, so a column and the metadata of the same name
        // cannot drift apart.
        if (commitTimestampIndex >= 0) {
            physical.setField(
                    commitTimestampIndex,
                    ChangeStreamReadableMetadata.COMMIT_TIMESTAMP.read(mutation));
        }
        if (tieBreakerIndex >= 0) {
            physical.setField(
                    tieBreakerIndex, ChangeStreamReadableMetadata.TIE_BREAKER.read(mutation));
        }

        out.collect(ChangeStreamReadableMetadata.appendTo(physical, metadata, mutation));
    }

    @Override
    public TypeInformation<RowData> getProducedType() {
        return producedType;
    }
}
