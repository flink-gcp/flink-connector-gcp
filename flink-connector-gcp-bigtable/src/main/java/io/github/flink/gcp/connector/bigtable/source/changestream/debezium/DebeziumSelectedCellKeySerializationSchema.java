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
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Preconditions;

/**
 * Serializes the row-key field of a value produced by {@link
 * DebeziumSelectedCellDeserializationSchema}, as a message key. Create it with {@link
 * DebeziumSelectedCellDeserializationSchema#keySerializationSchema(SerializationSchema)}. A null
 * result from the wrapped Flink serializer fails serialization to prevent an unkeyed write.
 */
@PublicEvolving
public final class DebeziumSelectedCellKeySerializationSchema
        implements SerializationSchema<RowData> {

    private static final long serialVersionUID = 1L;

    private final int imageArity;
    private final RowData.FieldGetter getter;
    private final SerializationSchema<RowData> delegate;

    DebeziumSelectedCellKeySerializationSchema(
            RowType image, int keyIndex, SerializationSchema<RowData> delegate) {
        this.delegate = Preconditions.checkNotNull(delegate, "delegate must not be null");
        imageArity = image.getFieldCount();
        getter = RowData.createFieldGetter(image.getTypeAt(keyIndex), keyIndex);
    }

    @Override
    public void open(InitializationContext context) throws Exception {
        delegate.open(context);
    }

    @Override
    public byte[] serialize(RowData value) {
        // An update's after and a delete's key-only before both carry the row key.
        RowData image = value.getRow(value.isNullAt(1) ? 0 : 1, imageArity);
        byte[] bytes = delegate.serialize(GenericRowData.of(getter.getFieldOrNull(image)));
        if (bytes == null) {
            throw new IllegalStateException(
                    "Key serializer " + delegate.getClass().getName() + " returned null.");
        }
        return bytes;
    }
}
