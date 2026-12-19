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

package io.github.flink.gcp.connector.spanner.source.changestream.debezium;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Preconditions;

/**
 * Serializes just the primary key from a value produced by {@link DebeziumEnvelopeFunction}. Create
 * it with {@link DebeziumEnvelopeFunction#keySerializationSchema(SerializationSchema)}. A null
 * result from the wrapped Flink serializer fails serialization to prevent an unkeyed write.
 */
@PublicEvolving
public final class DebeziumEnvelopeKeySerializationSchema implements SerializationSchema<RowData> {
    private static final long serialVersionUID = 1L;

    private final int imageArity;
    private final RowData.FieldGetter[] getters;
    private final SerializationSchema<RowData> delegate;

    DebeziumEnvelopeKeySerializationSchema(
            RowType image, RowType key, SerializationSchema<RowData> delegate) {
        this.delegate = Preconditions.checkNotNull(delegate, "delegate");
        imageArity = image.getFieldCount();
        getters = new RowData.FieldGetter[key.getFieldCount()];
        for (int i = 0; i < getters.length; i++) {
            getters[i] =
                    RowData.createFieldGetter(
                            key.getTypeAt(i), image.getFieldIndex(key.getFieldNames().get(i)));
        }
    }

    @Override
    public void open(InitializationContext context) throws Exception {
        delegate.open(context);
    }

    @Override
    public byte[] serialize(RowData value) {
        RowData image = value.getRow(value.isNullAt(1) ? 0 : 1, imageArity);
        GenericRowData key = new GenericRowData(getters.length);
        for (int i = 0; i < getters.length; i++) {
            key.setField(i, getters[i].getFieldOrNull(image));
        }
        byte[] bytes = delegate.serialize(key);
        if (bytes == null) {
            throw new IllegalStateException(
                    "Key serializer " + delegate.getClass().getName() + " returned null.");
        }
        return bytes;
    }
}
