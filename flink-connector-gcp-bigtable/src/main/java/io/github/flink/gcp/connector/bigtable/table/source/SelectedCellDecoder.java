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
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Preconditions;

import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.source.SynchronousDeserializationCollector;
import io.github.flink.gcp.connector.bigtable.RowRanges;
import io.github.flink.gcp.connector.bigtable.table.CellValueCodec;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;

import java.io.IOException;
import java.io.Serializable;

/**
 * Decodes what a selected-cell mutation carries: the row key into its declared field through the
 * cell codec, and the selected cell's value through the value format.
 *
 * <p>Both the keyed selected-cell changelog and its Debezium-compatible output read a mutation this
 * way, so the two cannot disagree about a key or a payload.
 */
@Internal
final class SelectedCellDecoder implements Serializable {

    private static final long serialVersionUID = 1L;

    private final DeserializationSchema<RowData> payloadDeserializer;
    private final CellValueCodec.FieldDecoder keyDecoder;
    private final String keyDescription;
    private final String trailingBytesSetting;
    private final int payloadFieldCount;
    private final String payloadTypeHint;

    /**
     * @param keyDescription how a key-decode failure names the field the row key decodes into, such
     *     as {@code "primary-key column"}
     * @param trailingBytesSetting how a key-decode failure names the setting that chose {@code
     *     trailingBytes}, such as {@code "'decode.trailing-bytes' = 'reject'"}
     * @param payloadFieldCount the number of fields the payload type declares
     * @param payloadTypeHint the sentence a payload of another arity ends with, saying where the
     *     payload type comes from
     */
    SelectedCellDecoder(
            DeserializationSchema<RowData> payloadDeserializer,
            LogicalType keyType,
            TrailingBytes trailingBytes,
            String keyDescription,
            String trailingBytesSetting,
            int payloadFieldCount,
            String payloadTypeHint) {
        this.payloadDeserializer =
                Preconditions.checkNotNull(
                        payloadDeserializer, "payloadDeserializer must not be null");
        this.keyDecoder = CellValueCodec.decoder(keyType, trailingBytes);
        this.keyDescription = keyDescription;
        this.trailingBytesSetting = trailingBytesSetting;
        this.payloadFieldCount = payloadFieldCount;
        this.payloadTypeHint = payloadTypeHint;
    }

    void open(DeserializationSchema.InitializationContext context) throws Exception {
        payloadDeserializer.open(context);
    }

    /** Decodes the mutation's row key into the key field's internal value. */
    Object decodeKey(ByteString rowKey) throws IOException {
        byte[] key = rowKey.toByteArray();
        try {
            return keyDecoder.decode(key);
        } catch (RuntimeException e) {
            // The guard RowToRowDataConverter's row-key decode carries, for the same reason: a row
            // key is as externally written as a cell, and a fixed-width decoder reading a shorter
            // key otherwise throws a bare ArrayIndexOutOfBoundsException naming nothing. The key is
            // escaped rather than decoded as UTF-8, since the question the message asks is whether
            // the row was written under a different encoding.
            throw new IOException(
                    String.format(
                            "The row key of the row '%s' holds %d byte(s), which the declared"
                                    + " %s type cannot decode under %s. Was the row written under"
                                    + " a different encoding?",
                            RowRanges.format(rowKey),
                            key.length,
                            keyDescription,
                            trailingBytesSetting),
                    e);
        }
    }

    /** Decodes the selected cell's value into exactly one insert row of the payload fields. */
    RowData decodePayload(ByteString value) throws IOException {
        RowData[] payload = new RowData[1];
        long emittedCount =
                SynchronousDeserializationCollector.<RowData, IOException>deserialize(
                        row -> payload[0] = row,
                        collector ->
                                payloadDeserializer.deserialize(value.toByteArray(), collector));
        if (emittedCount != 1) {
            throw new IOException(
                    "The selected-cell value format must emit exactly one non-null row, but"
                            + " emitted "
                            + emittedCount
                            + " rows.");
        }
        if (payload[0].getRowKind() != RowKind.INSERT) {
            throw new IOException(
                    "The selected-cell value format declared an insert-only changelog but"
                            + " emitted row kind "
                            + payload[0].getRowKind()
                            + ".");
        }
        // A deserializer whose type information declares no row is not checked when the schema
        // is built, and a row of another arity would otherwise shift or drop fields silently.
        if (payload[0].getArity() != payloadFieldCount) {
            throw new IOException(
                    String.format(
                            "The selected-cell value format emitted a row of %d field(s), but the"
                                    + " payload type declares %d. %s",
                            payload[0].getArity(), payloadFieldCount, payloadTypeHint));
        }
        return payload[0];
    }
}
