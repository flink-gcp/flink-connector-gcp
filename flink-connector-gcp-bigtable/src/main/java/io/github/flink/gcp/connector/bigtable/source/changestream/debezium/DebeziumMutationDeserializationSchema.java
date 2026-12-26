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
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import io.github.flink.gcp.connector.bigtable.source.BigtableChangeStreamSourceBuilder;
import io.github.flink.gcp.connector.bigtable.source.changestream.BigtableChangeStreamMutation;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamDeserializationSchema;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableChangeStreamSourceDescription;
import io.github.flink.gcp.connector.bigtable.table.source.DebeziumRowDataDeserializationSchema;

import java.io.IOException;

/**
 * Emits one Debezium-compatible create record per Bigtable mutation.
 *
 * <p>Every mutation, a garbage-collection one included, becomes a record whose {@code op} is {@code
 * c}, whose {@code before} is null and whose {@code after} is the generic mutation envelope: the
 * row key and the ordered entries the Table API's {@code envelope} mode emits. The value row is
 * {@link #getValueType()}; its {@code source} row carries the commit time in {@code ts_ms}, {@code
 * ts_us} and {@code ts_ns}, while the outer timestamps record processing time and can change on
 * replay. Its {@code selected_cell_family} and {@code selected_cell_qualifier} fields belong to the
 * selected-cell output and are null here.
 *
 * <p>The source's family and qualifier filters apply before this schema, so {@code entries} then
 * holds only the entries they retain. A mutation whose entries are all filtered out is still
 * emitted, with empty {@code entries}, unless the source sets {@link
 * BigtableChangeStreamSourceBuilder#skipMessagesWithoutChange(boolean)} to {@code true}.
 *
 * <p>The output has no message key on purpose. Two mutations of one row are distinct log records,
 * and a key derived from the row key would let a compacted topic or an upsert sink discard the
 * earlier one.
 *
 * <p>The {@code source} row reports the table and application profile the source reads, which
 * {@link BigtableChangeStreamSourceBuilder#build()} passes to {@link
 * #forSource(BigtableChangeStreamSourceDescription)}. A deserializer that wraps this schema must
 * forward that call; a schema that never receives it fails when it is opened.
 */
@PublicEvolving
public final class DebeziumMutationDeserializationSchema
        implements BigtableChangeStreamDeserializationSchema<RowData> {

    private static final long serialVersionUID = 1L;

    private final DebeziumRowDataDeserializationSchema delegate;

    /** Creates a schema that reports the table and profile of the source it is built into. */
    public DebeziumMutationDeserializationSchema() {
        this(DebeziumRowDataDeserializationSchema.envelopeDataStream());
    }

    private DebeziumMutationDeserializationSchema(DebeziumRowDataDeserializationSchema delegate) {
        this.delegate = delegate;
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
     * Returns a copy whose {@code source} row reports the described table and application profile.
     *
     * @param source what the source reads
     * @return the copy
     */
    @Override
    public DebeziumMutationDeserializationSchema forSource(
            BigtableChangeStreamSourceDescription source) {
        return new DebeziumMutationDeserializationSchema(
                delegate.bindSource(source.getTable(), source.getAppProfileId()));
    }

    /**
     * Opens the schema.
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
                    "DebeziumMutationDeserializationSchema reports no table or application"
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
}
