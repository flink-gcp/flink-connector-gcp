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

package io.github.flink.gcp.connector.spanner.source.serializer;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.util.Collector;

import io.github.flink.gcp.connector.spanner.source.changestream.DataChangeRecord;

import java.io.IOException;
import java.io.Serializable;

/**
 * Turns one Spanner data-change record into zero or more user records.
 *
 * <p>The producing type is declared by {@link #getProducedType()}, so a job needs no {@code
 * returns(...)} call after the source.
 *
 * <p>Returning successfully without collecting skips the data-change record and increments {@code
 * recordsSkipped} once. Collected records must be non-null. The collector is valid only for the
 * synchronous duration of the call; an implementation must not retain it.
 *
 * @param <T> the record type produced
 */
@PublicEvolving
public interface SpannerChangeStreamDeserializationSchema<T>
        extends Serializable, ResultTypeQueryable<T> {

    /** Emits each raw record once, using the connector's field serializer for network and state. */
    static SpannerChangeStreamDeserializationSchema<DataChangeRecord> identity() {
        return new SpannerChangeStreamDeserializationSchema<DataChangeRecord>() {
            private static final long serialVersionUID = 1L;

            @Override
            public void deserialize(DataChangeRecord record, Collector<DataChangeRecord> out) {
                out.collect(record);
            }

            @Override
            public TypeInformation<DataChangeRecord> getProducedType() {
                return TypeInformation.of(DataChangeRecord.class);
            }
        };
    }

    /**
     * Prepares this deserializer, once per reader, before any change record reaches it.
     *
     * @param context the initialization context, which carries the metric group and the user code
     *     class loader
     * @throws Exception if initialization fails, which fails the job
     */
    default void open(DeserializationSchema.InitializationContext context) throws Exception {}

    /**
     * Deserializes one self-describing change record.
     *
     * @param record the record, including the column types active when Spanner captured it
     * @param out the collector for non-null output records; it is valid only for this synchronous
     *     call and must not be retained
     * @throws IOException if the change cannot be deserialized
     */
    void deserialize(DataChangeRecord record, Collector<T> out) throws IOException;

    @Override
    TypeInformation<T> getProducedType();
}
