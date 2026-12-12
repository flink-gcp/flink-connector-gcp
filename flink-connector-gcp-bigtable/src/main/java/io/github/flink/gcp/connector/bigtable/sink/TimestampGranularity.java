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

package io.github.flink.gcp.connector.bigtable.sink;

import org.apache.flink.annotation.Public;

/**
 * The cell-timestamp granularity a table the sink creates is given.
 *
 * <p>Bigtable fixes a table's granularity when the table is created and never changes it. A table
 * created without one gets {@link #MILLIS}. {@link #MICROS} is available only on an Enterprise Plus
 * instance, and a table created with it cannot back a continuous materialized view or a logical
 * view.
 *
 * <p>{@link #toString()} returns the spelling a SQL {@code WITH} clause is written in, as {@link
 * CreateDisposition} does.
 */
@Public
public enum TimestampGranularity {

    /** Cell timestamps are stored at millisecond granularity. */
    MILLIS("millis"),

    /** Cell timestamps are stored at microsecond granularity. */
    MICROS("micros");

    private final String value;

    TimestampGranularity(String value) {
        this.value = value;
    }

    @Override
    public String toString() {
        return value;
    }
}
