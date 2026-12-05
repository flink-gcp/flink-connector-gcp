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

package io.github.flink.gcp.connector.bigquery.source;

import org.apache.flink.annotation.Public;

/**
 * The priority the source's query job runs at, set by {@link
 * BigQuerySourceBuilder#queryPriority(QueryPriority)}.
 *
 * <p>The priority affects when BigQuery starts the job. Once a job is running, BigQuery runs it the
 * same way at either priority, and a query that reads the current version of its tables reads them
 * as they are when it starts.
 */
@Public
public enum QueryPriority {

    /** The default, and what BigQuery itself applies to a job that states no priority. */
    INTERACTIVE("interactive"),

    /**
     * Runs the query as a batch query, which may wait in BigQuery's query queue longer than an
     * {@link #INTERACTIVE} one: BigQuery caps how many batch queries a project or reservation runs
     * at once, and once that cap is reached it starts interactive queries before queued batch ones.
     *
     * <p>The wait is bounded by BigQuery rather than by this connector: BigQuery times out a batch
     * query that has not started within the project's batch queue timeout, 24 hours unless the
     * project sets another.
     */
    BATCH("batch");

    private final String value;

    QueryPriority(String value) {
        this.value = value;
    }

    /**
     * Returns the lower-case spelling this constant takes in a {@code scan.query-priority} DDL
     * option, for example {@code batch}.
     *
     * <p>Flink resolves an enum-valued {@code ConfigOption} by matching this string
     * case-insensitively, so the DDL vocabulary is defined here rather than by a table-local copy.
     * Use {@link #name()} where a message means the Java constant.
     */
    @Override
    public String toString() {
        return value;
    }
}
