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

package io.github.flink.gcp.connector.spanner.table.sink;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.FlinkRuntimeException;

import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.Options.UpdateOption;
import io.github.flink.gcp.connector.spanner.SpannerTableName;
import io.github.flink.gcp.connector.spanner.sink.SpannerWriterOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * Deletes rows of a table with one partitioned DML statement, for {@code TRUNCATE TABLE} and for a
 * {@code DELETE} whose condition Spanner can evaluate.
 *
 * <p>Flink runs it in the process that submits the statement, not in a job. Spanner divides the
 * statement into transactions of its own, so a commit's mutation limit does not bound the table,
 * and applies it atomically to each partition only: a failure can leave part of the rows deleted,
 * and running the statement again deletes the rest.
 */
@Internal
final class SpannerPartitionedDelete {

    private static final Logger LOG = LoggerFactory.getLogger(SpannerPartitionedDelete.class);

    private SpannerPartitionedDelete() {}

    /** Runs the statement and waits for it. */
    static void execute(
            SpannerStatementClient client,
            SpannerDeleteCondition condition,
            SpannerWriterOptions writerOptions) {
        String table = client.table().sqlName();
        try {
            long rows =
                    client.call(
                            database ->
                                    execute(database, client.table(), condition, writerOptions));
            LOG.info(
                    "Deleted at least {} rows of the Spanner table {} with partitioned DML.",
                    rows,
                    table);
        } catch (Exception e) {
            throw new FlinkRuntimeException(
                    "Failed to delete rows of the Spanner table "
                            + table
                            + " with partitioned DML. Rows that were already deleted stay deleted;"
                            + " run the statement again, once the cause is fixed, to delete the"
                            + " rest.",
                    e);
        }
    }

    @VisibleForTesting
    static long execute(
            DatabaseClient client,
            SpannerTableName table,
            SpannerDeleteCondition condition,
            SpannerWriterOptions writerOptions) {
        return client.executePartitionedUpdate(
                condition.deleteFrom(table), updateOptions(writerOptions));
    }

    /**
     * Maps the writer options that describe how a write is made, as the writer maps them for a
     * batch write. The batching, timeout and recovery options describe that writer's own requests
     * and have no counterpart here. The client sends the tag as the statement's request tag.
     */
    private static UpdateOption[] updateOptions(SpannerWriterOptions options) {
        List<UpdateOption> updateOptions = new ArrayList<>(3);
        if (options.getRpcPriority() != null) {
            updateOptions.add(Options.priority(options.getRpcPriority().toSpanner()));
        }
        if (options.isExcludeTxnFromChangeStreams()) {
            updateOptions.add(Options.excludeTxnFromChangeStreams());
        }
        if (options.getTransactionTag() != null) {
            updateOptions.add(Options.tag(options.getTransactionTag()));
        }
        return updateOptions.toArray(new UpdateOption[0]);
    }
}
