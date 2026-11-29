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

package io.github.flink.gcp.connector.spanner.source.changestream;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.util.Preconditions;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Names the unfinished splits a reader restored from its checkpointed state, sent once from {@code
 * start()}.
 *
 * <p>Flink restores those splits into the reader rather than returning them to the coordinator, so
 * after a region failover, which keeps the coordinator, this is how the coordinator learns that a
 * partition whose finish it has not yet seen covered by a completed checkpoint is being read again.
 * A reader sends it before the task reports {@code RUNNING}, so it precedes every checkpoint of
 * that attempt and cannot fall between a coordinator snapshot and a barrier.
 *
 * <p>It precedes the coordinator's initialization event too, so each split carries the generation
 * of its ledger, and the coordinator ignores a split of another generation: the reader drops it.
 */
@Internal
public final class PartitionsRestoredEvent implements SourceEvent {

    private static final long serialVersionUID = 1L;

    private final List<RestoredSplit> splits;

    public PartitionsRestoredEvent(List<RestoredSplit> splits) {
        Preconditions.checkNotNull(splits, "splits must not be null");
        List<RestoredSplit> copy = new ArrayList<>(splits);
        Preconditions.checkArgument(!copy.contains(null), "splits must not contain null");
        this.splits = Collections.unmodifiableList(copy);
    }

    public List<RestoredSplit> getSplits() {
        return splits;
    }

    @Override
    public String toString() {
        return "PartitionsRestoredEvent{splits=" + splits.size() + '}';
    }

    /** One restored split's id and the generation of its ledger. */
    @Internal
    public static final class RestoredSplit implements Serializable {

        private static final long serialVersionUID = 1L;

        private final String splitId;
        private final long ledgerGeneration;

        public RestoredSplit(String splitId, long ledgerGeneration) {
            this.splitId = Preconditions.checkNotNull(splitId, "splitId must not be null");
            this.ledgerGeneration = ledgerGeneration;
        }

        public static RestoredSplit of(ChangeStreamPartitionSplit split) {
            return new RestoredSplit(split.splitId(), split.getLedgerGeneration());
        }

        public String getSplitId() {
            return splitId;
        }

        public long getLedgerGeneration() {
            return ledgerGeneration;
        }
    }
}
