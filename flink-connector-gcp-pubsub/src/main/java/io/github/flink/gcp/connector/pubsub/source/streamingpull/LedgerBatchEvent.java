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

package io.github.flink.gcp.connector.pubsub.source.streamingpull;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.source.SourceEvent;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Carries restore-deduplication ledger chunks from the enumerator to one reader (#2507).
 *
 * <p>The enumerator forwards a reader its ledger as a sequence of these events, sending the next
 * one only after the reader has answered the previous one with a {@link LedgerBatchProcessedEvent}
 * for the same transfer. Several chunks share one event, up to a byte bound, so that small chunks
 * cost one RPC between them rather than one each.
 */
@Internal
public final class LedgerBatchEvent implements SourceEvent {

    private static final long serialVersionUID = 1L;

    private final long transferId;
    private final ArrayList<SubscriptionSplit> chunks;

    /**
     * Creates the event.
     *
     * @param transferId identifies the transfer this batch belongs to, which the reader echoes back
     * @param chunks the ledger chunks, at least one
     */
    public LedgerBatchEvent(long transferId, List<SubscriptionSplit> chunks) {
        if (chunks.isEmpty()) {
            throw new IllegalArgumentException("A ledger batch carries at least one chunk.");
        }
        for (SubscriptionSplit chunk : chunks) {
            if (!chunk.isLedgerChunk()) {
                throw new IllegalArgumentException(chunk + " is not a ledger chunk.");
            }
        }
        this.transferId = transferId;
        // A concrete serializable list, whatever the caller passed.
        this.chunks = new ArrayList<>(chunks);
    }

    /** Returns the id of the transfer this batch belongs to. */
    public long transferId() {
        return transferId;
    }

    /** Returns the ledger chunks. */
    public List<SubscriptionSplit> chunks() {
        return Collections.unmodifiableList(chunks);
    }

    @Override
    public String toString() {
        return "LedgerBatchEvent{transfer " + transferId + ", " + chunks.size() + " chunk(s)}";
    }
}
