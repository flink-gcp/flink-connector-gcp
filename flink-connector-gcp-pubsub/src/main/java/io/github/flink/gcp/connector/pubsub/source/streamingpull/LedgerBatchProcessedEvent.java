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

/**
 * Tells the enumerator that a reader has added a {@link LedgerBatchEvent}'s chunks to its ledger
 * (#2507).
 *
 * <p>A reader sends one for every batch it handles, including a batch whose chunks it could not
 * read, because the enumerator sends that reader nothing more of the transfer until it arrives.
 */
@Internal
public final class LedgerBatchProcessedEvent implements SourceEvent {

    private static final long serialVersionUID = 1L;

    private final long transferId;

    /**
     * Creates the event.
     *
     * @param transferId the transfer id of the batch the reader handled
     */
    public LedgerBatchProcessedEvent(long transferId) {
        this.transferId = transferId;
    }

    /** Returns the transfer id of the batch the reader handled. */
    public long transferId() {
        return transferId;
    }

    @Override
    public String toString() {
        return "LedgerBatchProcessedEvent{transfer " + transferId + "}";
    }
}
