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

package io.github.flink.gcp.connector.bigtable.source.readrows.reader;

import org.apache.flink.annotation.Internal;

import com.google.api.gax.core.CredentialsProvider;
import com.google.cloud.bigtable.data.v2.models.Filters;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;
import io.opentelemetry.api.OpenTelemetry;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;

/**
 * Opens a {@code ReadRows} call over one row-key range.
 *
 * <p>The seam the split reader reads through, so that resuming, cancelling and reopening can be
 * tested against a stream that honours an exclusive range start — which the emulator does but a
 * unit test should not need a container to find out.
 *
 * <p>{@link Serializable} because the source configuration this travels in goes into the job graph.
 * An implementation creates its client on first use rather than in its constructor, so that
 * building a job needs no credentials. It carries no service-account key-file path either: the
 * reader that owns it loads one provider and hands it over through {@link
 * #useCredentials(CredentialsProvider)}.
 *
 * <p>The range and the filter are arguments rather than fields because a reader opens a different
 * range for every split it is handed and for every reopen after a wake-up, while the target and the
 * filter stay the same for the job's life. Passing both keeps the query the connector asks for
 * visible at the call site.
 */
@Internal
public interface RowStreamOpener extends Serializable, AutoCloseable {

    /**
     * Opens a read over one range.
     *
     * @param target the table, authorized view or materialized view to read
     * @param range the row-key range to read, which the caller guarantees is not empty
     * @param filter the server-side filter to apply, or {@code null} for none
     * @return the open stream
     * @throws IOException if the call cannot be started
     */
    RowStream open(
            BigtableReadTarget target, ByteStringRange range, @Nullable Filters.Filter filter)
            throws IOException;

    /**
     * Receives the provider the owning reader loaded, before the first {@link #open}.
     *
     * <p>Declared here rather than on the implementation so that the reader needs no cast, and
     * abstract rather than defaulted because an implementation that quietly skipped it would read
     * as the process's application default credentials instead of the configured service account —
     * a misconfiguration nothing would report. The owner does not call this method after closing
     * the opener.
     *
     * @param credentials the provider to build clients with, or {@code null} to leave the client's
     *     application default credentials in place
     */
    void useCredentials(@Nullable CredentialsProvider credentials);

    /**
     * Receives the client metrics the owning reader registered, before the first {@link #open}, or
     * {@code null} when nothing is exported to Flink.
     *
     * <p>Defaulted, unlike {@link #useCredentials(CredentialsProvider)}: an implementation that
     * builds no Bigtable client has nothing to record, and one that skipped it would leave its
     * series at zero rather than reach Bigtable as anyone else. The owner keeps the client metrics;
     * an implementation records into them and does not close them.
     *
     * @param clientMetrics the client metrics to record into, or {@code null}
     */
    default void useClientMetrics(@Nullable ClientMetrics clientMetrics) {}

    /**
     * Receives the OpenTelemetry instance the owning reader resolved, before the first {@link
     * #open}, or {@code null} when tracing is off.
     *
     * <p>Defaulted for the reason {@link #useClientMetrics(ClientMetrics)} is: an implementation
     * that builds no Bigtable client has no call to trace.
     *
     * @param openTelemetry the instance to record spans into, or {@code null}
     */
    default void useOpenTelemetry(@Nullable OpenTelemetry openTelemetry) {}

    @Override
    void close() throws IOException;
}
