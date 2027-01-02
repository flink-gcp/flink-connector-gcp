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

package io.github.flink.gcp.connector.bigtable.source;

import org.apache.flink.annotation.Public;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.util.Preconditions;

import com.google.cloud.bigtable.data.v2.models.Filters;
import com.google.cloud.bigtable.data.v2.models.Query;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigtable.BigtableDataClients;
import io.github.flink.gcp.connector.bigtable.BigtableEndpoints;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;
import io.github.flink.gcp.connector.bigtable.BigtableTargets;
import io.github.flink.gcp.connector.bigtable.BigtableTracing;
import io.github.flink.gcp.connector.bigtable.RowRanges;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.readrows.BigtableScanEnumeratorState;
import io.github.flink.gcp.connector.bigtable.source.readrows.BigtableScanSource;
import io.github.flink.gcp.connector.bigtable.source.readrows.RowRangeSplit;
import io.github.flink.gcp.connector.bigtable.source.readrows.enumerator.DefaultRowKeySamplerFactory;
import io.github.flink.gcp.connector.bigtable.source.readrows.enumerator.RowKeySamplerFactory;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.DataClientRowStreamOpener;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.RowStreamOpener;
import io.github.flink.gcp.connector.bigtable.source.serializer.BigtableRowDeserializationSchema;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Builds a {@link BigtableSource}.
 *
 * <p>Every range this builder is given is copied on the way in and validated at {@link #build()},
 * so a configuration mistake fails where the job is assembled rather than on a TaskManager once
 * rows begin to flow.
 *
 * @param <T> the record type produced
 */
@Public
public class BigtableSourceBuilder<T> {

    /** The default maximum number of rows one fetch hands to Flink's element queue. */
    public static final int DEFAULT_MAX_ROWS_PER_FETCH = 1000;

    /** The default target maximum estimated bytes one fetch hands to Flink's element queue. */
    public static final long DEFAULT_MAX_BYTES_PER_FETCH = 8L * 1024 * 1024;

    private @Nullable TableDestination table;
    private @Nullable String authorizedViewId;
    private @Nullable BigtableReadTarget materializedView;
    private @Nullable BigtableRowDeserializationSchema<T> deserializer;
    private final List<ByteStringRange> ranges = new ArrayList<>();
    private @Nullable Filters.Filter filter;
    private @Nullable String appProfileId;
    private @Nullable String serviceAccountKeyFile;
    private @Nullable ServiceEndpoint endpoint;
    private @Nullable EmulatorEndpoint emulatorEndpoint;
    private @Nullable RowKeySamplerFactory samplerFactory;
    private @Nullable RowStreamOpener opener;
    private int maxRowsPerFetch = DEFAULT_MAX_ROWS_PER_FETCH;
    private long maxBytesPerFetch = DEFAULT_MAX_BYTES_PER_FETCH;
    @Nullable private OpenTelemetrySupplier openTelemetrySupplier;
    private boolean exportClientMetricsToFlink =
            BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK;
    private boolean exportClientMetricsToCloudMonitoring =
            BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_CLOUD_MONITORING;

    BigtableSourceBuilder() {}

    /**
     * Sets the table to read. Required, unless {@link #materializedView(String, String, String)} is
     * set instead.
     *
     * @param table the table
     * @return this builder
     */
    public BigtableSourceBuilder<T> table(TableDestination table) {
        this.table = Preconditions.checkNotNull(table, "table must not be null");
        return this;
    }

    /**
     * Reads the table through one of its authorized views. Optional; the table itself is read when
     * this is not set.
     *
     * <p>An authorized view exposes a subset of a table's rows, column families and qualifiers to
     * principals who need not be able to read the table. Every read this source makes then
     * addresses the view: the row-key sample the enumerator plans its splits from, and each split's
     * {@code ReadRows}. The credentials therefore need {@code
     * bigtable.authorizedViews.sampleRowKeys} and {@code bigtable.authorizedViews.readRows} on the
     * view, and nothing on the table. What the view excludes is not returned: the configured ranges
     * and the filter narrow what the view exposes, never widen it, and a filter naming a column
     * family the view excludes is refused with {@code PERMISSION_DENIED}.
     *
     * <p>The view belongs to the table set by {@link #table(TableDestination)}, which stays
     * required. It cannot be combined with {@link #materializedView(String, String, String)}.
     *
     * @param authorizedViewId the authorized view id, a bare id rather than a resource path
     * @return this builder
     * @throws IllegalArgumentException if the id is null or blank, has leading or trailing
     *     whitespace, contains {@code '/'}, or is exactly {@code .} or {@code ..}
     */
    public BigtableSourceBuilder<T> authorizedViewId(String authorizedViewId) {
        this.authorizedViewId = BigtableTargets.checkAuthorizedViewId(authorizedViewId);
        return this;
    }

    /**
     * Reads a continuous materialized view instead of a table. Either this or {@link
     * #table(TableDestination)} is required, never both.
     *
     * <p>A materialized view belongs to its instance rather than to a table, and Bigtable maintains
     * it from the query that defines it. It is read like a table: the enumerator samples its row
     * keys and plans splits from them, and each split's {@code ReadRows} reads a range of it. The
     * credentials therefore need {@code bigtable.materializedViews.sampleRowKeys} and {@code
     * bigtable.materializedViews.readRows} on the view.
     *
     * <p>The rows are the view's physical layout, which the deserializer decodes: the row key the
     * query's {@code _key} column holds, or otherwise a structured row key the source returns as
     * the raw bytes; one column family named {@code default}, whose qualifiers are the query's
     * column aliases, beside any source family the query selects whole, which keeps its own name
     * and its cells' bytes; and cell values in the view's encoding, such as an {@code INT64} as
     * eight big-endian bytes and a {@code TIMESTAMP} as eight big-endian bytes of microseconds
     * since the epoch. Each row also carries one {@code default} cell whose qualifier and value are
     * both empty, a marker Bigtable writes beside the columns, which a deserializer that iterates
     * the cells sees. A view Bigtable is still populating for the first time refuses the read with
     * {@code FAILED_PRECONDITION}, and a view is updated after its source table, so a scan reads
     * what the view held when each range was read, not a snapshot of the source.
     *
     * @param project the Google Cloud project id
     * @param instance the Bigtable instance id
     * @param materializedViewId the materialized view id
     * @return this builder
     * @throws IllegalArgumentException if a component is null or blank, has leading or trailing
     *     whitespace, contains {@code '/'}, or is exactly {@code .} or {@code ..}
     */
    public BigtableSourceBuilder<T> materializedView(
            String project, String instance, String materializedViewId) {
        this.materializedView =
                BigtableReadTarget.materializedView(project, instance, materializedViewId);
        return this;
    }

    /**
     * Sets the deserializer turning rows into records. Required.
     *
     * @param deserializer the deserializer
     * @return this builder
     */
    public BigtableSourceBuilder<T> deserializer(BigtableRowDeserializationSchema<T> deserializer) {
        this.deserializer =
                Preconditions.checkNotNull(deserializer, "deserializer must not be null");
        return this;
    }

    /**
     * Adds a row-key range to read. Repeatable; with no range set at all the whole table is read.
     *
     * <p>Overlapping ranges are merged at {@link #build()} rather than rejected — nested prefixes
     * are easy to configure by accident — but an <em>empty</em> range is rejected, because a range
     * that reads nothing under a successful job looks exactly like a job with nothing to read.
     *
     * @param range the range; copied, so later changes to it do not affect the source
     * @return this builder
     */
    public BigtableSourceBuilder<T> rowRange(ByteStringRange range) {
        Preconditions.checkNotNull(range, "range must not be null");
        ranges.add(RowRanges.copyOf(range));
        return this;
    }

    /**
     * Adds a row-key range to read, from an inclusive start to an exclusive end.
     *
     * @param startClosed the first row key to read
     * @param endOpen the first row key past the range
     * @return this builder
     */
    public BigtableSourceBuilder<T> rowRange(ByteString startClosed, ByteString endOpen) {
        checkBoundKey(startClosed, "startClosed");
        checkBoundKey(endOpen, "endOpen");
        return rowRange(ByteStringRange.unbounded().startClosed(startClosed).endOpen(endOpen));
    }

    /**
     * Adds a row-key range to read, from an inclusive start to an exclusive end, given as UTF-8
     * text.
     *
     * @param startClosed the first row key to read
     * @param endOpen the first row key past the range
     * @return this builder
     */
    public BigtableSourceBuilder<T> rowRange(String startClosed, String endOpen) {
        Preconditions.checkNotNull(startClosed, "startClosed must not be null");
        Preconditions.checkNotNull(endOpen, "endOpen must not be null");
        return rowRange(ByteString.copyFromUtf8(startClosed), ByteString.copyFromUtf8(endOpen));
    }

    /**
     * Rejects an empty bound key, which the client library would silently widen to unbounded.
     *
     * <p>Without this, {@code rowRange("", "")} — the shape a start/end pair takes when the
     * configuration it came from defaulted to the empty string — becomes a scan of the whole table,
     * and {@link RowRanges#isEmpty} cannot object because an unbounded side is never empty. The
     * whole table is what {@link #prefix(ByteString)} means by an empty argument; it is not what
     * these overloads mean.
     */
    private static void checkBoundKey(ByteString key, String name) {
        Preconditions.checkNotNull(key, name + " must not be null");
        Preconditions.checkArgument(
                !key.isEmpty(),
                "%s must not be empty: an empty row key is not a bound, and would widen the range"
                        + " to the whole table. Leave the range unset to read every row.",
                name);
    }

    /**
     * Adds every row whose key starts with a prefix. Repeatable, and sugar for the range that
     * prefix describes.
     *
     * <p>The conversion is the client library's, which handles the two cases a hand-rolled one gets
     * wrong: a prefix that is all {@code 0xFF} bytes has no successor and becomes a range running
     * to the end of the table, and a prefix ending in {@code 0xFF} bytes carries the increment into
     * an earlier byte. An empty prefix is the whole table.
     *
     * @param prefix the row-key prefix
     * @return this builder
     */
    public BigtableSourceBuilder<T> prefix(ByteString prefix) {
        Preconditions.checkNotNull(prefix, "prefix must not be null");
        return rowRange(ByteStringRange.prefix(prefix));
    }

    /**
     * Adds every row whose key starts with a prefix, given as UTF-8 text.
     *
     * @param prefix the row-key prefix
     * @return this builder
     */
    public BigtableSourceBuilder<T> prefix(String prefix) {
        Preconditions.checkNotNull(prefix, "prefix must not be null");
        return rowRange(ByteStringRange.prefix(prefix));
    }

    /**
     * Sets the server-side filter every read applies. Optional; last writer wins.
     *
     * <p>One filter, applied identically to every split, which is safe by construction: Bigtable's
     * filter language has no row-count limiter — its limit and offset filters count cells within a
     * row — so nothing expressible here can depend on how the key space was divided.
     *
     * <p>Per-cell shaping is all expressible through a filter: which families and qualifiers to
     * return, which timestamp window, how many versions of a cell. There are no separate knobs for
     * those, and a filter is also the cheapest thing a scan can carry, since what it excludes never
     * leaves the server.
     *
     * @param filter the filter, built through the client's {@code Filters} factory
     * @return this builder
     */
    public BigtableSourceBuilder<T> filter(Filters.Filter filter) {
        this.filter = Preconditions.checkNotNull(filter, "filter must not be null");
        return this;
    }

    /**
     * Sets the application profile every call routes through. Optional; the instance's default
     * profile is used when this is not set.
     *
     * <p>It is a source option rather than part of {@link TableDestination} because it chooses a
     * path to the data, not the data's address. A Data Boost profile is named here like any other.
     *
     * @param appProfileId the application profile id
     * @return this builder
     */
    public BigtableSourceBuilder<T> appProfileId(String appProfileId) {
        Preconditions.checkNotNull(appProfileId, "appProfileId must not be null");
        Preconditions.checkArgument(!appProfileId.isBlank(), "appProfileId must not be blank");
        this.appProfileId = appProfileId;
        return this;
    }

    /**
     * Authenticates the source with the service-account JSON key at the given path instead of
     * application-default credentials. The JobManager reads the file when its enumerator is created
     * or restored, whether or not that enumerator goes on to sample row keys, and each TaskManager
     * reads it when its reader is created, before any split is assigned to it. Every eligible
     * process must therefore see the same path. Optional; when unset the source uses
     * application-default credentials.
     *
     * <p>Service-account keys are long-lived secrets. Prefer an attached service account or
     * Workload Identity where the deployment supports one. This setting cannot be combined with
     * {@link #emulatorEndpoint(String)}, whose plaintext channel carries no credentials.
     *
     * @param serviceAccountKeyFile the service-account JSON key-file path
     * @return this builder
     */
    public BigtableSourceBuilder<T> serviceAccountKeyFile(String serviceAccountKeyFile) {
        String checked =
                Preconditions.checkNotNull(
                        serviceAccountKeyFile, "serviceAccountKeyFile must not be null");
        Preconditions.checkArgument(!checked.isBlank(), "serviceAccountKeyFile must not be blank");
        this.serviceAccountKeyFile = checked;
        return this;
    }

    /**
     * Sends the source's reads to the given Bigtable Data API endpoint instead of the default
     * {@code bigtable.googleapis.com}, over TLS with the source's credentials: a regional endpoint
     * such as {@code bigtable.us-central1.rep.googleapis.com}, or a Private Service Connect
     * endpoint. Optional. The row-key sampler and every reader follow it; the source opens no Admin
     * API client, so it takes no admin endpoint. A regional endpoint serves only an application
     * profile that routes to a cluster in its region.
     *
     * <p>The endpoint is written as {@code host}, {@code host:port}, {@code https://host} or {@code
     * https://host:port}, with an IPv6 address in brackets; a value without a port takes 443. This
     * setting cannot be combined with {@link #emulatorEndpoint(String)}.
     *
     * @param endpoint the endpoint
     * @return this builder
     * @throws IllegalArgumentException if the endpoint has none of those forms, uses another
     *     scheme, or its port is not in 1..65535
     */
    public BigtableSourceBuilder<T> endpoint(String endpoint) {
        this.endpoint = ServiceEndpoint.parse(endpoint, "endpoint");
        return this;
    }

    /**
     * Points the source at an emulator, over a plaintext channel with no credentials. Never
     * production. This setting cannot be combined with {@link #endpoint(String)}.
     *
     * @param emulatorEndpoint the emulator endpoint as {@code host:port}
     * @return this builder
     * @throws IllegalArgumentException if the endpoint is not {@code host:port} with a port in
     *     1..65535
     */
    public BigtableSourceBuilder<T> emulatorEndpoint(String emulatorEndpoint) {
        this.emulatorEndpoint = EmulatorEndpoint.parse(emulatorEndpoint, "emulatorEndpoint");
        return this;
    }

    /**
     * Exports the Bigtable client's own metrics through Flink's metric system, so that every
     * configured Flink metric reporter sees them. Optional; off by default.
     *
     * <p>Each reader registers them under its metric group as {@code rpcMethod.ReadRows.*}, and the
     * enumerator, which samples row keys to plan its splits, as {@code rpcMethod.SampleRowKeys.*}:
     * the client's operation and attempt counts and latencies, its retries, its connectivity
     * errors, and its server, first-response and application time. Latencies are reported as a
     * count and a millisecond sum; no percentile is reported.
     *
     * <p>This does not stop the client's built-in export of the same metrics to Cloud Monitoring;
     * {@link #exportClientMetricsToCloudMonitoring(boolean)} does.
     *
     * @param exportClientMetricsToFlink whether to export the client's metrics to Flink
     * @return this builder
     */
    public BigtableSourceBuilder<T> exportClientMetricsToFlink(boolean exportClientMetricsToFlink) {
        this.exportClientMetricsToFlink = exportClientMetricsToFlink;
        return this;
    }

    /**
     * Sets whether the readers' Bigtable clients keep exporting their built-in client-side metrics
     * to Cloud Monitoring. Optional; on by default.
     *
     * <p>The enumerator's row-key sampling client never exports, whatever this says: it is opened
     * for one call on the JobManager, where the export's own channel would run on gRPC's event-loop
     * group rather than the connector's (ADR-0208).
     *
     * <p>Off, the client creates no Cloud Monitoring exporter at all. Besides the export, that
     * removes the exporter's platform detection when a client closes: off Google Cloud, where
     * nothing answers on the metadata server's address, each close otherwise waits for that
     * connection attempt to time out. It is independent of {@link
     * #exportClientMetricsToFlink(boolean)}, which neither needs nor stops this export.
     *
     * @param exportClientMetricsToCloudMonitoring whether the client exports to Cloud Monitoring
     * @return this builder
     */
    public BigtableSourceBuilder<T> exportClientMetricsToCloudMonitoring(
            boolean exportClientMetricsToCloudMonitoring) {
        this.exportClientMetricsToCloudMonitoring = exportClientMetricsToCloudMonitoring;
        return this;
    }

    /**
     * Enables OpenTelemetry tracing of the readers' Bigtable data client calls, recording into the
     * global OpenTelemetry instance of each TaskManager; see {@link
     * #enableOpenTelemetryTracing(OpenTelemetrySupplier)}.
     *
     * @return this builder
     */
    public BigtableSourceBuilder<T> enableOpenTelemetryTracing() {
        return enableOpenTelemetryTracing(OpenTelemetrySupplier.global());
    }

    /**
     * Enables OpenTelemetry tracing of the readers' Bigtable data client calls, recording into the
     * instance the supplier returns. Optional; when unset the client records no spans.
     *
     * <p>The client records a span for each operation and one for each attempt of it, a retry
     * included, for every {@code ReadRows} stream a reader opens. Planning is not traced: the
     * enumerator samples row keys on the JobManager, where the instance the job configures for its
     * TaskManagers need not exist.
     *
     * <p>The names and attributes of the spans are the client library's, which can change them in
     * any release. A failure of the instance, such as an exception a {@code SpanProcessor} throws,
     * is logged and does not fail the client's calls.
     *
     * <p>Each reader calls the supplier once, on the TaskManager, and fails to start if the
     * instance it returns has a no-op tracer provider. The enumerator never calls it.
     *
     * @param openTelemetrySupplier supplies the instance the client records into
     * @return this builder
     */
    public BigtableSourceBuilder<T> enableOpenTelemetryTracing(
            OpenTelemetrySupplier openTelemetrySupplier) {
        this.openTelemetrySupplier =
                Preconditions.checkNotNull(
                        openTelemetrySupplier, "openTelemetrySupplier must not be null");
        return this;
    }

    /**
     * Replaces the factory the source mints the enumerator's sampler from. For tests that must not
     * reach a service.
     */
    @VisibleForTesting
    BigtableSourceBuilder<T> samplerFactory(RowKeySamplerFactory samplerFactory) {
        this.samplerFactory = samplerFactory;
        return this;
    }

    /** Replaces the opener the readers read through. For tests that must not reach a service. */
    @VisibleForTesting
    BigtableSourceBuilder<T> opener(RowStreamOpener opener) {
        this.opener = opener;
        return this;
    }

    /**
     * Sets the maximum number of input rows one fetch hands to Flink's element queue. Optional;
     * defaults to {@value #DEFAULT_MAX_ROWS_PER_FETCH}.
     *
     * <p>The fetch returns when either this row limit or {@link #maxBytesPerFetch(long)} is
     * reached. Lower values reduce the source reader's queued memory and the delay before a
     * checkpoint or cancellation can be observed, at the cost of more fetch hand-offs.
     *
     * @param maxRowsPerFetch the positive maximum number of rows per fetch
     * @return this builder
     */
    public BigtableSourceBuilder<T> maxRowsPerFetch(int maxRowsPerFetch) {
        Preconditions.checkArgument(
                maxRowsPerFetch > 0, "maxRowsPerFetch must be positive: %s", maxRowsPerFetch);
        this.maxRowsPerFetch = maxRowsPerFetch;
        return this;
    }

    /**
     * Sets the target maximum estimated bytes one fetch hands to Flink's element queue. Optional;
     * defaults to {@value #DEFAULT_MAX_BYTES_PER_FETCH} bytes.
     *
     * <p>The estimate covers the decoded row key, cell values, and cell metadata measured while the
     * SDK materialises each row. The next row is held for the following fetch when adding it would
     * exceed this target. One row larger than the target is still handed over alone so the source
     * can make progress.
     *
     * <p>The fetch returns when either this byte target or {@link #maxRowsPerFetch(int)} is
     * reached. Lower values reduce the source reader's queued memory, while higher values can
     * reduce fetch hand-offs for wide rows.
     *
     * @param maxBytesPerFetch the positive target maximum estimated bytes per fetch
     * @return this builder
     */
    public BigtableSourceBuilder<T> maxBytesPerFetch(long maxBytesPerFetch) {
        Preconditions.checkArgument(
                maxBytesPerFetch > 0, "maxBytesPerFetch must be positive: %s", maxBytesPerFetch);
        this.maxBytesPerFetch = maxBytesPerFetch;
        return this;
    }

    /**
     * Builds the source.
     *
     * @return the source
     * @throws IllegalStateException if a required option was not set, if a materialized view was
     *     set beside a table or an authorized view, or if OpenTelemetry tracing is enabled in the
     *     SQL connector jar, whose relocated OpenTelemetry API nothing outside the jar can supply
     * @throws IllegalArgumentException if a configured range is empty, or if the filter is larger
     *     than the service accepts
     */
    public Source<T, RowRangeSplit, BigtableScanEnumeratorState> build() {
        Preconditions.checkState(
                table == null || materializedView == null,
                "table(...) cannot be combined with materializedView(...): a materialized view"
                        + " belongs to its instance, not to a table. Remove one of the two"
                        + " settings.");
        Preconditions.checkState(
                materializedView == null || authorizedViewId == null,
                "authorizedViewId(...) cannot be combined with materializedView(...): an"
                        + " authorized view is a view of a table, and a materialized view is read"
                        + " directly.");
        Preconditions.checkState(
                table != null || materializedView != null,
                "A table is required: set table(...), or materializedView(...) to read a"
                        + " materialized view.");
        BigtableReadTarget target =
                materializedView != null
                        ? materializedView
                        : BigtableReadTarget.table(table, authorizedViewId);
        Preconditions.checkState(
                deserializer != null, "A deserializer is required: set deserializer(...).");
        Preconditions.checkState(
                serviceAccountKeyFile == null || emulatorEndpoint == null,
                "serviceAccountKeyFile(...) cannot be combined with emulatorEndpoint(...): an"
                        + " emulator uses a plaintext channel with no credentials. Remove one of"
                        + " the two settings.");
        ClientEndpoint dataEndpoint = BigtableEndpoints.dataOnly(endpoint, emulatorEndpoint);
        checkFilterFits(target);
        BigtableTracing.TRACING.checkAvailable(openTelemetrySupplier);
        return new BigtableScanSource<>(
                new BigtableSourceConfig<>(
                        target,
                        deserializer,
                        rangesToRead(),
                        filter,
                        appProfileId,
                        serviceAccountKeyFile,
                        samplerFactory != null
                                ? samplerFactory
                                : new DefaultRowKeySamplerFactory(appProfileId, dataEndpoint),
                        opener != null
                                ? opener
                                : new DataClientRowStreamOpener(
                                        appProfileId,
                                        dataEndpoint,
                                        exportClientMetricsToCloudMonitoring),
                        maxRowsPerFetch,
                        maxBytesPerFetch,
                        exportClientMetricsToFlink,
                        openTelemetrySupplier));
    }

    /**
     * Returns the ranges to read: what was configured, checked and merged, or the whole table.
     *
     * <p>Merging rather than rejecting overlaps matters more than it looks: two overlapping ranges
     * would otherwise be cut into splits held by two different subtasks, and the rows they share
     * would be emitted twice by a run that succeeded.
     */
    private List<ByteStringRange> rangesToRead() {
        if (ranges.isEmpty()) {
            return Collections.singletonList(ByteStringRange.unbounded());
        }
        for (ByteStringRange range : ranges) {
            Preconditions.checkArgument(
                    !RowRanges.isEmpty(range),
                    "The row range %s holds no row key, so it would read nothing.",
                    RowRanges.format(range));
        }
        return RowRanges.coalesce(ranges);
    }

    /**
     * Rejects a filter the service would refuse, where the job is assembled.
     *
     * <p>The check is made by building a throwaway query — <b>not dead code</b>, and not to be
     * simplified away: the client's own size precondition runs inside {@code Query#filter}, and
     * this is the only way to reach it through public API. A filter too large for the service is
     * otherwise discovered by a TaskManager, once per subtask, as a restart loop.
     */
    private void checkFilterFits(BigtableReadTarget target) {
        if (filter == null) {
            return;
        }
        Query.create(target.toTargetId()).filter(filter);
    }
}
