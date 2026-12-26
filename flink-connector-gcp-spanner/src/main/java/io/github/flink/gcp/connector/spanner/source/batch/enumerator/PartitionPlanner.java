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

package io.github.flink.gcp.connector.spanner.source.batch.enumerator;

import org.apache.flink.annotation.Internal;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.spanner.PartitionOptions;
import com.google.cloud.spanner.TimestampBound;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.spanner.SpannerRpcPriority;
import io.github.flink.gcp.connector.spanner.source.SpannerReadOperation;
import io.opentelemetry.api.OpenTelemetry;

import javax.annotation.Nullable;

import java.io.IOException;

/**
 * Opens a batch read and asks the service to plan it into partitions.
 *
 * <p>The seam the enumerator plans through. On the JobManager a planner's service handle must not
 * outlive the call it was opened for (docs/adr/0208), so an implementation releases the batch
 * transaction's handle and the service handle before {@link #plan} returns; closing the planner
 * ends a call still in flight and refuses later ones. It is the enumerator's to close, as one
 * closeable.
 *
 * <p><b>Not serializable, deliberately.</b> What travels in the job graph is a {@link
 * PartitionPlannerFactory}, and the source mints one planner per enumerator from it. The JobManager
 * keeps one source object across every coordinator reset under the default scheduler, so a planner
 * parked on the source configuration would be shared by every enumerator a coordinator reset
 * builds, and the first teardown would refuse every later one. Leaving this interface
 * unserializable is what stops that being expressible (issue #990, {@code docs/adr/0128}).
 *
 * <p>It carries no service-account key-file path: the enumerator that owns it loads one set of
 * credentials and hands them over through {@link #useCredentials}, so an implementation neither
 * holds a path nor reads one.
 */
@Internal
public interface PartitionPlanner extends AutoCloseable {

    /**
     * Plans the read into partitions.
     *
     * <p>Called at most once per enumerator, off the coordinator thread.
     *
     * @param operation what to read
     * @param bound the snapshot to read at
     * @param partitionOptions the partition-count and partition-size hints; the service may ignore
     *     both
     * @param dataBoostEnabled whether to run the read on Data Boost's independent compute
     * @param rpcPriority the priority Spanner schedules the reads at, or {@code null} to leave it
     *     unset
     * @return the snapshot and its partitions
     * @throws IOException if the read cannot be planned
     */
    PartitionPlan plan(
            SpannerReadOperation operation,
            TimestampBound bound,
            PartitionOptions partitionOptions,
            boolean dataBoostEnabled,
            @Nullable SpannerRpcPriority rpcPriority)
            throws IOException;

    /**
     * Receives the credentials the owning enumerator loaded, before the one {@link
     * #plan(SpannerReadOperation, TimestampBound, PartitionOptions, boolean, SpannerRpcPriority)}
     * call.
     *
     * <p>Declared here rather than on the implementation so that the enumerator needs no cast, and
     * abstract rather than defaulted because an implementation that quietly skipped it would plan
     * as the process's application default credentials instead of the configured service account —
     * a misconfiguration nothing would report.
     *
     * @param credentials what the enumerator loaded, or {@code null} to keep application default
     *     credentials
     */
    void useCredentials(@Nullable GoogleCredentials credentials);

    /**
     * Receives the client metrics the source registered on the enumerators' metric group, before
     * the one {@link #plan(SpannerReadOperation, TimestampBound, PartitionOptions, boolean,
     * SpannerRpcPriority)} call. They belong to the source and outlive this planner, which records
     * into them and never closes them.
     *
     * <p>Abstract for the reason {@link #useCredentials} is: an implementation that quietly skipped
     * it would report every series at zero, which nothing would flag.
     *
     * @param clientMetrics the client metrics to record into, or {@code null} to export nothing to
     *     Flink
     */
    void useClientMetrics(@Nullable ClientMetrics clientMetrics);

    /**
     * Receives the instance the owner resolved for the client's spans, before the one planning
     * call. Only a full lookup cache's load, which plans on a TaskManager, ever has one: an
     * enumerator plans on the JobManager, which records no spans (ADR-0228).
     *
     * @param openTelemetry the instance to record into, or {@code null} for no spans
     */
    void useOpenTelemetry(@Nullable OpenTelemetry openTelemetry);

    /**
     * Ends the planner: cancels a call still in flight, releases what that call holds, and refuses
     * later calls.
     *
     * <p>An implementation absorbs nothing: a teardown failure is the enumerator's to report.
     *
     * @throws IOException if the release fails
     */
    @Override
    void close() throws IOException;
}
