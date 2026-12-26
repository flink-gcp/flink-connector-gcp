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

package io.github.flink.gcp.connector.bigtable.source.readrows.enumerator;

import org.apache.flink.annotation.Internal;

import com.google.api.gax.core.CredentialsProvider;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.bigtable.BigtableReadTarget;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.List;

/**
 * Asks the service where a table's sections begin.
 *
 * <p>The seam the split enumerator plans against, so that the planning protocol can be tested
 * without a client and without a billed instance. The emulator's {@code SampleRowKeys} answers with
 * the table's final key plus a scattering of random ones, which is enough to prove the wiring and
 * not nearly enough to prove a plan.
 *
 * <p><b>Not serializable, deliberately.</b> What travels in the job graph is a {@link
 * RowKeySamplerFactory}, and the source mints one sampler per enumerator from it. The JobManager
 * keeps one source object across every coordinator reset under the default scheduler, so a sampler
 * parked on the source configuration would be shared by every enumerator a coordinator reset
 * builds, and the first teardown would refuse every later one (issue #990, {@code docs/adr/0128}).
 * An implementation still creates its client on first use rather than in its constructor, so that
 * minting one needs no credentials and a restore that re-uses a checkpointed plan opens nothing. It
 * carries no service-account key-file path either: the enumerator that owns it loads one provider
 * and hands it over through {@link #useCredentials(CredentialsProvider)}.
 *
 * <p>{@code close()} releases whatever the implementation built. The enumerator owns the sampler
 * and closes it once, so nothing here has to tolerate being closed twice by different owners.
 */
@Internal
public interface RowKeySampler extends AutoCloseable {

    /**
     * Returns the sampled section boundaries of a table.
     *
     * <p>Called once per plan from the enumerator's asynchronous planning step, which is why a
     * blocking implementation is fine. The samples may arrive in any order and may include the
     * service's empty "end of table" key; interpreting them is the planner's job.
     *
     * @param target the table, authorized view or materialized view to sample
     * @return the samples, possibly empty when the target is small enough to have one section
     * @throws IOException if the call fails
     */
    List<RowKeySample> sample(BigtableReadTarget target) throws IOException;

    /**
     * Receives the provider the owning enumerator loaded, before the first {@link #sample}.
     *
     * <p>Declared here rather than on the implementation so that the enumerator needs no cast, and
     * abstract rather than defaulted because an implementation that quietly skipped it would sample
     * as the process's application default credentials instead of the configured service account —
     * a misconfiguration nothing would report. The owner does not call this method after closing
     * the sampler.
     *
     * @param credentials the provider to build clients with, or {@code null} to leave the client's
     *     application default credentials in place
     */
    void useCredentials(@Nullable CredentialsProvider credentials);

    /**
     * Receives the client metrics the owning enumerator registered, before the first {@link
     * #sample}, or {@code null} when nothing is exported to Flink.
     *
     * <p>Defaulted, unlike {@link #useCredentials(CredentialsProvider)}: an implementation that
     * builds no Bigtable client has nothing to record, and one that skipped it would leave its
     * series at zero rather than reach Bigtable as anyone else. The owner keeps the client metrics;
     * an implementation records into them and does not close them.
     *
     * @param clientMetrics the client metrics to record into, or {@code null}
     */
    default void useClientMetrics(@Nullable ClientMetrics clientMetrics) {}

    @Override
    void close() throws IOException;
}
