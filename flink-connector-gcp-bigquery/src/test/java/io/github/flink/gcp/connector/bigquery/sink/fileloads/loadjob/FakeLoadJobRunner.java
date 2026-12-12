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

package io.github.flink.gcp.connector.bigquery.sink.fileloads.loadjob;

import io.github.flink.gcp.connector.bigquery.sink.TableDestination;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Recording {@link LoadJobRunner} fake with scriptable await failures.
 *
 * <p>Every method records under this instance's lock: a test that hands one instance to every
 * worker of a {@link DestinationCommitExecutor} has it called from several commit threads at once.
 * {@link #awaitJob(String)} sleeps its scripted delay outside the lock, so concurrent awaits still
 * overlap. A test reads the public fields after the commit returns, which orders those reads after
 * the workers' writes.
 */
public final class FakeLoadJobRunner implements LoadJobRunner {

    public final Map<String, LoadJobSpec> loads = new LinkedHashMap<>();
    public final Map<String, CopyJobSpec> copies = new LinkedHashMap<>();
    public final Map<String, QueryJobSpec> queries = new LinkedHashMap<>();

    /** Every call, in order; synchronized itself for {@link FakeTableAdmin#events}. */
    public final List<String> events = Collections.synchronizedList(new ArrayList<>());

    public final List<String> awaited = new ArrayList<>();
    public final List<TableDestination> deletedTables = new ArrayList<>();
    public final Set<String> failOnAwait = new HashSet<>();
    public final Map<String, Throwable> failOnAwaitWith = new LinkedHashMap<>();
    public boolean failAllAwaits;
    public long awaitDelayMillis;

    @Override
    public synchronized void submitLoad(String jobId, LoadJobSpec spec) {
        events.add("submit-load:" + jobId);
        loads.put(jobId, spec);
    }

    @Override
    public synchronized void submitCopy(String jobId, CopyJobSpec spec) {
        events.add("submit-copy:" + jobId);
        copies.put(jobId, spec);
    }

    @Override
    public synchronized void submitQuery(String jobId, QueryJobSpec spec) {
        events.add("submit-query:" + jobId);
        queries.put(jobId, spec);
    }

    @Override
    public void awaitJob(String jobId) throws IOException {
        long delayMillis;
        Throwable scripted;
        boolean failScripted;
        synchronized (this) {
            events.add("await:" + jobId);
            awaited.add(jobId);
            delayMillis = awaitDelayMillis;
            scripted = failOnAwaitWith.get(jobId);
            failScripted = failAllAwaits || failOnAwait.contains(jobId);
        }
        // Slept outside the lock, so concurrent awaits overlap as real jobs would.
        try {
            TimeUnit.MILLISECONDS.sleep(delayMillis);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted during scripted job delay", failure);
        }
        if (scripted instanceof IOException) {
            throw (IOException) scripted;
        }
        if (scripted instanceof RuntimeException) {
            throw (RuntimeException) scripted;
        }
        if (scripted instanceof Error) {
            throw (Error) scripted;
        }
        if (failScripted) {
            throw new IOException("Job " + jobId + " failed (scripted)");
        }
    }

    /**
     * Base ids of copies a previous attempt completed successfully, which {@link #copySucceeded}
     * reports.
     */
    public final Set<String> copiesThatSucceeded = new HashSet<>();

    /** The specs {@link #copySucceeded} was asked about, in order. */
    public final List<CopyJobSpec> copySucceededQueries = new ArrayList<>();

    @Override
    public synchronized boolean copySucceeded(String jobId, CopyJobSpec spec) {
        events.add("copy-succeeded?:" + jobId);
        copySucceededQueries.add(spec);
        return copiesThatSucceeded.contains(jobId)
                || (spec.getEquivalentJobId() != null
                        && copiesThatSucceeded.contains(spec.getEquivalentJobId()));
    }

    /**
     * Base ids of terminal queries a previous attempt completed successfully, which {@link
     * #querySucceeded} reports.
     */
    public final Set<String> queriesThatSucceeded = new HashSet<>();

    /** The specs {@link #querySucceeded} was asked about, in order. */
    public final List<QueryJobSpec> querySucceededQueries = new ArrayList<>();

    @Override
    public synchronized boolean querySucceeded(String jobId, QueryJobSpec spec) {
        events.add("query-succeeded?:" + jobId);
        querySucceededQueries.add(spec);
        return queriesThatSucceeded.contains(jobId);
    }

    @Override
    public synchronized void deleteTable(TableDestination table) {
        events.add("delete:" + table.toTablePath());
        deletedTables.add(table);
    }
}
