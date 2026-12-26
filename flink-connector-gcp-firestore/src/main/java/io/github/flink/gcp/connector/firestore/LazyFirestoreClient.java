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

package io.github.flink.gcp.connector.firestore;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.Preconditions;

import com.google.auth.Credentials;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.FirestoreOptions;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.opentelemetry.api.OpenTelemetry;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;

/**
 * A Firestore client built on first use and closed once, held by the readers' page reader, on the
 * connector's gRPC event-loop group under a lease this holder releases when it closes (ADR-0208).
 *
 * <p>The Bigtable module's {@code LazyBigtableDataClient} shape. The client is built under this
 * object's monitor, and a close is one-way: a {@link #get(DatabaseDestination)} that arrives after
 * it, from a fetcher that outlived the reader's close timeout, is refused rather than building a
 * client nothing would close.
 *
 * <p>The client, the credentials and the OpenTelemetry instance are {@code transient}: the page
 * reader holding this travels in the job graph, and the reader pushes in the credentials it loaded
 * and the instance it resolved.
 */
@Internal
public final class LazyFirestoreClient implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String owner;
    private final ClientEndpoint endpoint;

    @Nullable private transient volatile GrpcEventLoops.LeasedClient<Firestore> client;
    @Nullable private transient volatile Credentials credentials;
    @Nullable private transient volatile OpenTelemetry openTelemetry;
    private transient volatile boolean closed;

    /**
     * Creates the holder.
     *
     * @param owner how the holder names its seam in the closed-before-use failure
     * @param endpoint where the clients send their calls
     */
    public LazyFirestoreClient(String owner, ClientEndpoint endpoint) {
        this.owner = Preconditions.checkNotNull(owner, "owner must not be null");
        this.endpoint = Preconditions.checkNotNull(endpoint, "endpoint must not be null");
    }

    /** Returns where the client sends its calls. */
    @VisibleForTesting
    public ClientEndpoint getEndpoint() {
        return endpoint;
    }

    /**
     * Returns the client, building it on first use.
     *
     * @param database the database the client reaches
     * @return the client, which this holder owns: closing this holder closes it
     * @throws IOException if the holder was closed, or the client cannot be created
     */
    public Firestore get(DatabaseDestination database) throws IOException {
        GrpcEventLoops.LeasedClient<Firestore> existing = client;
        if (existing == null) {
            synchronized (this) {
                if (closed) {
                    throw new IOException(
                            "The Firestore "
                                    + owner
                                    + " for "
                                    + database
                                    + " was closed before use.");
                }
                if (client == null) {
                    client = FirestoreClients.open(database, endpoint, settings(database));
                }
                existing = client;
            }
        }
        return existing.client();
    }

    /** The settings the client is built from; tests inspect them without a client. */
    @VisibleForTesting
    FirestoreOptions.Builder settings(DatabaseDestination database) {
        return FirestoreClients.settings(database, endpoint, credentials, null, openTelemetry);
    }

    /**
     * Takes the credentials the owner loaded, or {@code null} to keep application-default
     * credentials.
     *
     * @param credentials the credentials
     * @throws IllegalStateException if the holder is already closed
     */
    public synchronized void useCredentials(@Nullable Credentials credentials) {
        Preconditions.checkState(
                !closed, "The Firestore %s was closed before credentials were supplied.", owner);
        this.credentials = credentials;
    }

    /**
     * Takes the OpenTelemetry instance the owner resolved, or {@code null} when tracing is off.
     *
     * @param openTelemetry the instance the client records its spans into
     * @throws IllegalStateException if the holder is already closed
     */
    public synchronized void useOpenTelemetry(@Nullable OpenTelemetry openTelemetry) {
        Preconditions.checkState(
                !closed,
                "The Firestore %s was closed before its OpenTelemetry instance was supplied.",
                owner);
        this.openTelemetry = openTelemetry;
    }

    /**
     * Closes the client if one was built, then releases its lease, and refuses later use.
     *
     * @throws IOException if the client fails to close
     */
    public void close() throws IOException {
        GrpcEventLoops.LeasedClient<Firestore> toClose;
        synchronized (this) {
            closed = true;
            toClose = client;
            client = null;
            credentials = null;
            openTelemetry = null;
        }
        if (toClose == null) {
            return;
        }
        try {
            toClose.close();
        } catch (RuntimeException e) {
            throw new IOException("Failed to close the Firestore " + owner + "'s client.", e);
        }
    }
}
