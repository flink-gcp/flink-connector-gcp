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

package io.github.flink.gcp.connector.testutils;

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.Preconditions;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Accepts one connection on a loopback address and records the first byte the client sends, then
 * closes the connection. The byte tells a TLS handshake ({@link #TLS_HANDSHAKE}) from a plaintext
 * protocol's opening, such as HTTP/2's {@code PRI} preface or an HTTP method name, so a test can
 * show that a client configured with this server's port dials it, and over TLS. It binds a loopback
 * address rather than the wildcard, as the repository's in-process servers do: {@code 127.0.0.1},
 * which the client then dials, or the address a test resolves a name such as {@code localhost} to
 * when the client must dial that name.
 */
@Internal
public final class FirstByteServer implements AutoCloseable {

    /** The content type of a TLS handshake record, the first byte a TLS client sends. */
    public static final int TLS_HANDSHAKE = 22;

    private static final long WAIT_SECONDS = 30;

    private final ServerSocket socket;
    private final CompletableFuture<Integer> firstByte = new CompletableFuture<>();
    private final CompletableFuture<Socket> accepted = new CompletableFuture<>();
    private volatile boolean closed;

    /**
     * Starts the server on an ephemeral port of {@code 127.0.0.1}.
     *
     * @throws IOException if the port cannot be bound
     */
    public FirstByteServer() throws IOException {
        this(InetAddress.getByName("127.0.0.1"));
    }

    /**
     * Starts the server on an ephemeral port of the given loopback address, for a client that must
     * dial a name, such as {@code localhost}, whose address the test resolves the same way.
     *
     * @param loopback the loopback address to bind
     * @throws IOException if the port cannot be bound
     * @throws IllegalArgumentException if the address is not a loopback address
     */
    public FirstByteServer(InetAddress loopback) throws IOException {
        Preconditions.checkArgument(
                loopback.isLoopbackAddress(), "%s is not a loopback address", loopback);
        socket = new ServerSocket(0, 50, loopback);
        Thread acceptor =
                new Thread(
                        () -> {
                            try (Socket connection = socket.accept()) {
                                accepted.complete(connection);
                                // Either this sees close() or close() sees the connection.
                                if (closed) {
                                    firstByte.completeExceptionally(
                                            new IOException("The server was closed"));
                                    return;
                                }
                                // A peer that sends nothing does not hold the thread past the wait.
                                connection.setSoTimeout(
                                        (int) TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
                                firstByte.complete(connection.getInputStream().read());
                            } catch (IOException e) {
                                firstByte.completeExceptionally(e);
                            }
                        },
                        "first-byte-server");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    /** Returns the port the server listens on. */
    public int port() {
        return socket.getLocalPort();
    }

    /**
     * Returns the first byte of the first connection, waiting up to 30 seconds for it while the
     * client's call is outstanding. A call that ends before any connection reached this server ends
     * the wait with its own outcome, which names what the client dialled instead.
     *
     * @param call the client's call whose connection this waits for
     * @return the first byte, or -1 if the client closed the connection without sending one
     * @throws AssertionError if the call ended before a connection reached this server
     * @throws TimeoutException if neither happened within 30 seconds
     */
    public int firstByte(Future<?> call) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (true) {
            try {
                return firstByte.get(100, TimeUnit.MILLISECONDS);
            } catch (TimeoutException stillWaiting) {
                // Checked against the call below.
            }
            if (call.isDone() && !firstByte.isDone()) {
                try {
                    call.get();
                } catch (ExecutionException e) {
                    throw new AssertionError(
                            "The client's call failed before any connection reached port "
                                    + port()
                                    + ": "
                                    + e.getCause(),
                            e.getCause());
                }
                throw new AssertionError(
                        "The client's call completed without any connection reaching port "
                                + port());
            }
            if (System.nanoTime() > deadline) {
                throw new TimeoutException(
                        "No connection reached port " + port() + " in " + WAIT_SECONDS + " s");
            }
        }
    }

    /** Closes the listening socket and any connection it accepted. */
    @Override
    public void close() throws IOException {
        closed = true;
        try {
            socket.close();
        } finally {
            Socket connection = accepted.getNow(null);
            if (connection != null) {
                connection.close();
            }
        }
    }
}
