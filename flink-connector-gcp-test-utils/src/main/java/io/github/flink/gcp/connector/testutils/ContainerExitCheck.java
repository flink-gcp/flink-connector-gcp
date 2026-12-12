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

import com.github.dockerjava.api.command.InspectContainerResponse;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.testcontainers.containers.ContainerState;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Fails a test when the container a harness shares across its test class is no longer running,
 * naming the container's exit state and the tail of its log.
 *
 * <p>A harness that starts its container once per class keeps handing later tests the endpoints of
 * a container that has exited, and nothing else reports the exit: testcontainers checks the
 * container only while starting it, and no harness forwards the container's output to the build
 * log. A client then sees only a refused connection, and a test whose client retries a refused
 * connection can run until the fork ceiling ends it (#2470, where a BigQuery emulator that had
 * exited cost one test 597 s). This check makes the exit the reported failure instead.
 *
 * <p>A harness registers it as a static {@code @RegisterExtension} field declared after its
 * {@code @Container} field, built with {@link #of(ContainerState)} from that container.
 *
 * <p>It inspects the container before and after every test until it first sees the container
 * exited; from then on, for that container id, it relies on what it recorded. The check after a
 * test reports an exit during that test, also when the test body passed; when the body failed as
 * well, JUnit keeps the body's failure and attaches this one to it as suppressed. The check before
 * a test reports an exit that happened after the previous check saw the container running, and its
 * message says the exit came before this test started. Once the check has seen an exit, every later
 * test of the class fails before its body runs, naming the exit state the check recorded when it
 * first saw it; the log tail is not repeated.
 *
 * <p>The check sees an exit only at a test boundary. A test during whose body the container exits
 * is not interrupted: it ends when its own client gives up, and its after-check then attaches the
 * report. An exit that a test's own cancellation causes can also arrive after that test's
 * after-check, because the cancellation reaches the container asynchronously, and then lands in the
 * next test's body. A test that can cause such an exit therefore runs last in its class, where the
 * exit reaches no other test: the next class gets a container of its own.
 *
 * <p>What the check remembers is keyed by container id, not held for the field's lifetime. A static
 * field on an abstract harness base is one instance for every class extending it in a reused fork,
 * and testcontainers starts that same {@code GenericContainer} afresh for each class under a new
 * id, so an exit seen in one class says nothing about the next class's container.
 *
 * <p>The verdict comes from a fresh {@code docker inspect}, not from {@link
 * ContainerState#isRunning()}, which answers {@code false} when the inspection itself fails and
 * would turn a Docker daemon error into a report of an exited container. An inspection failure is
 * thrown as itself. Once an exit is seen, later tests rely on what was recorded rather than
 * inspecting again, so neither a Docker error nor a container restarted under the same id turns a
 * known exit into a test that runs.
 *
 * <p>The log read is bounded. testcontainers' {@code getLogs()} waits for the end of the log stream
 * with no limit, and JUnit's {@code @Timeout} does not cover extension callbacks, so a stalled read
 * would hold the test until the fork ceiling, the cost this check exists to remove. The read runs
 * on a daemon thread, and the check waits for it at most 30 s; past that it interrupts the read,
 * reports the exit state without the log, and carries the timeout as a suppressed exception. A read
 * that ignores the interrupt is left to finish on its daemon thread, and what it throws then is
 * dropped. An {@code Error} the read throws while the check waits is thrown as itself, with the
 * exit report attached as a suppressed exception where the error accepts one. The exit state is
 * recorded before the read, so later tests name it even if that report was lost.
 */
@Internal
public final class ContainerExitCheck implements BeforeEachCallback, AfterEachCallback {

    /** Enough for a Go runtime panic with its goroutine stack, the longest exit seen so far. */
    private static final int LOG_TAIL_LINES = 60;

    /** How long the report waits for Docker to hand over the exited container's log. */
    private static final Duration LOG_READ_TIMEOUT = Duration.ofSeconds(30);

    private final ContainerState container;

    private final Duration logReadTimeout;

    /** The last exit this check saw, keyed by container id; {@code null} until it sees one. */
    @Nullable private volatile SeenExit seenExit;

    private ContainerExitCheck(ContainerState container, Duration logReadTimeout) {
        this.container = Preconditions.checkNotNull(container, "container");
        this.logReadTimeout = Preconditions.checkNotNull(logReadTimeout, "logReadTimeout");
    }

    /**
     * Returns a check of {@code container}, which the harness starts before the first test runs.
     *
     * @param container the container the harness's tests share
     * @return the check, to be registered with {@code @RegisterExtension}
     */
    public static ContainerExitCheck of(ContainerState container) {
        return new ContainerExitCheck(container, LOG_READ_TIMEOUT);
    }

    /** A check whose log read gives up after {@code logReadTimeout}, for this module's tests. */
    static ContainerExitCheck of(ContainerState container, Duration logReadTimeout) {
        return new ContainerExitCheck(container, logReadTimeout);
    }

    /**
     * Fails the test about to run when the container is not running.
     *
     * @param context the test's extension context, which the check does not read
     */
    @Override
    public void beforeEach(@Nullable ExtensionContext context) {
        String containerId = startedContainerId();
        SeenExit seen = seenExit;
        if (seen != null && seen.containerId.equals(containerId)) {
            throw new AssertionError(
                    "Container "
                            + shortId(containerId)
                            + " had stopped running before this test started, as an earlier test"
                            + " of this class saw: "
                            + seen.state
                            + ". Its log tail is not repeated here.");
        }
        check(containerId, "before this test started");
    }

    /**
     * Fails the test that has just run when the container stopped running during it.
     *
     * @param context the test's extension context, which the check does not read
     */
    @Override
    public void afterEach(@Nullable ExtensionContext context) {
        String containerId = startedContainerId();
        SeenExit seen = seenExit;
        // Already seen, by this test's own before-check or by an earlier test.
        if (seen == null || !seen.containerId.equals(containerId)) {
            check(containerId, "during this test");
        }
    }

    private String startedContainerId() {
        String containerId = container.getContainerId();
        Preconditions.checkState(
                containerId != null, "The container was not started before the test.");
        return containerId;
    }

    private static String shortId(String containerId) {
        return containerId.substring(0, Math.min(12, containerId.length()));
    }

    private void check(String containerId, String when) {
        InspectContainerResponse.ContainerState state =
                container.getCurrentContainerInfo().getState();
        if (Boolean.TRUE.equals(state.getRunning())) {
            return;
        }
        String exitState =
                "status "
                        + state.getStatus()
                        + ", exit code "
                        + state.getExitCodeLong()
                        + ", OOMKilled="
                        + state.getOOMKilled()
                        + ", finished at "
                        + state.getFinishedAt()
                        + errorSuffix(state.getError());
        // Recorded before the log read, so a report lost to that read still leaves later tests the
        // exit state.
        seenExit = new SeenExit(containerId, exitState);
        AssertionError failure =
                new AssertionError(
                        "Container "
                                + shortId(containerId)
                                + " stopped running "
                                + when
                                + ": "
                                + exitState
                                + ".");
        try {
            failure =
                    new AssertionError(
                            failure.getMessage()
                                    + " The last lines of its log:\n"
                                    + tail(readLogs(), LOG_TAIL_LINES));
        } catch (Error fatal) {
            // The error stays the failure; the exit state it interrupted still reaches the test.
            fatal.addSuppressed(failure);
            throw fatal;
        } catch (Exception logsUnavailable) {
            // The exit state above is the report; a log Docker cannot hand over does not hide it.
            // Exception, not RuntimeException: testcontainers' log reader rethrows a checked
            // IOException from closing its stream without declaring it.
            failure.addSuppressed(logsUnavailable);
        }
        throw failure;
    }

    /** Reads the container's log on a daemon thread, giving up after {@code logReadTimeout}. */
    private String readLogs() throws Exception {
        FutureTask<String> read = new FutureTask<>(container::getLogs);
        Thread reader = new Thread(read, "container-exit-check-logs");
        reader.setDaemon(true);
        reader.start();
        try {
            return read.get(logReadTimeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (ExecutionException failed) {
            Throwable cause = failed.getCause();
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw cause instanceof Exception ? (Exception) cause : failed;
        } catch (TimeoutException stalled) {
            read.cancel(true);
            throw new TimeoutException(
                    "Docker did not hand over the container's log within " + logReadTimeout + ".");
        } catch (InterruptedException interrupted) {
            read.cancel(true);
            Thread.currentThread().interrupt();
            throw interrupted;
        }
    }

    private static String errorSuffix(@Nullable String error) {
        return error == null || error.isEmpty() ? "" : ", error " + error;
    }

    private static String tail(String log, int lines) {
        String[] all = log.split("\n", -1);
        int end = all.length;
        // A trailing newline leaves one empty element that is not a line of output.
        if (end > 0 && all[end - 1].isEmpty()) {
            end--;
        }
        return String.join("\n", Arrays.copyOfRange(all, Math.max(0, end - lines), end));
    }

    /** An exit the check has seen: the container's id and its exit state as first inspected. */
    private static final class SeenExit {

        private final String containerId;
        private final String state;

        SeenExit(String containerId, String state) {
            this.containerId = containerId;
            this.state = state;
        }
    }
}
