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

import com.github.dockerjava.api.command.InspectContainerResponse;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.ContainerState;

import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The branches of {@link ContainerExitCheck} that no container a consumer starts can reach: an
 * inspection that fails, a log Docker cannot hand over, a log longer than the tail, and a state
 * whose answer differs from {@link ContainerState#isRunning()}. The exit itself, against a real
 * container, is held by the BigQuery module's {@code ContainerExitCheckITCase}.
 */
class ContainerExitCheckTest {

    private static final String ID = "0123456789abcdef0123";

    @Test
    void theVerdictComesFromTheInspectionNotFromIsRunning() {
        // isRunning() answers false on a daemon error; the inspection says the container runs.
        FakeContainer container = new FakeContainer(running());
        container.isRunningAnswer = false;
        ContainerExitCheck check = ContainerExitCheck.of(container);

        assertThatCode(() -> check.beforeEach(null)).doesNotThrowAnyException();
        assertThatCode(() -> check.afterEach(null)).doesNotThrowAnyException();
    }

    @Test
    void aFailedInspectionIsThrownAsItselfAndRecordsNoExit() {
        FakeContainer container = new FakeContainer(running());
        RuntimeException daemonDown = new IllegalStateException("daemon down");
        container.inspectFailure = daemonDown;
        ContainerExitCheck check = ContainerExitCheck.of(container);

        assertThatThrownBy(() -> check.afterEach(null)).isSameAs(daemonDown);

        container.inspectFailure = null;
        assertThatCode(() -> check.beforeEach(null)).doesNotThrowAnyException();
    }

    /**
     * The failure is a checked {@link IOException} thrown undeclared, which is what testcontainers'
     * log reader does when closing its stream fails, so a catch of {@code RuntimeException} alone
     * would let it replace the report.
     */
    @Test
    void aLogDockerCannotHandOverLeavesTheExitStateAsTheReport() {
        FakeContainer container = new FakeContainer(exited(2L, ""));
        container.logsFailure = new IOException("log stream closed");
        ContainerExitCheck check = ContainerExitCheck.of(container);

        assertThatThrownBy(() -> check.afterEach(null))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("Container 0123456789ab stopped running during this test")
                .hasMessageContaining("exit code 2")
                .hasMessageNotContaining("The last lines of its log")
                .satisfies(
                        failure ->
                                assertThat(failure.getSuppressed())
                                        .containsExactly(container.logsFailure));
    }

    /**
     * The error stays the failure, and the exit report, log tail aside, travels with it as a
     * suppressed exception, since the test that hit the error is the one that saw the exit.
     */
    @Test
    void anErrorFromTheLogReadIsThrownAsItselfCarryingTheExitReport() {
        FakeContainer container = new FakeContainer(exited(2L, ""));
        container.logsFailure = new OutOfMemoryError("log too large");
        ContainerExitCheck check = ContainerExitCheck.of(container);

        assertThatThrownBy(() -> check.afterEach(null))
                .isSameAs(container.logsFailure)
                .satisfies(
                        error ->
                                assertThat(error.getSuppressed())
                                        .singleElement(InstanceOfAssertFactories.THROWABLE)
                                        .isInstanceOf(AssertionError.class)
                                        .hasMessageContaining(
                                                "Container 0123456789ab stopped running during"
                                                        + " this test")
                                        .hasMessageContaining("exit code 2"));
    }

    /**
     * An error may refuse suppressed exceptions and so lose the report; the exit state was recorded
     * before the log read, so the next test still names it, without a log tail.
     */
    @Test
    void anErrorThatRefusesTheReportStillLeavesTheExitStateToLaterTests() {
        FakeContainer container = new FakeContainer(exited(2L, ""));
        Error refusesSuppression = new Error("log read failed", null, false, false) {};
        container.logsFailure = refusesSuppression;
        ContainerExitCheck check = ContainerExitCheck.of(container);

        assertThatThrownBy(() -> check.afterEach(null)).isSameAs(refusesSuppression);

        container.logsFailure = null;
        assertThatThrownBy(() -> check.beforeEach(null))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining(
                        "Container 0123456789ab had stopped running before this test started")
                .hasMessageContaining("exit code 2")
                .hasMessageContaining("Its log tail is not repeated here")
                .hasMessageNotContaining("The last lines of its log");
        // That later test's own after-check does not report the exit again.
        assertThatCode(() -> check.afterEach(null)).doesNotThrowAnyException();
    }

    /**
     * Later tests rely on the recorded exit, so neither a Docker error nor the container answering
     * as running under the same id lets one of them run.
     */
    @Test
    void aSeenExitFailsLaterTestsWithoutInspectingAgain() {
        FakeContainer container = new FakeContainer(exited(137L, ""));
        ContainerExitCheck check = ContainerExitCheck.of(container);
        assertThatThrownBy(() -> check.afterEach(null)).isInstanceOf(AssertionError.class);

        container.inspectFailure = new IllegalStateException("daemon down");
        assertThatThrownBy(() -> check.beforeEach(null))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("exit code 137");

        container.inspectFailure = null;
        container.inspection = running();
        assertThatThrownBy(() -> check.beforeEach(null))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("exit code 137");
    }

    /**
     * testcontainers waits for the end of a log stream with no limit, and JUnit's timeout does not
     * cover an extension callback, so a read that never ends must not hold the report.
     */
    @Test
    @Timeout(10) // An unbounded read would otherwise hang the build instead of failing.
    void aLogReadThatNeverEndsLeavesTheExitStateAsTheReport() {
        FakeContainer container = new FakeContainer(exited(2L, ""));
        CountDownLatch neverReleased = new CountDownLatch(1);
        container.logsBlockOn = neverReleased;
        ContainerExitCheck check = ContainerExitCheck.of(container, Duration.ofMillis(200));

        try {
            assertThatThrownBy(() -> check.afterEach(null))
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("exit code 2")
                    .hasMessageNotContaining("The last lines of its log")
                    .satisfies(
                            failure ->
                                    assertThat(failure.getSuppressed())
                                            .singleElement()
                                            .isInstanceOf(TimeoutException.class));
        } finally {
            neverReleased.countDown();
        }
    }

    @Test
    void theReportKeepsTheLastLinesOfALongLogAndNamesADockerError() {
        String log =
                IntStream.rangeClosed(1, 100)
                                .mapToObj(line -> "line " + line)
                                .collect(Collectors.joining("\n"))
                        + "\n";
        FakeContainer container = new FakeContainer(exited(137L, "cannot kill"));
        container.logs = log;
        ContainerExitCheck check = ContainerExitCheck.of(container);

        assertThatThrownBy(() -> check.beforeEach(null))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("stopped running before this test started")
                .hasMessageContaining(", error cannot kill.")
                .hasMessageEndingWith("line 41\n" + lastLinesFrom(42))
                .hasMessageNotContaining("line 40\n");
    }

    /** Throws {@code failure}, checked or not, from a method that declares none. */
    @SuppressWarnings("unchecked")
    private static <T extends Throwable> T undeclared(Throwable failure) throws T {
        throw (T) failure;
    }

    private static String lastLinesFrom(int first) {
        return IntStream.rangeClosed(first, 100)
                .mapToObj(line -> "line " + line)
                .collect(Collectors.joining("\n"));
    }

    private static InspectContainerResponse running() {
        return inspection(true, "running", 0L, "");
    }

    private static InspectContainerResponse exited(long exitCode, String error) {
        return inspection(false, "exited", exitCode, error);
    }

    private static InspectContainerResponse inspection(
            boolean running, String status, long exitCode, String error) {
        InspectContainerResponse response = new InspectContainerResponse();
        InspectContainerResponse.ContainerState state =
                response.new ContainerState() {
                    @Override
                    public Boolean getRunning() {
                        return running;
                    }

                    @Override
                    public String getStatus() {
                        return status;
                    }

                    @Override
                    public Long getExitCodeLong() {
                        return exitCode;
                    }

                    @Override
                    public Boolean getOOMKilled() {
                        return false;
                    }

                    @Override
                    public String getFinishedAt() {
                        return "2026-12-12T00:00:00Z";
                    }

                    @Override
                    public String getError() {
                        return error;
                    }
                };
        return new InspectContainerResponse() {
            @Override
            public ContainerState getState() {
                return state;
            }
        };
    }

    /** A container whose id, inspection, logs and {@code isRunning()} the test sets. */
    private static final class FakeContainer implements ContainerState {

        private InspectContainerResponse inspection;
        private RuntimeException inspectFailure;
        private Throwable logsFailure;
        private CountDownLatch logsBlockOn;
        private String logs = "[emulator] listening\n";
        private boolean isRunningAnswer = true;

        FakeContainer(InspectContainerResponse inspection) {
            this.inspection = inspection;
        }

        @Override
        public String getContainerId() {
            return ID;
        }

        @Override
        public InspectContainerResponse getCurrentContainerInfo() {
            if (inspectFailure != null) {
                throw inspectFailure;
            }
            return inspection;
        }

        @Override
        public String getLogs() {
            if (logsBlockOn != null) {
                try {
                    logsBlockOn.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            if (logsFailure != null) {
                throw ContainerExitCheckTest.<RuntimeException>undeclared(logsFailure);
            }
            return logs;
        }

        @Override
        public boolean isRunning() {
            return isRunningAnswer;
        }

        @Override
        public List<Integer> getExposedPorts() {
            return Collections.emptyList();
        }

        @Override
        public InspectContainerResponse getContainerInfo() {
            return inspection;
        }
    }
}
