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

package io.github.flink.gcp.connector.bigquery;

import io.github.flink.gcp.connector.testutils.ContainerExitCheck;
import io.github.flink.gcp.connector.testutils.bigquery.BigQueryEmulatorContainers;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ContainerExitCheck} against a BigQuery emulator that exits.
 *
 * <p>No harness test reaches the exit branch, since a healthy emulator never takes it, and that
 * branch is the whole of the check: a report that broke there would surface only at the next real
 * exit, which came once in about 270 completed BigQuery CI runs (#2470). Each test therefore starts
 * an emulator of its own and kills it; the harnesses' shared containers are never touched. The
 * callbacks are called directly, and the check reads nothing from the {@code ExtensionContext} they
 * take. The branches no real container reaches, such as a failed inspection, are held offline by
 * test-utils' {@code ContainerExitCheckTest}.
 */
@Timeout(180)
class ContainerExitCheckITCase {

    private static final String PROJECT = "itproject";
    private static final String DATASET = "it_dataset";

    @Test
    void aRunningContainerPassesBothChecks() {
        try (GenericContainer<?> emulator = startedEmulator()) {
            ContainerExitCheck check = ContainerExitCheck.of(emulator);

            assertThatCode(() -> check.beforeEach(null)).doesNotThrowAnyException();
            assertThatCode(() -> check.afterEach(null)).doesNotThrowAnyException();
        }
    }

    @Test
    void anExitDuringATestFailsItWithTheExitStateAndLogAndFailsTheNextTestAtOnce() {
        try (GenericContainer<?> emulator = startedEmulator()) {
            ContainerExitCheck check = ContainerExitCheck.of(emulator);
            check.beforeEach(null);

            kill(emulator);

            assertThatThrownBy(() -> check.afterEach(null))
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining(shortId(emulator) + " stopped running during this test")
                    .hasMessageContaining("exit code 137")
                    .hasMessageContaining("OOMKilled=false")
                    // A line the emulator printed before it was killed, so the tail is its log.
                    .hasMessageContaining("gRPC server listening at");
            assertThatThrownBy(() -> check.beforeEach(null))
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining(
                            shortId(emulator)
                                    + " had stopped running before this test started, as an"
                                    + " earlier test of this class saw")
                    .hasMessageContaining("exit code 137")
                    .hasMessageContaining("Its log tail is not repeated here")
                    .hasMessageNotContaining("gRPC server listening at");
            // That later test's own after-check does not report the exit a second time.
            assertThatCode(() -> check.afterEach(null)).doesNotThrowAnyException();
        }
    }

    @Test
    void anExitBetweenTestsFailsTheNextTestWithTheExitStateAndLog() {
        try (GenericContainer<?> emulator = startedEmulator()) {
            ContainerExitCheck check = ContainerExitCheck.of(emulator);
            check.beforeEach(null);
            check.afterEach(null);

            kill(emulator);

            assertThatThrownBy(() -> check.beforeEach(null))
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining(
                            shortId(emulator) + " stopped running before this test started")
                    .hasMessageContaining("exit code 137")
                    .hasMessageContaining("gRPC server listening at");
            assertThatCode(() -> check.afterEach(null)).doesNotThrowAnyException();
        }
    }

    /**
     * A harness base's static check serves every class extending it in a reused fork, and
     * testcontainers restarts the same container object for each class under a new id; an exit
     * reported in one class must neither fail the next class's tests nor hide that class's own
     * exit.
     */
    @Test
    void anExitReportedForOneStartDoesNotFailTheContainersNextStart() {
        try (GenericContainer<?> emulator = startedEmulator()) {
            ContainerExitCheck check = ContainerExitCheck.of(emulator);
            String firstId = emulator.getContainerId();
            kill(emulator);
            assertThatThrownBy(() -> check.afterEach(null)).isInstanceOf(AssertionError.class);

            emulator.stop();
            emulator.start();

            assertThat(emulator.getContainerId()).as("the restart's id").isNotEqualTo(firstId);
            assertThatCode(() -> check.beforeEach(null)).doesNotThrowAnyException();
            assertThatCode(() -> check.afterEach(null)).doesNotThrowAnyException();

            kill(emulator);
            assertThatThrownBy(() -> check.afterEach(null))
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining(shortId(emulator) + " stopped running during this test");
        }
    }

    private static GenericContainer<?> startedEmulator() {
        GenericContainer<?> emulator = BigQueryEmulatorContainers.newContainer(PROJECT, DATASET);
        emulator.start();
        return emulator;
    }

    /** Kills the container and returns once Docker records it as exited. */
    private static void kill(GenericContainer<?> emulator) {
        String id = emulator.getContainerId();
        DockerClientFactory.instance().client().killContainerCmd(id).exec();
        DockerClientFactory.instance()
                .client()
                .waitContainerCmd(id)
                .start()
                .awaitStatusCode(60, TimeUnit.SECONDS);
    }

    private static String shortId(GenericContainer<?> emulator) {
        return emulator.getContainerId().substring(0, 12);
    }
}
