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

package io.github.flink.gcp.connector.spanner;

import com.google.cloud.grpc.GcpManagedChannel;
import io.github.flink.gcp.connector.testutils.LogCapture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * grpc-gcp's executor is reached and adjusted against the client version in use, and the Spanner
 * client builds its session-maintenance executor so that it needs no adjustment (#2296, #2518).
 *
 * <p>{@link SpannerStaticExecutors} only logs a field it cannot read, so that a grpc-gcp release
 * that renames it still opens its clients; this test is what fails instead, on the libraries-bom
 * bump that brings such a release. It reads the fields itself rather than trusting what the class
 * reached, and the maintainer's, which the class does not touch, to check how the client library
 * builds it.
 */
class SpannerStaticExecutorsTest {

    @AfterEach
    void restoreTheKeepAlive() {
        SpannerStaticExecutors.keepAliveForTesting(null);
        SpannerStaticExecutors.allowIdleThreadsToTimeOut();
    }

    @Test
    void theKeepAliveIsTheMinuteTheRecordsState() {
        // ADR-0210 and the connectors page state a minute; the other tests derive from the
        // constant.
        assertThat(SpannerStaticExecutors.KEEP_ALIVE).isEqualTo(Duration.ofMinutes(1));
    }

    @Test
    void grpcGcpsExecutorAllowsItsIdleThreadsToTimeOut() throws Exception {
        ScheduledThreadPoolExecutor grpcGcp = grpcGcpExecutor();
        int grpcGcpCore = grpcGcp.getCorePoolSize();

        SpannerStaticExecutors.allowIdleThreadsToTimeOut();

        // The JDK's defaults are false and 10 ms.
        assertThat(grpcGcp.allowsCoreThreadTimeOut()).isTrue();
        assertThat(grpcGcp.getKeepAliveTime(TimeUnit.NANOSECONDS))
                .isEqualTo(SpannerStaticExecutors.KEEP_ALIVE.toNanos());
        // A client opened later in the same class loader schedules on the same executor.
        assertThat(grpcGcp.isShutdown()).isFalse();
        // The pool keeps its size; only its idle threads may now exit.
        assertThat(grpcGcp.getCorePoolSize()).isEqualTo(grpcGcpCore);
    }

    @Test
    void theClientLibraryBuildsWhatTheConnectorNoLongerSets() throws Exception {
        // Nothing in this module sets these any more, so a client release that stops setting one
        // brings a finished job's class loader back on a session cluster: a cancelled task keeps
        // the last thread until its next run, a core thread that never times out keeps it for
        // good, and a longer keep-alive keeps it longer (docs/adr/0210). Restore the adjustment in
        // SpannerStaticExecutors if this fails.
        ScheduledThreadPoolExecutor maintainer = maintainerExecutor();
        assertThat(maintainer.allowsCoreThreadTimeOut())
                .as("the session maintainer lets its core thread time out")
                .isTrue();
        // No longer than the connector set before the client library did.
        assertThat(maintainer.getKeepAliveTime(TimeUnit.NANOSECONDS))
                .as("the session maintainer's keep-alive, in nanoseconds")
                .isLessThanOrEqualTo(SpannerStaticExecutors.KEEP_ALIVE.toNanos());
        assertThat(maintainer.getRemoveOnCancelPolicy())
                .as("the session maintainer drops a cancelled task")
                .isTrue();
        assertThat(grpcGcpExecutor().getRemoveOnCancelPolicy())
                .as("grpc-gcp's executor drops a cancelled task")
                .isTrue();
    }

    @Test
    void theTestKeepAliveReachesOnlyGrpcGcpsExecutorAtTheNextCall() throws Exception {
        long maintainerKeepAlive = maintainerExecutor().getKeepAliveTime(TimeUnit.NANOSECONDS);
        SpannerStaticExecutors.keepAliveForTesting(Duration.ofMillis(250));

        SpannerStaticExecutors.allowIdleThreadsToTimeOut();

        assertThat(grpcGcpExecutor().getKeepAliveTime(TimeUnit.MILLISECONDS)).isEqualTo(250);
        assertThat(maintainerExecutor().getKeepAliveTime(TimeUnit.NANOSECONDS))
                .as("the session maintainer's keep-alive, which the client library sets")
                .isEqualTo(maintainerKeepAlive);
    }

    @Test
    void theTestKeepAliveRefusesWhatTheExecutorWouldThrowOn() {
        // A zero or negative keep-alive makes the executor throw, and every client open with it.
        assertThatThrownBy(() -> SpannerStaticExecutors.keepAliveForTesting(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SpannerStaticExecutors.keepAliveForTesting(Duration.ofMillis(-1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aFieldThatCannotBeReadIsLoggedAndSkipped() {
        try (LogCapture capture = LogCapture.of(SpannerStaticExecutors.class)) {
            assertThat(SpannerStaticExecutors.reach(() -> Holder.class, "MISSING")).isNull();
            assertThat(SpannerStaticExecutors.reach(() -> Holder.class, "NOT_AN_EXECUTOR"))
                    .isNull();
            assertThat(SpannerStaticExecutors.reach(() -> Holder.class, "instanceExecutor"))
                    .isNull();
            assertThat(
                            SpannerStaticExecutors.reach(
                                    () -> {
                                        throw new NoClassDefFoundError("grpc-gcp missing");
                                    },
                                    "SHARED_BACKGROUND_SERVICE"))
                    .isNull();

            assertThat(capture.getMessages())
                    .hasSize(4)
                    .allMatch(m -> m.startsWith("Could not reach grpc-gcp's executor"));
            assertThat(capture.getMessages().get(0)).contains(Holder.class.getName() + ".MISSING");
        }
        assertThat(SpannerStaticExecutors.reach(() -> Holder.class, "EXECUTOR"))
                .isSameAs(Holder.EXECUTOR);
    }

    /** Fields of each shape {@code SpannerStaticExecutors.reach} must tell apart. */
    @SuppressWarnings("unused")
    private static final class Holder {
        private static final ScheduledThreadPoolExecutor EXECUTOR =
                new ScheduledThreadPoolExecutor(1);
        private static final Object NOT_AN_EXECUTOR = new Object();
        private final ScheduledThreadPoolExecutor instanceExecutor = EXECUTOR;
    }

    private static ScheduledThreadPoolExecutor grpcGcpExecutor() throws Exception {
        return read(GcpManagedChannel.class, "SHARED_BACKGROUND_SERVICE");
    }

    private static ScheduledThreadPoolExecutor maintainerExecutor() throws Exception {
        return read(
                Class.forName("com.google.cloud.spanner.MultiplexedSessionDatabaseClient"),
                "MAINTAINER_SERVICE");
    }

    private static ScheduledThreadPoolExecutor read(Class<?> owner, String name) throws Exception {
        Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        return (ScheduledThreadPoolExecutor) field.get(null);
    }
}
