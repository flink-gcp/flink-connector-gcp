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

import com.google.cloud.spanner.SpannerOptions;

import java.lang.reflect.Method;

/**
 * Undoes the client library's once-per-JVM choice of tracing framework between tests.
 *
 * <p>Test classes share a JVM, and any of them that builds a plain {@code SpannerOptions} makes the
 * choice OpenCensus for all that follow, so a test of tracing states its starting point. The
 * library offers the reset to its own tests only, hence the reflection.
 */
public final class TracingFramework {

    private TracingFramework() {}

    /** Returns to the state of a JVM that has built no {@code SpannerOptions}. */
    public static void reset() {
        try {
            Method reset = SpannerOptions.class.getDeclaredMethod("resetActiveTracingFramework");
            reset.setAccessible(true);
            reset.invoke(null);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("The client library's reset has moved", e);
        }
    }
}
