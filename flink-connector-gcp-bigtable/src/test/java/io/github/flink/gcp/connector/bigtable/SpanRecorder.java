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

package io.github.flink.gcp.connector.bigtable;

import io.github.flink.gcp.connector.testutils.Awaits;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.ReadWriteSpan;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.SpanProcessor;
import io.opentelemetry.sdk.trace.data.SpanData;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * An OpenTelemetry SDK that counts the spans a client starts, keeps the ones it ends, and can throw
 * at one point of every span, as a faulty user {@code SpanProcessor} would.
 */
public final class SpanRecorder implements AutoCloseable {

    /** Where the processor throws. */
    public enum Fault {
        NONE,
        OPERATION_START,
        ATTEMPT_START,
        ATTEMPT_END,
        OPERATION_END
    }

    private final Fault fault;
    private final List<SpanData> ended = new CopyOnWriteArrayList<>();
    private final AtomicInteger started = new AtomicInteger();
    private final AtomicInteger sessionAttempts = new AtomicInteger();
    private final AtomicInteger thrown = new AtomicInteger();
    private final OpenTelemetrySdk sdk;

    public SpanRecorder() {
        this(Fault.NONE);
    }

    public SpanRecorder(Fault fault) {
        this.fault = fault;
        this.sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(
                                SdkTracerProvider.builder()
                                        .addSpanProcessor(new Processor())
                                        .build())
                        .build();
    }

    /** Returns the instance to hand to a client or a supplier. */
    public OpenTelemetry openTelemetry() {
        return sdk;
    }

    /** Returns how many spans were started. */
    public int started() {
        return started.get();
    }

    /**
     * Returns how many attempts the client started on its session path, which it runs through its
     * {@code RetryingVRpc} and the classes around it; no attribute of a span tells the paths apart.
     */
    public int sessionAttempts() {
        return sessionAttempts.get();
    }

    /** Returns how often the fault fired. */
    public int thrown() {
        return thrown.get();
    }

    /** Returns the spans ended so far. */
    public List<SpanData> ended() {
        return List.copyOf(ended);
    }

    /** Returns the names of the attempt spans ended so far. */
    public List<String> attempts() {
        return ended.stream()
                .map(SpanData::getName)
                .filter(SpanRecorder::isAttempt)
                .collect(Collectors.toList());
    }

    /** Returns how many operations the attempts ended so far belong to; a retry adds none. */
    public long attemptedOperations() {
        return ended.stream()
                .filter(span -> isAttempt(span.getName()))
                .map(SpanData::getParentSpanId)
                .distinct()
                .count();
    }

    /**
     * Waits until every started span has ended and returns them. The client completes a call's
     * future before it tells the tracer that the operation ended, so a call can return first.
     */
    public List<SpanData> awaitAllEnded() throws Exception {
        Awaits.await(
                "every started span to end",
                Duration.ofSeconds(10),
                () -> started.get() > 0 && ended.size() == started.get(),
                () -> "started " + started + ", ended: " + ended);
        return ended();
    }

    /** Forgets every span so far, which must all have {@link #awaitAllEnded() ended}. */
    public void reset() {
        ended.clear();
        started.set(0);
        sessionAttempts.set(0);
    }

    @Override
    public void close() {
        sdk.close();
    }

    private static boolean isAttempt(String name) {
        return name.endsWith("/attempt");
    }

    private static boolean onSessionPath() {
        return StackWalker.getInstance()
                .walk(frames -> frames.anyMatch(frame -> frame.getClassName().contains("VRpc")));
    }

    private final class Processor implements SpanProcessor {

        @Override
        public void onStart(Context parent, ReadWriteSpan span) {
            started.incrementAndGet();
            if (isAttempt(span.getName()) && onSessionPath()) {
                sessionAttempts.incrementAndGet();
            }
            fire(isAttempt(span.getName()) ? Fault.ATTEMPT_START : Fault.OPERATION_START);
        }

        @Override
        public boolean isStartRequired() {
            return true;
        }

        @Override
        public void onEnd(ReadableSpan span) {
            ended.add(span.toSpanData());
            fire(isAttempt(span.getName()) ? Fault.ATTEMPT_END : Fault.OPERATION_END);
        }

        @Override
        public boolean isEndRequired() {
            return true;
        }

        private void fire(Fault point) {
            if (point == fault) {
                thrown.incrementAndGet();
                throw new IllegalStateException("probe " + point);
            }
        }
    }
}
