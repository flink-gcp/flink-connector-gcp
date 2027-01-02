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

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.Preconditions;

import com.google.api.gax.tracing.ApiTracer;
import com.google.api.gax.tracing.ApiTracerContext;
import com.google.api.gax.tracing.ApiTracerFactory;
import com.google.api.gax.tracing.BaseApiTracer;
import com.google.api.gax.tracing.BaseApiTracerFactory;
import com.google.api.gax.tracing.SpanName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Keeps a failure of the tracer factory it wraps, such as one a user's {@code SpanProcessor}
 * throws, from reaching the Bigtable data client (ADR-0230).
 *
 * <p>The data client calls its tracers in list order with no guard, and the one set on its settings
 * comes before the recorder that feeds the Flink client metrics. A tracer that throws therefore
 * fails the call and costs the metrics their callback, and one that throws as a {@code MutateRows}
 * attempt starts leaves the call's future incomplete for good, which would hang a checkpoint.
 *
 * <p>A tracer that failed is still called for the rest of its operation, because the callbacks that
 * end its spans come last. The first failure of each factory, and so of each client, is logged and
 * the later ones are not: a processor that throws throws on every span. An error fatal to the JVM
 * is logged every time.
 *
 * <p>Both classes declare every method of the interface they implement, including the ones gax
 * defaults, so that none reaches the client unguarded or is lost; a test holds that, and fails on
 * the client upgrade that adds one.
 */
@Internal
final class IsolatedTracerFactory extends BaseApiTracerFactory {

    private static final Logger LOG = LoggerFactory.getLogger(IsolatedTracerFactory.class);

    private final ApiTracerFactory delegate;
    private final AtomicBoolean failureLogged = new AtomicBoolean();

    /**
     * Creates the factory.
     *
     * @param delegate the factory to isolate, already given the context it needs
     */
    IsolatedTracerFactory(ApiTracerFactory delegate) {
        this.delegate = Preconditions.checkNotNull(delegate, "delegate must not be null");
    }

    @Override
    public ApiTracer newTracer(ApiTracer parent, SpanName spanName, OperationType operationType) {
        return isolated(() -> delegate.newTracer(parent, spanName, operationType));
    }

    @Override
    public ApiTracer newTracer(ApiTracer parent, ApiTracerContext tracerContext) {
        return isolated(() -> delegate.newTracer(parent, tracerContext));
    }

    /** The delegate has its context, so gax must not ask for another. */
    @Override
    public boolean needsContext() {
        return false;
    }

    /** Returns this factory: a context given now would replace the guard with a bare delegate. */
    @Override
    public ApiTracerFactory withContext(ApiTracerContext context) {
        return this;
    }

    private ApiTracer isolated(Supplier<ApiTracer> tracer) {
        try {
            return new IsolatedTracer(tracer.get());
        } catch (Throwable t) {
            suppress(t);
            return BaseApiTracer.getInstance();
        }
    }

    private void suppress(Throwable t) {
        if (ExceptionUtils.isJvmFatalOrOutOfMemoryError(t)) {
            // Not rethrown: that can leave the same incomplete future, and gax catches it at an
            // attempt's start, so no handler of fatal errors would see it there either.
            LOG.error("OpenTelemetry tracing of a Bigtable data client met a fatal error.", t);
            return;
        }
        if (failureLogged.compareAndSet(false, true)) {
            LOG.warn(
                    "OpenTelemetry tracing of a Bigtable data client failed. The client's calls are"
                            + " not affected, but spans can be missing or incomplete. Later"
                            + " failures of this client's tracing are not logged, unless fatal to"
                            + " the JVM.",
                    t);
        }
    }

    /** One operation's tracer, every callback of which is guarded. */
    final class IsolatedTracer extends BaseApiTracer {

        private final ApiTracer tracer;

        private IsolatedTracer(ApiTracer tracer) {
            this.tracer = Preconditions.checkNotNull(tracer, "tracer must not be null");
        }

        private void guard(Runnable callback) {
            try {
                callback.run();
            } catch (Throwable t) {
                suppress(t);
            }
        }

        @Override
        public Scope inScope() {
            try {
                Scope scope = tracer.inScope();
                return () -> guard(scope::close);
            } catch (Throwable t) {
                suppress(t);
                return BaseApiTracer.getInstance().inScope();
            }
        }

        @Override
        public void operationSucceeded() {
            guard(tracer::operationSucceeded);
        }

        @Override
        public void operationCancelled() {
            guard(tracer::operationCancelled);
        }

        @Override
        public void operationFailed(Throwable error) {
            guard(() -> tracer.operationFailed(error));
        }

        @Override
        public void connectionSelected(String id) {
            guard(() -> tracer.connectionSelected(id));
        }

        @Override
        @SuppressWarnings("deprecation")
        public void attemptStarted(int attemptNumber) {
            guard(() -> tracer.attemptStarted(attemptNumber));
        }

        @Override
        public void attemptStarted(Object request, int attemptNumber) {
            guard(() -> tracer.attemptStarted(request, attemptNumber));
        }

        @Override
        public void attemptSucceeded() {
            guard(tracer::attemptSucceeded);
        }

        @Override
        public void attemptCancelled() {
            guard(tracer::attemptCancelled);
        }

        @Override
        @SuppressWarnings("deprecation")
        public void attemptFailed(Throwable error, org.threeten.bp.Duration delay) {
            guard(() -> tracer.attemptFailed(error, delay));
        }

        @Override
        public void attemptFailedDuration(Throwable error, Duration delay) {
            guard(() -> tracer.attemptFailedDuration(error, delay));
        }

        @Override
        public void attemptFailedRetriesExhausted(Throwable error) {
            guard(() -> tracer.attemptFailedRetriesExhausted(error));
        }

        @Override
        public void attemptPermanentFailure(Throwable error) {
            guard(() -> tracer.attemptPermanentFailure(error));
        }

        @Override
        public void lroStartFailed(Throwable error) {
            guard(() -> tracer.lroStartFailed(error));
        }

        @Override
        public void lroStartSucceeded() {
            guard(tracer::lroStartSucceeded);
        }

        @Override
        public void responseReceived() {
            guard(tracer::responseReceived);
        }

        @Override
        public void responseHeadersReceived(Map<String, Object> headers) {
            guard(() -> tracer.responseHeadersReceived(headers));
        }

        @Override
        public void requestSent() {
            guard(tracer::requestSent);
        }

        @Override
        public void batchRequestSent(long elementCount, long requestSize) {
            guard(() -> tracer.batchRequestSent(elementCount, requestSize));
        }

        @Override
        public void injectTraceContext(Map<String, String> carrier) {
            guard(() -> tracer.injectTraceContext(carrier));
        }

        @Override
        public void requestUrlResolved(String requestUrl) {
            guard(() -> tracer.requestUrlResolved(requestUrl));
        }
    }
}
