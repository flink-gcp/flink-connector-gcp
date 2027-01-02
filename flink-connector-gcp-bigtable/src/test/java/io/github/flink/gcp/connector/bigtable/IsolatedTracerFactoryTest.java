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

import com.google.api.gax.rpc.LibraryMetadata;
import com.google.api.gax.tracing.ApiTracer;
import com.google.api.gax.tracing.ApiTracerContext;
import com.google.api.gax.tracing.ApiTracerFactory;
import com.google.api.gax.tracing.ApiTracerFactory.OperationType;
import com.google.api.gax.tracing.BaseApiTracer;
import com.google.api.gax.tracing.BaseApiTracerFactory;
import com.google.api.gax.tracing.SpanName;
import io.github.flink.gcp.connector.testutils.LogCapture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/** Tests that no failure of a wrapped tracer factory leaves {@link IsolatedTracerFactory}. */
class IsolatedTracerFactoryTest {

    private static final SpanName SPAN = SpanName.of("Bigtable", "ReadRows");

    private static final ApiTracerContext CONTEXT =
            ApiTracerContext.newBuilder().setLibraryMetadata(LibraryMetadata.empty()).build();

    /**
     * A method gax adds with a default body would otherwise be inherited silently: the wrapper
     * would neither guard it nor pass it on. This fails on the client upgrade that brings one.
     */
    @Test
    void bothClassesDeclareEveryMethodOfTheirInterface() {
        assertThat(signatures(IsolatedTracerFactory.IsolatedTracer.class.getDeclaredMethods()))
                .as("declare and guard every ApiTracer method")
                .containsAll(signatures(ApiTracer.class.getMethods()));
        assertThat(signatures(IsolatedTracerFactory.class.getDeclaredMethods()))
                .as("declare every ApiTracerFactory method")
                .containsAll(signatures(ApiTracerFactory.class.getMethods()));
    }

    @ParameterizedTest
    @MethodSource("tracerCallbacks")
    void aThrowingCallbackIsPassedOnAndItsFailureDropped(Method callback) throws Exception {
        List<Call> calls = new ArrayList<>();
        Object[] arguments = arguments(callback);
        ApiTracer tracer =
                new IsolatedTracerFactory(returning(throwing(calls)))
                        .newTracer(BaseApiTracer.getInstance(), SPAN, OperationType.Unary);

        Object first = callback.invoke(tracer, arguments);
        // A tracer that failed keeps being called: its last callbacks end its spans.
        callback.invoke(tracer, arguments);

        Call expected = new Call(signature(callback), Arrays.asList(arguments));
        assertThat(calls).containsExactly(expected, expected);
        if (callback.getReturnType() != void.class) {
            assertThatCode(((ApiTracer.Scope) first)::close).doesNotThrowAnyException();
        }
    }

    static Stream<Method> tracerCallbacks() {
        return Arrays.stream(ApiTracer.class.getMethods())
                .filter(method -> !Modifier.isStatic(method.getModifiers()));
    }

    @Test
    void aScopeThatThrowsOnCloseDoesNotReachTheClient() {
        List<String> closes = new ArrayList<>();
        ApiTracer tracer =
                new IsolatedTracerFactory(
                                returning(
                                        new BaseApiTracer() {
                                            @Override
                                            public Scope inScope() {
                                                return () -> {
                                                    closes.add("close");
                                                    throw new IllegalStateException("scope");
                                                };
                                            }
                                        }))
                        .newTracer(BaseApiTracer.getInstance(), SPAN, OperationType.Unary);

        assertThatCode(() -> tracer.inScope().close()).doesNotThrowAnyException();
        assertThat(closes).containsExactly("close");
    }

    @Test
    void aFactoryThatThrowsOrReturnsNullYieldsATracerThatDoesNothing() {
        for (ApiTracerFactory delegate :
                List.of(
                        returning(null),
                        new BaseApiTracerFactory() {
                            @Override
                            public ApiTracer newTracer(
                                    ApiTracer parent, SpanName name, OperationType type) {
                                throw new IllegalStateException("factory");
                            }

                            @Override
                            public ApiTracer newTracer(ApiTracer parent, ApiTracerContext context) {
                                throw new IllegalStateException("factory");
                            }
                        })) {
            IsolatedTracerFactory factory = new IsolatedTracerFactory(delegate);

            assertThat(factory.newTracer(null, SPAN, OperationType.Unary))
                    .isSameAs(BaseApiTracer.getInstance());
            assertThat(factory.newTracer(null, CONTEXT)).isSameAs(BaseApiTracer.getInstance());
        }
    }

    @Test
    void gaxCannotReplaceTheGuardWithAContextualizedDelegate() {
        IsolatedTracerFactory factory = new IsolatedTracerFactory(returning(null));

        assertThat(factory.needsContext()).isFalse();
        assertThat(factory.withContext(CONTEXT)).isSameAs(factory);
    }

    @Test
    void onlyTheFirstFailureOfAFactoryIsLogged() {
        try (LogCapture capture = LogCapture.of(IsolatedTracerFactory.class)) {
            IsolatedTracerFactory factory =
                    new IsolatedTracerFactory(returning(throwing(new ArrayList<>())));
            for (int i = 0; i < 3; i++) {
                ApiTracer tracer = factory.newTracer(null, SPAN, OperationType.Unary);
                tracer.operationSucceeded();
                tracer.inScope().close();
            }

            assertThat(capture.getEvents()).hasSize(1);
            assertThat(capture.getEvents().get(0).getThrowable())
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    /** A rethrown one could leave a call that never completes, with nothing logged. */
    @Test
    void anErrorFatalToTheJvmIsLoggedEveryTimeAndKeptFromTheClient() {
        for (Error fatal : List.of(new InternalError("probe"), new OutOfMemoryError("probe"))) {
            try (LogCapture capture =
                    LogCapture.of(IsolatedTracerFactory.class, LogCapture.Level.ERROR)) {
                ApiTracer tracer =
                        new IsolatedTracerFactory(
                                        returning(
                                                new BaseApiTracer() {
                                                    @Override
                                                    public void attemptSucceeded() {
                                                        throw fatal;
                                                    }
                                                }))
                                .newTracer(null, SPAN, OperationType.Unary);

                tracer.attemptSucceeded();
                tracer.attemptSucceeded();

                assertThat(capture.getEvents())
                        .hasSize(2)
                        .allSatisfy(event -> assertThat(event.getThrowable()).isSameAs(fatal));
            }
        }
    }

    /** Every callback records its name and arguments and throws. */
    private static ApiTracer throwing(List<Call> calls) {
        return (ApiTracer)
                Proxy.newProxyInstance(
                        IsolatedTracerFactoryTest.class.getClassLoader(),
                        new Class<?>[] {ApiTracer.class},
                        (proxy, method, arguments) -> {
                            calls.add(
                                    new Call(
                                            signature(method),
                                            arguments == null
                                                    ? List.of()
                                                    : Arrays.asList(arguments)));
                            throw new IllegalStateException(method.getName());
                        });
    }

    private static ApiTracerFactory returning(ApiTracer tracer) {
        return new BaseApiTracerFactory() {
            @Override
            public ApiTracer newTracer(ApiTracer parent, SpanName name, OperationType type) {
                return tracer;
            }

            @Override
            public ApiTracer newTracer(ApiTracer parent, ApiTracerContext context) {
                return tracer;
            }
        };
    }

    private static Object[] arguments(Method method) {
        return Arrays.stream(method.getParameterTypes())
                .map(IsolatedTracerFactoryTest::argument)
                .toArray();
    }

    /** A value other than the type's default, so that one the guard drops or replaces shows. */
    private static Object argument(Class<?> type) {
        if (type == int.class) {
            return 7;
        }
        if (type == long.class) {
            return 7L;
        }
        if (type == String.class || type == Object.class) {
            return "probe";
        }
        if (type == Map.class) {
            return Map.of("key", "value");
        }
        if (type == Throwable.class) {
            return new IllegalStateException("argument");
        }
        if (type == java.time.Duration.class) {
            return java.time.Duration.ofMillis(7);
        }
        if (type == org.threeten.bp.Duration.class) {
            return org.threeten.bp.Duration.ofMillis(7);
        }
        throw new AssertionError("no value for a parameter of type " + type);
    }

    private record Call(String signature, List<Object> arguments) {}

    private static List<String> signatures(Method[] methods) {
        return Arrays.stream(methods)
                .filter(method -> !Modifier.isStatic(method.getModifiers()))
                .filter(method -> !method.isSynthetic())
                .map(IsolatedTracerFactoryTest::signature)
                .collect(Collectors.toList());
    }

    private static String signature(Method method) {
        return method.getName() + Arrays.toString(method.getParameterTypes());
    }
}
