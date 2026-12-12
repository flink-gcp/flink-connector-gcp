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

package io.github.flink.gcp.connector.bigtable.sink.conditional;

import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.streaming.api.functions.async.ResultFuture;

import com.google.bigtable.v2.CheckAndMutateRowRequest;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.bigtable.RecordingBigtableService;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.lang.reflect.Proxy;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The conditional sink and Async I/O builders carry an authorized view to the requests they send.
 * The async runtime, which the read-modify-write Async I/O and the SQL write functions share, is
 * run through the production client path against a recording service, because the emulator refuses
 * every view-scoped request; the application profile is asserted beside the view, because the two
 * are adjacent strings a swap would exchange without a compile error.
 */
class ConditionalAuthorizedViewTest {

    private static final TableDestination TABLE = TableDestination.of("p", "i", "t");

    private static final ConditionalSerializationSchema<String> SERIALIZER =
            (input, context) ->
                    ConditionalRequest.of(
                            ByteString.copyFromUtf8(input),
                            ConditionalFilter.rowExists(),
                            List.of(),
                            List.of(ConditionalMutation.deleteRow()));

    @Test
    void theAsyncRuntimeSendsItsRequestThroughTheView() throws Exception {
        assertThat(sent("v"))
                .isEqualTo(
                        List.of(
                                "",
                                "projects/p/instances/i/tables/t/authorizedViews/v",
                                "profile"));
        assertThat(sent(null)).isEqualTo(List.of("projects/p/instances/i/tables/t", "", "profile"));
    }

    @Test
    void theSinkBuilderCarriesTheViewBesideTheProfile() {
        BigtableConditionalSink<String> sink =
                BigtableConditionalSink.<String>builder()
                        .table(TABLE)
                        .serializer(SERIALIZER)
                        .appProfileId("profile")
                        .authorizedViewId("v")
                        .build();

        assertThat(sink.getConfig().getAuthorizedViewId()).isEqualTo("v");
        assertThat(sink.getConfig().getAppProfileId()).isEqualTo("profile");
    }

    @Test
    void bothBuildersRejectAViewIdThatIsNotAPathComponent() {
        assertThatThrownBy(() -> BigtableConditionalSink.<String>builder().authorizedViewId("a/b"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("authorizedViewId must not contain '/': 'a/b'");
        assertThatThrownBy(() -> BigtableConditionalAsync.<String>builder().authorizedViewId(" "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("authorizedViewId must not be blank");
    }

    /** Returns the sent request's table name, authorized view name and app profile, in order. */
    private static List<String> sent(@Nullable String view) throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            BigtableConditionalAsyncBuilder<String> builder =
                    BigtableConditionalAsync.<String>builder()
                            .table(TABLE)
                            .serializer(SERIALIZER)
                            .appProfileId("profile")
                            .emulatorEndpoint(service.endpoint());
            if (view != null) {
                builder.authorizedViewId(view);
            }
            ConditionalFunction<String> function = builder.build().function();
            function.openWithMetrics(new UnregisteredMetricsGroup());
            try {
                CompletableFuture<Collection<Object>> answer = new CompletableFuture<>();
                function.asyncInvoke("k", resultFuture(answer));
                answer.get(30, TimeUnit.SECONDS);
            } finally {
                function.close();
            }
            CheckAndMutateRowRequest request =
                    service.requests(CheckAndMutateRowRequest.class).get(0);
            return List.of(
                    request.getTableName(),
                    request.getAuthorizedViewName(),
                    request.getAppProfileId());
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> ResultFuture<T> resultFuture(CompletableFuture<Collection<Object>> answer) {
        return (ResultFuture<T>)
                Proxy.newProxyInstance(
                        ResultFuture.class.getClassLoader(),
                        new Class<?>[] {ResultFuture.class},
                        (proxy, method, arguments) -> {
                            switch (method.getName()) {
                                case "complete":
                                    answer.complete((Collection<Object>) arguments[0]);
                                    return null;
                                case "completeExceptionally":
                                    answer.completeExceptionally((Throwable) arguments[0]);
                                    return null;
                                default:
                                    throw new UnsupportedOperationException(method.getName());
                            }
                        });
    }
}
