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

package io.github.flink.gcp.connector.bigtable.table.function;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.table.api.DataTypes;

import com.google.bigtable.v2.ReadModifyWriteRowRequest;
import io.github.flink.gcp.connector.bigtable.RecordingBigtableService;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.lang.reflect.Proxy;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static io.github.flink.gcp.connector.bigtable.table.function.SqlWriteTemplateTest.compile;
import static io.github.flink.gcp.connector.bigtable.table.function.SqlWriteTemplateTest.increment;
import static io.github.flink.gcp.connector.bigtable.table.function.SqlWriteTemplateTest.input;
import static io.github.flink.gcp.connector.bigtable.table.function.SqlWriteTemplateTest.setting;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A SQL write function configured with {@code authorized-view-id} sends its request through the
 * view, under its application profile, over the production client path against a recording service;
 * the emulator refuses every view-scoped request.
 */
class SqlWriteRuntimeAuthorizedViewTest {

    @Test
    void theRuntimeSendsItsRequestThroughTheConfiguredView() throws Exception {
        assertThat(sent("v"))
                .isEqualTo(
                        List.of(
                                "",
                                "projects/project/instances/instance/tables/table/authorizedViews/v",
                                "profile"));
        assertThat(sent(null))
                .isEqualTo(
                        List.of("projects/project/instances/instance/tables/table", "", "profile"));
    }

    /** Returns the sent request's table name, authorized view name and app profile, in order. */
    private static List<String> sent(@Nullable String view) throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            Configuration config = increment();
            setting(config, "app-profile-id", "profile");
            setting(config, "emulator-endpoint", service.endpointText());
            if (view != null) {
                setting(config, "authorized-view-id", view);
            }
            SqlWriteRuntime runtime =
                    new SqlWriteRuntime(compile(config, false, DataTypes.BIGINT()));
            runtime.openWithMetrics(new UnregisteredMetricsGroup());
            try {
                CompletableFuture<Collection<Object>> answer = new CompletableFuture<>();
                runtime.asyncInvoke(input(1L), resultFuture(answer));
                answer.get(30, TimeUnit.SECONDS);
            } finally {
                runtime.close();
            }
            ReadModifyWriteRowRequest request =
                    service.requests(ReadModifyWriteRowRequest.class).get(0);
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
