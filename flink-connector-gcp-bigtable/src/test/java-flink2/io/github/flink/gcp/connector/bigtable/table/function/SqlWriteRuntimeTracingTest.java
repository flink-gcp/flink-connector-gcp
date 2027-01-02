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
import org.apache.flink.table.api.DataTypes;

import io.github.flink.gcp.connector.bigtable.RecordingBigtableService;
import io.github.flink.gcp.connector.bigtable.SpanRecorder;
import io.opentelemetry.api.GlobalOpenTelemetry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static io.github.flink.gcp.connector.bigtable.table.function.SqlWriteRuntimeAuthorizedViewTest.resultFuture;
import static io.github.flink.gcp.connector.bigtable.table.function.SqlWriteTemplateTest.compile;
import static io.github.flink.gcp.connector.bigtable.table.function.SqlWriteTemplateTest.increment;
import static io.github.flink.gcp.connector.bigtable.table.function.SqlWriteTemplateTest.input;
import static io.github.flink.gcp.connector.bigtable.table.function.SqlWriteTemplateTest.setting;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A SQL write function configured with {@code opentelemetry-tracing.enabled} records its call into
 * the global OpenTelemetry instance, and refuses to open where none was registered.
 */
@Timeout(60)
class SqlWriteRuntimeTracingTest {

    @BeforeEach
    @AfterEach
    void resetGlobalInstance() {
        GlobalOpenTelemetry.resetForTest();
    }

    @Test
    void theFunctionRecordsIntoTheGlobalInstanceOnlyWhenTheSettingIsOn() throws Exception {
        try (SpanRecorder spans = new SpanRecorder()) {
            GlobalOpenTelemetry.set(spans.openTelemetry());

            invoke(false);
            assertThat(spans.started()).isZero();

            invoke(true);
            spans.awaitAllEnded();
            assertThat(spans.attempts()).containsExactly("Bigtable/ReadModifyWriteRow/attempt");
        }
    }

    @Test
    void theFunctionRefusesToOpenWithoutAGlobalInstance() {
        assertThatThrownBy(() -> invoke(true))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider");
    }

    private static void invoke(boolean tracing) throws Exception {
        try (RecordingBigtableService service = new RecordingBigtableService()) {
            Configuration config = increment();
            setting(config, "emulator-endpoint", service.endpointText());
            setting(config, "opentelemetry-tracing.enabled", Boolean.toString(tracing));
            SqlWriteRuntime runtime =
                    new SqlWriteRuntime(compile(config, false, DataTypes.BIGINT()));
            try {
                runtime.openWithMetrics(new UnregisteredMetricsGroup());
                CompletableFuture<Collection<Object>> answer = new CompletableFuture<>();
                runtime.asyncInvoke(input(1L), resultFuture(answer));
                answer.get(30, TimeUnit.SECONDS);
            } finally {
                runtime.close();
            }
        }
    }
}
