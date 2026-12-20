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
import com.google.api.gax.tracing.ApiTracerContext;
import com.google.api.gax.tracing.ApiTracerFactory;
import com.google.api.gax.tracing.OpenTelemetryTracingFactory;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import com.google.cloud.bigtable.data.v2.models.Query;
import com.google.cloud.bigtable.data.v2.models.RowMutation;
import com.google.cloud.bigtable.data.v2.models.TableId;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static io.github.flink.gcp.connector.testutils.Awaits.await;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the data client records from gax's tracing factory, against the emulator: the fact behind
 * the connector offering no tracing option (ADR-0225, googleapis/google-cloud-java#15653).
 *
 * <p>The first case fails when a client release starts recording spans from a factory set the
 * documented way, which is the signal to re-examine that record. The second gives the same factory
 * its context by hand and shows spans, so the first case's zero is not an exporter that sees
 * nothing.
 */
class BigtableTracingFactoryITCase extends AbstractBigtableEmulatorITCase {

    /** The artifact the generated Bigtable stub settings declare as their library metadata. */
    private static final String ARTIFACT = "com.google.cloud:google-cloud-bigtable";

    /** The attempt spans of the two calls each case makes. */
    private static final List<String> ATTEMPTS =
            List.of("Bigtable/MutateRow/attempt", "Bigtable/ReadRows/attempt");

    @Test
    void aTracingFactorySetTheDocumentedWayRecordsNoSpans() throws Exception {
        // Nothing to wait for: a client that did record would already have finished the scan's
        // spans, which end before its stream completes.
        List<SpanData> spans =
                spansOfOneWriteAndOneScan(
                        "tracing-plain", OpenTelemetryTracingFactory::new, finished -> true);

        assertThat(spans)
                .as(
                        "the client now records spans from a plain tracing factory: supersede"
                                + " ADR-0225 (googleapis/google-cloud-java#15653, #2576, #2577)")
                .isEmpty();
    }

    @Test
    void theSameFactoryGivenItsContextByHandRecordsSpans() throws Exception {
        List<SpanData> spans =
                spansOfOneWriteAndOneScan(
                        "tracing-contextualized",
                        openTelemetry ->
                                new OpenTelemetryTracingFactory(openTelemetry)
                                        .withContext(
                                                ApiTracerContext.newBuilder()
                                                        .setLibraryMetadata(
                                                                LibraryMetadata.newBuilder()
                                                                        .setArtifactName(ARTIFACT)
                                                                        .build())
                                                        .build()),
                        finished -> attemptNames(finished).containsAll(ATTEMPTS));

        // A transparent retry would add an attempt span, so the names are asserted, not a count.
        assertThat(attemptNames(spans)).containsAll(ATTEMPTS);
    }

    private static List<String> attemptNames(List<SpanData> spans) {
        return spans.stream()
                .filter(span -> span.getKind() == SpanKind.CLIENT)
                .map(SpanData::getName)
                .collect(Collectors.toList());
    }

    /**
     * Opens a data client through the connector's own settings and client factory, with the given
     * tracing factory on its stub settings, and returns the spans one {@code MutateRow} and one
     * {@code ReadRows} finish, once {@code settled} accepts them.
     *
     * <p>The wait is there because the client completes a write's future when the response arrives,
     * before the attempt ends and its tracer is told, so the call can return before its spans
     * finish.
     */
    private static List<SpanData> spansOfOneWriteAndOneScan(
            String tableId,
            Function<OpenTelemetry, ApiTracerFactory> tracerFactory,
            Predicate<List<SpanData>> settled)
            throws Exception {
        TableDestination table = createTable(tableId);
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        try (OpenTelemetrySdk openTelemetry =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(
                                SdkTracerProvider.builder()
                                        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                                        .build())
                        .build()) {
            BigtableDataSettings.Builder settings =
                    BigtableDataClients.settings(
                            table,
                            null,
                            ClientEndpoint.emulator(
                                    EmulatorEndpoint.parse(emulatorEndpoint(), "emulatorEndpoint")),
                            null);
            settings.stubSettings().setTracerFactory(tracerFactory.apply(openTelemetry));
            TableId id = TableId.of(table.getTable());
            try (GrpcEventLoops.LeasedClient<BigtableDataClient> leased =
                    BigtableClients.openData(settings)) {
                leased.client().mutateRow(RowMutation.create(id, "k").setCell(FAMILY, "q", "v"));
                assertThat(leased.client().readRows(Query.create(id))).hasSize(1);
            }
            await(
                    "the expected spans to finish",
                    Duration.ofSeconds(10),
                    () -> settled.test(exporter.getFinishedSpanItems()),
                    () -> "finished spans: " + exporter.getFinishedSpanItems());
            return exporter.getFinishedSpanItems();
        }
    }
}
