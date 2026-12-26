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

package io.github.flink.gcp.connector.firestore.table.source;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;
import org.apache.flink.util.InstantiationUtil;

import com.google.auth.Credentials;
import com.google.cloud.Timestamp;
import com.google.cloud.firestore.DocumentSnapshot;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.Query;
import com.google.firestore.v1.RunQueryRequest;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.firestore.DatabaseDestination;
import io.github.flink.gcp.connector.firestore.TestDocuments;
import io.github.flink.gcp.connector.firestore.source.FirestoreSource;
import io.github.flink.gcp.connector.firestore.source.FirestoreSourceBuilder;
import io.github.flink.gcp.connector.firestore.source.TestSources;
import io.github.flink.gcp.connector.firestore.source.batch.FirestoreBatchSource;
import io.github.flink.gcp.connector.firestore.source.batch.enumerator.ScriptedQueryPlanner;
import io.github.flink.gcp.connector.firestore.source.batch.reader.QueryPageReader;
import io.github.flink.gcp.connector.firestore.source.serializer.FirestoreDocumentDeserializationSchema;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Where a {@code FULL} cache's load resolves the tracing supplier (ADR-0227). */
class FirestoreFullCacheInputFormatTest {

    /** Rebuilds the planned queries for {@link RecordingPages}, which reads none of them. */
    private static Firestore client;

    @BeforeAll
    static void openClient() {
        client = TestDocuments.offlineClient("p");
    }

    @AfterAll
    static void closeClient() throws Exception {
        client.close();
    }

    /**
     * Flink configures the format it plans every load with once, when the lookup's full cache
     * opens, and reads each load from a copy it deserializes and configures ({@code
     * InputFormatCacheLoader}, Flink 2.2.1 and 1.20.5), so an instance resolved for planning cannot
     * reach the reader: each object resolves its own in {@code configure}, and every load's planner
     * and page reader record into it.
     */
    @Test
    void theFormatAndEachLoadsCopyResolveTheSupplierWhenConfigured() throws Exception {
        SUPPLIER_CALLS.set(0);
        RECORDED.clear();
        ScriptedQueryPlanner.Factory planners = ScriptedQueryPlanner.Factory.answering("orders");
        FirestoreFullCacheInputFormat format =
                format(planners, FirestoreFullCacheInputFormatTest::countedSdk);
        format.configure(new Configuration());
        assertThat(SUPPLIER_CALLS).hasValue(1);

        for (int load = 1; load <= 2; load++) {
            FirestoreFullCacheInputFormat.LoadSplit[] splits = format.createInputSplits(1);
            FirestoreFullCacheInputFormat copy = InstantiationUtil.clone(format);
            copy.configure(new Configuration());
            copy.open(splits[0]);
            try {
                assertThat(copy.reachedEnd()).isTrue();
            } finally {
                copy.close();
            }

            assertThat(SUPPLIER_CALLS).hasValue(1 + load);
            assertThat(planners.minted()).hasSize(load);
            assertThat(planners.minted().get(load - 1).openTelemetries())
                    .containsExactly(Optional.of(SDK));
            assertThat(RECORDED).hasSize(load).allSatisfy(seen -> assertThat(seen).isSameAs(SDK));
        }
    }

    /** Without tracing, every load's planner and page reader are told so. */
    @Test
    void withoutTracingEveryLoadHandsNoInstance() throws Exception {
        RECORDED.clear();
        ScriptedQueryPlanner.Factory planners = ScriptedQueryPlanner.Factory.answering("orders");
        FirestoreFullCacheInputFormat format = format(planners, null);
        format.configure(new Configuration());

        FirestoreFullCacheInputFormat.LoadSplit[] splits = format.createInputSplits(1);
        FirestoreFullCacheInputFormat copy = InstantiationUtil.clone(format);
        copy.configure(new Configuration());
        copy.open(splits[0]);
        try {
            assertThat(copy.reachedEnd()).isTrue();
        } finally {
            copy.close();
        }

        assertThat(planners.minted().get(0).openTelemetries()).containsExactly(Optional.empty());
        assertThat(RECORDED).containsExactly((OpenTelemetry) null);
    }

    /**
     * A no-op instance fails the format's {@code configure}, which Flink calls when the lookup's
     * full cache opens, so the lookup function fails to open before any load is planned or any
     * lookup can read the empty cache.
     */
    @Test
    void aNoOpInstanceFailsConfigureBeforeAnyLoad() {
        ScriptedQueryPlanner.Factory planners = ScriptedQueryPlanner.Factory.answering("orders");
        FirestoreFullCacheInputFormat format = format(planners, OpenTelemetry::noop);

        assertThatThrownBy(() -> format.configure(new Configuration()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no-op tracer provider");
        assertThat(planners.minted()).isEmpty();
    }

    /**
     * A copy whose resolution returns a no-op instance fails its {@code configure}, which Flink
     * calls before it opens the copy, so the copy never takes a page reader.
     */
    @Test
    void aNoOpInstanceForALoadsCopyFailsItsConfigureBeforeItOpens() throws Exception {
        SUPPLIER_CALLS.set(0);
        RECORDED.clear();
        ScriptedQueryPlanner.Factory planners = ScriptedQueryPlanner.Factory.answering("orders");
        FirestoreFullCacheInputFormat format =
                format(planners, FirestoreFullCacheInputFormatTest::sdkThenNoOp);
        format.configure(new Configuration());
        format.createInputSplits(1);
        FirestoreFullCacheInputFormat copy = InstantiationUtil.clone(format);

        assertThatThrownBy(() -> copy.configure(new Configuration()))
                .hasMessageContaining("no-op tracer provider");
        assertThat(SUPPLIER_CALLS).hasValue(2);
        assertThat(RECORDED).isEmpty();
    }

    private static FirestoreFullCacheInputFormat format(
            ScriptedQueryPlanner.Factory planners, @Nullable OpenTelemetrySupplier supplier) {
        FirestoreSourceBuilder<RowData> builder =
                FirestoreSource.<RowData>builder()
                        .database(TestSources.DATABASE)
                        .deserializer(new NoRows())
                        .emulatorEndpoint("localhost:1")
                        .collectionGroup("orders");
        if (supplier != null) {
            builder.enableOpenTelemetryTracing(supplier);
        }
        TestSources.withPlannerFactory(builder, planners);
        return new FirestoreFullCacheInputFormat(
                ((FirestoreBatchSource<RowData>)
                                TestSources.withPageReader(builder, new RecordingPages()).build())
                        .getConfig());
    }

    /** The SDK on the first call, a no-op instance after it. */
    private static OpenTelemetry sdkThenNoOp() {
        return SUPPLIER_CALLS.incrementAndGet() == 1 ? SDK : OpenTelemetry.noop();
    }

    /** One SDK for the whole class: the test only compares it by identity and never exports. */
    private static final OpenTelemetry SDK =
            OpenTelemetrySdk.builder()
                    .setTracerProvider(SdkTracerProvider.builder().build())
                    .build();

    private static final AtomicInteger SUPPLIER_CALLS = new AtomicInteger();

    /**
     * Every instance a deserialized {@link RecordingPages} received; static to outlive the copy.
     * {@code null} stands for none, so the list allows it.
     */
    private static final List<OpenTelemetry> RECORDED = new CopyOnWriteArrayList<>();

    /** The supplier the tracing test takes; a static method reference captures nothing. */
    private static OpenTelemetry countedSdk() {
        SUPPLIER_CALLS.incrementAndGet();
        return SDK;
    }

    /** Answers every page as the end of an empty read, and records the instance it was handed. */
    private static final class RecordingPages implements QueryPageReader {

        private static final long serialVersionUID = 1L;

        @Override
        public Query query(DatabaseDestination database, RunQueryRequest request) {
            return Query.fromProto(client, request);
        }

        @Override
        public List<? extends DocumentSnapshot> read(Query page, Timestamp readTime) {
            return List.of();
        }

        @Override
        public void useCredentials(@Nullable Credentials credentials) {}

        @Override
        public void useOpenTelemetry(@Nullable OpenTelemetry openTelemetry) {
            RECORDED.add(openTelemetry);
        }

        @Override
        public void close() {}
    }

    /** Emits nothing; the loads here read no document. */
    private static final class NoRows implements FirestoreDocumentDeserializationSchema<RowData> {

        private static final long serialVersionUID = 1L;

        @Override
        public void deserialize(DocumentSnapshot document, Collector<RowData> out) {}

        @Override
        public TypeInformation<RowData> getProducedType() {
            return TypeInformation.of(RowData.class);
        }
    }
}
