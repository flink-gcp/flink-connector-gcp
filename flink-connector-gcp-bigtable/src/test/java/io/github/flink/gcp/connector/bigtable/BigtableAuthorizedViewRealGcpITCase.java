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

import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.bigtable.admin.v2.AuthorizedView;
import com.google.cloud.bigtable.data.v2.models.Filters;
import com.google.cloud.bigtable.data.v2.models.Mutation;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.cloud.bigtable.data.v2.models.Row;
import com.google.cloud.bigtable.data.v2.models.RowCell;
import com.google.cloud.bigtable.data.v2.models.RowMutationEntry;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.bigtable.sink.BigtableWriterOptions;
import io.github.flink.gcp.connector.bigtable.sink.mutaterows.writer.DefaultMutationBatcherFactory;
import io.github.flink.gcp.connector.bigtable.sink.mutaterows.writer.MutationBatcher;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.BigtableRequestOptions;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.writer.CheckAndMutateRowRequest;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.writer.DefaultSingleRowClientFactory;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.writer.ReadModifyWriteRowRequest;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.writer.SingleRowClient;
import io.github.flink.gcp.connector.bigtable.source.readrows.enumerator.DataClientRowKeySampler;
import io.github.flink.gcp.connector.bigtable.source.readrows.enumerator.RowKeySample;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.DataClientRowStreamOpener;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.MeasuredRow;
import io.github.flink.gcp.connector.bigtable.source.readrows.reader.RowStream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Reads and writes through an authorized view as a principal granted only the view (#1997,
 * ADR-0217): what neither the emulator, which implements no view RPC, nor the E2E account, which
 * reaches every table, can show.
 *
 * <p>The principal is {@code e2e-bigtable-view-only}, which OpenTofu provisions with no role
 * (#2473). This class grants it {@code roles/bigtable.reader} on a view of one table, which it only
 * reads, and {@code roles/bigtable.user} on two views of another, which it writes, all in its own
 * ephemeral instance, and runs the connector's own read and write components as it through
 * in-memory impersonation: the connector's key-file setting takes service-account keys only, and
 * this repository creates none.
 *
 * <p>Each view exposes the rows prefixed {@code a} and the {@code cf} family; each table also holds
 * a {@code b} row and a {@code secret} family the view leaves out. Every refusal the service makes
 * here is {@code PERMISSION_DENIED}, which the sinks treat as a job failure rather than a rejected
 * record.
 */
@Tag("gated")
@EnabledIfEnvironmentVariable(named = "BIGTABLE_IT_PROJECT", matches = ".+")
class BigtableAuthorizedViewRealGcpITCase extends AbstractBigtableRealGcpITCase {

    private static final Logger LOG =
            LoggerFactory.getLogger(BigtableAuthorizedViewRealGcpITCase.class);

    private static final String VIEW = "view";
    private static final String SECRET = "secret";
    private static final String QUALIFIER_VIEW = "qualifier-view";
    private static final Duration GRANT_PROPAGATION = Duration.ofMinutes(3);

    /** Read by the scan tests and never written, so their expectations hold in any order. */
    private static TableDestination readTable;

    /** Written by the write tests. */
    private static TableDestination writeTable;

    private static CredentialsProvider viewOnly;

    @BeforeAll
    static void createViewsAndGrantThem() throws Exception {
        String principal = "e2e-bigtable-view-only@" + PROJECT + ".iam.gserviceaccount.com";
        // The source needs only roles/bigtable.reader on its view; the sinks need
        // roles/bigtable.user.
        readTable = tableWithView("view-read", principal, "roles/bigtable.reader");
        writeTable = tableWithView("view-write", principal, "roles/bigtable.user");
        // A second view of the write table exposes only the cf qualifiers prefixed q.
        createAuthorizedView(
                writeTable,
                QUALIFIER_VIEW,
                AuthorizedView.SubsetView.newBuilder()
                        .addRowPrefixes(ByteString.copyFromUtf8("a"))
                        .putFamilySubsets(
                                FAMILY,
                                AuthorizedView.FamilySubsets.newBuilder()
                                        .addQualifierPrefixes(ByteString.copyFromUtf8("q"))
                                        .build())
                        .build());
        grantOnAuthorizedView(
                writeTable, QUALIFIER_VIEW, "roles/bigtable.user", "serviceAccount:" + principal);
        mutateRow(
                writeTable,
                ByteString.copyFromUtf8("a9"),
                mutation -> mutation.setCell(SECRET, "q", "hidden only"));
        viewOnly =
                FixedCredentialsProvider.create(
                        ImpersonatedCredentials.newBuilder()
                                .setSourceCredentials(GoogleCredentials.getApplicationDefault())
                                .setTargetPrincipal(principal)
                                .setScopes(
                                        List.of("https://www.googleapis.com/auth/cloud-platform"))
                                .build());
        awaitGrant(() -> scan(readTable, VIEW, null));
        awaitGrant(() -> scan(writeTable, VIEW, null));
        // The write tests assume the grant has reached the write path too; a0 is asserted nowhere.
        awaitGrant(() -> writeBatch(RowMutationEntry.create("a0").setCell(FAMILY, "q", "probe")));
        awaitGrant(
                () ->
                        writeBatchTo(
                                QUALIFIER_VIEW,
                                RowMutationEntry.create("a0").setCell(FAMILY, "q2", "probe")));
    }

    /**
     * Creates a table holding rows {@code a1}, {@code a2} and {@code b1}, each with a {@code cf}
     * and a {@code secret} cell, and a view exposing the {@code a} rows' {@code cf} family, granted
     * to the principal.
     */
    private static TableDestination tableWithView(String tableId, String principal, String role)
            throws Exception {
        TableDestination table =
                createTable(
                        tableId,
                        Map.of(
                                FAMILY,
                                BigtableAdminProtos.rawFamily(),
                                SECRET,
                                BigtableAdminProtos.rawFamily()));
        for (String key : List.of("a1", "a2", "b1")) {
            mutateRow(
                    table,
                    ByteString.copyFromUtf8(key),
                    mutation -> mutation.setCell(FAMILY, "q", key).setCell(SECRET, "q", key));
        }
        createAuthorizedView(
                table,
                VIEW,
                AuthorizedView.SubsetView.newBuilder()
                        .addRowPrefixes(ByteString.copyFromUtf8("a"))
                        .putFamilySubsets(
                                FAMILY,
                                AuthorizedView.FamilySubsets.newBuilder()
                                        .addQualifierPrefixes(ByteString.EMPTY)
                                        .build())
                        .build());
        grantOnAuthorizedView(table, VIEW, role, "serviceAccount:" + principal);
        return table;
    }

    @Test
    void theScanSamplesAndReadsOnlyWhatTheViewExposes() throws Exception {
        // Measured 2026-12-12 on a one-node instance: the three-row table sampled through the view
        // answered [b @ 805306368], the end of the view's row range, and nothing of the table past
        // it. The planner cuts the configured ranges at whatever comes back, so only the bound is
        // pinned here, not the count.
        List<RowKeySample> samples = sample(readTable, VIEW);
        LOG.info("SampleRowKeys through the view answered {}", samples);
        // An empty answer is a valid sample of a small table, so only the bound is asserted; that
        // the call was not refused is what the view-only grant has to show.
        assertThat(samples)
                .allSatisfy(
                        sample ->
                                assertThat(sample.getKey().toStringUtf8())
                                        .isLessThanOrEqualTo("b"));

        List<Row> rows = scan(readTable, VIEW, null);

        assertThat(rows).extracting(row -> row.getKey().toStringUtf8()).containsExactly("a1", "a2");
        assertThat(rows)
                .flatExtracting(Row::getCells)
                .extracting(RowCell::getFamily)
                .containsOnly(FAMILY);
    }

    @Test
    void theViewOnlyPrincipalCannotSampleOrReadTheTable() {
        assertDenied(
                () -> sample(readTable, null),
                "Missing IAM permission: bigtable.tables.sampleRowKeys");
        assertDenied(
                () -> scan(readTable, null, null),
                "Missing IAM permission: bigtable.tables.readRows");
        // Not NOT_FOUND: a principal granted only a view is told it may not read a view that does
        // not exist, so a misspelled id reads as a permission failure.
        assertDenied(
                () -> scan(readTable, "missing-view", null),
                "Missing IAM permission: bigtable.authorizedViews.readRows");
        assertDenied(
                () -> sample(readTable, "missing-view"),
                "Missing IAM permission: bigtable.authorizedViews.sampleRowKeys");
        assertDenied(
                () -> scan(readTable, VIEW, Filters.FILTERS.family().exactMatch(SECRET)),
                "Family name secret is not present in this Authorized View");
    }

    @Test
    void writesThroughTheViewLandInTheTable() throws Exception {
        writeBatch(RowMutationEntry.create("a3").setCell(FAMILY, "q", "batched"));
        writeBatch(RowMutationEntry.create("a2").deleteFamily(FAMILY));
        SingleRowClientFactoryHolder single = new SingleRowClientFactoryHolder();
        try {
            single.checkAndMutate("a1", Mutation.create().setCell(FAMILY, "c", "conditional"));
            single.readModifyWrite(
                    "a1",
                    ReadModifyWriteRowRequest.Rule.increment(
                            FAMILY, ByteString.copyFromUtf8("n"), 1));
        } finally {
            single.close();
        }

        List<Row> rows = readRows(writeTable);
        assertThat(row(rows, "a3").getCells(FAMILY, "q")).hasSize(1);
        assertThat(row(rows, "a1").getCells(FAMILY, "c")).hasSize(1);
        assertThat(row(rows, "a1").getCells(FAMILY, "n")).hasSize(1);
        // A family the view exposes whole can be deleted through it; the hidden family survives.
        assertThat(row(rows, "a2").getCells(FAMILY)).isEmpty();
        assertThat(row(rows, "a2").getCells(SECRET)).hasSize(1);
    }

    @Test
    void cellAndQualifierWritesFollowTheViewsSubset() throws Exception {
        // Measured 2026-12-12: a cell delete of an exposed cell is applied, and a view that
        // exposes only the cf qualifiers prefixed q takes q3 and refuses z.
        writeBatch(RowMutationEntry.create("a7").setCell(FAMILY, "q", "x"));
        writeBatch(RowMutationEntry.create("a7").deleteCells(FAMILY, "q"));
        writeBatchTo(QUALIFIER_VIEW, RowMutationEntry.create("a7").setCell(FAMILY, "q3", "x"));
        assertDenied(
                () ->
                        writeBatchTo(
                                QUALIFIER_VIEW,
                                RowMutationEntry.create("a7").setCell(FAMILY, "z", "x")),
                "because the mutation contains cells outside the Authorized View");

        Row a7 = row(readRows(writeTable), "a7");
        assertThat(a7.getCells(FAMILY, "q")).isEmpty();
        assertThat(a7.getCells(FAMILY, "q3")).hasSize(1);
        assertThat(a7.getCells(FAMILY, "z")).isEmpty();
    }

    @Test
    void aRowHoldingOnlyHiddenCellsIsAbsentThroughTheView() throws Exception {
        // Measured 2026-12-12: the row-exists check insert-if-absent relies on sees only the
        // view, so a9, which holds only a secret cell, does not match and the otherwise branch
        // writes it. Through a view, "absent" means absent from the view.
        SingleRowClientFactoryHolder single = new SingleRowClientFactoryHolder();
        boolean matched;
        try {
            matched =
                    single.checkAndMutate(
                            "a9", null, null, Mutation.create().setCell(FAMILY, "q", "inserted"));
        } finally {
            single.close();
        }

        assertThat(matched).isFalse();
        Row a9 = row(readRows(writeTable), "a9");
        assertThat(a9.getCells(FAMILY, "q")).hasSize(1);
        assertThat(a9.getCells(SECRET, "q")).hasSize(1);
    }

    @Test
    void writesOutsideTheViewAreRefusedAsPermissionFailures() throws Exception {
        String outside = "because the mutation contains cells outside the Authorized View";
        assertDenied(
                () -> writeBatch(RowMutationEntry.create("b2").setCell(FAMILY, "q", "x")), outside);
        assertDenied(
                () -> writeBatch(RowMutationEntry.create("a4").setCell(SECRET, "q", "x")), outside);
        // DeleteFromRow is refused through a view whether or not the row holds cells outside it:
        // a1 holds a secret cell, and a5 holds only a cell the view exposes.
        assertDenied(() -> writeBatch(RowMutationEntry.create("a1").deleteRow()), outside);
        writeBatch(RowMutationEntry.create("a5").setCell(FAMILY, "q", "visible only"));
        assertDenied(() -> writeBatch(RowMutationEntry.create("a5").deleteRow()), outside);
        SingleRowClientFactoryHolder single = new SingleRowClientFactoryHolder();
        try {
            assertDenied(
                    () -> single.checkAndMutate("b1", Mutation.create().setCell(FAMILY, "c", "x")),
                    outside);
            assertDenied(
                    () ->
                            single.checkAndMutate(
                                    "a1",
                                    Filters.FILTERS.family().exactMatch(SECRET),
                                    Mutation.create().setCell(FAMILY, "c", "x")),
                    "Family name secret is not present in this Authorized View");
            assertDenied(
                    () ->
                            single.readModifyWrite(
                                    "b1",
                                    ReadModifyWriteRowRequest.Rule.increment(
                                            FAMILY, ByteString.copyFromUtf8("n"), 1)),
                    outside);
        } finally {
            single.close();
        }
        assertDenied(
                () -> writeBatchTo(null, RowMutationEntry.create("a6").setCell(FAMILY, "q", "x")),
                "Missing IAM permission: bigtable.tables.mutateRows");
        assertDenied(
                () ->
                        writeBatchTo(
                                "missing-view",
                                RowMutationEntry.create("a6").setCell(FAMILY, "q", "x")),
                "Missing IAM permission: bigtable.authorizedViews.mutateRows");
    }

    /**
     * Retries the call while the grant propagates, which measured about 35 seconds: the
     * impersonated credential first answers {@code UNAUTHENTICATED}, then the view {@code
     * PERMISSION_DENIED}. Any other status fails at once.
     */
    private static void awaitGrant(Call call) throws Exception {
        long deadline = System.nanoTime() + GRANT_PROPAGATION.toNanos();
        while (true) {
            try {
                call.run();
                return;
            } catch (Exception e) {
                ApiException api = apiException(e);
                StatusCode.Code code = api.getStatusCode().getCode();
                boolean propagating =
                        code == StatusCode.Code.UNAUTHENTICATED
                                || code == StatusCode.Code.PERMISSION_DENIED;
                if (!propagating || System.nanoTime() > deadline) {
                    throw e;
                }
                LOG.info("Waiting for the view grant to propagate: {}", code);
                Thread.sleep(5_000);
            }
        }
    }

    private static List<RowKeySample> sample(TableDestination table, @Nullable String view)
            throws Exception {
        DataClientRowKeySampler sampler =
                new DataClientRowKeySampler(null, ClientEndpoint.serviceDefault());
        try {
            sampler.useCredentials(viewOnly);
            return sampler.sample(BigtableReadTarget.table(table, view));
        } finally {
            sampler.close();
        }
    }

    private static List<Row> scan(
            TableDestination table, @Nullable String view, @Nullable Filters.Filter filter)
            throws Exception {
        DataClientRowStreamOpener opener =
                new DataClientRowStreamOpener(null, ClientEndpoint.serviceDefault(), false);
        List<Row> rows = new ArrayList<>();
        try {
            opener.useCredentials(viewOnly);
            RowStream stream =
                    opener.open(
                            BigtableReadTarget.table(table, view),
                            ByteStringRange.unbounded(),
                            filter);
            try {
                for (MeasuredRow row = stream.next(); row != null; row = stream.next()) {
                    rows.add(row.row());
                }
            } finally {
                stream.close();
            }
        } finally {
            opener.close();
        }
        return rows;
    }

    private static void writeBatch(RowMutationEntry entry) throws Exception {
        writeBatchTo(VIEW, entry);
    }

    private static void writeBatchTo(@Nullable String view, RowMutationEntry entry)
            throws Exception {
        DefaultMutationBatcherFactory factory =
                new DefaultMutationBatcherFactory(
                        null,
                        view,
                        BigtableWriterOptions.defaults(),
                        ClientEndpoint.serviceDefault(),
                        viewOnly,
                        false,
                        null,
                        null);
        try {
            MutationBatcher batcher = factory.create(writeTable);
            try {
                batcher.add(entry).get();
            } finally {
                batcher.close();
            }
        } finally {
            factory.close();
        }
    }

    /** Asserts the call fails with {@code PERMISSION_DENIED} carrying the given detail. */
    private static void assertDenied(Call call, String detail) {
        assertThatThrownBy(call::run)
                .satisfies(
                        failure -> {
                            ApiException api = apiException(failure);
                            assertThat(api.getStatusCode().getCode())
                                    .isEqualTo(StatusCode.Code.PERMISSION_DENIED);
                            assertThat(api.getMessage()).contains(detail);
                        });
    }

    private static ApiException apiException(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof ApiException) {
                return (ApiException) cause;
            }
        }
        throw new AssertionError("No ApiException in the cause chain", failure);
    }

    private static Row row(List<Row> rows, String key) {
        return rows.stream()
                .filter(row -> row.getKey().toStringUtf8().equals(key))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No row " + key));
    }

    /** One call whose refusal {@link #assertDenied} checks. */
    @FunctionalInterface
    private interface Call {
        void run() throws Exception;
    }

    /** The single-row client the conditional and read-modify-write runtimes lease. */
    private static final class SingleRowClientFactoryHolder implements AutoCloseable {

        private final DefaultSingleRowClientFactory factory =
                new DefaultSingleRowClientFactory(
                        null,
                        BigtableRequestOptions.builder().build(),
                        ClientEndpoint.serviceDefault(),
                        viewOnly,
                        false,
                        null,
                        null);
        private final SingleRowClient client;

        private SingleRowClientFactoryHolder() throws Exception {
            client = factory.create(writeTable);
        }

        void checkAndMutate(String key, Mutation then) throws Exception {
            checkAndMutate(key, null, then);
        }

        void checkAndMutate(String key, @Nullable Filters.Filter condition, Mutation then)
                throws Exception {
            checkAndMutate(key, condition, then, null);
        }

        boolean checkAndMutate(
                String key,
                @Nullable Filters.Filter condition,
                @Nullable Mutation then,
                @Nullable Mutation otherwise)
                throws Exception {
            return new CheckAndMutateRowRequest(
                            ByteString.copyFromUtf8(key), condition, then, otherwise)
                    .start(client, BigtableTargets.of(writeTable, VIEW))
                    .get();
        }

        void readModifyWrite(String key, ReadModifyWriteRowRequest.Rule rule) throws Exception {
            new ReadModifyWriteRowRequest(ByteString.copyFromUtf8(key), List.of(rule))
                    .start(client, BigtableTargets.of(writeTable, VIEW))
                    .get();
        }

        @Override
        public void close() throws Exception {
            factory.release(writeTable);
            factory.close();
        }
    }
}
