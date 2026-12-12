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

package io.github.flink.gcp.connector.bigtable.source.changestream.enumerator;

import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcStatusCode;
import com.google.api.gax.rpc.PermissionDeniedException;
import com.google.bigtable.admin.v2.AppProfile;
import com.google.bigtable.admin.v2.ChangeStreamConfig;
import com.google.bigtable.admin.v2.ColumnFamily;
import com.google.bigtable.admin.v2.GetTableRequest;
import com.google.bigtable.admin.v2.Table;
import com.google.bigtable.admin.v2.Type;
import com.google.cloud.bigtable.data.v2.models.Range.ByteStringRange;
import com.google.protobuf.ByteString;
import com.google.protobuf.Duration;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.bigtable.ClientMetricsSettings;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.TestSources;
import io.github.flink.gcp.connector.testutils.LogCapture;
import io.grpc.Status;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the coordinator client's own logic.
 *
 * <p>Each case calls the method the production path calls, with the value the client library would
 * have returned. That is the point of the shape: an earlier version of this test drove a fake
 * {@code Operations} interface the class branched on, so every assertion here covered the fake's
 * branch and none covered the statement that runs in a job — a control that reverted the fold below
 * in only the production branch passed. The RPCs themselves are not reachable from a unit test and
 * are not pretended to be; what a gated run covers is in {@code
 * BigtableChangeStreamSourceRealGcpITCase}.
 */
class DefaultChangeStreamCoordinatorClientTest {

    private static final TableDestination DESTINATION =
            TableDestination.of("project", "instance", "table");

    /**
     * Pins the one-way closed state: a call that overtakes the teardown is refused rather than
     * opening a client nothing would close. The reconciliation scan runs on the {@code callAsync}
     * executor and {@code close()} on another thread, so that ordering is reachable.
     */
    @Test
    void refusesToBuildAClientAfterItHasBeenClosed() throws Exception {
        DefaultChangeStreamCoordinatorClient client =
                new DefaultChangeStreamCoordinatorClient(
                        DESTINATION,
                        "single-cluster",
                        ClientEndpoint.serviceDefault(),
                        ClientEndpoint.serviceDefault(),
                        NoCredentialsProvider.create());

        client.close();

        assertThatThrownBy(client::generateInitialPartitions)
                .isInstanceOf(java.io.IOException.class)
                .hasMessageContaining("was closed; the job is shutting down")
                .hasMessageContaining(DESTINATION.toString());
        assertThatThrownBy(client::retention).hasMessageContaining("was closed;");
        assertThatThrownBy(client::validateSingleClusterAppProfile)
                .hasMessageContaining("was closed;");
        assertThat(GrpcEventLoops.isRunning()).as("a refused call opened a client").isFalse();
    }

    @Test
    void theFactoryCarriesTheClientMetricsChoicesToTheDataClient() throws Exception {
        DefaultChangeStreamCoordinatorClient client =
                (DefaultChangeStreamCoordinatorClient)
                        new DefaultChangeStreamCoordinatorClientFactory(
                                        DESTINATION,
                                        "single-cluster",
                                        ClientEndpoint.serviceDefault(),
                                        ClientEndpoint.serviceDefault(),
                                        null)
                                .create();
        ClientMetrics metrics = ClientMetrics.create("method");

        ClientMetricsSettings.assertExportsNothing(client.dataSettings());
        client.useClientMetrics(metrics);
        ClientMetricsSettings.assertRecordsOnlyInto(client.dataSettings(), metrics);
        client.close();
    }

    @Test
    void theCoordinatorsDataClientNeverExportsToCloudMonitoringWhateverTheBuilderSays()
            throws Exception {
        try (DefaultChangeStreamCoordinatorClient off =
                        (DefaultChangeStreamCoordinatorClient)
                                TestSources.changeStreamConfig(
                                                b -> b.exportClientMetricsToCloudMonitoring(false))
                                        .getCoordinatorClientFactory()
                                        .create();
                DefaultChangeStreamCoordinatorClient on =
                        (DefaultChangeStreamCoordinatorClient)
                                TestSources.changeStreamConfig(b -> b)
                                        .getCoordinatorClientFactory()
                                        .create()) {
            // A client per call on the JobManager: the export's own channel would run on gRPC's
            // event-loop group, and each client would report under a client id of its own.
            ClientMetricsSettings.assertExportsNothing(off.dataSettings());
            ClientMetricsSettings.assertExportsNothing(on.dataSettings());
        }
    }

    @Test
    void acceptsSingleClusterRouting() {
        assertThatCode(
                        () ->
                                DefaultChangeStreamCoordinatorClient.checkSingleClusterRouting(
                                        singleClusterProfile(), "profile"))
                .doesNotThrowAnyException();
    }

    @Test
    void rejectsMultiClusterRouting() {
        assertThatThrownBy(
                        () ->
                                DefaultChangeStreamCoordinatorClient.checkSingleClusterRouting(
                                        multiClusterProfile(), "profile"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not use single-cluster routing");
    }

    @Test
    void rejectsARoutingPolicyThisClientDoesNotKnow() {
        // A routing policy added to the service after the pinned protobuf arrives with no routing
        // case set; it is not single-cluster routing as far as this check can tell.
        AppProfile unknownRouting =
                AppProfile.newBuilder()
                        .setName("projects/project/instances/instance/appProfiles/profile")
                        .build();

        assertThatThrownBy(
                        () ->
                                DefaultChangeStreamCoordinatorClient.checkSingleClusterRouting(
                                        unknownRouting, "profile"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not use single-cluster routing");
    }

    @Test
    void convertsChangeStreamRetention() {
        assertThat(
                        DefaultChangeStreamCoordinatorClient.retentionOf(
                                tableWithRetention(123, 456), DESTINATION))
                .isEqualTo(java.time.Duration.ofSeconds(123, 456));
    }

    @Test
    void readsTheTableThroughTheSchemaViewAndTheProfileByItsFullName() {
        // The coordinator builds production admin settings and no local test reaches its RPCs, so
        // these are the only local pins on the two requests: a narrower view drops
        // change_stream_config and reads every table as one without Change Streams.
        DefaultChangeStreamCoordinatorClient client =
                new DefaultChangeStreamCoordinatorClient(DESTINATION, "profile");

        assertThat(client.tableRequest())
                .isEqualTo(
                        GetTableRequest.newBuilder()
                                .setName("projects/project/instances/instance/tables/table")
                                .setView(Table.View.SCHEMA_VIEW)
                                .build());
        assertThat(client.appProfileRequest().getName())
                .isEqualTo("projects/project/instances/instance/appProfiles/profile");
    }

    @Test
    void readsTheRetentionOfATableWithAFamilyTypeTheClientModelCannotParse() {
        // The client's model Table parsed every family's value type and threw on one it does not
        // know, which failed the source's startup on a table it would only read the retention of.
        // The protobuf Table the coordinator now reads is converted without touching its families.
        Table table =
                tableWithRetention(86_400, 0).toBuilder()
                        .putColumnFamilies(
                                "strings",
                                ColumnFamily.newBuilder()
                                        .setValueType(
                                                Type.newBuilder()
                                                        .setStringType(
                                                                Type.String.getDefaultInstance()))
                                        .build())
                        .build();

        assertThat(DefaultChangeStreamCoordinatorClient.retentionOf(table, DESTINATION))
                .isEqualTo(java.time.Duration.ofDays(1));
    }

    @Test
    void rejectsATableWithoutChangeStreams() {
        Table withoutChangeStream =
                Table.newBuilder()
                        .setName("projects/project/instances/instance/tables/table")
                        .build();

        assertThatThrownBy(
                        () ->
                                DefaultChangeStreamCoordinatorClient.retentionOf(
                                        withoutChangeStream, DESTINATION))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Change Streams is not enabled");
    }

    @Test
    void rejectsAnEmptyInitialPartitionResponse() {
        assertThatThrownBy(
                        () ->
                                DefaultChangeStreamCoordinatorClient.foldInitialPartitions(
                                        Collections.emptyList(), DESTINATION))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no initial Change Streams partitions");
    }

    @Test
    void foldsTheEmptyKeyBoundsTheServiceUsesIntoUnboundedOnes() {
        // GenerateInitialChangeStreamPartitionsUserCallable hands every partition to
        // ByteStringRange.create(start_key_closed, end_key_open), and create — unlike the
        // startClosed/endOpen setters — leaves an empty key as a bounded one. So a table's first
        // partition arrives closed at the empty key and its last open at it. Everything downstream
        // reads bound types, and the value types it flows into normalise on construction, so an
        // unfolded partition compares unequal to its own remembered copy and reads as a range that
        // begins or ends at the smallest key there is. This is the only place that can fold it.
        assertThat(
                        DefaultChangeStreamCoordinatorClient.foldInitialPartitions(
                                Arrays.asList(
                                        ByteStringRange.create(
                                                ByteString.EMPTY, ByteString.copyFromUtf8("m")),
                                        ByteStringRange.create(
                                                ByteString.copyFromUtf8("m"), ByteString.EMPTY)),
                                DESTINATION))
                .containsExactly(
                        ByteStringRange.unbounded().endOpen("m"),
                        ByteStringRange.unbounded().startClosed("m"));
    }

    @Test
    void closingBeforeAnyClientWasBuiltReleasesNothingAndFailsNothing() {
        assertThatCode(
                        () ->
                                new DefaultChangeStreamCoordinatorClient(DESTINATION, "profile")
                                        .close())
                .doesNotThrowAnyException();
    }

    @Test
    void injectsOneRuntimeProviderIntoEveryCoordinatorClientFamily() throws Exception {
        NoCredentialsProvider provider = NoCredentialsProvider.create();
        DefaultChangeStreamCoordinatorClient client =
                new DefaultChangeStreamCoordinatorClient(
                        DESTINATION,
                        "profile",
                        ClientEndpoint.serviceDefault(),
                        ClientEndpoint.serviceDefault(),
                        provider);

        assertThat(client.dataSettings().getStubSettings().getCredentialsProvider())
                .isSameAs(provider);
        assertThat(client.tableAdminSettings().getCredentialsProvider()).isSameAs(provider);
        assertThat(client.instanceAdminSettings().getCredentialsProvider()).isSameAs(provider);
    }

    @Test
    void aReadableProfileIsCheckedRatherThanSkipped() {
        DefaultChangeStreamCoordinatorClient client =
                new DefaultChangeStreamCoordinatorClient(DESTINATION, "profile");

        assertThatThrownBy(() -> client.validateSingleClusterAppProfile(this::multiClusterProfile))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not use single-cluster routing");
    }

    @Test
    void unreadableAppProfileMetadataLeavesTheCheckToBigtable() throws Exception {
        DefaultChangeStreamCoordinatorClient client =
                new DefaultChangeStreamCoordinatorClient(DESTINATION, "profile");

        // Preflight must not fail — a data-plane-only principal can stream without reading profile
        // metadata — but the skip is invisible unless it says so, which is the whole of the arm.
        try (LogCapture capture = LogCapture.of(DefaultChangeStreamCoordinatorClient.class)) {
            client.validateSingleClusterAppProfile(
                    () -> {
                        throw new PermissionDeniedException(
                                new RuntimeException("denied"),
                                GrpcStatusCode.of(Status.Code.PERMISSION_DENIED),
                                false);
                    });

            assertThat(capture.getMessages())
                    .singleElement()
                    .satisfies(message -> assertThat(message).contains("profile"));
        }
    }

    @Test
    void aLookupFailureThatIsNotAPermissionDenialIsNotSwallowed() {
        DefaultChangeStreamCoordinatorClient client =
                new DefaultChangeStreamCoordinatorClient(DESTINATION, "profile");

        assertThatThrownBy(
                        () ->
                                client.validateSingleClusterAppProfile(
                                        () -> {
                                            throw new java.io.IOException("instance admin is down");
                                        }))
                .isInstanceOf(java.io.IOException.class)
                .hasMessage("instance admin is down");
    }

    /**
     * The ASCII cases are what an emptiness check let through; U+2028 is what tells the surviving
     * idioms apart. {@code Character.isWhitespace} calls it whitespace and {@code String.trim()}
     * leaves it alone, so only that assertion fails if this check returns to {@code
     * trim().isEmpty()} — the same discrimination {@code BigtableSourceBuilderTest} and {@code
     * BigtableChangeStreamSourceBuilderTest} make for the identical rule.
     */
    @Test
    void rejectsABlankApplicationProfileId() {
        for (String blank : new String[] {"", " ", "\t", "\u2028"}) {
            assertThatThrownBy(() -> new DefaultChangeStreamCoordinatorClient(DESTINATION, blank))
                    .as("appProfileId code points %s", Arrays.toString(blank.chars().toArray()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("appProfileId must not be blank");
        }
    }

    private AppProfile singleClusterProfile() {
        return AppProfile.newBuilder()
                .setName("projects/project/instances/instance/appProfiles/profile")
                .setSingleClusterRouting(
                        AppProfile.SingleClusterRouting.newBuilder().setClusterId("cluster"))
                .build();
    }

    private AppProfile multiClusterProfile() {
        return AppProfile.newBuilder()
                .setName("projects/project/instances/instance/appProfiles/profile")
                .setMultiClusterRoutingUseAny(
                        AppProfile.MultiClusterRoutingUseAny.getDefaultInstance())
                .build();
    }

    private static Table tableWithRetention(long seconds, int nanos) {
        return Table.newBuilder()
                .setName("projects/project/instances/instance/tables/table")
                .setChangeStreamConfig(
                        ChangeStreamConfig.newBuilder()
                                .setRetentionPeriod(
                                        Duration.newBuilder().setSeconds(seconds).setNanos(nanos)))
                .build();
    }
}
