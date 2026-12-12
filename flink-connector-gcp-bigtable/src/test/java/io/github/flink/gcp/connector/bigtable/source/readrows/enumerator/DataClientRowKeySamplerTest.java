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

package io.github.flink.gcp.connector.bigtable.source.readrows.enumerator;

import org.apache.flink.util.InstantiationUtil;

import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import io.github.flink.gcp.connector.base.metrics.ClientMetrics;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.bigtable.ClientMetricsSettings;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.TestSources;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the settings {@link DataClientRowKeySampler} builds, and for its lifecycle.
 *
 * <p>The application profile has its own test here rather than only on {@link
 * io.github.flink.gcp.connector.bigtable.BigtableDataClients}: a sampler that simply never passed
 * the profile on would leave that shared test green while planning a Data Boost scan on ordinary
 * compute.
 */
@Timeout(30)
class DataClientRowKeySamplerTest {

    private static final TableDestination TABLE = TableDestination.of("p", "i", "orders");

    @Test
    void carriesTheApplicationProfileAndTheEmulatorEndpointToTheClient() throws Exception {
        BigtableDataSettings settings =
                new DataClientRowKeySampler(
                                "boost-profile",
                                null,
                                ClientEndpoint.emulator(
                                        EmulatorEndpoint.parse(
                                                "bigtable.example:9035", "emulatorEndpoint")))
                        .settings(TABLE);

        assertThat(settings.getProjectId()).isEqualTo("p");
        assertThat(settings.getInstanceId()).isEqualTo("i");
        assertThat(settings.getAppProfileId()).isEqualTo("boost-profile");
        assertThat(settings.getStubSettings().getEndpoint()).isEqualTo("bigtable.example:9035");
    }

    @Test
    void theFactoryCarriesTheClientMetricsChoicesToEverySamplersClient() throws Exception {
        DataClientRowKeySampler sampler =
                (DataClientRowKeySampler)
                        new DefaultRowKeySamplerFactory(null, null, ClientEndpoint.serviceDefault())
                                .create();
        ClientMetrics metrics = ClientMetrics.create("method");

        ClientMetricsSettings.assertExportsNothing(sampler.settings(TABLE));
        sampler.useClientMetrics(metrics);
        ClientMetricsSettings.assertRecordsOnlyInto(sampler.settings(TABLE), metrics);
    }

    /**
     * The <em>factory</em> travels; the sampler does not, and must not.
     *
     * <p>A sampler that could be serialized could be parked on the source configuration, which is
     * how one sampler came to be shared by every enumerator of a job and refused after the first
     * teardown ({@code docs/adr/0128}). The second assertion is the one that would notice that
     * coming back.
     */
    @Test
    void theFactoryTravelsInTheJobGraphAndTheSamplerDoesNot() throws Exception {
        DefaultRowKeySamplerFactory factory =
                new DefaultRowKeySamplerFactory(
                        "boost-profile",
                        null,
                        ClientEndpoint.emulator(
                                EmulatorEndpoint.parse(
                                        "bigtable.example:9035", "emulatorEndpoint")));

        DefaultRowKeySamplerFactory back =
                InstantiationUtil.deserializeObject(
                        InstantiationUtil.serializeObject(factory), getClass().getClassLoader());

        DataClientRowKeySampler sampler = (DataClientRowKeySampler) back.create();
        assertThat(sampler.settings(TABLE).getAppProfileId()).isEqualTo("boost-profile");
        assertThat(java.io.Serializable.class.isAssignableFrom(RowKeySampler.class))
                .as("a serializable sampler could be parked on the configuration again")
                .isFalse();
    }

    @Test
    void neverExportsToCloudMonitoringWhateverTheBuilderSays() throws Exception {
        // Production settings: the emulator builder would disable the export whatever the choice.
        // A client per sample on the JobManager: the export's own channel would run on gRPC's
        // event-loop group, and each client would report under a client id of its own.
        ClientMetricsSettings.assertExportsNothing(
                ((DataClientRowKeySampler)
                                TestSources.scanWithoutEmulator(
                                                b -> b.exportClientMetricsToCloudMonitoring(false))
                                        .getConfig()
                                        .getSamplerFactory()
                                        .create())
                        .settings(TABLE));
        ClientMetricsSettings.assertExportsNothing(
                ((DataClientRowKeySampler)
                                TestSources.scanWithoutEmulator(b -> b)
                                        .getConfig()
                                        .getSamplerFactory()
                                        .create())
                        .settings(TABLE));
    }

    @Test
    void theBuilderWiresTheApplicationProfileIntoThisSeam() throws Exception {
        // Constructing a sampler by hand, as the test above does, cannot see the builder's wiring:
        // a build() that passed null here would leave every other unit test green and be caught
        // only by a gated run against a billed instance.
        DataClientRowKeySampler sampler =
                (DataClientRowKeySampler)
                        TestSources.config(builder -> builder.appProfileId("boost-profile"))
                                .getSamplerFactory()
                                .create();

        assertThat(sampler.settings(TABLE).getAppProfileId()).isEqualTo("boost-profile");
    }

    @Test
    void injectsTheRuntimeCredentialProvider() throws Exception {
        DataClientRowKeySampler sampler =
                new DataClientRowKeySampler(null, null, ClientEndpoint.serviceDefault());
        NoCredentialsProvider provider = NoCredentialsProvider.create();
        sampler.useCredentials(provider);

        assertThat(sampler.settings(TABLE).getStubSettings().getCredentialsProvider())
                .isSameAs(provider);
    }

    @Test
    void closingWithoutHavingSampledReleasesNothingAndFailsNothing() {
        assertThatCode(
                        () ->
                                new DataClientRowKeySampler(
                                                null, null, ClientEndpoint.serviceDefault())
                                        .close())
                .doesNotThrowAnyException();
    }

    @Test
    void refusesToBuildAClientAfterItHasBeenClosed() throws IOException {
        DataClientRowKeySampler sampler =
                new DataClientRowKeySampler(
                        null,
                        null,
                        ClientEndpoint.emulator(
                                EmulatorEndpoint.parse("localhost:1", "emulatorEndpoint")));
        sampler.close();

        assertThatThrownBy(() -> sampler.sample(TABLE))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Bigtable row key sampler")
                .hasMessageContaining("was closed; the job is shutting down");
        assertThat(GrpcEventLoops.isRunning()).as("a refused sample opened a client").isFalse();
    }

    @Test
    void checksTheProfileBeforeItSamples() {
        DataClientRowKeySampler sampler =
                new DataClientRowKeySampler(
                        "boost",
                        "view",
                        ClientEndpoint.service(
                                ServiceEndpoint.parse(
                                        "bigtable.us-central1.rep.googleapis.com", "endpoint")));
        java.util.List<String> profiles = new java.util.ArrayList<>();
        java.util.Iterator<StatusCode.Code> answers =
                java.util.Arrays.asList(
                                StatusCode.Code.UNAVAILABLE, null, StatusCode.Code.UNAVAILABLE)
                        .iterator();
        sampler.useProbe(
                profile -> {
                    profiles.add(profile);
                    return answers.next();
                });

        // Refused before any client opens: a sample would need application-default credentials.
        assertThatThrownBy(() -> sampler.sample(TABLE))
                .isInstanceOf(IOException.class)
                .hasMessageStartingWith(
                        "The Bigtable scan cannot start: the configured endpoint"
                                + " bigtable.us-central1.rep.googleapis.com:443 answered"
                                + " application profile 'boost' UNAVAILABLE twice for "
                                + TABLE
                                + " through authorized view view,");
        assertThat(profiles).containsExactly("boost", null, "boost");
    }

    @Test
    void theProfileChecksClientsTakeTheRuntimeCredentialsAndTheProfile() {
        DataClientRowKeySampler sampler =
                new DataClientRowKeySampler(
                        "boost",
                        null,
                        ClientEndpoint.service(
                                ServiceEndpoint.parse(
                                        "bigtable.us-central1.rep.googleapis.com", "endpoint")));
        NoCredentialsProvider provider = NoCredentialsProvider.create();
        sampler.useCredentials(provider);

        BigtableDataSettings settings = sampler.probeSettings(TABLE, null);
        assertThat(settings.getStubSettings().getCredentialsProvider()).isSameAs(provider);
        assertThat(settings.getAppProfileId()).isEmpty();
        assertThat(settings.getStubSettings().sampleRowKeysSettings().getRetryableCodes())
                .isEmpty();
    }
}
