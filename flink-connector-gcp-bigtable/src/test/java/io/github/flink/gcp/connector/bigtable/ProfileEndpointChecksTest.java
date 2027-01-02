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

import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link ProfileEndpointChecks}' decision, with the calls scripted. */
class ProfileEndpointChecksTest {

    private static final String TARGET = "table p.i.t";

    private static final ClientEndpoint REGIONAL =
            ClientEndpoint.service(
                    ServiceEndpoint.parse("bigtable.us-central1.rep.googleapis.com", "endpoint"));

    /** Answers each call with the next scripted status and records the profile it was sent to. */
    private static final class ScriptedProbe implements ProfileEndpointChecks.Probe {

        private final Deque<StatusCode.Code> answers = new ArrayDeque<>();
        private final List<String> profiles = new ArrayList<>();

        ScriptedProbe(StatusCode.Code... answers) {
            // ArrayDeque refuses null, so a success is scripted as OK.
            this.answers.addAll(Arrays.asList(answers));
        }

        @Override
        @Nullable
        public StatusCode.Code sampleOnce(@Nullable String appProfileId) {
            profiles.add(appProfileId);
            StatusCode.Code answer = answers.removeFirst();
            return answer == StatusCode.Code.OK ? null : answer;
        }
    }

    private static void check(
            @Nullable String profile, ClientEndpoint endpoint, ScriptedProbe probe)
            throws IOException {
        ProfileEndpointChecks.checkServed("The Bigtable scan", TARGET, profile, endpoint, probe);
    }

    @Test
    void refusesAProfileAnsweredUnavailableTwiceAroundAServedDefaultProfile() {
        ScriptedProbe probe =
                new ScriptedProbe(
                        StatusCode.Code.UNAVAILABLE,
                        StatusCode.Code.OK,
                        StatusCode.Code.UNAVAILABLE);

        assertThatThrownBy(() -> check("boost", REGIONAL, probe))
                .isInstanceOf(IOException.class)
                .hasMessage(
                        "The Bigtable scan cannot start: the configured endpoint"
                                + " bigtable.us-central1.rep.googleapis.com:443 answered"
                                + " application profile 'boost' UNAVAILABLE twice for table p.i.t,"
                                + " and served the instance's default application profile in"
                                + " between. The known cause is a Data Boost profile at a regional"
                                + " endpoint, which Google does not serve and answers this way on"
                                + " every call. Read through that profile at the default endpoint,"
                                + " or use a profile without Data Boost that routes to a cluster in"
                                + " the endpoint's region.");
        assertThat(probe.profiles).containsExactly("boost", null, "boost");
    }

    @Test
    void passesAProfileWhoseFirstUnavailableWasMomentary() throws Exception {
        // A connection reset or a credential fetch the metadata server was not ready for answers
        // the first call UNAVAILABLE once; the profile's second call is what tells it from Data
        // Boost, which is refused every time.
        ScriptedProbe probe =
                new ScriptedProbe(
                        StatusCode.Code.UNAVAILABLE, StatusCode.Code.OK, StatusCode.Code.OK);

        check("boost", REGIONAL, probe);

        assertThat(probe.profiles).containsExactly("boost", null, "boost");
    }

    @Test
    void standsAsideWhenTheDefaultProfileFailsWithAnyStatus() throws Exception {
        for (StatusCode.Code second :
                new StatusCode.Code[] {
                    StatusCode.Code.PERMISSION_DENIED,
                    StatusCode.Code.DEADLINE_EXCEEDED,
                    StatusCode.Code.FAILED_PRECONDITION
                }) {
            ScriptedProbe probe = new ScriptedProbe(StatusCode.Code.UNAVAILABLE, second);

            assertThatCode(() -> check("boost", REGIONAL, probe))
                    .as("%s", second)
                    .doesNotThrowAnyException();
            assertThat(probe.profiles).as("%s", second).containsExactly("boost", null);
        }
    }

    @Test
    void theProbesClientSamplesOnceWithinABoundAndExportsOnlyItsSpans() {
        NoCredentialsProvider credentials = NoCredentialsProvider.create();
        OpenTelemetry openTelemetry = OpenTelemetrySdk.builder().build();
        BigtableDataSettings settings =
                ProfileEndpointChecks.probeSettings(
                                BigtableReadTarget.table(TableDestination.of("p", "i", "t"), null),
                                "boost",
                                REGIONAL,
                                credentials,
                                openTelemetry)
                        .build();

        assertThat(settings.getAppProfileId()).isEqualTo("boost");
        assertThat(settings.getStubSettings().getCredentialsProvider()).isSameAs(credentials);
        assertThat(settings.getStubSettings().getEndpoint())
                .isEqualTo("bigtable.us-central1.rep.googleapis.com:443");
        assertThat(settings.getStubSettings().sampleRowKeysSettings().getRetryableCodes())
                .isEmpty();
        RetrySettings retry = settings.getStubSettings().sampleRowKeysSettings().getRetrySettings();
        assertThat(retry.getMaxAttempts()).isEqualTo(1);
        assertThat(retry.getTotalTimeoutDuration()).isEqualTo(Duration.ofSeconds(30));
        assertThat(retry.getMaxRpcTimeoutDuration()).isEqualTo(Duration.ofSeconds(30));
        ClientMetricsSettings.assertExportsNothing(settings);
        assertThat(settings.getStubSettings().getTracerFactory())
                .isInstanceOf(IsolatedTracerFactory.class);
    }

    @Test
    void leavesAnOutageOfTheEndpointToTheComponentsOwnRetries() throws Exception {
        // The default profile unavailable too: nothing tells the profile apart from the
        // endpoint, so the check stays out of the way, as it did before it existed.
        ScriptedProbe probe =
                new ScriptedProbe(StatusCode.Code.UNAVAILABLE, StatusCode.Code.UNAVAILABLE);

        check("boost", REGIONAL, probe);

        assertThat(probe.profiles).containsExactly("boost", null);
    }

    @Test
    void comparesOnlyAfterAnUnavailableAnswer() throws Exception {
        for (StatusCode.Code first :
                new StatusCode.Code[] {
                    StatusCode.Code.OK,
                    StatusCode.Code.FAILED_PRECONDITION,
                    StatusCode.Code.PERMISSION_DENIED,
                    StatusCode.Code.NOT_FOUND
                }) {
            ScriptedProbe probe = new ScriptedProbe(first);

            assertThatCode(() -> check("boost", REGIONAL, probe))
                    .as("%s", first)
                    .doesNotThrowAnyException();

            assertThat(probe.profiles).as("%s", first).containsExactly("boost");
        }
    }

    @Test
    void makesNoCallWithoutAConfiguredEndpointAndAProfile() throws Exception {
        ClientEndpoint emulator =
                ClientEndpoint.emulator(EmulatorEndpoint.parse("localhost:1", "emulatorEndpoint"));
        for (Object[] shape :
                new Object[][] {
                    {"boost", ClientEndpoint.serviceDefault()},
                    {"boost", emulator},
                    {null, REGIONAL}
                }) {
            ScriptedProbe probe = new ScriptedProbe();

            check((String) shape[0], (ClientEndpoint) shape[1], probe);

            assertThat(probe.profiles).as("%s at %s", shape[0], shape[1]).isEmpty();
        }
    }

    @Test
    void loadsNoCredentialsWhereTheCheckDoesNotApply() throws Exception {
        // A job at the default endpoint or without a profile reads no key file for the check.
        ProfileEndpointChecks.checkServed(
                "The Bigtable lookup",
                BigtableReadTarget.table(TableDestination.of("p", "i", "t"), null),
                "boost",
                ClientEndpoint.serviceDefault(),
                () -> {
                    throw new AssertionError("credentials loaded");
                },
                null,
                null);
        ProfileEndpointChecks.checkServed(
                "The Bigtable lookup",
                BigtableReadTarget.table(TableDestination.of("p", "i", "t"), null),
                null,
                REGIONAL,
                () -> {
                    throw new AssertionError("credentials loaded");
                },
                null,
                null);
    }
}
