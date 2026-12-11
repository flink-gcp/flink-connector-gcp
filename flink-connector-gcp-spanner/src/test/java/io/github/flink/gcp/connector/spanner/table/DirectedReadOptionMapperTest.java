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

package io.github.flink.gcp.connector.spanner.table;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.ValidationException;

import com.google.spanner.v1.DirectedReadOptions;
import com.google.spanner.v1.DirectedReadOptions.IncludeReplicas;
import com.google.spanner.v1.DirectedReadOptions.ReplicaSelection;
import io.github.flink.gcp.connector.spanner.TestDirectedReads;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DirectedReadOptionMapper}. */
class DirectedReadOptionMapperTest {

    @Test
    void parsesTheFormTheJdbcDriverTakesAndKeepsTheIncludeOrder() {
        DirectedReadOptions parsed =
                DirectedReadOptionMapper.parse(
                        "{\"includeReplicas\":{\"replicaSelections\":["
                                + "{\"location\":\"us-east1\",\"type\":\"READ_ONLY\"},"
                                + "{\"location\":\"us-east4\"}],"
                                + "\"autoFailoverDisabled\":true}}");

        assertThat(parsed)
                .isEqualTo(
                        DirectedReadOptions.newBuilder()
                                .setIncludeReplicas(
                                        IncludeReplicas.newBuilder()
                                                .addReplicaSelections(
                                                        ReplicaSelection.newBuilder()
                                                                .setLocation("us-east1")
                                                                .setType(
                                                                        ReplicaSelection.Type
                                                                                .READ_ONLY))
                                                .addReplicaSelections(
                                                        ReplicaSelection.newBuilder()
                                                                .setLocation("us-east4"))
                                                .setAutoFailoverDisabled(true))
                                .build());
        assertThat(DirectedReadOptionMapper.parse(TestDirectedReads.US_EAST1_READ_ONLY_JSON))
                .isEqualTo(TestDirectedReads.US_EAST1_READ_ONLY);
    }

    @Test
    void readsNothingWhenTheOptionIsUnset() {
        assertThat(DirectedReadOptionMapper.map(new Configuration())).isNull();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "not json",
                "{\"includeReplicas\":",
                "[]",
                "{\"includeReplica\":{}}",
                "{\"includeReplicas\":{\"replicaSelections\":[{\"type\":\"READ_MOSTLY\"}]}}",
                "{\"includeReplicas\":{\"replicaSelections\":[{\"location\":\"us-east1\"}]},"
                        + "\"excludeReplicas\":{\"replicaSelections\":[{\"location\":\"us-east4\"}]}}",
                // Gson's lenient mode, which protobuf's own parser uses, would accept these two.
                "{includeReplicas:{replicaSelections:[{location:\"us-east1\"}]}}",
                "{\"includeReplicas\":{\"replicaSelections\":[{\"location\":'us-east1'}]}}"
            })
    void refusesAValueThatIsNotDirectedReadOptionsInProtobufJson(String json) {
        assertThatThrownBy(() -> DirectedReadOptionMapper.parse(json))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("the value is not DirectedReadOptions in protobuf JSON: ");
    }

    @Test
    void refusesAnythingAfterTheFirstJsonValue() {
        // Protobuf's parser would drop the second object, and with it the failover choice.
        assertThatThrownBy(
                        () ->
                                DirectedReadOptionMapper.parse(
                                        TestDirectedReads.US_EAST1_READ_ONLY_JSON
                                                + " {\"autoFailoverDisabled\":true}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "the value is not DirectedReadOptions in protobuf JSON: it is not one"
                                + " strict JSON document, at line 1 column 89 path $");
    }

    @Test
    void refusesALocationThatIsNotAJsonStringOrNull() {
        // JsonFormat would take true and 5 as the text "true" and "5".
        assertThatThrownBy(() -> DirectedReadOptionMapper.parse(selection("{\"location\":true}")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the value's location must be a JSON string or null, but was boolean");
        assertThatThrownBy(() -> DirectedReadOptionMapper.parse(selection("{\"location\":5}")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the value's location must be a JSON string or null, but was number");
        assertThatThrownBy(
                        () ->
                                DirectedReadOptionMapper.parse(
                                        selection("{\"location\":[\"us-east1\"]}")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "the value's location must be a JSON string or null, but was begin_array");
    }

    @Test
    void readsANullLocationAsAnAbsentOne() {
        assertThat(
                        DirectedReadOptionMapper.parse(
                                selection("{\"location\":null,\"type\":\"READ_ONLY\"}")))
                .isEqualTo(
                        DirectedReadOptions.newBuilder()
                                .setIncludeReplicas(
                                        IncludeReplicas.newBuilder()
                                                .addReplicaSelections(
                                                        ReplicaSelection.newBuilder()
                                                                .setType(
                                                                        ReplicaSelection.Type
                                                                                .READ_ONLY)))
                                .build());
    }

    @Test
    void refusesANameGivenTwiceInOneObject() {
        // Only the last would count, so the first would be dropped without a word.
        assertThatThrownBy(
                        () ->
                                DirectedReadOptionMapper.parse(
                                        selection("{\"location\":true,\"location\":\"us-east1\"}")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the value's location must be a JSON string or null, but was boolean");
        assertThatThrownBy(
                        () ->
                                DirectedReadOptionMapper.parse(
                                        selection(
                                                "{\"location\":\"us-west1\",\"location\":\"us-east1\"}")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the value names location twice in one object");
    }

    private static String selection(String selection) {
        return "{\"includeReplicas\":{\"replicaSelections\":[" + selection + "]}}";
    }

    @Test
    void refusesAReplicaTypeNumberThatNamesNoType() {
        assertThatThrownBy(
                        () ->
                                DirectedReadOptionMapper.parse(
                                        "{\"includeReplicas\":{\"replicaSelections\":[{\"type\":7}]}}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the value names replica type 7, which is not READ_WRITE or READ_ONLY");
    }

    @Test
    void refusesAValueThatSelectsNoReplicaUnderTheOptionKey() {
        assertThatThrownBy(() -> map("{}"))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "Option 'directed-read' is invalid: the value must set includeReplicas or"
                                + " excludeReplicas.");
        assertThatThrownBy(() -> map("{\"excludeReplicas\":{}}"))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "Option 'directed-read' is invalid: the value must name at least one replica"
                                + " selection in excludeReplicas.");
        assertThatThrownBy(() -> map("us-east1"))
                .isInstanceOf(ValidationException.class)
                .hasMessageStartingWith(
                        "Option 'directed-read' is invalid: the value is not DirectedReadOptions in"
                                + " protobuf JSON: ");
    }

    private static DirectedReadOptions map(String json) {
        Configuration config = new Configuration();
        config.setString(SpannerConnectorOptions.DIRECTED_READ.key(), json);
        return DirectedReadOptionMapper.map(config);
    }
}
