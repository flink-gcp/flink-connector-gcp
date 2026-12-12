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

package io.github.flink.gcp.connector.docs;

import org.apache.flink.api.common.serialization.SimpleStringSchema;

import io.github.flink.gcp.connector.base.failure.FailureHandler;
import io.github.flink.gcp.connector.pubsub.deadletter.PubSubDeadLetterQueue;
import io.github.flink.gcp.connector.pubsub.sink.PubSubSink;
import io.github.flink.gcp.connector.pubsub.sink.TopicDestination;
import io.github.flink.gcp.connector.pubsub.sink.serializer.PubSubSerializationSchema;

final class PubSubConnectorEndpoint {

    private PubSubConnectorEndpoint() {}

    static void build() {
        // tag::pubsub-connector-endpoint[]
        PubSubSink.<String>builder()
                .topic(TopicDestination.of("my-project", "events"))
                .serializer(PubSubSerializationSchema.payload(new SimpleStringSchema()))
                .endpoint("us-central1-pubsub.googleapis.com")
                .failedMessageHandler(
                        FailureHandler.sendToDeadLetterQueue(
                                PubSubDeadLetterQueue.builder()
                                        .topic(TopicDestination.of("my-project", "dead-letters"))
                                        .endpoint("us-central1-pubsub.googleapis.com")
                                        .build()))
                .build();
        // end::pubsub-connector-endpoint[]
    }
}
