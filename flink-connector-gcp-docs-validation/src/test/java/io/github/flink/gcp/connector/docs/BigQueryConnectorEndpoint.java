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

import io.github.flink.gcp.connector.bigquery.sink.BigQuerySink;
import io.github.flink.gcp.connector.bigquery.sink.TableDestination;
import io.github.flink.gcp.connector.bigquery.sink.WriteMethod;
import io.github.flink.gcp.connector.bigquery.sink.fileloads.FileLoadsOptions;
import io.github.flink.gcp.connector.docs.BigQueryDocumentationTypes.MyEvent;
import io.github.flink.gcp.connector.docs.BigQueryDocumentationTypes.MyEventProtoSerializer;

final class BigQueryConnectorEndpoint {

    private BigQueryConnectorEndpoint() {}

    static void buildSink() {
        // tag::bigquery-connector-endpoint-sink[]
        BigQuerySink.<MyEvent>builder()
                .table(TableDestination.of("my-project", "my_dataset", "events"))
                .serializer(new MyEventProtoSerializer())
                .endpoint("bigquerystorage.us-central1.rep.googleapis.com")
                .restEndpoint("bigquery.us-central1.rep.googleapis.com")
                .build();
        // end::bigquery-connector-endpoint-sink[]
    }

    static void buildFileLoadsSink() {
        // tag::bigquery-connector-endpoint-file-loads[]
        BigQuerySink.<MyEvent>builder()
                .writeMethod(WriteMethod.FILE_LOADS)
                .table(TableDestination.of("my-project", "my_dataset", "events"))
                .serializer(new MyEventProtoSerializer())
                .restEndpoint("bigquery.us-central1.rep.googleapis.com")
                .fileLoadsOptions(
                        FileLoadsOptions.builder()
                                .stagingPath("gs://my-staging-bucket/bigquery")
                                .stagingEndpoint("storage.us-central1.rep.googleapis.com")
                                .build())
                .build();
        // end::bigquery-connector-endpoint-file-loads[]
    }
}
