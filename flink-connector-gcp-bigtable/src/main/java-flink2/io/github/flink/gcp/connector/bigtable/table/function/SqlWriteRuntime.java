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

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.data.GenericRowData;

import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.writer.BigtableRequestFunction;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.writer.RowRequest;
import io.github.flink.gcp.connector.bigtable.sink.singlerow.writer.SingleRowClientFactory;

/** Shares request accounting, one-attempt SDK execution and lifecycle with DataStream. */
@Internal
final class SqlWriteRuntime extends BigtableRequestFunction<GenericRowData, Object, Object> {
    private static final long serialVersionUID = 1L;
    private final SqlWriteTemplate template;

    SqlWriteRuntime(SqlWriteTemplate template) {
        super(
                template.appProfileId,
                template.authorizedViewId,
                template.options,
                template.keyFile,
                template.endpoint,
                template.exportClientMetricsToFlink,
                template.exportClientMetricsToCloudMonitoring,
                template.openTelemetryTracing ? OpenTelemetrySupplier.global() : null,
                template.operation());
        this.template = template;
    }

    SqlWriteRuntime(SqlWriteTemplate template, SingleRowClientFactory factory) {
        super(factory, template.authorizedViewId, template.options);
        this.template = template;
    }

    @Override
    protected TableDestination destination(GenericRowData input) {
        return template.destination;
    }

    @Override
    @SuppressWarnings("unchecked")
    protected RowRequest<Object> request(GenericRowData input) {
        return (RowRequest<Object>) template.request(input);
    }

    @Override
    protected Object result(
            GenericRowData input,
            Object answer,
            TableDestination destination,
            RowRequest<Object> request) {
        return template.result(answer);
    }
}
