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

package io.github.flink.gcp.connector.bigtable.table.source;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.format.DecodingFormat;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;
import org.apache.flink.table.types.DataType;

import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.bigtable.BigtableDataClients;
import io.github.flink.gcp.connector.bigtable.ClientMetricsSettings;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.source.BigtableChangeStreamSource;
import io.github.flink.gcp.connector.bigtable.source.BigtableChangeStreamSourceConfig;
import io.github.flink.gcp.connector.bigtable.source.PartitionHandoff;
import io.github.flink.gcp.connector.bigtable.source.changestream.enumerator.DefaultChangeStreamCoordinatorClient;
import io.github.flink.gcp.connector.bigtable.source.changestream.reader.DataClientChangeStreamOpener;
import io.github.flink.gcp.connector.bigtable.table.SelectedCellGarbageCollection;
import io.github.flink.gcp.connector.bigtable.table.SelectedCellTableSchema;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the combinations the builder made expressible.
 *
 * <p>The two positional constructors this replaced could not state a half-configured selected-cell
 * source at all — the envelope one had no selected-cell parameters and the selected-cell one
 * required all of them — so the checks below guard configurations that only became possible when
 * the two lists became one builder. The factory's own tests cover what the DDL can produce.
 */
class BigtableChangeStreamDynamicSourceTest {

    private static final TableDestination DESTINATION = TableDestination.of("p", "i", "t");
    private static final DataType PHYSICAL_DATA_TYPE =
            DataTypes.ROW(
                    DataTypes.FIELD("row_id", DataTypes.STRING().notNull()),
                    DataTypes.FIELD("score", DataTypes.INT()));
    private static final SelectedCellTableSchema SELECTED_CELL_SCHEMA =
            SelectedCellTableSchema.of(PHYSICAL_DATA_TYPE, new int[] {0}, null, null);

    @Test
    void anEnvelopeSourceRejectsASelectedCellValueLeftOnTheBuilder() {
        BigtableChangeStreamDynamicSource.Builder builder = envelope().selectedCellFamily("state");

        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("selectedCellSchema");
    }

    @Test
    void anEnvelopeSourceRejectsATrailingBytesValueLeftOnTheBuilder() {
        // The envelope decodes no cell, so a decode policy set on one configures nothing — the
        // same half-configuration hazard as the selected-cell values beside it.
        BigtableChangeStreamDynamicSource.Builder builder =
                envelope().trailingBytes(TrailingBytes.REJECT);

        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("selectedCellSchema");
    }

    @Test
    void anEnvelopeSourceRejectsAGarbageCollectionPolicyLeftOnTheBuilder() {
        BigtableChangeStreamDynamicSource.Builder builder =
                envelope().selectedCellGarbageCollection(SelectedCellGarbageCollection.DELETE);

        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("selectedCellGarbageCollection");
    }

    @Test
    void aSelectedCellSourceRequiresAGarbageCollectionPolicy() {
        assertThatThrownBy(() -> completeSelectedCell(FORMAT).build())
                .isInstanceOf(NullPointerException.class)
                .hasMessage("selectedCellGarbageCollection must not be null");
    }

    @Test
    void theGarbageCollectionPolicyTakesPartInEqualityAndSurvivesCopy() {
        // One format instance for every source: the format has no equals of its own, so only
        // sources sharing it can be equal, and the policy is then the only difference.
        BigtableChangeStreamDynamicSource ignoring =
                completeSelectedCell(FORMAT)
                        .selectedCellGarbageCollection(SelectedCellGarbageCollection.IGNORE)
                        .build();
        BigtableChangeStreamDynamicSource deleting =
                completeSelectedCell(FORMAT)
                        .selectedCellGarbageCollection(SelectedCellGarbageCollection.DELETE)
                        .build();

        assertThat(ignoring)
                .isEqualTo(
                        completeSelectedCell(FORMAT)
                                .selectedCellGarbageCollection(SelectedCellGarbageCollection.IGNORE)
                                .build())
                .isNotEqualTo(deleting);
        assertThat(deleting.copy()).isEqualTo(deleting).hasSameHashCodeAs(deleting);
    }

    @Test
    void aSelectedCellSourceRejectsAPhysicalDataTypeTheSchemaAlreadySupplies() {
        BigtableChangeStreamDynamicSource.Builder builder =
                selectedCell().physicalDataType(PHYSICAL_DATA_TYPE);

        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("physicalDataType must not be set");
    }

    @Test
    void aSelectedCellSourceRequiresTheRestOfItsGroup() {
        assertThatThrownBy(() -> selectedCell().build())
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("decodingFormat must not be null");
    }

    @Test
    void anEnvelopeSourceIsInsertOnlyAndCopiesEqual() {
        BigtableChangeStreamDynamicSource source = envelope().build();

        assertThat(source.getChangelogMode().getContainedKinds())
                .containsExactly(org.apache.flink.types.RowKind.INSERT);
        assertThat(source.copy()).isEqualTo(source).hasSameHashCodeAs(source);
    }

    @Test
    void carriesAndComparesBothClientMetricsChoices() throws Exception {
        BigtableChangeStreamDynamicSource chosen =
                envelope()
                        .exportClientMetricsToFlink(true)
                        .exportClientMetricsToCloudMonitoring(false)
                        .build();

        assertThat(chosen.copy()).isEqualTo(chosen).hasSameHashCodeAs(chosen);
        assertThat(chosen)
                .isNotEqualTo(envelope().exportClientMetricsToCloudMonitoring(false).build())
                .isNotEqualTo(envelope().exportClientMetricsToFlink(true).build());
        BigtableChangeStreamSourceConfig<?> config =
                ((BigtableChangeStreamSource<?>)
                                ((SourceProvider)
                                                ((BigtableChangeStreamDynamicSource) chosen.copy())
                                                        .getScanRuntimeProvider(
                                                                ScanRuntimeProviderContext
                                                                        .INSTANCE))
                                        .createSource())
                        .getConfig();
        assertThat(config.isExportClientMetricsToFlink()).isTrue();
        ClientMetricsSettings.assertExportsNothing(
                ((DataClientChangeStreamOpener) config.getOpener()).settings(DESTINATION));
        try (DefaultChangeStreamCoordinatorClient client =
                (DefaultChangeStreamCoordinatorClient)
                        config.getCoordinatorClientFactory().create()) {
            ClientMetricsSettings.assertExportsNothing(client.dataSettings());
        }
    }

    @Test
    void carriesAndComparesTheTracingChoice() {
        BigtableChangeStreamDynamicSource traced = envelope().openTelemetryTracing(true).build();

        assertThat(traced.copy()).isEqualTo(traced).hasSameHashCodeAs(traced);
        assertThat(traced).isNotEqualTo(envelope().build());
        assertThat(tracingOf((BigtableChangeStreamDynamicSource) traced.copy())).isNotNull();
        assertThat(tracingOf(envelope().build())).isNull();
    }

    private static OpenTelemetrySupplier tracingOf(BigtableChangeStreamDynamicSource source) {
        return ((BigtableChangeStreamSource<?>)
                        ((SourceProvider)
                                        source.getScanRuntimeProvider(
                                                ScanRuntimeProviderContext.INSTANCE))
                                .createSource())
                .getConfig()
                .getOpenTelemetrySupplier();
    }

    @Test
    void carriesAndComparesThePartitionHandOff() {
        BigtableChangeStreamDynamicSource immediate =
                envelope().partitionHandoff(PartitionHandoff.IMMEDIATE).build();

        assertThat(immediate.copy()).isEqualTo(immediate).hasSameHashCodeAs(immediate);
        assertThat(immediate)
                .isNotEqualTo(envelope().build())
                .isNotEqualTo(
                        envelope().partitionHandoff(PartitionHandoff.AFTER_CHECKPOINT).build());
    }

    @Test
    void anUnsetChoiceIsLeftToTheBuilder() throws Exception {
        BigtableChangeStreamDynamicSource unset = envelope().build();
        BigtableChangeStreamSourceConfig<?> config =
                ((BigtableChangeStreamSource<?>)
                                ((SourceProvider)
                                                unset.getScanRuntimeProvider(
                                                        ScanRuntimeProviderContext.INSTANCE))
                                        .createSource())
                        .getConfig();

        assertThat(config.isExportClientMetricsToFlink())
                .isEqualTo(BigtableDataClients.DEFAULT_EXPORT_CLIENT_METRICS_TO_FLINK);
        ClientMetricsSettings.assertAsShipped(
                ((DataClientChangeStreamOpener) config.getOpener()).settings(DESTINATION));
        assertThat(unset)
                .isNotEqualTo(envelope().exportClientMetricsToFlink(false).build())
                .isNotEqualTo(envelope().exportClientMetricsToCloudMonitoring(true).build());
    }

    private static BigtableChangeStreamDynamicSource.Builder envelope() {
        return BigtableChangeStreamDynamicSource.builder()
                .destination(DESTINATION)
                .appProfileId("single-cluster-profile")
                .physicalDataType(PHYSICAL_DATA_TYPE);
    }

    private static final DecodingFormat<DeserializationSchema<RowData>> FORMAT =
            new DecodingFormat<DeserializationSchema<RowData>>() {
                @Override
                public DeserializationSchema<RowData> createRuntimeDecoder(
                        DynamicTableSource.Context context, DataType physicalDataType) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public ChangelogMode getChangelogMode() {
                    return ChangelogMode.insertOnly();
                }
            };

    /** A selected-cell source with every value but the garbage-collection policy. */
    private static BigtableChangeStreamDynamicSource.Builder completeSelectedCell(
            DecodingFormat<DeserializationSchema<RowData>> format) {
        return selectedCell()
                .decodingFormat(format)
                .selectedCellFamily("state")
                .selectedCellQualifier(ByteString.copyFromUtf8("current"))
                .selectedCellSourceClusterId("cluster-1");
    }

    private static BigtableChangeStreamDynamicSource.Builder selectedCell() {
        return BigtableChangeStreamDynamicSource.builder()
                .destination(DESTINATION)
                .appProfileId("single-cluster-profile")
                .selectedCellSchema(SELECTED_CELL_SCHEMA)
                .trailingBytes(TrailingBytes.IGNORE);
    }
}
