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

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.RowType;

import com.google.cloud.bigtable.data.v2.models.Row;
import com.google.cloud.bigtable.data.v2.models.RowCell;
import com.google.protobuf.ByteString;
import io.github.flink.gcp.connector.bigtable.table.BigtableTableSchema;
import io.github.flink.gcp.connector.bigtable.table.TrailingBytes;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Converts client rows built through the library's own factories — {@code Row.create} and {@code
 * RowCell.create} are {@code @InternalApi} factories on {@code @InternalExtensionOnly} classes, so
 * calling them is sanctioned (the {@code TestRows} precedent).
 *
 * <p>Cells are listed the way the service orders them: by family, then qualifier, then timestamp
 * <em>descending</em> — which is what the latest-version rule leans on.
 */
class RowToRowDataConverterTest {

    private static final String NULL_LITERAL = "NULL";

    /** A row key, a family {@code cf1} of a string and a long, a family {@code cf2} of a double. */
    private static final BigtableTableSchema SCHEMA =
            BigtableTableSchema.of(
                    (RowType)
                            DataTypes.ROW(
                                            DataTypes.FIELD("rowkey", DataTypes.STRING()),
                                            DataTypes.FIELD(
                                                    "cf1",
                                                    DataTypes.ROW(
                                                            DataTypes.FIELD(
                                                                    "a", DataTypes.STRING()),
                                                            DataTypes.FIELD(
                                                                    "b", DataTypes.BIGINT()))),
                                            DataTypes.FIELD(
                                                    "cf2",
                                                    DataTypes.ROW(
                                                            DataTypes.FIELD(
                                                                    "m", DataTypes.DOUBLE()))))
                                    .getLogicalType());

    /**
     * A minimal schema whose row key is fixed-width, which {@link #SCHEMA}'s {@code STRING} key
     * cannot be: only a fixed-width decoder can fail on a key that is too short.
     */
    private static final BigtableTableSchema LONG_KEY_SCHEMA =
            BigtableTableSchema.of(
                    (RowType)
                            DataTypes.ROW(
                                            DataTypes.FIELD("rowkey", DataTypes.BIGINT()),
                                            DataTypes.FIELD(
                                                    "cf1",
                                                    DataTypes.ROW(
                                                            DataTypes.FIELD(
                                                                    "a", DataTypes.BIGINT()))))
                                    .getLogicalType());

    /** A string row key and one {@code DECIMAL(5, 2)} column, for the overflow decode cases. */
    private static final BigtableTableSchema DECIMAL_SCHEMA =
            BigtableTableSchema.of(
                    (RowType)
                            DataTypes.ROW(
                                            DataTypes.FIELD("rowkey", DataTypes.STRING()),
                                            DataTypes.FIELD(
                                                    "cf1",
                                                    DataTypes.ROW(
                                                            DataTypes.FIELD(
                                                                    "d", DataTypes.DECIMAL(5, 2)))))
                                    .getLogicalType());

    /** The mirror with the {@code DECIMAL(5, 2)} on the row key, which the DDL permits. */
    private static final BigtableTableSchema DECIMAL_KEY_SCHEMA =
            BigtableTableSchema.of(
                    (RowType)
                            DataTypes.ROW(
                                            DataTypes.FIELD("rowkey", DataTypes.DECIMAL(5, 2)),
                                            DataTypes.FIELD(
                                                    "cf1",
                                                    DataTypes.ROW(
                                                            DataTypes.FIELD(
                                                                    "a", DataTypes.BIGINT()))))
                                    .getLogicalType());

    private static final byte[] LONG_7 = {0, 0, 0, 0, 0, 0, 0, 7};
    private static final byte[] DOUBLE_1 = {0x3f, (byte) 0xf0, 0, 0, 0, 0, 0, 0};

    /** {@code 12345678.90} in the cell layout: scale {@code 2}, then the unscaled value. */
    private static final byte[] DECIMAL_TOO_WIDE = {
        0, 0, 0, 2, 0x49, (byte) 0x96, 0x02, (byte) 0xd2
    };

    @Test
    void withoutANullLiteralACellIsAlwaysItsValue() {
        BigtableTableSchema schema =
                BigtableTableSchema.of(
                        (RowType)
                                DataTypes.ROW(
                                                DataTypes.FIELD("rowkey", DataTypes.BYTES()),
                                                DataTypes.FIELD(
                                                        "default",
                                                        DataTypes.ROW(
                                                                DataTypes.FIELD(
                                                                        "s", DataTypes.STRING()),
                                                                DataTypes.FIELD(
                                                                        "b", DataTypes.BYTES()),
                                                                DataTypes.FIELD(
                                                                        "absent",
                                                                        DataTypes.BIGINT()))),
                                                DataTypes.FIELD(
                                                        "m",
                                                        DataTypes.MAP(
                                                                DataTypes.STRING(),
                                                                DataTypes.BYTES())))
                                        .getLogicalType());
        Row row =
                row(
                        "k",
                        cell("default", "b", 0, new byte[0]),
                        cell("default", "s", 0, NULL_LITERAL.getBytes(StandardCharsets.UTF_8)),
                        cell("m", "x", 0, new byte[0]));

        GenericRowData plain =
                new RowToRowDataConverter(schema, null, null, TrailingBytes.IGNORE).convert(row);
        RowData cells = plain.getRow(1, 3);
        assertThat(cells.getString(0)).isEqualTo(StringData.fromString(NULL_LITERAL));
        assertThat(cells.getBinary(1)).isEmpty();
        assertThat(cells.isNullAt(2)).isTrue();
        assertThat(plain.getMap(2).valueArray().getBinary(0)).isEmpty();

        GenericRowData convention =
                new RowToRowDataConverter(schema, null, NULL_LITERAL, TrailingBytes.IGNORE)
                        .convert(row);
        RowData conventionCells = convention.getRow(1, 3);
        assertThat(conventionCells.isNullAt(0)).isTrue();
        assertThat(conventionCells.isNullAt(1)).isTrue();
        assertThat(conventionCells.isNullAt(2)).isTrue();
        assertThat(convention.getMap(2).valueArray().isNullAt(0)).isTrue();
    }

    @Test
    void aMaterializedViewsRowMarkerIsNotAnEntry() {
        BigtableTableSchema schema =
                BigtableTableSchema.of(
                        (RowType)
                                DataTypes.ROW(
                                                DataTypes.FIELD("rowkey", DataTypes.BYTES()),
                                                DataTypes.FIELD(
                                                        "default",
                                                        DataTypes.MAP(
                                                                DataTypes.STRING(),
                                                                DataTypes.BIGINT())),
                                                DataTypes.FIELD(
                                                        "data",
                                                        DataTypes.MAP(
                                                                DataTypes.STRING(),
                                                                DataTypes.BYTES())))
                                        .getLogicalType());
        // As measured on a view: the marker sorts first in its family, ahead of the columns.
        Row row =
                row(
                        "k",
                        cell("data", "", 0, "x".getBytes(StandardCharsets.UTF_8)),
                        cell("default", "", 0, new byte[0]),
                        cell("default", "n", 0, LONG_7));
        // An empty qualifier holding a value is not the marker, so it is read, never dropped.
        Row valued = row("k", cell("default", "", 1, LONG_7), cell("default", "n", 0, LONG_7));

        GenericRowData view =
                new RowToRowDataConverter(schema, null, null, TrailingBytes.IGNORE).convert(row);
        assertThat(view.getMap(1).size()).isEqualTo(1);
        assertThat(view.getMap(1).keyArray().getString(0)).isEqualTo(StringData.fromString("n"));
        assertThat(view.getMap(1).valueArray().getLong(0)).isEqualTo(7L);
        // Only the view's own family holds a marker: another family's empty qualifier is a cell.
        assertThat(view.getMap(2).size()).isEqualTo(1);
        assertThat(view.getMap(2).keyArray().getString(0)).isEqualTo(StringData.fromString(""));
        GenericRowData valuedView =
                new RowToRowDataConverter(schema, null, null, TrailingBytes.IGNORE).convert(valued);
        assertThat(valuedView.getMap(1).size()).isEqualTo(2);
        assertThat(valuedView.getMap(1).keyArray().getString(0))
                .isEqualTo(StringData.fromString(""));
        assertThat(valuedView.getMap(1).valueArray().getLong(0)).isEqualTo(7L);

        // On a table, an empty qualifier is data.
        GenericRowData table =
                new RowToRowDataConverter(schema, null, NULL_LITERAL, TrailingBytes.IGNORE)
                        .convert(row);
        assertThat(table.getMap(1).size()).isEqualTo(2);
        assertThat(table.getMap(1).keyArray().getString(0)).isEqualTo(StringData.fromString(""));
        assertThat(table.getMap(1).valueArray().isNullAt(0)).isTrue();
    }

    private static RowCell cell(String family, String qualifier, long timestamp, byte[] value) {
        return RowCell.create(
                family,
                ByteString.copyFromUtf8(qualifier),
                timestamp,
                Collections.emptyList(),
                ByteString.copyFrom(value));
    }

    private static Row row(String key, RowCell... cells) {
        List<RowCell> list = new ArrayList<>();
        Collections.addAll(list, cells);
        return Row.create(ByteString.copyFromUtf8(key), list);
    }

    private static Row fullRow() {
        return row(
                "k1",
                cell("cf1", "a", 1_000L, "x".getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                cell("cf1", "b", 1_000L, LONG_7),
                cell("cf2", "m", 1_000L, DOUBLE_1));
    }

    @Test
    void theIdentityConvertsEveryDeclaredCell() {
        RowToRowDataConverter converter =
                new RowToRowDataConverter(SCHEMA, null, NULL_LITERAL, TrailingBytes.IGNORE);

        RowData out = converter.convert(fullRow());

        assertThat(out)
                .isEqualTo(
                        GenericRowData.of(
                                StringData.fromString("k1"),
                                GenericRowData.of(StringData.fromString("x"), 7L),
                                GenericRowData.of(1.0d)));
    }

    @Test
    void aReorderedProjectionMapsOutputPositions() {
        // SELECT cf1, rowkey: output position 0 is physical column 1, position 1 is column 0.
        RowToRowDataConverter converter =
                new RowToRowDataConverter(
                        SCHEMA, new int[] {1, 0}, NULL_LITERAL, TrailingBytes.IGNORE);

        RowData out = converter.convert(fullRow());

        assertThat(out)
                .isEqualTo(
                        GenericRowData.of(
                                GenericRowData.of(StringData.fromString("x"), 7L),
                                StringData.fromString("k1")));
    }

    @Test
    void aFamilyOnlyProjectionDropsTheRowKey() {
        RowToRowDataConverter converter =
                new RowToRowDataConverter(
                        SCHEMA, new int[] {2}, NULL_LITERAL, TrailingBytes.IGNORE);

        RowData out = converter.convert(fullRow());

        assertThat(out).isEqualTo(GenericRowData.of(GenericRowData.of(1.0d)));
    }

    @Test
    void aRowKeyOnlyProjectionReadsTheKeyAlone() {
        RowToRowDataConverter converter =
                new RowToRowDataConverter(
                        SCHEMA, new int[] {0}, NULL_LITERAL, TrailingBytes.IGNORE);

        // What the keys-only filter chain delivers: one cell, value stripped, family intact. The
        // family carries no slot here, so the cell is ignored and only the key is read.
        RowData out = converter.convert(row("k1", cell("cf1", "a", 1_000L, new byte[0])));

        assertThat(out).isEqualTo(GenericRowData.of(StringData.fromString("k1")));
    }

    @Test
    void anEmptyProjectionProducesEmptyRows() {
        // SELECT COUNT(*): no column at all, one output row per Bigtable row.
        RowToRowDataConverter converter =
                new RowToRowDataConverter(SCHEMA, new int[0], NULL_LITERAL, TrailingBytes.IGNORE);

        RowData out = converter.convert(row("k1", cell("cf1", "a", 1_000L, new byte[0])));

        assertThat(out).isEqualTo(new GenericRowData(0));
    }

    @Test
    void anUndeclaredFamilyIsIgnored() {
        RowToRowDataConverter converter =
                new RowToRowDataConverter(SCHEMA, null, NULL_LITERAL, TrailingBytes.IGNORE);

        RowData out =
                converter.convert(
                        row(
                                "k1",
                                cell("cf1", "b", 1_000L, LONG_7),
                                cell("other", "b", 1_000L, LONG_7)));

        assertThat(out)
                .isEqualTo(
                        GenericRowData.of(
                                StringData.fromString("k1"), GenericRowData.of(null, 7L), null));
    }

    @Test
    void anUndeclaredQualifierIsIgnored() {
        RowToRowDataConverter converter =
                new RowToRowDataConverter(SCHEMA, null, NULL_LITERAL, TrailingBytes.IGNORE);

        RowData out =
                converter.convert(
                        row(
                                "k1",
                                cell("cf1", "b", 1_000L, LONG_7),
                                cell("cf1", "zzz", 1_000L, LONG_7)));

        assertThat(out)
                .isEqualTo(
                        GenericRowData.of(
                                StringData.fromString("k1"), GenericRowData.of(null, 7L), null));
    }

    @Test
    void aFamilyWithOnlyUndeclaredQualifiersReadsAsNull() {
        // The family has cells, but none the DDL declares: indistinguishable from an unwritten
        // family through this schema, so it reads the same way — as a null field, not a row of
        // nulls.
        RowToRowDataConverter converter =
                new RowToRowDataConverter(SCHEMA, null, NULL_LITERAL, TrailingBytes.IGNORE);

        RowData out = converter.convert(row("k1", cell("cf1", "zzz", 1_000L, LONG_7)));

        assertThat(out).isEqualTo(GenericRowData.of(StringData.fromString("k1"), null, null));
    }

    @Test
    void theLatestVersionOfACellWins() {
        RowToRowDataConverter converter =
                new RowToRowDataConverter(SCHEMA, null, NULL_LITERAL, TrailingBytes.IGNORE);

        // Two versions of cf1.b, newest first — the order the service returns them in.
        RowData out =
                converter.convert(
                        row(
                                "k1",
                                cell("cf1", "b", 2_000L, LONG_7),
                                cell("cf1", "b", 1_000L, new byte[] {0, 0, 0, 0, 0, 0, 0, 1})));

        assertThat(out)
                .isEqualTo(
                        GenericRowData.of(
                                StringData.fromString("k1"), GenericRowData.of(null, 7L), null));
    }

    @Test
    void aFamilyWithNoCellReadsAsNull() {
        RowToRowDataConverter converter =
                new RowToRowDataConverter(SCHEMA, null, NULL_LITERAL, TrailingBytes.IGNORE);

        RowData out = converter.convert(row("k1", cell("cf2", "m", 1_000L, DOUBLE_1)));

        assertThat(out)
                .isEqualTo(
                        GenericRowData.of(
                                StringData.fromString("k1"), null, GenericRowData.of(1.0d)));
    }

    @Test
    void nullsDecodeAsTheSinkWroteThem() {
        RowToRowDataConverter converter =
                new RowToRowDataConverter(SCHEMA, null, NULL_LITERAL, TrailingBytes.IGNORE);

        // The sink writes a null string as the null-string-literal and a null of any other type
        // as an empty cell; both must read back as SQL NULL inside a present family row.
        RowData out =
                converter.convert(
                        row(
                                "k1",
                                cell(
                                        "cf1",
                                        "a",
                                        1_000L,
                                        NULL_LITERAL.getBytes(
                                                java.nio.charset.StandardCharsets.UTF_8)),
                                cell("cf1", "b", 1_000L, new byte[0])));

        assertThat(out)
                .isEqualTo(
                        GenericRowData.of(
                                StringData.fromString("k1"), GenericRowData.of(null, null), null));
    }

    @Test
    void aMalformedCellIsReportedWithItsAddress() {
        // An external writer stored four bytes where the DDL declares BIGINT: the raw decoder
        // failure is an ArrayIndexOutOfBoundsException naming nothing, so the converter wraps it
        // with the one thing the operator needs — which cell of which row.
        RowToRowDataConverter converter =
                new RowToRowDataConverter(SCHEMA, null, NULL_LITERAL, TrailingBytes.IGNORE);

        assertThatThrownBy(
                        () ->
                                converter.convert(
                                        row(
                                                "k1",
                                                cell("cf1", "b", 1_000L, new byte[] {0, 0, 0, 7}))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("cf1:b")
                .hasMessageContaining("'k1'")
                .hasMessageContaining("4 byte(s)");
    }

    @Test
    void aMalformedRowKeyIsReportedTheWayAMalformedCellIs() {
        // The mirror of the case above, on the one decode that sat outside the guard. A row key is
        // as externally written as a cell, so a BIGINT row-key column meeting a four-byte key from
        // an HBase-written table produced a bare ArrayIndexOutOfBoundsException naming nothing.
        // Row.create rather than the row(String, ...) helper: that one encodes the key as UTF-8,
        // and this case needs the four raw bytes a foreign writer would have stored.
        RowToRowDataConverter converter =
                new RowToRowDataConverter(
                        LONG_KEY_SCHEMA, null, NULL_LITERAL, TrailingBytes.IGNORE);

        assertThatThrownBy(
                        () ->
                                converter.convert(
                                        Row.create(
                                                ByteString.copyFrom(new byte[] {0, 0, 0, 7}),
                                                Collections.singletonList(
                                                        cell("cf1", "a", 1_000L, LONG_7)))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("row key")
                .hasMessageContaining("4 byte(s)")
                // Escaped rather than decoded as UTF-8. The message asks whether the row was
                // written under a different encoding, and these four bytes are control characters:
                // read as UTF-8 they went into the message raw, where a terminal swallows them, so
                // the question arrived without the evidence it is asking about.
                .hasMessageContaining("'\\x00\\x00\\x00\\x07'")
                .hasCauseInstanceOf(ArrayIndexOutOfBoundsException.class);
    }

    @Test
    void anOverflowingDecimalCellIsReportedWithItsAddress() {
        // A well-formed decimal cell whose value is too wide for the declared DECIMAL(5, 2) used
        // to read as a SQL NULL — DecimalData.fromBigDecimal answers an overflow with null, which
        // passed the RuntimeException guard untouched and aliased real data onto the empty-cell
        // null convention (#1038). Now the codec throws, and the guard adds the address.
        RowToRowDataConverter converter =
                new RowToRowDataConverter(DECIMAL_SCHEMA, null, NULL_LITERAL, TrailingBytes.IGNORE);

        assertThatThrownBy(
                        () ->
                                converter.convert(
                                        row("k1", cell("cf1", "d", 1_000L, DECIMAL_TOO_WIDE))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("cf1:d")
                .hasMessageContaining("'k1'")
                .cause()
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("precision 10 and scale 2")
                .hasMessageContaining("DECIMAL(5, 2)");
    }

    @Test
    void anOverflowingDecimalRowKeyIsReportedTheWayAnOverflowingCellIs() {
        // The row-key variant is the one the issue leads with: without the throw, the emitted row
        // carried a null in a NOT NULL primary-key column and nothing in the source path said so.
        RowToRowDataConverter converter =
                new RowToRowDataConverter(
                        DECIMAL_KEY_SCHEMA, null, NULL_LITERAL, TrailingBytes.IGNORE);

        assertThatThrownBy(
                        () ->
                                converter.convert(
                                        Row.create(
                                                ByteString.copyFrom(DECIMAL_TOO_WIDE),
                                                Collections.singletonList(
                                                        cell("cf1", "a", 1_000L, LONG_7)))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("row key")
                .hasMessageContaining("8 byte(s)")
                .cause()
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("precision 10 and scale 2")
                .hasMessageContaining("DECIMAL(5, 2)");
    }

    @Test
    void anOverlongRowKeyIsSilentUnderIgnoreAndReportedUnderReject() {
        // Issue #1037's scenario end to end: a nine-byte key on a BIGINT row-key column decodes
        // as its eight-byte prefix under the HBase-compatible default — two distinct keys sharing
        // a prefix read as one SQL value — and under REJECT the same row fails with the guard's
        // message, the cause now a deliberate IllegalArgumentException rather than an index.
        byte[] overlongKey = {0, 0, 0, 0, 0, 0, 0, 7, 0x7f};
        Row overlongRow =
                Row.create(
                        ByteString.copyFrom(overlongKey),
                        Collections.singletonList(cell("cf1", "a", 1_000L, LONG_7)));

        RowToRowDataConverter ignoring =
                new RowToRowDataConverter(
                        LONG_KEY_SCHEMA, null, NULL_LITERAL, TrailingBytes.IGNORE);
        assertThat(ignoring.convert(overlongRow).getLong(0)).isEqualTo(7L);

        RowToRowDataConverter rejecting =
                new RowToRowDataConverter(
                        LONG_KEY_SCHEMA, null, NULL_LITERAL, TrailingBytes.REJECT);
        assertThatThrownBy(() -> rejecting.convert(overlongRow))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("row key")
                .hasMessageContaining("9 byte(s)")
                .hasCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aProjectionThatDropsTheKeyStillValidatesItUnderReject() {
        // The policy promises a malformed key fails the read; a projection that drops the key
        // column must not quietly narrow that to "unless the query skipped it". Found by the
        // independent review round: with the prefix-range pushdown this was the hole through
        // which a wrong-keyed row reached the result with no error (ADR-0136).
        RowToRowDataConverter converter =
                new RowToRowDataConverter(
                        LONG_KEY_SCHEMA, new int[] {1}, NULL_LITERAL, TrailingBytes.REJECT);

        assertThatThrownBy(
                        () ->
                                converter.convert(
                                        Row.create(
                                                ByteString.copyFrom(
                                                        new byte[] {0, 0, 0, 0, 0, 0, 0, 7, 0x7f}),
                                                Collections.singletonList(
                                                        cell("cf1", "a", 1_000L, LONG_7)))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("row key")
                .hasMessageContaining("9 byte(s)");

        // The scope boundary: a dropped key of a type the policy does not govern is not decoded
        // even under REJECT — validating a DECIMAL key here would let a fixed-width option change
        // ADR-0135's overflow behavior for a column outside its scope.
        RowToRowDataConverter decimalKeyed =
                new RowToRowDataConverter(
                        DECIMAL_KEY_SCHEMA, new int[] {1}, NULL_LITERAL, TrailingBytes.REJECT);
        assertThat(
                        decimalKeyed
                                .convert(
                                        Row.create(
                                                ByteString.copyFrom(DECIMAL_TOO_WIDE),
                                                Collections.singletonList(
                                                        cell("cf1", "a", 1_000L, LONG_7))))
                                .getRow(0, 1)
                                .getLong(0))
                .isEqualTo(7L);

        // The mirror that keeps this from over-validating: the same projected converter under the
        // default still skips the dropped key entirely.
        RowToRowDataConverter ignoring =
                new RowToRowDataConverter(
                        LONG_KEY_SCHEMA, new int[] {1}, NULL_LITERAL, TrailingBytes.IGNORE);
        assertThat(
                        ignoring.convert(
                                        Row.create(
                                                ByteString.copyFrom(
                                                        new byte[] {0, 0, 0, 0, 0, 0, 0, 7, 0x7f}),
                                                Collections.singletonList(
                                                        cell("cf1", "a", 1_000L, LONG_7))))
                                .getRow(0, 1)
                                .getLong(0))
                .isEqualTo(7L);
    }

    @Test
    void anOverlongCellIsReportedWithItsAddressUnderReject() {
        // The cell-side arm of the policy, through the same guard the short cell above exercises.
        RowToRowDataConverter converter =
                new RowToRowDataConverter(SCHEMA, null, NULL_LITERAL, TrailingBytes.REJECT);

        assertThatThrownBy(
                        () ->
                                converter.convert(
                                        row(
                                                "k1",
                                                cell(
                                                        "cf1",
                                                        "b",
                                                        1_000L,
                                                        new byte[] {
                                                            0, 0, 0, 0, 0, 0, 0, 7, 0x7f
                                                        }))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("cf1:b")
                .hasMessageContaining("'k1'")
                .hasMessageContaining("9 byte(s)")
                .hasCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void theConverterSurvivesJavaSerialization() throws Exception {
        // The schema itself is not Serializable; the constructor must have resolved everything
        // into state that is, because the deserializer travels in the job graph.
        RowToRowDataConverter converter =
                new RowToRowDataConverter(SCHEMA, null, NULL_LITERAL, TrailingBytes.IGNORE);

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(converter);
        }
        RowToRowDataConverter copy;
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            copy = (RowToRowDataConverter) in.readObject();
        }

        assertThat(copy.convert(fullRow())).isEqualTo(converter.convert(fullRow()));
    }
}
