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

package io.github.flink.gcp.connector.bigquery.sink.serializer.avro;

import org.apache.flink.annotation.Public;
import org.apache.flink.util.Preconditions;

import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import io.github.flink.gcp.connector.base.options.ResourceNames;

import java.io.Serializable;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

/**
 * Options controlling how Avro schemas are mapped to BigQuery schemas.
 *
 * <p>Four mappings can be adjusted:
 *
 * <ul>
 *   <li><b>JSON columns.</b> An Avro {@code string} field selected by its dotted path becomes a
 *       BigQuery {@code JSON} column instead of {@code STRING}. The Storage Write API carries a
 *       {@code JSON} column as a string, so this is purely a schema-derivation marker — the value
 *       is written through verbatim and is <em>not</em> validated by the connector, exactly as on
 *       the protobuf path (see {@link
 *       io.github.flink.gcp.connector.bigquery.sink.serializer.proto.ProtoSchemaOptions
 *       ProtoSchemaOptions}).
 *   <li><b>Geography columns.</b> The same mechanism, for a {@code GEOGRAPHY} column: the Storage
 *       Write API carries one as a string too, holding WKT, hex-encoded WKB or GeoJSON. Also
 *       unvalidated, so malformed geometry is a BigQuery row-level error.
 *   <li><b>Nullability.</b> Every non-repeated column is derived as {@code NULLABLE} by default.
 *       {@link Builder#deriveRequiredColumns()} reads the Avro schema instead and derives {@code
 *       REQUIRED} for a field that is not a {@code ["null", T]} union — arrays and maps stay {@code
 *       REPEATED}, a marked {@code JSON} or {@code GEOGRAPHY} column stays {@code NULLABLE}, and
 *       the synthesized map {@code key} column, which corresponds to no Avro field at all, becomes
 *       {@code REQUIRED} with the rest.
 *   <li><b>Recursive fields.</b> A record whose fields lead back to a record already on the path is
 *       rejected by default, since a BigQuery schema cannot nest without bound. {@link
 *       Builder#dropRecursiveFields()} leaves such fields out instead, as BigQuery's own Avro load
 *       does.
 * </ul>
 *
 * <p>Two reasons {@code NULLABLE} is the default. {@code REQUIRED} is the mode BigQuery cannot walk
 * back — it cannot be added to an existing table, so such a column only ever appears at creation
 * time and relaxing one afterwards is a schema update rather than an edit. And the protobuf mapping
 * is the normative one for every serializer, because every write path goes through a protobuf row:
 * the Storage Write API takes protobuf, this serializer converts into one, and FILE_LOADS converts
 * that same row into the file it stages. So the staging format sits downstream of this mapping and
 * is not a reason for the Avro mapping to lead. An Avro {@code ["null", T]} union is admittedly the
 * schema author's own statement, which makes {@code REQUIRED} the more faithful reading of an Avro
 * schema taken alone — but faithfulness to one front end does not outweigh agreeing with the wire
 * form every path shares.
 */
@Public
public final class AvroSchemaOptions implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final AvroSchemaOptions DEFAULTS = new AvroSchemaOptions(new Builder());

    private final Set<String> jsonFieldPaths;
    private final Set<String> geographyFieldPaths;
    private final boolean deriveRequiredColumns;
    private final boolean dropRecursiveFields;

    private AvroSchemaOptions(Builder builder) {
        this.jsonFieldPaths = Collections.unmodifiableSet(new HashSet<>(builder.jsonFieldPaths));
        this.geographyFieldPaths =
                Collections.unmodifiableSet(new HashSet<>(builder.geographyFieldPaths));
        this.deriveRequiredColumns = builder.deriveRequiredColumns;
        this.dropRecursiveFields = builder.dropRecursiveFields;
    }

    /**
     * Returns the default options: no column marked, every non-repeated column {@code NULLABLE}.
     */
    public static AvroSchemaOptions defaults() {
        return DEFAULTS;
    }

    /** Creates a new {@link Builder}. */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns the dotted paths of fields mapped to BigQuery {@code JSON} columns. */
    public Set<String> getJsonFieldPaths() {
        return jsonFieldPaths;
    }

    /** Returns the dotted paths of fields mapped to BigQuery {@code GEOGRAPHY} columns. */
    public Set<String> getGeographyFieldPaths() {
        return geographyFieldPaths;
    }

    /** Returns whether column modes are derived from the Avro schema. */
    public boolean isDeriveRequiredColumns() {
        return deriveRequiredColumns;
    }

    /**
     * Returns whether a field whose record type is already among the records enclosing it below the
     * root is left out of the derived schema and the written row, rather than rejected; off by
     * default.
     */
    public boolean isDropRecursiveFields() {
        return dropRecursiveFields;
    }

    /**
     * Returns whether the field at the given dotted path is mapped to a BigQuery {@code JSON}
     * column.
     *
     * @param path the dotted path of the field from the root record
     * @return whether the field is written as JSON
     */
    public boolean isJsonField(String path) {
        return jsonFieldPaths.contains(path);
    }

    /**
     * Returns whether the field at the given dotted path is mapped to a BigQuery {@code GEOGRAPHY}
     * column.
     *
     * @param path the dotted path of the field from the root record
     * @return whether the field is written as geography
     */
    public boolean isGeographyField(String path) {
        return geographyFieldPaths.contains(path);
    }

    /**
     * Returns the BigQuery type the field at the given dotted path is marked with, or {@code null}
     * where it is marked with none, and rejects a path claimed by both markers. Every marking
     * decision on this path goes through here, so it is also the only place they can conflict.
     *
     * <p>Row conversion never consults these options at all — unlike the protobuf side, {@link
     * AvroRowConverter} reads each column's type off the {@code TableSchema} derived here — so the
     * schema and the values cannot disagree about which columns are marked. The cost of that shape
     * is that {@code AvroRowConverter} needs a case for every type this converter can emit, and a
     * missing one surfaces per record rather than at derivation.
     *
     * @param path the dotted path of the field from the root record
     * @return {@code JSON}, {@code GEOGRAPHY}, or {@code null}
     */
    TableFieldSchema.Type markedType(String path) {
        boolean json = isJsonField(path);
        boolean geography = isGeographyField(path);
        // A column has one type, so a path claimed by both markers is a configuration error rather
        // than a precedence question. Checked here because this is the one place both are visible.
        Preconditions.checkArgument(
                !(json && geography),
                "Field %s is marked as both a JSON and a GEOGRAPHY column",
                path);
        if (json) {
            return TableFieldSchema.Type.JSON;
        }
        return geography ? TableFieldSchema.Type.GEOGRAPHY : null;
    }

    /** Builder for {@link AvroSchemaOptions}. */
    @Public
    public static final class Builder {

        private final Set<String> jsonFieldPaths = new HashSet<>();
        private final Set<String> geographyFieldPaths = new HashSet<>();
        private boolean deriveRequiredColumns;
        private boolean dropRecursiveFields;

        Builder() {}

        /**
         * Leaves out each field whose record type is already among the records enclosing it,
         * instead of rejecting the schema. This is what BigQuery itself does when a load job reads
         * Avro files with such a schema, so the sink leaves out the fields that load job leaves
         * out. Which column every other field becomes is decided by the rest of this mapping, as
         * without the option.
         *
         * <p>A field is recursive when its type, after an optional {@code ["null", T]} union and an
         * array, is a record on its path below the root record. The root does not count: a field of
         * the root's type is expanded once, and only the same field inside that expansion is left
         * out. A map whose value type encloses it keeps its {@code key} column and loses its {@code
         * value} column. A field of the same type as a sibling, or as a record elsewhere in the
         * tree, is not recursive and is kept.
         *
         * <p>A field left out has no column, and its value is not written on any write method, even
         * where a record sets it. A configured path under a field left out matches no field and is
         * rejected, as any unmatched path is. A record every field of which is left out would be a
         * {@code STRUCT} with no columns and is rejected; BigQuery's Avro load adds a placeholder
         * column there instead. The paths left out are logged at {@code INFO} when the schema is
         * derived.
         *
         * <p>Named as on the protobuf side ({@link
         * io.github.flink.gcp.connector.bigquery.sink.serializer.proto.ProtoSchemaOptions.Builder#dropRecursiveFields()
         * ProtoSchemaOptions.Builder.dropRecursiveFields()}), which applies the same rule.
         *
         * @return this builder
         */
        public Builder dropRecursiveFields() {
            this.dropRecursiveFields = true;
            return this;
        }

        /**
         * Derives each column's mode from the Avro schema, instead of deriving every non-repeated
         * column as {@code NULLABLE}: a field that is not a {@code ["null", T]} union becomes
         * {@code REQUIRED}. Nested record fields and map entry columns are covered too; {@code
         * REPEATED} fields are unaffected, since a BigQuery {@code REPEATED} column cannot be
         * {@code NULLABLE}.
         *
         * <p>Named as on the protobuf side ({@link
         * io.github.flink.gcp.connector.bigquery.sink.serializer.proto.ProtoSchemaOptions.Builder#deriveRequiredColumns()
         * ProtoSchemaOptions.Builder.deriveRequiredColumns()}) because the two mean the same thing;
         * only the signal differs — a {@code ["null", T]} union here, field presence there.
         *
         * <p>This changes only the derived schema — the one used for table auto-creation, for the
         * write stream and for load jobs. Records that carry the value convert identically either
         * way.
         *
         * <p>Two consequences to weigh. A record that <em>omits</em> a field the Avro schema
         * declares mandatory becomes a row-level failure routed to the configured {@code
         * FailureHandler}; without this option the column is simply left unset instead. And
         * BigQuery cannot add a {@code REQUIRED} column to an existing table, so a column derived
         * this way is only ever created together with the table.
         *
         * @return this builder
         */
        public Builder deriveRequiredColumns() {
            this.deriveRequiredColumns = true;
            return this;
        }

        /**
         * Maps the {@code string} field at the given dotted path to a BigQuery {@code JSON} column.
         * Paths that match no field, or that match a field which is not a {@code string}, are
         * rejected when the schema is derived.
         *
         * @param path dotted field path from the root record, for example {@code event.details}
         * @return this builder
         */
        public Builder jsonFieldPath(String path) {
            Preconditions.checkNotNull(path, "path must not be null");
            this.jsonFieldPaths.add(ResourceNames.checkNotBlank(path, "path"));
            return this;
        }

        /**
         * Maps all {@code string} fields at the given dotted paths to BigQuery {@code JSON}
         * columns.
         *
         * @param paths dotted field paths from the root record
         * @return this builder
         */
        public Builder jsonFieldPaths(Collection<String> paths) {
            Preconditions.checkNotNull(paths, "paths must not be null")
                    .forEach(this::jsonFieldPath);
            return this;
        }

        /**
         * Maps the {@code string} field at the given dotted path to a BigQuery {@code GEOGRAPHY}
         * column. Paths that match no field, or that match a field which is not a {@code string},
         * are rejected when the schema is derived, as is a path also marked as a {@code JSON}
         * column.
         *
         * <p>The value must be one of the text forms BigQuery accepts for a geography — WKT,
         * hex-encoded WKB or GeoJSON — and is passed through verbatim without being validated by
         * the connector, so malformed geometry is a BigQuery row-level error routed to the
         * configured {@code FailureHandler}.
         *
         * @param path dotted field path from the root record, for example {@code site.boundary}
         * @return this builder
         */
        public Builder geographyFieldPath(String path) {
            Preconditions.checkNotNull(path, "path must not be null");
            this.geographyFieldPaths.add(ResourceNames.checkNotBlank(path, "path"));
            return this;
        }

        /**
         * Maps all {@code string} fields at the given dotted paths to BigQuery {@code GEOGRAPHY}
         * columns.
         *
         * @param paths dotted field paths from the root record
         * @return this builder
         */
        public Builder geographyFieldPaths(Collection<String> paths) {
            Preconditions.checkNotNull(paths, "paths must not be null")
                    .forEach(this::geographyFieldPath);
            return this;
        }

        /** Builds the options. */
        public AvroSchemaOptions build() {
            return new AvroSchemaOptions(this);
        }
    }
}
