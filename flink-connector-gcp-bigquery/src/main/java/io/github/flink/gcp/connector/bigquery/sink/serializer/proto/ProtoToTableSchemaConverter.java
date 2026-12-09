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

package io.github.flink.gcp.connector.bigquery.sink.serializer.proto;

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.Preconditions;

import com.google.cloud.bigquery.storage.v1.TableFieldSchema;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.protobuf.Descriptors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Derives a BigQuery {@link TableSchema} from a protobuf {@link Descriptors.Descriptor}.
 *
 * <p>(Named distinctly from the client library's {@code
 * com.google.cloud.bigquery.storage.v1.ProtoSchemaConverter}, which converts descriptors to Storage
 * API {@code ProtoSchema} messages.)
 *
 * <p>Type mapping:
 *
 * <ul>
 *   <li>proto integer types → {@code INT64}: int32/sint32/sfixed32/int64/sint64/sfixed64 map
 *       losslessly, uint32/fixed32 are converted unsigned unless {@link
 *       ProtoSchemaOptions#isUnsignedIntegersAsSigned()} is set; uint64/fixed64 keep their 64 bits,
 *       so a value at or above 2<sup>63</sup> reads back as a negative {@code INT64}
 *   <li>float/double → {@code DOUBLE}, bool → {@code BOOL}, string → {@code STRING}, bytes → {@code
 *       BYTES}
 *   <li>enum → {@code STRING} (the enum value name; unknown enum numbers surface as protobuf's
 *       {@code UNKNOWN_ENUM_VALUE_*} placeholder names)
 *   <li>{@code google.protobuf.Timestamp} → {@code TIMESTAMP} (microsecond precision; anything
 *       finer is truncated; an invalid timestamp is a row-level failure)
 *   <li>{@code google.protobuf.Duration} → {@code INT64} microseconds (likewise truncated; an
 *       invalid duration is a row-level failure)
 *   <li>{@code google.protobuf.FieldMask} → {@code STRING}, its paths joined by commas exactly as
 *       declared — not lowerCamelCased, as protobuf's canonical JSON form would
 *   <li>the nine {@code google.protobuf.*Value} wrappers → the wrapped scalar's type. A wrapper
 *       exists precisely so that "unset" is distinguishable from {@code 0} or {@code ""}, and that
 *       distinction reaches the column: being a message field it has presence, so it stays {@code
 *       NULLABLE} even when required columns are derived
 *   <li>{@code google.protobuf.Struct}, {@code Value} and {@code ListValue} → {@code JSON}, with no
 *       configuration. They carry arbitrary JSON and are mutually recursive, so this is the only
 *       shape a BigQuery schema can represent them in at all
 *   <li>a {@code Timestamp}, {@code Duration}, {@code FieldMask} or wrapper whose type {@link
 *       ProtoSchemaOptions#getWellKnownTypesAsMessages} lists → {@code STRUCT}, expanded as the
 *       ordinary message it is, to match a table another writer created
 *   <li>{@code google.protobuf.Any} → the {@code STRUCT} of its {@code type_url} and {@code value}
 *       fields, deliberately not unpacked: the payload cannot be expanded without the descriptor
 *       its type URL names
 *   <li>message → {@code STRUCT}, recursively; map fields → {@code REPEATED STRUCT<key, value>}
 *   <li>message and string fields selected by {@link ProtoSchemaOptions#isJsonField} → {@code JSON}
 *       (a message is not expanded into a {@code STRUCT}; a string is taken to be JSON text
 *       already). This selection wins over every well-known-type mapping above, so a marked {@code
 *       Timestamp} or wrapper field is printed as canonical protobuf JSON rather than flattened
 *   <li>string fields selected by {@link ProtoSchemaOptions#isGeographyField} → {@code GEOGRAPHY},
 *       the value taken to be WKT, hex-encoded WKB or GeoJSON already. Strings only, unlike the
 *       JSON marking: no protobuf message means a geography to BigQuery
 * </ul>
 *
 * <p>Column names: a column takes its field's name as declared, or its JSON name under {@link
 * ProtoSchemaOptions.ColumnNaming#JSON_NAME}, at every nesting depth ({@code
 * ProtoSchemaOptions.columnName}). Configured field paths name fields as declared either way.
 *
 * <p>Column modes: repeated fields (including maps) are {@code REPEATED}, and everything else is
 * {@code NULLABLE} — unless {@link ProtoSchemaOptions.Builder#deriveRequiredColumns()} is set,
 * which derives {@code REQUIRED} for a field that {@linkplain
 * Descriptors.FieldDescriptor#isRequired is declared required} or that {@linkplain
 * Descriptors.FieldDescriptor#hasPresence has no presence}. Note that a plain proto3 scalar has no
 * presence either way: unset values materialize as protobuf defaults (0, empty string, first enum
 * value), never as NULL.
 *
 * <p>Recursive message types are rejected (BigQuery schemas cannot represent them), unless {@link
 * ProtoSchemaOptions.Builder#dropRecursiveFields()} leaves their recursive fields out ({@code
 * isDroppedAsRecursive}). Rejected as well are sibling fields whose column names are equal or
 * differ only by case (the Storage API lowercases descriptor field names) and messages with no
 * fields at all, {@code google.protobuf.Empty} among them (a BigQuery {@code STRUCT} must have at
 * least one column). Configured JSON and geography field paths that match no field are rejected, as
 * is a field marked as both; a configured JSON or geography field option number that matches no
 * field is not, since a message need not have columns of either kind.
 */
@Internal
public final class ProtoToTableSchemaConverter {

    private static final Logger LOG = LoggerFactory.getLogger(ProtoToTableSchemaConverter.class);

    private ProtoToTableSchemaConverter() {}

    /**
     * Returns whether expanding the given message field makes its type an ancestor of the fields
     * inside it: every expanded message field except a map field.
     *
     * <p>A map entry type is synthesized for its one field, so the only way back to it is through
     * the message declaring the map, which is an ancestor already and catches the recursion there.
     * Counting the entry too would leave out, or reject, a map that only appears again under a
     * field of the root's type, where BigQuery's Avro load keeps it.
     */
    static boolean enclosesItsFields(Descriptors.FieldDescriptor field) {
        return !field.isMapField();
    }

    /**
     * Returns whether the given field is left out as a recursive field: {@link
     * ProtoSchemaOptions#isDropRecursiveFields()} is set, the field is an unmarked message field,
     * and its type is among the given enclosing message types.
     *
     * <p>The single decision point, called by {@link ProtoRowConverter} as well as from here, so
     * the row plan leaves out exactly the fields the schema has no column for. Both walk the
     * descriptor the same way and add a message type to {@code ancestors} as they expand it,
     * starting from an empty set: the root message is not an ancestor, as it is not in BigQuery's
     * Avro load, which expands a field of the root's type once.
     *
     * <p>A marked field is never left out, since a marked message is a {@code JSON} column rather
     * than an expansion, and so recursion is no obstacle to it. A map field is never left out
     * either, because a map entry type is never an ancestor ({@link
     * #enclosesItsFields(Descriptors.FieldDescriptor)}): only its {@code value} field is asked
     * about, so a map whose value type encloses it keeps its {@code key} column, as an Avro map,
     * which is no record at all, does in BigQuery's load (measured). A well-known type that becomes
     * one flat column needs no clause: it is never expanded, so its type is never an ancestor.
     *
     * @param field the field descriptor
     * @param path the dotted path of the field from the root message
     * @param options the schema mapping options
     * @param ancestors the full names of the message types enclosing the field, root excluded
     * @return whether the field has no column and its value is not written
     */
    static boolean isDroppedAsRecursive(
            Descriptors.FieldDescriptor field,
            String path,
            ProtoSchemaOptions options,
            Set<String> ancestors) {
        return options.isDropRecursiveFields()
                && field.getJavaType() == Descriptors.FieldDescriptor.JavaType.MESSAGE
                && ancestors.contains(field.getMessageType().getFullName())
                && markedType(field, path, options) == null;
    }

    /**
     * Returns the BigQuery type the given field is marked with, or {@code null} where it is marked
     * with none: the configured markings, plus the automatic {@code JSON} of {@code Struct}, {@code
     * Value} and {@code ListValue}.
     *
     * <p>The single decision point, called by {@link ProtoRowConverter} as well as from here, so a
     * row plan cannot disagree with the schema about which columns are marked or with what. It used
     * to be an expression duplicated in both, with a comment in each saying it must stay identical
     * to the other — the target field of a marked column is a string, so a plan that disagreed
     * would ask a string field for its message type and throw at construction.
     *
     * <p>A configured marking wins over the automatic one, which matters where both could apply: a
     * {@code Struct} field marked as JSON is JSON either way, but one marked as geography — by path
     * or by field option — is rejected below rather than quietly staying JSON.
     *
     * <p>Takes the field rather than a pre-computed {@link ProtoWellKnownType}, so neither caller
     * can hand it the wrong one — which is the whole point of there being a single one of these.
     * The cost is that {@code ProtoWellKnownType.of} runs twice per message field, once here and
     * once in the caller's own switch; it is a name-and-shape lookup, it runs at schema derivation
     * rather than per record, and buying it back would mean re-introducing the parameter this
     * signature refuses.
     */
    static TableFieldSchema.Type markedType(
            Descriptors.FieldDescriptor field, String path, ProtoSchemaOptions options) {
        TableFieldSchema.Type configured = options.configuredMarkedType(field, path);
        if (configured != null) {
            return configured;
        }
        return ProtoWellKnownType.of(field, options).isJsonMapped()
                ? TableFieldSchema.Type.JSON
                : null;
    }

    /**
     * Rejects a field that cannot carry the column it is marked as.
     *
     * <p>{@code JSON} takes a non-map message field, whose canonical protobuf JSON is written, or a
     * string field, whose value is already JSON text and is written through verbatim. Map fields
     * are excluded because a proto map has no meaningful JSON column form here — its BigQuery shape
     * is {@code REPEATED STRUCT<key, value>}. {@code GEOGRAPHY} takes a string and nothing else: a
     * message has no geography meaning.
     */
    private static void checkMarkable(
            Descriptors.FieldDescriptor field, String path, TableFieldSchema.Type marked) {
        // A string is markable as anything; the message case is JSON's alone, so it is spelled as
        // the exception rather than as the fall-through — a third marker would otherwise inherit
        // JSON's laxer rule by default.
        boolean string = field.getJavaType() == Descriptors.FieldDescriptor.JavaType.STRING;
        boolean nonMapMessage =
                field.getJavaType() == Descriptors.FieldDescriptor.JavaType.MESSAGE
                        && !field.isMapField();
        Preconditions.checkArgument(
                string || (marked == TableFieldSchema.Type.JSON && nonMapMessage),
                "%s mapping requires a (possibly repeated) %s field, but %s is %s",
                marked,
                marked == TableFieldSchema.Type.JSON ? "message or string" : "string",
                path,
                field.isMapField() ? "a map field" : field.getJavaType().toString());
    }

    /**
     * Converts the given descriptor to a BigQuery table schema.
     *
     * @param descriptor the root message descriptor
     * @param options schema mapping options
     * @return the derived table schema
     */
    public static TableSchema convert(
            Descriptors.Descriptor descriptor, ProtoSchemaOptions options) {
        TableSchema.Builder builder = TableSchema.newBuilder();
        Set<String> ancestors = new HashSet<>();
        // The root is an ancestor for the rejection, so a message holding a field of its own type
        // is rejected at that field. It is not one for leaving fields out (isDroppedAsRecursive).
        if (!options.isDropRecursiveFields()) {
            ancestors.add(descriptor.getFullName());
        }
        Set<String> matchedMarkedPaths = new HashSet<>();
        List<String> dropped = new ArrayList<>();
        checkCaseCollisions(descriptor, "", options);
        for (Descriptors.FieldDescriptor field : descriptor.getFields()) {
            TableFieldSchema column =
                    convertField(field, "", options, ancestors, matchedMarkedPaths, dropped);
            if (column != null) {
                builder.addFields(column);
            }
        }
        Set<String> unmatched = new HashSet<>(options.getJsonFieldPaths());
        unmatched.addAll(options.getGeographyFieldPaths());
        unmatched.removeAll(matchedMarkedPaths);
        Preconditions.checkArgument(
                unmatched.isEmpty(),
                "JSON or GEOGRAPHY field paths matching no field of %s: %s%s",
                descriptor.getFullName(),
                unmatched,
                dropped.isEmpty()
                        ? ""
                        : "; no path under a recursive field left out matches one, and these were"
                                + " left out: "
                                + dropped);
        if (!dropped.isEmpty()) {
            LOG.info(
                    "Left out the recursive fields {} of {}, which have no column and whose values"
                            + " are not written (dropRecursiveFields)",
                    dropped,
                    descriptor.getFullName());
        }
        return builder.build();
    }

    /**
     * Converts one field, or returns {@code null} for a recursive field left out, recording its
     * path in {@code dropped}.
     */
    @Nullable
    private static TableFieldSchema convertField(
            Descriptors.FieldDescriptor field,
            String parentPath,
            ProtoSchemaOptions options,
            Set<String> ancestors,
            Set<String> matchedMarkedPaths,
            List<String> dropped) {
        String path = parentPath.isEmpty() ? field.getName() : parentPath + "." + field.getName();
        if (isDroppedAsRecursive(field, path, options, ancestors)) {
            dropped.add(path);
            return null;
        }
        // Asked once and reused: the single marker decision point. It walks the descriptor's
        // file-dependency graph for every configured field option, and it decides the mode as well
        // as the type.
        //
        // Struct/Value/ListValue join it here, and that placement does three things with no second
        // branch: modeOf's "a singular marked column is never REQUIRED" rule covers them as
        // written; the recursion guard is never reached, which is the whole point, since they are
        // mutually recursive; and an explicitly configured marking keeps winning over every
        // well-known-type mapping, because this branch returns before the switch below ever asks
        // what the message type is.
        TableFieldSchema.Type marked = markedType(field, path, options);
        TableFieldSchema.Builder builder =
                TableFieldSchema.newBuilder()
                        .setName(options.columnName(field))
                        .setMode(modeOf(field, options, marked != null));

        if (marked != null) {
            checkMarkable(field, path, marked);
            matchedMarkedPaths.add(path);
            return builder.setType(marked).build();
        }

        // The well-known types that become one flat column are settled here rather than inside
        // message expansion, so the classification is consulted once and every branch that
        // consumes it sits within a few lines of it. Reaching expansion at all therefore means an
        // ordinary message: no case for JSON is possible below, because the branch above already
        // returned for it.
        switch (ProtoWellKnownType.of(field, options)) {
            case TIMESTAMP:
                return builder.setType(TableFieldSchema.Type.TIMESTAMP).build();
            case DURATION:
                return builder.setType(TableFieldSchema.Type.INT64).build();
            case FIELD_MASK:
                return builder.setType(TableFieldSchema.Type.STRING).build();
            case WRAPPER:
                // The wrapped scalar decides the column type, through the same function a bare
                // scalar of that type goes through, so the two cannot drift.
                return builder.setType(
                                scalarType(field.getMessageType().findFieldByName("value"), path))
                        .build();
            case NONE:
            default:
                break;
        }

        if (field.getJavaType() == Descriptors.FieldDescriptor.JavaType.MESSAGE) {
            expandMessageField(
                    field, path, options, ancestors, matchedMarkedPaths, dropped, builder);
        } else {
            builder.setType(scalarType(field, path));
        }
        return builder.build();
    }

    /**
     * Returns the BigQuery type of a non-message field.
     *
     * <p>Shared with the wrapper mapping, which asks it about the wrapper's {@code value} sub-field
     * — so {@code Int64Value} and a bare {@code int64} cannot map to different column types.
     *
     * @param field a field that is not a message, or the {@code value} field of a wrapper
     * @param path the dotted path used in the error message
     * @return the BigQuery column type
     */
    private static TableFieldSchema.Type scalarType(
            Descriptors.FieldDescriptor field, String path) {
        switch (field.getJavaType()) {
            case INT:
            case LONG:
                return TableFieldSchema.Type.INT64;
            case FLOAT:
            case DOUBLE:
                return TableFieldSchema.Type.DOUBLE;
            case BOOLEAN:
                return TableFieldSchema.Type.BOOL;
            case STRING:
            case ENUM:
                return TableFieldSchema.Type.STRING;
            case BYTE_STRING:
                return TableFieldSchema.Type.BYTES;
            default:
                throw new IllegalArgumentException(
                        "Unsupported protobuf type " + field.getType() + " for field " + path);
        }
    }

    /**
     * Returns the BigQuery mode of the given field.
     *
     * <p>{@code repeated} is tested first and unconditionally, so a repeated marked field stays
     * {@code REPEATED JSON} or {@code REPEATED GEOGRAPHY} and a map stays {@code REPEATED STRUCT} —
     * a BigQuery {@code REPEATED} column cannot be {@code NULLABLE} anyway.
     *
     * <p>A singular marked column is never {@code REQUIRED}. The rule is stated about the marking
     * rather than about presence because the alternative would poison whole streams: {@link
     * ProtoRowConverter} deliberately leaves a marked string <em>without presence</em> unset when
     * it is empty (an empty string is neither valid JSON nor a valid geometry), and "without
     * presence" is exactly the condition that would make the column {@code REQUIRED} — a required
     * target field left unset fails {@code build()} for every record that legitimately omits it.
     * The broader rule also covers a proto2 {@code required} marked field, where {@code REQUIRED}
     * would in fact be correct; one clause is worth more than fidelity in a combination that
     * exotic.
     *
     * <p>Well-known types need no clause here. A wrapper, a {@code Duration} and a {@code
     * FieldMask} are message fields, so they have presence and stay {@code NULLABLE} — which for a
     * wrapper is the whole point of the type. The one exception is deliberate: a proto2 {@code
     * required} wrapper derives {@code REQUIRED}, and it is mandatory, so that is faithful.
     */
    private static TableFieldSchema.Mode modeOf(
            Descriptors.FieldDescriptor field, ProtoSchemaOptions options, boolean markedColumn) {
        if (field.isRepeated()) {
            return TableFieldSchema.Mode.REPEATED;
        }
        if (!options.isDeriveRequiredColumns() || markedColumn) {
            return TableFieldSchema.Mode.NULLABLE;
        }
        // isRequired() as well as presence: a proto2 required field has presence and is mandatory
        // all the same, so testing presence alone would map the one unambiguous case to NULLABLE.
        return field.isRequired() || !field.hasPresence()
                ? TableFieldSchema.Mode.REQUIRED
                : TableFieldSchema.Mode.NULLABLE;
    }

    /**
     * Expands an ordinary message field into a {@code STRUCT}, recursively.
     *
     * <p>Reached for a recognised well-known type only where {@link
     * ProtoSchemaOptions#getWellKnownTypesAsMessages} lists it: {@link #convertField} settles the
     * others before calling this. None of the guards below can fire on an expanded one either —
     * each has at least one field and no two of their fields differ only by case, and none
     * recurses. A lookalike that passes the shape check but nests itself does recurse, and is
     * rejected here as any recursive message is.
     */
    private static void expandMessageField(
            Descriptors.FieldDescriptor field,
            String path,
            ProtoSchemaOptions options,
            Set<String> ancestors,
            Set<String> matchedMarkedPaths,
            List<String> dropped,
            TableFieldSchema.Builder builder) {
        Descriptors.Descriptor messageType = field.getMessageType();
        // A sibling of the recursion rejection below, and stated about columns rather than about
        // google.protobuf.Empty, because any zero-field message reaches it. Measured: the BigQuery
        // client library rejects such a column itself ("The RECORD field must have at least one
        // sub-field"), before a request is ever sent, so the table cannot be created whatever the
        // service would say — and that message names no field.
        Preconditions.checkArgument(
                !messageType.getFields().isEmpty(),
                "BigQuery cannot represent a STRUCT with no columns, but %s has no fields (field"
                        + " %s)",
                messageType.getFullName(),
                path);
        Preconditions.checkArgument(
                !ancestors.contains(messageType.getFullName()),
                "Recursive message types are not supported by BigQuery: %s (field %s)",
                messageType.getFullName(),
                path);
        boolean encloses = enclosesItsFields(field);
        if (encloses) {
            ancestors.add(messageType.getFullName());
        }
        builder.setType(TableFieldSchema.Type.STRUCT);
        checkCaseCollisions(messageType, path, options);
        for (Descriptors.FieldDescriptor sub : messageType.getFields()) {
            TableFieldSchema column =
                    convertField(sub, path, options, ancestors, matchedMarkedPaths, dropped);
            if (column != null) {
                builder.addFields(column);
            }
        }
        // Reached only by leaving every field out, the check above having seen at least one.
        // BigQuery's Avro load adds a placeholder column here; this sink rejects a STRUCT with no
        // columns as it does google.protobuf.Empty.
        Preconditions.checkArgument(
                builder.getFieldsCount() > 0,
                "BigQuery cannot represent a STRUCT with no columns, but every field of %s is a"
                        + " recursive field left out by dropRecursiveFields() (field %s)",
                messageType.getFullName(),
                path);
        if (encloses) {
            ancestors.remove(messageType.getFullName());
        }
    }

    /**
     * Rejects two fields of one message whose column names are equal or differ only by case.
     *
     * <p>Under {@link ProtoSchemaOptions.ColumnNaming#FIELD_NAME} two equal names cannot reach
     * here, since a descriptor refuses them, and the message names the one field it found. Under
     * {@link ProtoSchemaOptions.ColumnNaming#JSON_NAME} two different fields can share a JSON name
     * exactly ({@code user_id} and {@code userId}), and a descriptor accepts that, so the message
     * names both fields and the column they meet in.
     */
    private static void checkCaseCollisions(
            Descriptors.Descriptor descriptor, String path, ProtoSchemaOptions options) {
        Map<String, Descriptors.FieldDescriptor> seen = new HashMap<>();
        for (Descriptors.FieldDescriptor field : descriptor.getFields()) {
            String column = options.columnName(field);
            Descriptors.FieldDescriptor earlier =
                    seen.putIfAbsent(column.toLowerCase(Locale.ROOT), field);
            if (earlier != null) {
                throw collision(descriptor, path, options, earlier, field);
            }
        }
    }

    private static IllegalArgumentException collision(
            Descriptors.Descriptor descriptor,
            String path,
            ProtoSchemaOptions options,
            Descriptors.FieldDescriptor earlier,
            Descriptors.FieldDescriptor field) {
        String at = path.isEmpty() ? "<root>" : path;
        if (options.getColumnNaming() == ProtoSchemaOptions.ColumnNaming.FIELD_NAME) {
            return new IllegalArgumentException(
                    String.format(
                            "Fields of %s differ only by case (%s), which the BigQuery Storage API"
                                    + " cannot distinguish (at %s)",
                            descriptor.getFullName(), field.getName(), at));
        }
        return new IllegalArgumentException(
                String.format(
                        "Fields %s and %s of %s have JSON names %s and %s, which name one column"
                                + " to BigQuery, since it matches column names case-insensitively"
                                + " (at %s)",
                        earlier.getName(),
                        field.getName(),
                        descriptor.getFullName(),
                        options.columnName(earlier),
                        options.columnName(field),
                        at));
    }
}
