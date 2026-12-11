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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.google.gson.Strictness;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import com.google.spanner.v1.DirectedReadOptions;
import com.google.spanner.v1.DirectedReadOptions.ReplicaSelection;
import io.github.flink.gcp.connector.base.table.OptionSetters;
import io.github.flink.gcp.connector.spanner.DirectedReadOptionsChecks;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.StringReader;
import java.math.BigDecimal;
import java.util.List;
import java.util.Locale;

/**
 * Maps the Table API's {@code directed-read} option to the directed-read options a source's clients
 * route their reads by.
 *
 * <p>The value is the protobuf JSON form of {@code DirectedReadOptions}, which is also what the
 * Spanner JDBC driver's {@code directed_read} property takes, so a value can move between the two.
 * It is parsed when the table is planned, so a malformed value fails there under the option key
 * rather than on a TaskManager.
 *
 * <p>The parse is stricter than the driver's. Protobuf's JSON parser reads through Gson in lenient
 * mode, which ignores whatever follows the first JSON value and accepts unquoted names and numeric
 * enum values outside the enum: a second object carrying {@code autoFailoverDisabled} would be
 * dropped without a word. It also keeps only the last of a name repeated in one object, and turns a
 * {@code location} written as a JSON number or boolean into its text, which Spanner would then
 * serve from another region without complaint. The value is therefore read as one strict JSON
 * document first, with no name repeated in an object and every {@code location} a string or {@code
 * null}, and a replica type that names no defined type is refused.
 */
@Internal
public final class DirectedReadOptionMapper {

    private DirectedReadOptionMapper() {}

    /**
     * Returns the directed-read options the table configures.
     *
     * @param config the table's options
     * @return the options, or {@code null} when the option is unset
     * @throws ValidationException if the value does not parse or selects no replica
     */
    @Nullable
    public static DirectedReadOptions map(ReadableConfig config) {
        String json = config.getOptional(SpannerConnectorOptions.DIRECTED_READ).orElse(null);
        return json == null
                ? null
                : OptionSetters.convert(
                        SpannerConnectorOptions.DIRECTED_READ.key(),
                        json,
                        DirectedReadOptionMapper::parse);
    }

    /**
     * Parses directed-read options from one strict JSON document and checks that they select a
     * replica.
     *
     * @param json the protobuf JSON form
     * @return the options
     * @throws IllegalArgumentException if the value is not one such document, names an undefined
     *     replica type, or selects no replica
     */
    @VisibleForTesting
    static DirectedReadOptions parse(String json) {
        JsonReader reader = new JsonReader(new StringReader(json));
        reader.setStrictness(Strictness.STRICT);
        JsonElement document;
        try {
            document = read(reader, null);
            // A strict reader refuses a second top-level value when asked what follows the first.
            if (reader.peek() != JsonToken.END_DOCUMENT) {
                throw new IOException("more follows the first JSON value");
            }
        } catch (IOException | IllegalStateException e) {
            // Gson's own message tells a caller to switch its reader to lenient mode, which a
            // table's author cannot do; the position is the part worth reporting.
            throw new IllegalArgumentException(
                    "the value is not DirectedReadOptions in protobuf JSON: it is not one strict"
                            + " JSON document, at "
                            + reader.toString().replaceFirst("^JsonReader at ", ""),
                    e);
        }
        DirectedReadOptions.Builder builder = DirectedReadOptions.newBuilder();
        try {
            JsonFormat.parser().merge(document.toString(), builder);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException(
                    "the value is not DirectedReadOptions in protobuf JSON: " + e.getMessage(), e);
        }
        DirectedReadOptions options = builder.build();
        List<ReplicaSelection> selections =
                options.hasIncludeReplicas()
                        ? options.getIncludeReplicas().getReplicaSelectionsList()
                        : options.getExcludeReplicas().getReplicaSelectionsList();
        for (ReplicaSelection selection : selections) {
            if (selection.getType() == ReplicaSelection.Type.UNRECOGNIZED) {
                throw new IllegalArgumentException(
                        "the value names replica type "
                                + selection.getTypeValue()
                                + ", which is not READ_WRITE or READ_ONLY");
            }
        }
        return DirectedReadOptionsChecks.checkRoutes(options, "the value");
    }

    /**
     * Reads one JSON value, refusing what {@code JsonFormat} would otherwise resolve silently: a
     * name given twice in one object, of which only the last would count, and a {@code location}
     * that is neither a string nor {@code null}, which it would take as its text.
     */
    private static JsonElement read(JsonReader reader, @Nullable String name) throws IOException {
        JsonToken token = reader.peek();
        if ("location".equals(name) && token != JsonToken.STRING && token != JsonToken.NULL) {
            throw new IllegalArgumentException(
                    "the value's location must be a JSON string or null, but was "
                            + token.name().toLowerCase(Locale.ROOT));
        }
        switch (token) {
            case BEGIN_OBJECT:
                JsonObject object = new JsonObject();
                reader.beginObject();
                while (reader.hasNext()) {
                    String member = reader.nextName();
                    if (object.has(member)) {
                        throw new IllegalArgumentException(
                                "the value names " + member + " twice in one object");
                    }
                    object.add(member, read(reader, member));
                }
                reader.endObject();
                return object;
            case BEGIN_ARRAY:
                JsonArray array = new JsonArray();
                reader.beginArray();
                while (reader.hasNext()) {
                    array.add(read(reader, null));
                }
                reader.endArray();
                return array;
            case STRING:
                return new JsonPrimitive(reader.nextString());
            case NUMBER:
                return new JsonPrimitive(new BigDecimal(reader.nextString()));
            case BOOLEAN:
                return new JsonPrimitive(reader.nextBoolean());
            case NULL:
                reader.nextNull();
                return JsonNull.INSTANCE;
            default:
                throw new IOException("unexpected " + token);
        }
    }
}
