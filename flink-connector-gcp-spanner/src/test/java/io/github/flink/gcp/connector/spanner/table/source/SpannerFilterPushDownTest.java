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

package io.github.flink.gcp.connector.spanner.table.source;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinition;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.InstantiationUtil;

import com.google.cloud.ByteArray;
import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.KeyRange;
import com.google.cloud.spanner.KeySet;
import io.github.flink.gcp.connector.spanner.table.SpannerTableSchemaConverter;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class SpannerFilterPushDownTest {

    private static final DataType PHYSICAL =
            DataTypes.ROW(
                    DataTypes.FIELD("tenant", DataTypes.STRING().notNull()),
                    DataTypes.FIELD("id", DataTypes.BIGINT().notNull()),
                    DataTypes.FIELD("score", DataTypes.BIGINT()),
                    DataTypes.FIELD("ratio", DataTypes.DOUBLE()));
    private static final SpannerTableSchemaConverter SCHEMA = schema(PHYSICAL, 0, 1);

    private static final DataType TYPED =
            DataTypes.ROW(
                    DataTypes.FIELD("ratio", DataTypes.DOUBLE().notNull()),
                    DataTypes.FIELD("payload", DataTypes.BYTES().notNull()),
                    DataTypes.FIELD("day", DataTypes.DATE().notNull()),
                    DataTypes.FIELD("at", DataTypes.TIMESTAMP_LTZ(9).notNull()),
                    DataTypes.FIELD("enabled", DataTypes.BOOLEAN().notNull()),
                    DataTypes.FIELD("amount", DataTypes.DECIMAL(38, 9).notNull()));
    private static final DataType MILLIS =
            DataTypes.ROW(DataTypes.FIELD("at", DataTypes.TIMESTAMP_LTZ(3).notNull()));
    private static final Date PRE_EPOCH_DAY = Date.fromYearMonthDay(1969, 12, 31);

    @Test
    void exactCompositePrimaryKeyPredicatesBecomeAPointRead() {
        ResolvedExpression tenant = equals(field(0), literal("eu"));
        ResolvedExpression id = equals(field(1), literal(7));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(SCHEMA, Arrays.asList(tenant, id), false);

        assertResult(state.result(), Arrays.asList(tenant, id), Collections.emptyList());
        assertThat(state.keySet(primaryKey())).isEqualTo(KeySet.singleKey(Key.of("eu", 7L)));
        assertThat(state.runtime().matchesPrimaryKey(Key.of("eu", 7L))).isTrue();
        assertThat(state.runtime().matchesPrimaryKey(Key.of("eu", 8L))).isFalse();
        assertThat(state.directionIndependentPrimaryKeySet(primaryKey()))
                .isEqualTo(KeySet.singleKey(Key.of("eu", 7L)));
    }

    @Test
    void leadingEqualitiesAndTheNextRangeBecomeALexicographicRange() {
        ResolvedExpression tenant = equals(field(0), literal("eu"));
        ResolvedExpression lower =
                call(BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL, field(1), literal(7));
        ResolvedExpression upper = call(BuiltInFunctionDefinitions.LESS_THAN, field(1), literal(9));
        ResolvedExpression nonKey = equals(field(2), literal(1));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(
                        SCHEMA, Arrays.asList(tenant, lower, upper, nonKey), false);

        assertResult(
                state.result(),
                Arrays.asList(tenant, lower, upper),
                Collections.singletonList(nonKey));
        assertThat(state.keySet(primaryKey()).getRanges())
                .containsExactly(KeyRange.closedOpen(Key.of("eu", 7L), Key.of("eu", 9L)));
        assertThat(state.directionIndependentPrimaryKeySet(primaryKey())).isNull();
    }

    @Test
    void competingBoundsChooseTheStrongestEndpoints() {
        ResolvedExpression tenant = equals(field(0), literal("eu"));
        ResolvedExpression lowerSeven =
                call(BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL, field(1), literal(7));
        ResolvedExpression lowerEight =
                call(BuiltInFunctionDefinitions.GREATER_THAN, field(1), literal(8));
        ResolvedExpression upperTen =
                call(BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL, field(1), literal(10));
        ResolvedExpression upperNine =
                call(BuiltInFunctionDefinitions.LESS_THAN, field(1), literal(9));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(
                        SCHEMA,
                        Arrays.asList(tenant, lowerSeven, lowerEight, upperTen, upperNine),
                        false);

        assertThat(state.keySet(primaryKey()).getRanges())
                .containsExactly(KeyRange.openOpen(Key.of("eu", 8L), Key.of("eu", 9L)));
    }

    @Test
    void descendingKeyColumnsReverseThePhysicalRangeEndpoints() {
        ResolvedExpression lower =
                call(BuiltInFunctionDefinitions.GREATER_THAN, field(2), literal(10));
        ResolvedExpression upper =
                call(BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL, field(2), literal(20));
        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(SCHEMA, Arrays.asList(lower, upper), true);
        List<KeyColumn> descending =
                Collections.singletonList(new KeyColumn("score", 2, true, true));

        assertThat(state.keySet(descending).getRanges())
                .containsExactly(KeyRange.closedOpen(Key.of(20L), Key.of(10L)));
    }

    @Test
    void oneSidedRangesUsePrefixEndpointsWithoutWidening() {
        ResolvedExpression tenant = equals(field(0), literal("eu"));
        ResolvedExpression lower =
                call(BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL, field(1), literal(7));
        ResolvedExpression strictLower =
                call(BuiltInFunctionDefinitions.GREATER_THAN, field(1), literal(7));
        ResolvedExpression upper = call(BuiltInFunctionDefinitions.LESS_THAN, field(1), literal(9));

        SpannerFilterPushDown.State fromSeven =
                SpannerFilterPushDown.translate(SCHEMA, Arrays.asList(tenant, lower), false);
        SpannerFilterPushDown.State afterSeven =
                SpannerFilterPushDown.translate(SCHEMA, Arrays.asList(tenant, strictLower), false);
        SpannerFilterPushDown.State beforeNine =
                SpannerFilterPushDown.translate(SCHEMA, Arrays.asList(tenant, upper), false);

        assertThat(fromSeven.keySet(primaryKey()).getRanges())
                .containsExactly(KeyRange.closedClosed(Key.of("eu", 7L), Key.of("eu")));
        assertThat(afterSeven.keySet(primaryKey()).getRanges())
                .containsExactly(KeyRange.openClosed(Key.of("eu", 7L), Key.of("eu")));
        assertThat(beforeNine.keySet(primaryKey()).getRanges())
                .containsExactly(KeyRange.closedOpen(Key.of("eu"), Key.of("eu", 9L)));
    }

    @Test
    void stringBoundsFollowSpannerUnicodeCodePointOrder() {
        ResolvedExpression privateUseLower =
                call(BuiltInFunctionDefinitions.GREATER_THAN, field(0), literal("\uE000"));
        ResolvedExpression supplementaryLower =
                call(BuiltInFunctionDefinitions.GREATER_THAN, field(0), literal("\uD83D\uDE00"));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(
                        SCHEMA, Arrays.asList(privateUseLower, supplementaryLower), false);

        assertThat(state.keySet(primaryKey()).getRanges())
                .containsExactly(KeyRange.openClosed(Key.of("\uD83D\uDE00"), Key.of()));
    }

    @Test
    void negativeAndPositiveZeroAreTheSameFloatKey() {
        SpannerTableSchemaConverter floatKey = typedSchema(0);
        ResolvedExpression zero = equals(typedField(0), new ValueLiteralExpression(0.0d));

        SpannerFilterPushDown.RuntimeState runtime =
                SpannerFilterPushDown.translate(floatKey, Collections.singletonList(zero), false)
                        .runtime();

        assertThat(runtime.matchesPrimaryKey(Key.of(-0.0d))).isTrue();
        assertThat(runtime.matchesPrimaryKey(Key.of(0.0d))).isTrue();
        assertThat(runtime.matchesPrimaryKey(Key.of(1.0d))).isFalse();
    }

    @Test
    void bytesBoundsFollowSpannerUnsignedByteOrder() {
        SpannerTableSchemaConverter bytesKey = typedSchema(1);
        ResolvedExpression lower =
                call(
                        BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
                        typedField(1),
                        bytes((byte) 0x7F));
        ResolvedExpression upper =
                call(
                        BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL,
                        typedField(1),
                        bytes((byte) 0xFF));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(bytesKey, Arrays.asList(lower, upper), false);

        assertThat(state.keySet(typedPrimaryKey(1, "payload")).getRanges())
                .containsExactly(
                        KeyRange.closedClosed(
                                Key.of(ByteArray.copyFrom(new byte[] {(byte) 0x7F})),
                                Key.of(ByteArray.copyFrom(new byte[] {(byte) 0xFF}))));
        assertThat(
                        state.runtime()
                                .matchesPrimaryKey(
                                        Key.of(ByteArray.copyFrom(new byte[] {(byte) 0x80}))))
                .isTrue();
        assertThat(state.runtime().matchesPrimaryKey(Key.of(ByteArray.copyFrom(new byte[] {0x01}))))
                .isFalse();
    }

    @Test
    void aShorterBytesKeySortsBeforeItsOwnPrefixExtension() {
        SpannerTableSchemaConverter bytesKey = typedSchema(1);
        ResolvedExpression after =
                call(BuiltInFunctionDefinitions.GREATER_THAN, typedField(1), bytes((byte) 0x01));

        SpannerFilterPushDown.RuntimeState runtime =
                SpannerFilterPushDown.translate(bytesKey, Collections.singletonList(after), false)
                        .runtime();

        assertThat(runtime.matchesPrimaryKey(Key.of(ByteArray.copyFrom(new byte[] {0x01}))))
                .isFalse();
        assertThat(runtime.matchesPrimaryKey(Key.of(ByteArray.copyFrom(new byte[] {0x01, 0x00}))))
                .isTrue();
    }

    @Test
    void dateBoolAndNumericEqualitiesBecomeNativeKeyParts() {
        assertPointRead(2, "day", literalOf(LocalDate.parse("1969-12-31")), Key.of(PRE_EPOCH_DAY));
        assertPointRead(4, "enabled", literalOf(Boolean.TRUE), Key.of(true));
        assertPointRead(
                5,
                "amount",
                literalOf(new BigDecimal("12.340000000")),
                Key.of(new BigDecimal("12.340000000")));
    }

    @Test
    void aTimestampEqualityKeepsItsNanosecondPart() {
        Instant instant = Instant.parse("2026-08-11T01:02:03.123456789Z");

        assertPointRead(
                3,
                "at",
                literalOf(instant),
                Key.of(Timestamp.ofTimeSecondsAndNanos(instant.getEpochSecond(), 123456789)));
    }

    @Test
    void aCoarserTimestampKeyReadsEveryStoredValueThatTruncatesIntoTheRange() {
        SpannerTableSchemaConverter millisKey = schema(MILLIS, 0);
        List<KeyColumn> key = Collections.singletonList(new KeyColumn("at", 0, false, false));
        Key millis = Key.of(timestamp("2026-08-11T01:02:03.123Z"));
        Key nextMillis = Key.of(timestamp("2026-08-11T01:02:03.124Z"));

        assertTruncatedRange(
                millisKey,
                key,
                BuiltInFunctionDefinitions.EQUALS,
                "2026-08-11T01:02:03.123Z",
                KeyRange.closedOpen(millis, nextMillis));
        assertTruncatedRange(
                millisKey,
                key,
                BuiltInFunctionDefinitions.GREATER_THAN,
                "2026-08-11T01:02:03.123Z",
                KeyRange.closedClosed(nextMillis, Key.of()));
        assertTruncatedRange(
                millisKey,
                key,
                BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
                "2026-08-11T01:02:03.123Z",
                KeyRange.closedClosed(millis, Key.of()));
        assertTruncatedRange(
                millisKey,
                key,
                BuiltInFunctionDefinitions.LESS_THAN,
                "2026-08-11T01:02:03.123Z",
                KeyRange.closedOpen(Key.of(), millis));
        assertTruncatedRange(
                millisKey,
                key,
                BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL,
                "2026-08-11T01:02:03.123Z",
                KeyRange.closedOpen(Key.of(), nextMillis));
        // A literal finer than the column rounds a lower bound up and an upper bound down.
        assertTruncatedRange(
                millisKey,
                key,
                BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
                "2026-08-11T01:02:03.1225Z",
                KeyRange.closedClosed(millis, Key.of()));
        assertTruncatedRange(
                millisKey,
                key,
                BuiltInFunctionDefinitions.LESS_THAN,
                "2026-08-11T01:02:03.1225Z",
                KeyRange.closedOpen(Key.of(), millis));
    }

    @Test
    void aCoarserTimestampKeyCarriesBoundsAcrossSecondsAndBeforeTheEpoch() {
        SpannerTableSchemaConverter millisKey = schema(MILLIS, 0);
        List<KeyColumn> key = Collections.singletonList(new KeyColumn("at", 0, false, false));

        assertTruncatedRange(
                millisKey,
                key,
                BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL,
                "2026-08-11T01:02:03.999Z",
                KeyRange.closedOpen(Key.of(), Key.of(timestamp("2026-08-11T01:02:04Z"))));
        assertTruncatedRange(
                millisKey,
                key,
                BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
                "1969-12-31T23:59:59.9875Z",
                KeyRange.closedClosed(Key.of(timestamp("1969-12-31T23:59:59.988Z")), Key.of()));
        // The last millisecond Spanner can store has no next one, so its equality has no end.
        assertTruncatedRange(
                millisKey,
                key,
                BuiltInFunctionDefinitions.EQUALS,
                "9999-12-31T23:59:59.999Z",
                KeyRange.closedClosed(Key.of(timestamp("9999-12-31T23:59:59.999Z")), Key.of()));
    }

    @Test
    void aCoarserTimestampKeyPartReadsItsBucketWithinAndAfterAPrefix() {
        DataType tenantFirst =
                DataTypes.ROW(
                        DataTypes.FIELD("tenant", DataTypes.BIGINT().notNull()),
                        DataTypes.FIELD("at", DataTypes.TIMESTAMP_LTZ(3).notNull()));
        ResolvedExpression tenant =
                equals(
                        new FieldReferenceExpression(
                                "tenant", tenantFirst.getChildren().get(0), 0, 0),
                        literal(1));
        ResolvedExpression at =
                equals(
                        new FieldReferenceExpression("at", tenantFirst.getChildren().get(1), 0, 1),
                        literalOf(Instant.parse("2026-08-11T01:02:03.123Z")));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(
                        schema(tenantFirst, 0, 1), Arrays.asList(tenant, at), false);

        assertResult(state.result(), Arrays.asList(tenant, at), Collections.singletonList(at));
        assertThat(
                        state.keySet(
                                        Arrays.asList(
                                                new KeyColumn("tenant", 0, false, false),
                                                new KeyColumn("at", 1, false, false)))
                                .getRanges())
                .containsExactly(
                        KeyRange.closedOpen(
                                Key.of(1L, timestamp("2026-08-11T01:02:03.123Z")),
                                Key.of(1L, timestamp("2026-08-11T01:02:03.124Z"))));
    }

    @Test
    void aCoarserTimestampEqualityEndsTheKeyPrefix() {
        DataType atFirst =
                DataTypes.ROW(
                        DataTypes.FIELD("at", DataTypes.TIMESTAMP_LTZ(3).notNull()),
                        DataTypes.FIELD("id", DataTypes.BIGINT().notNull()));
        ResolvedExpression at =
                equals(
                        new FieldReferenceExpression("at", atFirst.getChildren().get(0), 0, 0),
                        literalOf(Instant.parse("2026-08-11T01:02:03.123Z")));
        ResolvedExpression id =
                equals(
                        new FieldReferenceExpression("id", atFirst.getChildren().get(1), 0, 1),
                        literal(5));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(
                        schema(atFirst, 0, 1), Arrays.asList(at, id), false);

        assertResult(state.result(), Collections.singletonList(at), Arrays.asList(at, id));
        assertThat(
                        state.keySet(
                                        Arrays.asList(
                                                new KeyColumn("at", 0, false, false),
                                                new KeyColumn("id", 1, false, false)))
                                .getRanges())
                .containsExactly(
                        KeyRange.closedOpen(
                                Key.of(timestamp("2026-08-11T01:02:03.123Z")),
                                Key.of(timestamp("2026-08-11T01:02:03.124Z"))));
    }

    @Test
    void aDescendingCoarserTimestampKeyReversesItsBucket() {
        assertTruncatedRange(
                schema(MILLIS, 0),
                Collections.singletonList(new KeyColumn("at", 0, true, false)),
                BuiltInFunctionDefinitions.EQUALS,
                "2026-08-11T01:02:03.123Z",
                KeyRange.openClosed(
                        Key.of(timestamp("2026-08-11T01:02:03.124Z")),
                        Key.of(timestamp("2026-08-11T01:02:03.123Z"))));
    }

    @Test
    void aCoarserTimestampKeyRefusesAnEqualityNoTruncatedValueCanMeet() {
        ResolvedExpression between =
                equals(millisField(), literalOf(Instant.parse("2026-08-11T01:02:03.1225Z")));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(
                        schema(MILLIS, 0), Collections.singletonList(between), false);

        assertThat(state.keySet(Collections.singletonList(new KeyColumn("at", 0, false, false))))
                .isEqualTo(KeySet.newBuilder().build());
    }

    @Test
    void aCoarserTimestampKeyBoundPastTheLastBucketRemainsForFlink() {
        // The last millisecond Spanner can store has no next millisecond to bound it.
        ResolvedExpression last =
                call(
                        BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL,
                        millisField(),
                        literalOf(Instant.parse("9999-12-31T23:59:59.999Z")));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(
                        schema(MILLIS, 0), Collections.singletonList(last), false);

        assertResult(state.result(), Collections.emptyList(), Collections.singletonList(last));
        // The comparison still excludes nulls, which a null-filtered index read relies on. Through
        // an index it is also accepted, because a restored plan replays only accepted filters.
        assertThat(state.runtime().provesNonNull(0)).isTrue();
        SpannerFilterPushDown.State throughIndex =
                SpannerFilterPushDown.translate(
                        schema(MILLIS, 0), Collections.singletonList(last), true);
        assertResult(
                throughIndex.result(),
                Collections.singletonList(last),
                Collections.singletonList(last));
        assertThat(throughIndex.runtime().provesNonNull(0)).isTrue();
        assertThat(state.keySet(Collections.singletonList(new KeyColumn("at", 0, false, false))))
                .isNull();
    }

    @Test
    void aCoarserTimestampKeyStillMatchesALookupProbeOfItsOwnPrecision() {
        ResolvedExpression atMost =
                call(
                        BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL,
                        millisField(),
                        literalOf(Instant.parse("2026-08-11T01:02:03.123Z")));

        SpannerFilterPushDown.RuntimeState runtime =
                SpannerFilterPushDown.translate(
                                schema(MILLIS, 0), Collections.singletonList(atMost), false)
                        .runtime();

        assertThat(runtime.matchesPrimaryKey(Key.of(timestamp("2026-08-11T01:02:03.123Z"))))
                .isTrue();
        assertThat(runtime.matchesPrimaryKey(Key.of(timestamp("2026-08-11T01:02:03.124Z"))))
                .isFalse();
    }

    @Test
    void aNonIntegralLiteralOnAnIntegerKeyRemainsForFlink() {
        SpannerTableSchemaConverter idKey = schema(PHYSICAL, 1);
        ResolvedExpression fractional = equals(field(1), literalOf(new BigDecimal("1.5")));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(
                        idKey, Collections.singletonList(fractional), false);

        assertResult(
                state.result(), Collections.emptyList(), Collections.singletonList(fractional));
        assertThat(state.keySet(Collections.singletonList(new KeyColumn("id", 1, false, false))))
                .isNull();
    }

    /** Flink rounds the key to a DOUBLE, so 9999999999999999 is not less than 1E16. */
    @Test
    void aFloatingPointLiteralOnAnIntegerKeyRemainsForFlink() {
        SpannerTableSchemaConverter integerKey = schema(PHYSICAL, 1);
        ResolvedExpression rounded =
                call(
                        BuiltInFunctionDefinitions.LESS_THAN,
                        field(1),
                        new ValueLiteralExpression(1e16d));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(
                        integerKey, Collections.singletonList(rounded), false);

        assertResult(state.result(), Collections.emptyList(), Collections.singletonList(rounded));
        // The comparison excludes nulls, so a null-filtered index holds every row it selects.
        ResolvedExpression onIndex =
                call(
                        BuiltInFunctionDefinitions.LESS_THAN,
                        field(2),
                        new ValueLiteralExpression(1e16d));
        SpannerFilterPushDown.State throughIndex =
                SpannerFilterPushDown.translate(SCHEMA, Collections.singletonList(onIndex), true);
        assertResult(
                throughIndex.result(),
                Collections.singletonList(onIndex),
                Collections.singletonList(onIndex));
        assertThat(throughIndex.runtime().provesNonNull(2)).isTrue();
        assertThat(throughIndex.keySet(secondaryKey())).isNull();
    }

    @Test
    void aMalformedUuidLiteralRemainsForFlink() {
        SpannerTableSchemaConverter uuidKey = uuidSchema();
        ResolvedExpression malformed = equals(field(0), literal("f81d4fae-7dec-11d0-a765"));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(
                        uuidKey, Collections.singletonList(malformed), false);

        assertResult(state.result(), Collections.emptyList(), Collections.singletonList(malformed));
        assertThat(
                        state.keySet(
                                Collections.singletonList(
                                        new KeyColumn("tenant", 0, false, false))))
                .isNull();
    }

    @Test
    void aPartiallyPushableAndRemainsAsOneFlinkResidual() {
        ResolvedExpression tenant = equals(field(0), literal("eu"));
        ResolvedExpression unsupported =
                call(
                        BuiltInFunctionDefinitions.OR,
                        equals(field(2), literal(1)),
                        equals(field(2), literal(2)));
        ResolvedExpression conjunction = call(BuiltInFunctionDefinitions.AND, tenant, unsupported);

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(
                        SCHEMA, Collections.singletonList(conjunction), false);

        assertResult(
                state.result(),
                Collections.singletonList(conjunction),
                Collections.singletonList(conjunction));
        assertThat(state.keySet(primaryKey()).getRanges())
                .containsExactly(KeyRange.prefix(Key.of("eu")));
    }

    @Test
    void secondaryIndexCandidatesAreReportedAndRemainForFlink() {
        ResolvedExpression score = equals(field(2), literal(5));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(SCHEMA, Collections.singletonList(score), true);

        assertResult(
                state.result(), Collections.singletonList(score), Collections.singletonList(score));
        assertThat(state.keySet(secondaryKey()).getRanges())
                .containsExactly(KeyRange.prefix(Key.of(5L)));
    }

    @Test
    void unsupportedFloatOperatorsRemainForFlink() {
        SpannerTableSchemaConverter floatKey = schema(PHYSICAL, 3);
        ResolvedExpression notEquals =
                call(
                        BuiltInFunctionDefinitions.NOT_EQUALS,
                        field(3),
                        new ValueLiteralExpression(2.0d));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(
                        floatKey, Collections.singletonList(notEquals), false);

        assertResult(state.result(), Collections.emptyList(), Collections.singletonList(notEquals));
        assertThat(state.keySet(Collections.singletonList(new KeyColumn("ratio", 3, false, true))))
                .isNull();
    }

    @Test
    void uuidEqualityPushesButUuidOrderingRemainsForFlink() {
        SpannerTableSchemaConverter uuidKey = uuidSchema();
        String value = "f81d4fae-7dec-11d0-a765-00a0c91e6bf6";
        ResolvedExpression equality = equals(field(0), literal(value));
        ResolvedExpression ordered =
                call(BuiltInFunctionDefinitions.GREATER_THAN, field(0), literal(value));

        SpannerFilterPushDown.State exact =
                SpannerFilterPushDown.translate(
                        uuidKey, Collections.singletonList(equality), false);
        SpannerFilterPushDown.State residual =
                SpannerFilterPushDown.translate(uuidKey, Collections.singletonList(ordered), false);

        assertResult(exact.result(), Collections.singletonList(equality), Collections.emptyList());
        assertThat(
                        exact.keySet(
                                Collections.singletonList(
                                        new KeyColumn("tenant", 0, false, false))))
                .isEqualTo(KeySet.singleKey(Key.of(UUID.fromString(value))));
        assertResult(
                residual.result(), Collections.emptyList(), Collections.singletonList(ordered));
    }

    @Test
    void aNullComparisonLiteralRemainsForFlink() {
        ResolvedExpression filter =
                equals(field(1), new ValueLiteralExpression(null, DataTypes.BIGINT()));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(SCHEMA, Collections.singletonList(filter), false);

        assertResult(state.result(), Collections.emptyList(), Collections.singletonList(filter));
        assertThat(state.keySet(primaryKey())).isNull();
    }

    @Test
    void comparisonsAndIsNotNullProveNullFilteredIndexSafety() {
        ResolvedExpression comparison = equals(field(2), literal(5));
        ResolvedExpression nonNull = call(BuiltInFunctionDefinitions.IS_NOT_NULL, field(3));
        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(SCHEMA, Arrays.asList(comparison, nonNull), true);
        assertResult(
                state.result(),
                Arrays.asList(comparison, nonNull),
                Arrays.asList(comparison, nonNull));
        SpannerFilterPushDown.RuntimeState runtime = state.runtime();

        assertThat(runtime.provesNonNull(2)).isTrue();
        assertThat(runtime.provesNonNull(3)).isTrue();
        assertThat(runtime.provesNonNull(1)).isFalse();
    }

    @Test
    void runtimeStateIsSerializableWithoutPlannerExpressions() throws Exception {
        SpannerFilterPushDown.RuntimeState runtime =
                SpannerFilterPushDown.translate(
                                SCHEMA,
                                Collections.singletonList(equals(field(0), literal("eu"))),
                                false)
                        .runtime();

        SpannerFilterPushDown.RuntimeState copy = InstantiationUtil.clone(runtime);

        assertThat(copy).isEqualTo(runtime);
        assertThat(copy.matchesPrimaryKey(Key.of("eu", 7L))).isTrue();
        assertThat(copy.matchesPrimaryKey(Key.of("us", 7L))).isFalse();
    }

    private static void assertPointRead(
            int index, String name, ValueLiteralExpression literal, Key expected) {
        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(
                        typedSchema(index),
                        Collections.singletonList(equals(typedField(index), literal)),
                        false);

        assertThat(state.keySet(typedPrimaryKey(index, name)))
                .isEqualTo(KeySet.singleKey(expected));
    }

    /**
     * Asserts that a comparison on a {@code TIMESTAMP_LTZ(3)} key reads exactly the stored values
     * that truncate into its range, and stays for Flink to evaluate on the truncated rows.
     */
    private static void assertTruncatedRange(
            SpannerTableSchemaConverter schema,
            List<KeyColumn> key,
            BuiltInFunctionDefinition comparison,
            String literal,
            KeyRange expected) {
        ResolvedExpression filter =
                call(comparison, millisField(), literalOf(Instant.parse(literal)));

        SpannerFilterPushDown.State state =
                SpannerFilterPushDown.translate(schema, Collections.singletonList(filter), false);

        assertResult(
                state.result(),
                Collections.singletonList(filter),
                Collections.singletonList(filter));
        assertThat(state.keySet(key).getRanges())
                .as("%s %s", comparison.getName(), literal)
                .containsExactly(expected);
    }

    private static FieldReferenceExpression millisField() {
        return new FieldReferenceExpression("at", MILLIS.getChildren().get(0), 0, 0);
    }

    private static Timestamp timestamp(String instant) {
        Instant parsed = Instant.parse(instant);
        return Timestamp.ofTimeSecondsAndNanos(parsed.getEpochSecond(), parsed.getNano());
    }

    private static SpannerTableSchemaConverter typedSchema(int primaryKeyIndex) {
        return schema(TYPED, primaryKeyIndex);
    }

    private static SpannerTableSchemaConverter uuidSchema() {
        return SpannerTableSchemaConverter.of(
                (RowType) PHYSICAL.getLogicalType(),
                new int[] {0},
                Dialect.GOOGLE_STANDARD_SQL,
                Collections.emptyList(),
                Collections.singletonList("tenant"),
                Collections.emptyMap(),
                Collections.emptyMap());
    }

    private static List<KeyColumn> typedPrimaryKey(int index, String name) {
        return Collections.singletonList(new KeyColumn(name, index, false, false));
    }

    private static FieldReferenceExpression typedField(int index) {
        List<DataType> types = TYPED.getChildren();
        return new FieldReferenceExpression(
                ((RowType) TYPED.getLogicalType()).getFieldNames().get(index),
                types.get(index),
                index,
                index);
    }

    private static ValueLiteralExpression bytes(byte... value) {
        return new ValueLiteralExpression(value, DataTypes.BYTES().notNull());
    }

    private static ValueLiteralExpression literalOf(Object value) {
        return new ValueLiteralExpression(value);
    }

    private static List<KeyColumn> primaryKey() {
        return Arrays.asList(
                new KeyColumn("tenant", 0, false, false), new KeyColumn("id", 1, false, false));
    }

    private static List<KeyColumn> secondaryKey() {
        return Arrays.asList(
                new KeyColumn("score", 2, false, true),
                new KeyColumn("tenant", 0, false, false),
                new KeyColumn("id", 1, false, false));
    }

    private static void assertResult(
            SupportsFilterPushDown.Result result,
            List<ResolvedExpression> accepted,
            List<ResolvedExpression> remaining) {
        assertThat(result.getAcceptedFilters()).containsExactlyElementsOf(accepted);
        assertThat(result.getRemainingFilters()).containsExactlyElementsOf(remaining);
    }

    private static SpannerTableSchemaConverter schema(DataType type, int... primaryKey) {
        return SpannerTableSchemaConverter.of(
                (RowType) type.getLogicalType(),
                primaryKey,
                Dialect.GOOGLE_STANDARD_SQL,
                Collections.emptyList(),
                Collections.emptyList(),
                Collections.emptyMap(),
                Collections.emptyMap());
    }

    private static FieldReferenceExpression field(int index) {
        List<DataType> types = PHYSICAL.getChildren();
        return new FieldReferenceExpression(
                ((RowType) PHYSICAL.getLogicalType()).getFieldNames().get(index),
                types.get(index),
                index,
                index);
    }

    private static ValueLiteralExpression literal(long value) {
        return new ValueLiteralExpression(BigDecimal.valueOf(value));
    }

    private static ValueLiteralExpression literal(String value) {
        return new ValueLiteralExpression(value);
    }

    private static CallExpression equals(ResolvedExpression left, ResolvedExpression right) {
        return call(BuiltInFunctionDefinitions.EQUALS, left, right);
    }

    private static CallExpression call(
            BuiltInFunctionDefinition function, ResolvedExpression... children) {
        return CallExpression.permanent(function, Arrays.asList(children), DataTypes.BOOLEAN());
    }
}
