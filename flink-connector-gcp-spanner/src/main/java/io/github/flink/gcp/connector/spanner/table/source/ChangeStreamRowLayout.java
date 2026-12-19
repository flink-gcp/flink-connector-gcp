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

import org.apache.flink.annotation.Internal;

import io.github.flink.gcp.connector.spanner.table.ChangeStreamChangelogMode;

import javax.annotation.Nullable;

import java.io.Serializable;

/** The resolved physical output of a change stream. Only upserts can carry coordinate columns. */
@Internal
public sealed interface ChangeStreamRowLayout extends Serializable
        permits ChangeStreamRowLayout.Full, ChangeStreamRowLayout.Upsert, DebeziumEnvelopeLayout {

    ChangeStreamChangelogMode mode();

    @Nullable
    default ChangeStreamCoordinateColumns coordinateColumns() {
        return null;
    }

    record Full() implements ChangeStreamRowLayout {
        @Override
        public ChangeStreamChangelogMode mode() {
            return ChangeStreamChangelogMode.FULL;
        }
    }

    record Upsert(@Nullable ChangeStreamCoordinateColumns coordinateColumns)
            implements ChangeStreamRowLayout {
        @Override
        public ChangeStreamChangelogMode mode() {
            return ChangeStreamChangelogMode.UPSERT;
        }
    }
}
