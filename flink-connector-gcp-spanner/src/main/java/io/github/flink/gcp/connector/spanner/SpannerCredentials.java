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

package io.github.flink.gcp.connector.spanner;

import org.apache.flink.annotation.Internal;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.spanner.v1.stub.SpannerStubSettings;
import io.github.flink.gcp.connector.base.auth.ServiceAccountKeys;

import javax.annotation.Nullable;

import java.io.IOException;

/**
 * Loads credentials shared by every direction of this connector: the sink writer, the bounded
 * source's planner and readers, the Change Streams coordinator and query clients, the table lookup
 * path, and the calls a SQL statement makes from the submitting process.
 */
@Internal
public final class SpannerCredentials {

    private SpannerCredentials() {}

    /**
     * Loads a service-account key file, or returns {@code null} to preserve application-default
     * credentials.
     *
     * <p>A failure names only the product, never the path or the parser's exception; {@link
     * ServiceAccountKeys#load(String, java.util.Collection, String)} owns that rule.
     *
     * @param serviceAccountKeyFile the configured key-file path, or {@code null} for ADC
     * @return scoped service-account credentials, or {@code null} for ADC
     * @throws IOException if the configured file cannot be read as a service-account key
     */
    @Nullable
    public static GoogleCredentials load(@Nullable String serviceAccountKeyFile)
            throws IOException {
        return ServiceAccountKeys.load(
                serviceAccountKeyFile, SpannerStubSettings.getDefaultServiceScopes(), "Spanner");
    }
}
