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

package io.github.flink.gcp.connector.base.tracing;

import org.junit.jupiter.api.Test;

import java.io.File;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The connectors' builders load {@link ClientTracing} on a DataStream job's classpath, which need
 * not hold {@code flink-table-common}: the connectors declare it as provided, and an embedded job
 * brings only {@code flink-streaming-java} and {@code flink-clients}. A {@code ValidationException}
 * thrown from one of its methods made the class fail to load there, tracing or not.
 */
class ClientTracingClassLoadingTest {

    @Test
    void loadsAndChecksWithoutTheTableApi() throws Exception {
        String classPath =
                System.getProperty(
                        "surefire.test.class.path", System.getProperty("java.class.path"));
        URL[] urls =
                Arrays.stream(classPath.split(File.pathSeparator))
                        .map(File::new)
                        .filter(entry -> !entry.getName().startsWith("flink-table"))
                        .map(ClientTracingClassLoadingTest::toUrl)
                        .toArray(URL[]::new);

        try (URLClassLoader loader =
                new URLClassLoader(urls, ClassLoader.getPlatformClassLoader())) {
            assertThatThrownBy(
                            () ->
                                    loader.loadClass(
                                            "org.apache.flink.table.api.ValidationException"))
                    .as("the table API must be absent for this test to show anything")
                    .isInstanceOf(ClassNotFoundException.class);

            Class<?> tracing = Class.forName(ClientTracing.class.getName(), true, loader);
            Class<?> supplier = Class.forName(OpenTelemetrySupplier.class.getName(), true, loader);
            Object checks =
                    tracing.getMethod("of", String.class, String.class, String.class)
                            .invoke(null, "pubsub", "Pub/Sub", "Pub/Sub sources and sinks");
            tracing.getMethod("checkAvailable", supplier).invoke(checks, (Object) null);

            assertThat(tracing.getClassLoader()).isSameAs(loader);
        }
    }

    private static URL toUrl(File entry) {
        try {
            return entry.toURI().toURL();
        } catch (MalformedURLException e) {
            throw new IllegalArgumentException(e);
        }
    }
}
