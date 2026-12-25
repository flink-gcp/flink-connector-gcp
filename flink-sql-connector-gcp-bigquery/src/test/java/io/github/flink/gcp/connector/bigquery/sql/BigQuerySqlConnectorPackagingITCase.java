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

package io.github.flink.gcp.connector.bigquery.sql;

import io.github.flink.gcp.connector.testutils.sql.AbstractSqlConnectorPackagingITCase;
import io.github.flink.gcp.connector.testutils.sql.ShadedJar;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.Iterator;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Asserts the shape of this module's uber-jar. The checks are the shared ones; what is BigQuery's
 * own is the jar, the factory, and the package roots left unrelocated below.
 *
 * <p>The base class checks classes, deliberately. In this tree 172 non-class resources outside
 * {@code META-INF/} keep their original paths (measured 2026-08-06, against the Pub/Sub bundle's
 * 128 on the same measure): the {@code google/**}{@code /*.proto} descriptors from the proto
 * artifacts, the {@code .java} sources {@code jsr305} ships beside its classes, and two that are
 * load-bearing where they are — {@code mozilla/public-suffix-list.txt}, which httpclient reads by
 * literal path, and gax's root-level {@code dependencies.properties}, whose lookup carries no
 * package for shade to rewrite. The proto descriptors are inert for a Java runtime (protobuf reads
 * descriptors compiled into the generated classes, not these files), which is why every surveyed
 * uber-jar leaves them alone. {@code dependencies.properties} is the one with a real, if cosmetic,
 * collision surface: another jar in {@code lib/} shipping one would feed a foreign version string
 * into the relocated gax's {@code x-goog-api-client} header — and with the Pub/Sub uber-jar this is
 * no longer hypothetical, since both bundle gax and whichever loader wins decides.
 *
 * <p>{@link BigQuerySqlConnectorSmokeITCase} is what proves the relocated classes actually work.
 */
class BigQuerySqlConnectorPackagingITCase extends AbstractSqlConnectorPackagingITCase {

    @Override
    protected ShadedJar shadedJar() {
        return UberJar.SHADED;
    }

    @Override
    protected String factoryClass() {
        return UberJar.FACTORY_CLASS;
    }

    @Override
    protected List<String> additionalUnrelocatedPackages() {
        // org/checkerframework/ is annotation-only and exempt for the reason the base class gives
        // for its own five, but it belongs here rather than there: only this tree carries it
        // (google-cloud-bigquery brings checker-compat-qual), and a shared entry the Pub/Sub jar
        // has no classes under would exempt a package that arrives there later. zstd-jni stays put
        // because its JNI symbols name its package.
        return List.of(
                "io/github/flink/gcp/connector/bigquery/",
                "org/checkerframework/",
                "com/github/luben/zstd/");
    }

    @Override
    protected int minimumBundledArtifacts() {
        return UberJar.MINIMUM_BUNDLED_ARTIFACTS;
    }

    /**
     * zstd-jni must keep its native libraries at the jar root and its classes in their own package.
     *
     * <p>{@code Native.resourceName()} builds the library's path from the platform and the version,
     * so the libraries cannot move. The classes cannot move either: the library exports {@code
     * Java_com_github_luben_zstd_*}, and the JVM derives that name from the class's package.
     *
     * <p>The expected path is <em>computed the way {@code Native.resourceName()} computes it</em> —
     * {@code "/" + osName() + "/" + os.arch + "/lib" + "zstd-jni-" + version + ext} — rather than
     * hardcoded, so this fails on whichever platform it runs on rather than passing everywhere
     * because one hardcoded entry happens to survive.
     */
    @Test
    void zstdKeepsItsNativeLibrariesAndItsClassesWhereJniLooksForThem() throws Exception {
        try (JarFile jar = new JarFile(shadedJar().path().toFile())) {
            List<String> names = names(jar);

            List<String> natives =
                    names.stream()
                            .filter(n -> n.matches(".*/libzstd-jni-[^/]+\\.(so|dylib|dll)"))
                            .collect(Collectors.toList());
            assertThat(natives)
                    .as("zstd-jni's per-platform native libraries")
                    .isNotEmpty()
                    .allSatisfy(
                            n ->
                                    assertThat(n)
                                            .as(
                                                    "a native library moved under the shaded"
                                                            + " prefix, where Native.resourceName()"
                                                            + " will not look for it")
                                            .doesNotStartWith(SHADED_PREFIX));

            assertThat(names)
                    .as("the native library for the platform this test runs on")
                    .contains(expectedNativeEntry(natives));

            assertThat(names)
                    .as("zstd-jni's classes, whose package its JNI symbols name")
                    .anyMatch(n -> n.startsWith("com/github/luben/zstd/"))
                    .noneMatch(n -> n.startsWith(SHADED_PREFIX + "com/github/luben/zstd/"));
        }
    }

    /**
     * Writes and reads an Avro file with the bundled Avro and its zstandard codec, as FILE_LOADS
     * staging does by default. Only a native call shows that the codec works in this jar.
     *
     * <p>The class loader sees the jar, slf4j and the JDK, so no zstd-jni on the test classpath can
     * stand in for the bundled one.
     */
    @Test
    void theBundledAvroCompressesWithTheBundledZstd() throws Exception {
        URL[] classpath = {
            shadedJar().path().toUri().toURL(),
            LoggerFactory.class.getProtectionDomain().getCodeSource().getLocation()
        };
        String avro = shadedJar().shadedPackagePrefix() + "org.apache.avro.";
        try (URLClassLoader loader =
                new URLClassLoader(classpath, ClassLoader.getPlatformClassLoader())) {
            Class<?> schemaClass = loader.loadClass(avro + "Schema");
            Class<?> typeClass = loader.loadClass(avro + "Schema$Type");
            Object schema =
                    schemaClass
                            .getMethod("create", typeClass)
                            .invoke(null, typeClass.getField("LONG").get(null));
            Class<?> codecClass = loader.loadClass(avro + "file.CodecFactory");
            Object codec =
                    codecClass.getMethod("zstandardCodec", int.class).invoke(null, ZSTD_LEVEL);

            ByteArrayOutputStream file = new ByteArrayOutputStream();
            Class<?> writerClass = loader.loadClass(avro + "file.DataFileWriter");
            Object datumWriter =
                    loader.loadClass(avro + "generic.GenericDatumWriter")
                            .getConstructor(schemaClass)
                            .newInstance(schema);
            try (Closeable writer =
                    (Closeable)
                            writerClass
                                    .getConstructor(loader.loadClass(avro + "io.DatumWriter"))
                                    .newInstance(datumWriter)) {
                writerClass.getMethod("setCodec", codecClass).invoke(writer, codec);
                writerClass
                        .getMethod("create", schemaClass, OutputStream.class)
                        .invoke(writer, schema, file);
                writerClass.getMethod("append", Object.class).invoke(writer, 42L);
            }

            Object datumReader =
                    loader.loadClass(avro + "generic.GenericDatumReader")
                            .getConstructor()
                            .newInstance();
            try (Closeable reader =
                    (Closeable)
                            loader.loadClass(avro + "file.DataFileStream")
                                    .getConstructor(
                                            InputStream.class,
                                            loader.loadClass(avro + "io.DatumReader"))
                                    .newInstance(
                                            new ByteArrayInputStream(file.toByteArray()),
                                            datumReader)) {
                assertThat(((Iterator<?>) reader).next()).isEqualTo(42L);
            }
        }
    }

    /** The staging default, {@code sink.file-loads.zstd-level}. */
    private static final int ZSTD_LEVEL = 3;

    private static final String SHADED_PREFIX = "io/github/flink/gcp/connector/bigquery/shaded/";

    /** The entry {@code com.github.luben.zstd.util.Native} will ask this JVM's classloader for. */
    private static String expectedNativeEntry(List<String> natives) {
        // Native.osName(), Native.libExtension() and Native.resourceName(), reproduced.
        String os = System.getProperty("os.name").toLowerCase().replace(' ', '_');
        String extension;
        if (os.startsWith("win")) {
            os = "win";
            extension = ".dll";
        } else if (os.startsWith("mac")) {
            os = "darwin";
            extension = ".dylib";
        } else {
            extension = ".so";
        }
        String arch = System.getProperty("os.arch");
        if (os.equals("darwin") && arch.equals("amd64")) {
            arch = "x86_64";
        }
        // Only the version is read off the bundle, so a dependency bump needs no edit here while a
        // bump that lost the natives still fails.
        String any = natives.get(0);
        String version =
                any.substring(
                        any.lastIndexOf("libzstd-jni-") + "libzstd-jni-".length(),
                        any.lastIndexOf('.'));
        return os + "/" + arch + "/libzstd-jni-" + version + extension;
    }

    private static List<String> names(JarFile jar) {
        List<String> names = new ArrayList<>();
        for (Enumeration<JarEntry> entries = jar.entries(); entries.hasMoreElements(); ) {
            names.add(entries.nextElement().getName());
        }
        return names;
    }
}
