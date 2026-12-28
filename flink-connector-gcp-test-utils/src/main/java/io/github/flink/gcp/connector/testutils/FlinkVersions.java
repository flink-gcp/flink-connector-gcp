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

package io.github.flink.gcp.connector.testutils;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.table.api.DataTypes;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Which Flink the tests are running against, where its behaviour differs across the versions this
 * project builds against.
 *
 * <p>A version-keyed expectation is exercised on one version per build: whichever one is on the
 * classpath. A comparison spelled at the call site is therefore only ever tested against the
 * version in front of the author, and {@code version.startsWith("2.3.")} was once right on every
 * supported version and wrong on the next one (issue #933). This comparison is a pure function of
 * the version string as well, so {@code FlinkVersionsTest} covers both sides of a boundary in every
 * build.
 */
@Internal
public final class FlinkVersions {

    /**
     * The leading {@code major.minor} of a Flink version.
     *
     * <p>Anchored at the start alone so that {@code 2.3.1}, {@code 2.5-SNAPSHOT} and {@code 1.20.6}
     * all parse: what follows the minor carries no information this class needs.
     */
    private static final Pattern MAJOR_MINOR = Pattern.compile("^(\\d+)\\.(\\d+)");

    private FlinkVersions() {}

    /**
     * Whether the Flink on the classpath is {@code major.minor} or later. A snapshot counts as the
     * version it leads to.
     *
     * @param major the major version of the boundary
     * @param minor the minor version of the boundary
     * @return true from {@code major.minor} onwards, false below it
     */
    public static boolean isAtLeast(int major, int minor) {
        return isAtLeast(DataTypes.class.getPackage().getImplementationVersion(), major, minor);
    }

    /**
     * Whether {@code version} is {@code major.minor} or later.
     *
     * <p>Major and minor are compared as numbers, and the major first. Comparing the minor alone
     * puts {@code 1.20.6} above 2.3, and comparing the strings puts {@code 2.10.0} below it.
     *
     * @throws AssertionError if {@code version} is null or does not start with {@code major.minor},
     *     because a default would silently assert one side's behaviour on an unknown version
     */
    @VisibleForTesting
    static boolean isAtLeast(String version, int major, int minor) {
        Matcher matcher = version == null ? null : MAJOR_MINOR.matcher(version);
        if (matcher == null || !matcher.find()) {
            throw new AssertionError(
                    "Cannot read a Flink major.minor from the version '"
                            + version
                            + "', so a version-keyed test expectation cannot be evaluated. The"
                            + " version comes from the Implementation-Version manifest entry of the"
                            + " jar declaring "
                            + DataTypes.class.getName()
                            + ".");
        }
        int actualMajor = Integer.parseInt(matcher.group(1));
        int actualMinor = Integer.parseInt(matcher.group(2));
        return actualMajor > major || (actualMajor == major && actualMinor >= minor);
    }
}
