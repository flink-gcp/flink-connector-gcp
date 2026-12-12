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

package io.github.flink.gcp.connector.base.rpc;

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.Preconditions;

import java.io.Serializable;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Objects;

/**
 * A production endpoint of a Google Cloud API that a connector's clients reach in place of the
 * API's default one: a regional or locational endpoint, or a Private Service Connect endpoint. The
 * clients reach it over TLS with the connector's usual credentials, which is what sets it apart
 * from an {@link EmulatorEndpoint}, reached over plaintext without credentials (ADR-0213).
 *
 * <p>The value is parsed where it is configured, through {@link #parse(String, String)}: in the
 * builder setter a DataStream caller uses, and in the table factory a SQL caller meets. A builder
 * keeps this type from there on. The table layer carries the option's string to its runtime
 * components, as it carries the emulator endpoint, and a table lookup parses it a second time when
 * it opens, the check behind its {@code @Internal} constructor. A gRPC client takes {@link
 * #getTarget()}, the {@code host:port} form gax requires; a client that builds an HTTPS URL from an
 * authority takes the same value, and a client that takes a root URL takes {@link #getHttpsUrl()}.
 */
@Internal
public final class ServiceEndpoint implements Serializable {

    private static final long serialVersionUID = 1L;

    /** The port a value without one is given: the HTTPS port every Google API serves on. */
    private static final int DEFAULT_PORT = 443;

    private static final int MAX_PORT = 65535;

    private static final String HTTP_SCHEME = "http://";
    private static final String HTTPS = "https";
    private static final String SCHEME_SEPARATOR = "://";

    private final String host;
    private final int port;

    private ServiceEndpoint(String host, int port) {
        this.host = host;
        this.port = port;
    }

    /**
     * Parses an endpoint written as {@code host}, {@code host:port}, {@code https://host} or {@code
     * https://host:port}; a value without a port is given 443. The forms the client libraries
     * document differ (gax takes {@code host:port}, the Spanner and BigQuery REST clients a URL),
     * so each is accepted and reduced to one host and port.
     *
     * <p>The value is parsed by {@link URI}, with {@code https://} put in front when it names no
     * scheme, and must come out as a host and an optional port alone. So it follows that grammar:
     * whitespace is a rejection rather than something to strip, a host name is what {@link URI}
     * accepts as one (ASCII letters, digits, hyphens and dots, so an internationalized name is
     * written in its ASCII form), an IPv6 literal is written in brackets, which it keeps, because
     * without them its colons cannot be told from a port, and a port is ASCII digits, which may
     * carry leading zeros, or empty for 443. What this catches is the shape of the value, not
     * whether the host exists, which the client resolves: no suffix such as {@code googleapis.com}
     * is required, because a Private Service Connect endpoint's name is the operator's own
     * (ADR-0127).
     *
     * <p>Refused: {@code http://}, because the clients would send credentials over TLS to an
     * endpoint written as plaintext, and a plaintext emulator has its own setting; any other
     * scheme, including gRPC's {@code dns:///}, because gax dials a host and port rather than a
     * resolver target; and a path, query, fragment or user information, which no client this value
     * reaches would send. A refused value is quoted in the message unless it contains an {@code @},
     * since it may then carry user information holding a password that a log would keep.
     *
     * @param endpoint the endpoint
     * @param name the setting to name in the failure messages: the setter a DataStream caller used,
     *     or the option key a SQL caller wrote
     * @return the parsed endpoint
     * @throws NullPointerException if the endpoint is {@code null}
     * @throws IllegalArgumentException if the endpoint has none of the accepted forms, or its port
     *     is not in 1..65535
     */
    public static ServiceEndpoint parse(String endpoint, String name) {
        Preconditions.checkNotNull(endpoint, "%s must not be null", name);
        if (endpoint.regionMatches(true, 0, HTTP_SCHEME, 0, HTTP_SCHEME.length())) {
            throw new IllegalArgumentException(
                    name
                            + " must not be an http:// endpoint, was "
                            + shown(endpoint)
                            + ": the connector reaches it over TLS with its credentials. An"
                            + " emulator reached over plaintext is set as the emulator endpoint"
                            + " instead.");
        }
        URI uri;
        try {
            uri =
                    new URI(
                            endpoint.contains(SCHEME_SEPARATOR)
                                    ? endpoint
                                    : HTTPS + SCHEME_SEPARATOR + endpoint);
        } catch (URISyntaxException e) {
            throw malformed(endpoint, name);
        }
        int port = uri.getPort() == -1 ? DEFAULT_PORT : uri.getPort();
        if (!HTTPS.equalsIgnoreCase(uri.getScheme())
                || uri.getHost() == null
                || uri.getRawUserInfo() != null
                || !uri.getRawPath().isEmpty()
                || uri.getRawQuery() != null
                || uri.getRawFragment() != null
                || port < 1
                || port > MAX_PORT) {
            throw malformed(endpoint, name);
        }
        return new ServiceEndpoint(uri.getHost(), port);
    }

    private static IllegalArgumentException malformed(String endpoint, String name) {
        return new IllegalArgumentException(
                name
                        + " must be host, host:port, https://host or https://host:port, with an"
                        + " IPv6 address in brackets and a port in 1..65535, was "
                        + shown(endpoint));
    }

    /**
     * Returns the value as a refusal quotes it, unless it contains an {@code @} anywhere: such a
     * value may carry user information, and a password in it would stay in whatever log keeps the
     * exception. The check is deliberately not narrowed to the authority, because a value this
     * refuses is malformed and where its authority ends cannot be trusted.
     */
    private static String shown(String endpoint) {
        return endpoint.indexOf('@') >= 0
                ? "a value containing '@', which is not repeated here because it may carry user"
                        + " information"
                : "'" + endpoint + "'";
    }

    /**
     * Returns the endpoint as {@code host:port}: the form a gax endpoint setting requires, and the
     * authority an HTTPS client addresses.
     */
    public String getTarget() {
        return host + ":" + port;
    }

    /**
     * Returns the endpoint as the root URL an HTTPS client library takes, {@code
     * https://host:port}, with no trailing slash: the BigQuery and Cloud Storage REST clients put
     * their service paths after it.
     */
    public String getHttpsUrl() {
        return HTTPS + SCHEME_SEPARATOR + getTarget();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ServiceEndpoint that = (ServiceEndpoint) o;
        return port == that.port && host.equals(that.host);
    }

    @Override
    public int hashCode() {
        return Objects.hash(host, port);
    }

    @Override
    public String toString() {
        return getTarget();
    }
}
