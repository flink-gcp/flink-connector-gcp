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

import org.apache.flink.util.InstantiationUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link ServiceEndpoint}. */
class ServiceEndpointTest {

    @ParameterizedTest
    @CsvSource({
        "firestore.us-east1.rep.googleapis.com, firestore.us-east1.rep.googleapis.com, 443",
        "firestore.us-east1.rep.googleapis.com:443, firestore.us-east1.rep.googleapis.com, 443",
        "https://datastore.eu.rep.googleapis.com, datastore.eu.rep.googleapis.com, 443",
        "https://datastore.eu.rep.googleapis.com:8443, datastore.eu.rep.googleapis.com, 8443",
        "HTTPS://Host.Example, Host.Example, 443",
        "10.0.0.1:1, 10.0.0.1, 1",
        "localhost:65535, localhost, 65535",
        // An IPv6 literal keeps its brackets, which a host:port target needs.
        "[::1], [::1], 443",
        "[2001:db8::1]:8443, [2001:db8::1], 8443",
        "https://[::ffff:10.0.0.1]:443, [::ffff:10.0.0.1], 443",
        // A zone id is URI's to accept; whether it can be dialled is the client's.
        "[fe80::1%eth0]:443, [fe80::1%eth0], 443",
        // A host the operator names: no suffix is required.
        "firestore-psc1.p.googleapis.com, firestore-psc1.p.googleapis.com, 443",
        // An empty port is the default one, as RFC 3986 reads it.
        "host:, host, 443",
        "https://host:, host, 443",
        // A leading zero is a port written oddly, not a different port.
        "host:0443, host, 443",
        "host:000443, host, 443",
        "host:00001, host, 1",
    })
    void parsesEachAcceptedForm(String endpoint, String host, int port) {
        ServiceEndpoint parsed = ServiceEndpoint.parse(endpoint, "endpoint");

        assertThat(parsed.getTarget()).isEqualTo(host + ":" + port);
        assertThat(parsed.getHttpsUrl()).isEqualTo("https://" + host + ":" + port);
        assertThat(parsed).hasToString(host + ":" + port);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                ":443",
                "https://",
                "https://:443",
                "host:0",
                "host:65536",
                "host:100000",
                "host:99999999999",
                "host:+443",
                "host:-1",
                "host:44 3",
                "host:४४३", // Devanagari digits, which Integer.parseInt would read as 443
                "host:port",
                // Without brackets the colons of an IPv6 literal cannot be told from a port.
                "::1",
                "2001:db8::1:443",
                "[::1",
                "[]:443",
                "[::1]443",
                "[not-ipv6]:443",
                "[1.2.3.4]:443",
                // Shaped like IPv6 but not IPv6: two '::', or a group of five digits.
                "[2001:db8::1::2]:443",
                "[12345::1]",
                "ho[st:443",
                "host]:443",
                // A resolver scheme or any other scheme: gax dials a host and port.
                "dns:///host:443",
                "dns:host:443",
                "grpc://host:443",
                // An https scheme with no authority after it: URI reads it as opaque, with no host
                // and no path.
                "https:host://x",
                "unix:/tmp/socket",
                // Nothing that would end an authority, or that no client would send.
                "host/",
                "https://host/",
                "https://host:443/v1",
                "host?x=1",
                "host#f",
                "host\\x",
                " host",
                "host ",
                "ho st",
                "host\t",
                "host\u0000",
                "host\u00a0",
                // A host name is what java.net.URI accepts as one: ASCII letters, digits, hyphens
                // and dots, so an internationalized name is written in its ASCII form.
                "b\u00fccher.example",
                "firestore-psc_1.p.googleapis.com",
                "ho%73t",
                "host~1",
                "host?",
                "host#",
            })
    void refusesWhatIsNotAnAuthority(String endpoint) {
        assertThatThrownBy(() -> ServiceEndpoint.parse(endpoint, "endpoint"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "endpoint must be host, host:port, https://host or https://host:port,"
                                + " with an IPv6 address in brackets and a port in 1..65535, was '"
                                + endpoint
                                + "'");
    }

    /** A value with user information may carry a password, so a refusal does not repeat it. */
    @ParameterizedTest
    @ValueSource(
            strings = {
                "user@host",
                "https://user:secret@host",
                "http://user:secret@host",
                "grpc://user:secret@host",
                "dns:user:secret@host:443",
                "user:secret@host/path",
                "user:secret@host?x=https://y",
                // Any '@' withholds the value, a path's included: a malformed value's authority
                // cannot be trusted to end where it seems to.
                "https://host/releases/@latest"
            })
    void refusesUserInformationWithoutRepeatingIt(String endpoint) {
        // The complete message must match the fixed text for this rejection, which quotes no value.
        String withheld =
                "a value containing '@', which is not repeated here because it may carry user"
                        + " information";
        String expected =
                endpoint.regionMatches(true, 0, "http://", 0, "http://".length())
                        ? "endpoint must not be an http:// endpoint, was "
                                + withheld
                                + ": the connector reaches it over TLS with its credentials. An"
                                + " emulator reached over plaintext is set as the emulator"
                                + " endpoint instead."
                        : "endpoint must be host, host:port, https://host or https://host:port,"
                                + " with an IPv6 address in brackets and a port in 1..65535, was "
                                + withheld;

        assertThatThrownBy(() -> ServiceEndpoint.parse(endpoint, "endpoint"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(expected);
    }

    /** Plaintext is the emulator's, so the message says where it belongs. */
    @ParameterizedTest
    @ValueSource(strings = {"http://host", "HTTP://host:80", "Http://[::1]:8080"})
    void refusesPlaintextNamingTheEmulatorSetting(String endpoint) {
        assertThatThrownBy(() -> ServiceEndpoint.parse(endpoint, "endpoint"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "endpoint must not be an http:// endpoint, was '"
                                + endpoint
                                + "': the connector reaches it over TLS with its credentials. An"
                                + " emulator reached over plaintext is set as the emulator"
                                + " endpoint instead.");
    }

    /** The scheme is matched in ASCII case only, so a long s is not an s. */
    @Test
    void matchesTheSchemeInAsciiCaseOnly() {
        assertThatThrownBy(() -> ServiceEndpoint.parse("http\u017f://host", "endpoint"))
                .hasMessageContaining("must be host, host:port");
    }

    @Test
    void namesTheSettingItWasGiven() {
        assertThatThrownBy(() -> ServiceEndpoint.parse("host:0", "'endpoint'"))
                .hasMessageStartingWith("'endpoint' must be host");
        assertThatThrownBy(() -> ServiceEndpoint.parse(null, "endpoint"))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("endpoint must not be null");
    }

    @Test
    void equalEndpointsAreEqualWhateverTheirForm() {
        ServiceEndpoint bare = ServiceEndpoint.parse("h.example", "e");

        assertThat(ServiceEndpoint.parse("https://h.example:443", "e"))
                .isEqualTo(bare)
                .hasSameHashCodeAs(bare);
        assertThat(ServiceEndpoint.parse("h.example:8443", "e")).isNotEqualTo(bare);
        assertThat(ServiceEndpoint.parse("H.example", "e")).isNotEqualTo(bare);
    }

    @Test
    void survivesJavaSerialization() throws Exception {
        ServiceEndpoint endpoint = ServiceEndpoint.parse("[::1]:8443", "e");

        ServiceEndpoint copy =
                InstantiationUtil.deserializeObject(
                        InstantiationUtil.serializeObject(endpoint),
                        ServiceEndpoint.class.getClassLoader());

        assertThat(copy).isEqualTo(endpoint);
        assertThat(copy.getTarget()).isEqualTo("[::1]:8443");
    }
}
