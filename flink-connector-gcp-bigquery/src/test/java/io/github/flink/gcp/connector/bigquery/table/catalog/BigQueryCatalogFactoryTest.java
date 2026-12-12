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

package io.github.flink.gcp.connector.bigquery.table.catalog;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.types.Row;
import org.apache.flink.util.CollectionUtil;

import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The {@code CREATE CATALOG} surface: discovery, validation, and no request before a lookup. */
class BigQueryCatalogFactoryTest {

    private static Map<String, String> options(String... keyValues) {
        Map<String, String> options = new HashMap<>();
        options.put("type", "bigquery");
        options.put("project", "my-project");
        options.put("default-database", "analytics");
        for (int i = 0; i < keyValues.length; i += 2) {
            if (keyValues[i + 1] == null) {
                options.remove(keyValues[i]);
            } else {
                options.put(keyValues[i], keyValues[i + 1]);
            }
        }
        return options;
    }

    private static Catalog create(Map<String, String> options) {
        return FactoryUtil.createCatalog(
                "bq",
                options,
                new Configuration(),
                BigQueryCatalogFactoryTest.class.getClassLoader());
    }

    @Test
    void discoversTheCatalogUnderTheConnectorsIdentifier() {
        assertThat(create(options())).isInstanceOf(BigQueryCatalog.class);
    }

    @Test
    void createAndUseCatalogNeedNeitherCredentialsNorTheNetwork() {
        // A key file that does not exist: loading it, which building a client does, would throw.
        // Neither statement reaches a client, so neither reads the file.
        TableEnvironment table = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        table.executeSql(
                "CREATE CATALOG bq WITH ('type' = 'bigquery', 'project' = 'my-project',"
                        + " 'default-database' = 'analytics',"
                        + " 'service-account-key-file' = '/nonexistent/key.json')");
        table.executeSql("USE CATALOG bq");

        List<Row> current =
                CollectionUtil.iteratorToList(table.executeSql("SHOW CURRENT DATABASE").collect());
        assertThat(current).containsExactly(Row.of("analytics"));
    }

    @Test
    void requiresTheProjectAndTheDefaultDatabase() {
        // A key alone also matches Flink's unknown-option message, which lists every key the
        // factory supports.
        assertThatThrownBy(() -> create(options("project", null)))
                .hasStackTraceContaining("Missing required options are:\n\nproject");
        assertThatThrownBy(() -> create(options("default-database", null)))
                .hasStackTraceContaining("Missing required options are:\n\ndefault-database");
    }

    @Test
    void rejectsAnUnknownOptionSuchAsATuningKey() {
        // Tuning stays per statement; a catalog-level default is a non-goal (docs/adr/0168).
        // FactoryUtil's wrapper lists every option, so the key alone would match the dump; the
        // header alone would match any other unknown key.
        assertThatThrownBy(() -> create(options("sink.write-method", "file-loads")))
                .hasStackTraceContaining("Unsupported options:\n\nsink.write-method");
    }

    @Test
    void namesTheOptionKeyWhenAPathComponentIsRejected() {
        assertThatThrownBy(() -> create(options("default-database", "a/b")))
                .hasStackTraceContaining("Option 'default-database' is invalid")
                .hasStackTraceContaining("dataset must not contain '/'");
        assertThatThrownBy(() -> create(options("project", " p")))
                .hasStackTraceContaining("Option 'project' is invalid")
                .hasStackTraceContaining("project must not have leading or trailing whitespace");
        // The table factory's noun, so the sentence reads the same when a table is planned.
        assertThatThrownBy(() -> create(options("scan.parent-project", "a/b")))
                .hasStackTraceContaining("Option 'scan.parent-project' is invalid")
                .hasStackTraceContaining("parentProject must not contain '/'");
        assertThatThrownBy(() -> create(options("sink.parent-project", "jobs/project")))
                .hasStackTraceContaining("Option 'sink.parent-project' is invalid")
                .hasStackTraceContaining("parentProject must not contain '/'");
    }

    @Test
    void refusesAKeyFileBesideAnEmulatorEndpoint() {
        assertThatThrownBy(
                        () ->
                                create(
                                        options(
                                                "service-account-key-file", "/key.json",
                                                "emulator-rest-endpoint", "localhost:9050")))
                .hasStackTraceContaining("credential-free");
        assertThatThrownBy(() -> create(options("service-account-key-file", " ")))
                .hasStackTraceContaining("Option 'service-account-key-file' must not be blank");
    }

    @Test
    void namesTheEndpointKeyWhenAnEndpointIsMalformed() {
        // The parser's own sentence, which names the key it was given; the key alone would match
        // FactoryUtil's dump of the options.
        assertThatThrownBy(
                        () ->
                                create(
                                        options(
                                                "emulator-endpoint", "localhost:9060",
                                                "emulator-rest-endpoint", "no-port")))
                .hasStackTraceContaining("emulator-rest-endpoint must be host:port");
        assertThatThrownBy(
                        () ->
                                create(
                                        options(
                                                "emulator-endpoint", "no-port",
                                                "emulator-rest-endpoint", "localhost:9050")))
                .hasStackTraceContaining("emulator-endpoint must be host:port");
    }

    @Test
    void refusesEitherEmulatorEndpointWithoutTheOther() {
        // Either alone sends one half of the catalog to the service: the metadata requests
        // without the REST endpoint, the tables' rows without the gRPC one.
        assertThatThrownBy(() -> create(options("emulator-endpoint", "localhost:9060")))
                .hasStackTraceContaining(
                        "Options 'emulator-endpoint' and 'emulator-rest-endpoint' go together");
        assertThatThrownBy(() -> create(options("emulator-rest-endpoint", "localhost:9050")))
                .hasStackTraceContaining(
                        "Options 'emulator-endpoint' and 'emulator-rest-endpoint' go together");
    }

    @Test
    void refusesEitherProductionEndpointWithoutTheOther() {
        // The emulator pair's rule: the metadata requests use the REST endpoint and the tables'
        // rows the Storage API one, so either alone would send half the catalog to a default.
        assertThatThrownBy(
                        () ->
                                create(
                                        options(
                                                "endpoint",
                                                "bigquerystorage.us-central1.rep.googleapis.com")))
                .hasStackTraceContaining("Options 'endpoint' and 'rest-endpoint' go together");
        assertThatThrownBy(
                        () ->
                                create(
                                        options(
                                                "rest-endpoint",
                                                "bigquery.us-central1.rep.googleapis.com")))
                .hasStackTraceContaining("Options 'endpoint' and 'rest-endpoint' go together");
    }

    @Test
    void refusesAProductionEndpointBesideAnEmulatorEndpoint() {
        assertThatThrownBy(
                        () ->
                                create(
                                        options(
                                                "endpoint", "bigquerystorage.example",
                                                "rest-endpoint", "bigquery.example",
                                                "emulator-endpoint", "localhost:9060",
                                                "emulator-rest-endpoint", "localhost:9050")))
                .hasStackTraceContaining(
                        "Options 'endpoint', 'rest-endpoint' cannot be combined with"
                                + " 'emulator-endpoint', 'emulator-rest-endpoint'");
    }

    @Test
    void namesTheKeyWhenAProductionEndpointIsMalformed() {
        assertThatThrownBy(
                        () ->
                                create(
                                        options(
                                                "endpoint", "bigquerystorage.example",
                                                "rest-endpoint", "http://bigquery.example")))
                .hasStackTraceContaining("rest-endpoint must not be an http:// endpoint");
    }

    /** The REST endpoint is the catalog's own client's, and both travel into resolved tables. */
    @Test
    void theProductionEndpointsReachTheClientAndTheResolvedTables() {
        BigQueryCatalog catalog =
                (BigQueryCatalog)
                        create(
                                options(
                                        "endpoint",
                                        "bigquerystorage.us-central1.rep.googleapis.com",
                                        "rest-endpoint",
                                        "bigquery.us-central1.rep.googleapis.com"));

        assertThat(catalog.getCarriedOptions())
                .containsEntry("endpoint", "bigquerystorage.us-central1.rep.googleapis.com")
                .containsEntry("rest-endpoint", "bigquery.us-central1.rep.googleapis.com");
    }

    /** The catalog's own REST client takes the REST endpoint, never the Storage API one. */
    @Test
    void theCatalogsClientTakesTheRestEndpoint() {
        assertThat(
                        BigQueryCatalogFactory.metadataEndpoint(
                                        "bigquery.us-central1.rep.googleapis.com", null)
                                .getServiceEndpoint())
                .hasToString("bigquery.us-central1.rep.googleapis.com:443");
        assertThat(BigQueryCatalogFactory.metadataEndpoint(null, "localhost:9050").isEmulator())
                .isTrue();
        assertThat(BigQueryCatalogFactory.metadataEndpoint(null, null))
                .isEqualTo(ClientEndpoint.serviceDefault());
    }
}
